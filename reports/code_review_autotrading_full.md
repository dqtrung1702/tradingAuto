# Báo cáo review toàn dự án RadarTrading

**Ngày review:** 2026-12-05

**Revision:** `c6917a226b6df735fc802bf42841dad47f99b217`

**Mục tiêu:** review code, logic, nghiệp vụ và độ an toàn của hệ thống autotrading đa mã qua MT5.

**Phạm vi:** runtime FastAPI, MT5 Live/Paper, L1/L2 và experimental flows, risk/lifecycle, SQLite/Parquet, Backtest Live-Parity, tuning/liquidity/monthly audit, automation và tài liệu.

**Giới hạn:** review từ source tree hiện tại; không đăng nhập MT5, không gửi lệnh thật, không đọc hoặc phát hiện nội dung bí mật trong `.env`, không chạy backtest production.

## 1. Kết luận điều hành

Hệ thống có kiến trúc rõ ràng, nhiều cơ chế bảo vệ và phân tách luồng theo mã/origin tốt hơn nhiều so với một engine duy nhất. Tuy nhiên, trước khi đánh giá bot là sẵn sàng mở rộng vốn hoặc chạy live liên tục, cần đóng ba nhóm rủi ro chính:

1. Bề mặt web chưa có authentication chung; các API mutation có thể thay đổi cấu hình, bỏ qua daily-loss guard hoặc đóng lệnh.
2. Chính sách rủi ro danh mục không thống nhất giữa tài liệu, `MAX_OPEN_PER_FLOW`, live guard và backtest.
3. Nhánh đồng bộ/đóng vị thế trên MT5 vẫn có hai trường hợp có thể làm sai PnL hoặc trạng thái SQLite.

| ID | Mức | Tóm tắt |
|---|---|---|
| RT-01 | P1 | Web API mutation không có authentication/authorization thống nhất; nếu bind ra ngoài loopback thì trang điều khiển có thể trở thành remote control. |
| RT-02 | P1 | Khi MT5 báo không có vị thế nhưng DB vẫn có vị thế mở, `close_position()` có thể ghi trade PnL `0`, exit bằng entry và đóng record DB mặc định. |
| RT-03 | P1 | Chính sách portfolio không có giới hạn tổng danh mục live: `MAX_OPEN_PER_FLOW=1` chỉ giới hạn từng luồng, trong khi tài liệu/BA mô tả giới hạn 5 vị thế toàn hệ thống. |
| RT-04 | P1 | Endpoint bypass daily-loss là mutation live có thể kích hoạt trực tiếp qua API và reset/reload state theo từng symbol/engine. |
| RT-05 | P2 | Đồng bộ Live có thể thay đổi SL/TP của cả vị thế manual thiếu SL/TP, thay vì chỉ quản lý position bot. |
| RT-06 | P2 | Live fallback sang Paper khi MT5 khởi tạo thất bại nhưng không có trạng thái runtime riêng đủ rõ ràng để UI/engine không nhầm đây là live thực. |
| RT-07 | P2 | Portfolio replay đã bắt một phần guard nhưng chưa mô phỏng manual position, giới hạn tổng danh mục và guard đồng thời theo cùng symbol/cùng chiều của phiên bản live thực tế. |
| RT-08 | P2 | Phân tách symbol và origin tốt, nhưng fallback origin dùng magic number có thể gán nhầm vị thế ngoài bot thành bot position nếu cùng magic/comment không rõ. |
| RT-09 | P3 | Bề mặt unit test cho live/trading core đã pass, nhưng test live mất hơn 10 giây ở một lần chạy và coverage không mô phỏng đầy đủ trạng thái MT5 real-time. |
| RT-10 | P3 | Nhiều exception policy là best-effort hoặc chỉ log/return; không có cấu trúc audit cho mọi nhánh dữ liệu thị trường, MT5 IPC và persistence. |

## 2. Phạm vi và bằng chứng

### Đã review

- [app/main.py](../app/main.py): lifecycle, market data loop, live/paper fallback, SMC manager và experimental flow.
- [app/live_trading.py](../app/live_trading.py): MT5 initialize, open/close, sync positions, guard, BE, partial close và TP extension.
- [app/smc_auto.py](../app/smc_auto.py), [app/experimental_flows.py](../app/experimental_flows.py): signal engine và isolation theo symbol/flow.
- [app/smc_risk.py](../app/smc_risk.py), [app/configs/risk_profiles.py](../app/configs/risk_profiles.py): sizing, SL/TP, BE, loss và lifecycle.
- [app/paper_api.py](../app/paper_api.py), [app/bridge_api.py](../app/bridge_api.py), [app/plan_api.py](../app/plan_api.py): mutation/query API.
- [scripts/backtest_live_parity.py](../scripts/backtest_live_parity.py), [scripts/portfolio_replay.py](../scripts/portfolio_replay.py): per-flow và portfolio replay.
- [scripts/tuning_backfill.py](../scripts/tuning_backfill.py), [scripts/tuning_report.py](../scripts/tuning_report.py), [scripts/monthly_strategy_audit.py](../scripts/monthly_strategy_audit.py): automation và audit.
- Unit test live/risk/strategy/symbol/bridge liên quan.

### Validation đã chạy

Các lệnh đều là targeted test theo quy định [AGENTS.md](../AGENTS.md):

- `test_live_trading.py`: 21 tests pass.
- `test_smc_risk.py`: 27 tests pass.
- `test_smc_strategy.py`: 34 tests pass.
- `test_symbol_isolation.py`: 16 tests pass.
- `test_bridge_and_calendar.py`: 3 tests pass.

## 3. Findings chi tiết

### RT-01 — P1: Mutating API không có authentication chung

**Bằng chứng:** toàn bộ FastAPI router gồm `/api/paper`, `/api/bridge`, `/api/plan` được include trực tiếp trong [app/main.py](../app/main.py#L343). Các route tạo/đóng vị thế, thay đổi control/strategy/timeframes, bypass loss và cập nhật map/plan không có dependency authentication chung. Bypass Bridge API chỉ được bảo vệ riêng trong [app/bridge_api.py](../app/bridge_api.py#L26), còn `/api/paper` và `/api/plan` không dùng cơ chế tương đương.

Các hành động nhạy cảm gồm:

- [app/paper_api.py](../app/paper_api.py#L1355): bật/tắt auto.
- [app/paper_api.py](../app/paper_api.py#L1551): bypass daily loss.
- [app/paper_api.py](../app/paper_api.py#L1613): tạo vị thế live/paper.
- [app/paper_api.py](../app/paper_api.py#L1628): đóng vị thế live/paper.
- [app/plan_api.py](../app/plan_api.py#L168): sửa plan và liquidity overrides.

**Tác động:** nếu web host được bind `0.0.0.0` hoặc reverse-proxy không kiểm soát, remote client có thể bypass loss, thay tham số, mở hoặc đóng lệnh live. Cấu hình mặc định vẫn là `127.0.0.1`, nhưng đây là lớp bảo vệ triển khai chứ không phải authorization trong app.

**Đề xuất:**

1. Bắt buộc API key/session auth cho mọi endpoint mutation khi live mode; không chỉ giữ loopback.
2. CSRF protection cho dashboard; ưu tiên key secret server-side hoặc session signed.
3. Endpoint destructive/live trading cần 2-lớp xác nhận: auth + live-trading enabled.
4. Không cho endpoint plan/config cập nhật tham số sau thanh toán khi không có audit record.

**Tiêu chí đóng:** test HTTP với route tạo/đóng/bypass/config; anonymous và invalid-session đều `401/403`; valid session không thể sử dụng khi live-mode kill switch chưa bật.

### RT-02 — P1: `close_position()` có thể ghi PnL giả bằng 0

**Bằng chứng:** trong [app/live_trading.py](../app/live_trading.py#L982), `positions_get(ticket=...) -> None` được chặn. Tuy nhiên khi trả tuple rỗng, code query history deal; nếu không đủ deal hoặc không tìm thấy ticket trong history, code vẫn lấy vị thế mở trong SQLite và tạo `PaperTrade` với:

- `exit_price = entry_price`
- `realized_pnl = Decimal("0")`
- `reason = "manual"`
- đóng record trong SQLite

Nhánh này nằm tại [app/live_trading.py](../app/live_trading.py#L1012).

**Tác động:** query MT5 thất bại không chỉ ở `None`; tuple rỗng có thể là vị thế vừa đóng hoặc giá trị không chắc chắn do split-time/sync. Không có đủ deal để xác nhận PnL sẽ làm dashboard, journal và daily/flow stop sai.

**Đề xuất:**

1. Không tạo PnL từ entry khi không có closed deal xác định.
2. Phân biệt “đã chắc chắn closed” vs “không tìm thấy vị thế” vs “chưa xác nhận được history”.
3. Nếu chưa đủ dữ liệu reconciliation, giữ DB mở và phát trạng thái `unknown/reconcile_required`.
4. Chỉ fallback vào entry/0 khi có owner chủ ý viết audit explicit; không dùng cho live closed trade.

**Tiêu chí đóng:** test mock `positions_get -> ()`, `history_deals_get -> None/empty`, SQLite có position: API phải trả lỗi reconciliation và không tạo closed trade.

### RT-03 — P1: Không có giới hạn tổng danh mục Live

**Bằng chứng:** [app/configs/risk_profiles.py](../app/configs/risk_profiles.py#L19) chỉ định nghĩa `MAX_OPEN_PER_FLOW=1`. Live guard trong [app/live_trading.py](../app/live_trading.py#L689) kiểm tra mỗi origin tương đương và ngắt -3R riêng mỗi luồng; không tìm thấy trần tổng số vị thế/cảnh báo cùng chiều tổng danh mục.

Tài liệu [docs/BA.md](../docs/BA.md) và [docs/ARCHITECTURE.md](../docs/ARCHITECTURE.md) mô tả giới hạn 5 lệnh/5 mã, trong khi live guard cho phép mở nhiều origin trên cùng symbol miễn là không trùng origin tương đương.

**Tác động:** ví dụ XAU có thể giữ đồng thời L1, L2, L4, L5, L7, L8, L9, L10; BTC có thể giữ B1–B5. Mỗi lệnh có risk sizing 2%, nên danh mục có thể đạt mức risk danh nghĩa cao nhanh chóng khi các vị thế tương quan.

**Đề xuất:**

1. Owner xác nhận chính sách duy nhất: trần tổng vị thế, trần risk danh nghĩa, trần risk theo symbol và trần exposure cùng chiều.
2. Thêm cấu hình SSOT dùng chung cho live, experimental flows, paper và backtest.
3. Không để `1 per flow` bị hiểu là portfolio cap.
4. Reconciliation guard phải chạy trước mọi `open_position_with_risk()`, kể cả đường experimental flows.

**Tiêu chí đóng:** test portfolio 10 lệnh cùng symbol/cùng chiều; sống hay bị từ chối phải khớp chính xác cấu hình được duyệt, không phụ thuộc origin.

### RT-04 — P1: Daily-loss bypass có thể thao tác bằng API

**Bằng chứng:** `/api/paper/auto/bypass-daily-loss` trong [app/paper_api.py](../app/paper_api.py#L1551) gọi `service.set_bypass_daily_loss()` và sau đó gọi engine manager. Live service cho phép set bypass mà không yêu cầu confirmation cấp riêng. Engine SMC cũng hỗ trợ hot-reload bypass từ DB tại [app/smc_auto.py](../app/smc_auto.py#L968).

**Tác động:** một request hợp lệ có thể vô hiệu hóa daily-loss guard hoặc đổi baseline; đây là hành động thay đổi rủi ro vốn mạnh hơn chiến lược thông thường.

**Đề xuất:**

1. Chỉ cho phép bypass khi authenticated role `risk_admin`.
2. Ghi audit immutable: actor, thời gian, symbol, old/new baseline và lý do.
3. Thêm TTL tự động và yêu cầu kill switch để ngăn bypass lưu lâu.
4. Khi live mode, không tự reset baseline vốn thành giá trị hardcoded.

**Tiêu chí đóng:** endpoint trả `403` cho user thường; audit có record đầy đủ; process restart hoặc TTL phải tự khôi phục guard.

### RT-05 — P2: Live sync có thể sửa lệnh manual thiếu SL/TP

**Bằng chứng:** `sync_positions_with_mt5()` và `process_tick()` nhận mọi vị thế MT5 có symbol đang theo dõi, nhận diện `origin`, sau đó `_ensure_position_sl_tp_on_mt5()` nếu thiếu SL/TP. Logic này được gọi trong [app/live_trading.py](../app/live_trading.py#L494) và [app/live_trading.py](../app/live_trading.py#L1131).

**Tác động:** lệnh manual không đặt SL/TP có thể bị bot chèn SL/TP tự động dựa ATR Swing. Đây có thể là safety guard chủ ý, nhưng phải được xét như hành vi có rủi ro và chỉ bật bằng policy rõ ràng.

**Đề xuất:** thêm flag riêng `protect_manual_positions` mặc định OFF/ON theo owner policy; không thay đổi manual position im lặng. Khi bật, ghi origin `manual` và gửi thông báo.

### RT-06 — P2: Live fallback không có trạng thái runtime nhất quán

**Bằng chứng:** [app/main.py](../app/main.py#L128) cố initialize Live, bắt exception và tạo Paper service. Sau đó [app/main.py](../app/main.py#L168) vẫn dùng `settings.trading_mode == "live"` để điều phối experimental flows và L2 live mode. Một số endpoint lấy `trading_mode` từ settings thay vì trạng thái service thực tế.

**Tác động:** dashboard/API có thể báo `live` hoặc route một flow như live trong khi runtime đang dùng Paper hoặc một live service không được initialize.

**Đề xuất:** định nghĩa `effective_trading_mode` riêng: `live`, `paper`, `degraded_paper`; nếu Live init thất bại thì giữ degraded-paper cho toàn bộ engine; UI/API/status không được đọc trực tiếp settings mà chỉ trạng thái effective service.

### RT-07 — P2: Portfolio replay chưa là mô hình portfolio đầy đủ

**Bằng chứng:** [scripts/portfolio_replay.py](../scripts/portfolio_replay.py) mô phỏng per-flow busy và -3R XAU/BTC, vốn chung và equity. Tuy nhiên nó không mô phỏng:

- manual position block trên cùng symbol;
- trần tổng danh mục;
- exposure cùng chiều;
- guard dựa PnL unrealized;
- MT5 query failure/recovery.

**Tác động:** portfolio replay đã tốt hơn aggregate per-flow nhưng vẫn không thể xác nhận “live 1:1” cho mọi guard.

**Đề xuất:** tạo shared replay spec tái sử dụng live guard hoặc phát sinh guard từ một module SSOT. Gộp manual state và account state vào replay.

### RT-08 — P2: Origin identification phụ thuộc magic/comment

**Bằng chứng:** [app/live_trading.py](../app/live_trading.py#L184) nhận diện origin theo comment trước, sau đó magic number. Magic mặc định `888999`. Nếu comment không theo convention nhưng magic trùng, position được gán `auto_smc` hoặc `auto_b1`.

**Tác động:** position của EA khác/cấu hình khác dùng cùng magic có thể bị misclassified, ảnh hưởng BE/partial/close/origin guard/history.

**Đề xuất:** tổ chức mã hóa origin trong comment một cách versioned và kiểm tra đồng thời magic + symbol + comment + account. Chặn nhận diện nếu chỉ magic trùng mà không có comment hợp lệ.

### RT-09 — P3: Live test dài hơn budget đã ghi trong AGENTS

Chạy targeted [tests/test_live_trading.py](../tests/test_live_trading.py) hoàn tất 21 test trong 13.222 giây ở lượt này. Quy tắc dự án yêu cầu dừng/kiểm tra khi test vượt 10 giây. Đây không phải lỗi logic nhưng là chỉ báo cần tối ưu fixture/mock.

**Đề xuất:** đo latency từng test, loại setup lặp, tối ưu sleep/poll và giữ suite dưới 10 giây.

### RT-10 — P3: Exception handling best-effort nhiều nhánh

**Bằng chứng:** nhiều nhánh `except Exception: pass/log debug` nằm ở đồng bộ, cache frame, Telegram và reconciliation. Điều này hữu ích để vận hành không crash, nhưng làm mất auditability khi dữ liệu quan trọng không khả dụng.

**Đề xuất:** phân loại exception thành critical/fail-closed vs best-effort và phát metric/health status cho từng nhóm.

## 4. Điểm đã cải thiện so với trước đó

Các kết quả stale từ report cũ không còn phù hợp với revision hiện tại:

- Live portfolio guard đã kiểm tra `positions_get() -> None` và fail-closed thay vì bỏ qua guard.
- `close_position()` đã chặn `positions_get() -> None` với lỗi thay vì ghi đóng giả ngay.
- Partial close set `partial_tp_done` ngay sau khi MT5 partial close thành công, không phụ thuộc update SL/TP thành công.
- [scripts/tuning_backfill.py](../scripts/tuning_backfill.py) trả exit code `1` khi có symbol backfill thất bại.
- Monthly audit đã có catalog B1/B2 và map origin BTC.
- [.env](../.env) không được Git theo dõi ở revision hiện tại.

## 5. Rủi ro nghiệp vụ và kiến trúc

### Điểm mạnh

- Phân tách origin theo symbol và luồng đã rõ.
- Có guard mỗi luồng, manual position block, live fail-closed và daily/flow stop.
- SL/TP, BE, partial close, TP extension và defensive lock có unit test.
- Có portfolio replay chung thay vì chỉ cộng kết quả từng flow.
- Có 3 automation tách biệt: tuning, liquidity map và monthly audit.
- Có targeted test coverage tốt cho các module live/risk/strategy/isolation.

### Khoảng trống

- Không có authentication chung.
- Không có cơ chế portfolio SSOT giữa live/paper/backtest.
- Không có effective trading mode thống nhất sau fallback.
- Chưa có event/audit độc lập cho mọi trạng thái MT5 query/reconciliation.
- Documentation có thể mô tả giới hạn danh mục khác runtime.
- Parity fallback OHLCV chưa thực sự bằng tick 1:1.

## 6. Hành động ưu tiên

### P0/P1 — trước khi tăng vốn hoặc rollout thêm mã

1. Thêm authentication/authorization cho `/api/paper`, `/api/plan`, `/api/l2-paper`; bảo vệ bypass và live close/open.
2. Xác nhận chính sách portfolio: total position, symbol exposure, risk cùng chiều, và risk danh mục.
3. Sửa reconciliation để không ghi trade PnL `0` khi không xác nhận được đóng deal.
4. Chuẩn hóa effective trading mode: live/paper/degraded/fail-safe.
5. Tái sử dụng một portfolio guard SSOT cho live và backtest replay.

### P2 — trong sprint kế tiếp

1. Thêm audit log cho order send, close, partial close, SL/TP modify, bypass và param update.
2. Tách manual position protection thành policy rõ ràng.
3. Xác thực origin bằng comment+magic+account thay vì magic đơn lẻ.
4. Tách báo cáo tick-exact và OHLC-fallback trong backtest.
5. Cập nhật tài liệu khi thay đổi portfolio guard hoặc execution mode.

### P3 — chất lượng vận hành

1. Tối ưu targeted live test dưới 10 giây.
2. Chuẩn hóa health/metrics cho MT5, DB, Telegram, tick and OHLC stores.
3. Thêm test cho API unauthenticated, close reconciliation và live fallback.
4. Rà soát scheduled automations trên máy vận hành thực tế; source prompt/script chưa chứng minh lịch system task đang chạy.

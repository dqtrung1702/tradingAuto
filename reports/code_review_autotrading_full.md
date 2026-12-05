# Báo cáo review toàn dự án RadarTrading

**Ngày review:** 2026-12-05
**Revision:** `45f558390f67108ad46e701b8d128fe2a4ee5cba` (`trungdq/dev6`)
**Mục tiêu:** review hệ thống autotrading đa mã qua MT5, gồm cấu hình, luồng chiến lược, an toàn danh mục, khớp lệnh/vòng đời vị thế, lưu trữ, backtest và automation. Báo cáo chỉ nêu kết luận có bằng chứng để developer xác nhận hoặc phản biện.
**Thay đổi trong lượt review:** chỉ tạo báo cáo; không sửa code ứng dụng, không đọc nội dung `.env`, không chạy lệnh giao dịch hay test.

> Báo cáo BTC 4H trước đây chỉ xét phân tích thanh khoản, không bao phủ autotrading. File đó được giữ làm lịch sử hẹp; báo cáo hiện tại là kết quả review đúng scope toàn dự án.

## 1. Kết luận điều hành

Đây là ứng dụng FastAPI dùng feed MT5, với engine L1/L2 theo symbol, các flow chuyên biệt BTC/XAU, SQLite cho trạng thái/vị thế và Parquet cho dữ liệu thị trường. Các điểm cần ưu tiên xác minh trước khi tiếp tục dựa vào số liệu “portfolio” hoặc tăng mức chạy live:

| ID | Mức | Kết luận |
|---|---|---|
| RT-01 | **P1** | Portfolio guard bỏ qua toàn bộ giới hạn nếu `positions_get()` trả `None` do lỗi MT5; lệnh mới vẫn có thể được gửi. |
| RT-02 | **P1** | `close_position()` có thể ghi nhận đóng giả với PnL 0 khi MT5 query lỗi, dù vị thế thật có thể còn mở. |
| RT-03 | **P1** | Sau khi partial close thành công nhưng sửa SL/TP thất bại, runtime không ghi nhận partial đã xong; có thể tiếp tục partial close lại mỗi 10 giây. |
| RT-04 | **P1** | Giới hạn danh mục không thống nhất: cấu hình/tài liệu là 5 lệnh và 1 lệnh/mã; live executor cho phép 8 lệnh, tối đa 2 lệnh cùng chiều trên BTC/XAU. |
| RT-05 | **P1** | Source có token Telegram mặc định không rỗng; `.env` được Git theo dõi. Tình trạng credential còn hiệu lực chưa được xác minh. |
| RT-06 | **P2** | Backtest chạy từng flow độc lập, không mô phỏng portfolio guard dùng chung; tổng PnL/metrics không thể xem là kết quả portfolio live 1:1. |
| RT-07 | **P2** | Monthly audit nhận diện BTC L1/L2 thành `B1`/`B2` nhưng catalog báo cáo thiếu hai flow này. |
| RT-08 | **P2 – cần xác nhận nghiệp vụ** | Với profile/state mặc định khi `TRADING_MODE=live`, L2 chỉ live trên BTC/XAU; L2 của GBP/EUR/JPY chạy Paper, còn EUR/JPY tắt L1. |
| RT-09 | **P2** | Tuning report bỏ qua `l2_swing_left` và `l2_buffer_atr_mult` vì thiếu `step_limit`, dù hai tham số có mặt trong danh sách CLI/flow. |
| RT-10 | **P2** | Backfill bắt lỗi theo từng symbol nhưng vẫn trả exit code 0; pipeline không dừng fail-closed và tiếp tục build/report sau khi thiếu dữ liệu mới. |

**Nhận định chung:** có thiết kế phòng vệ phong phú và nhiều test có mục tiêu, nhưng các lỗi/khác biệt ở RT-01–04 làm suy yếu chính các cam kết an toàn vốn và live-parity. Chưa có cơ sở để kết luận mọi cấu hình đang chạy thực tế; báo cáo đánh giá theo code và cấu hình trong repository.

## 2. Phạm vi và cách review

### Đã kiểm tra

- Khởi tạo runtime, thứ tự xử lý tick, tạo live/Paper service: [app/main.py](../app/main.py), [app/config.py](../app/config.py).
- Luồng quyết định vào lệnh, mode L2, portfolio gate: [app/smc_auto.py](../app/smc_auto.py), [app/experimental_flows.py](../app/experimental_flows.py).
- MT5 order, portfolio guard, đồng bộ/đóng lệnh, BE/partial close/TP extension: [app/live_trading.py](../app/live_trading.py), [app/smc_risk.py](../app/smc_risk.py).
- Symbol/risk config và đối chiếu tài liệu: [app/configs/symbol_profiles.py](../app/configs/symbol_profiles.py), [app/configs/risk_profiles.py](../app/configs/risk_profiles.py), [app/configs/strategy_constants.py](../app/configs/strategy_constants.py), [docs/BA.md](../docs/BA.md), [docs/ARCHITECTURE.md](../docs/ARCHITECTURE.md), [docs/OPERATION.md](../docs/OPERATION.md), [README.md](../README.md).
- Backtest và automation: [scripts/backtest_live_parity.py](../scripts/backtest_live_parity.py), [scripts/monthly_strategy_audit.py](../scripts/monthly_strategy_audit.py), pipeline `scripts/tuning_*.py`, [scripts/build_daily_liquidity_map.py](../scripts/build_daily_liquidity_map.py), các prompt trong `prompts/`.
- Test liên quan tới live trading và cô lập symbol: [tests/test_live_trading.py](../tests/test_live_trading.py), [tests/test_symbol_isolation.py](../tests/test_symbol_isolation.py).

### Giới hạn

- Đây là static review, không đăng nhập MT5, không đặt lệnh và không chạy backtest trên tài khoản hay dữ liệu production.
- Không đọc `.env` hoặc chép credential vào báo cáo. Chỉ kiểm tra trạng thái tracked của file.
- Không chạy unit test vì không sửa module. Khi sửa code, tuân thủ test đích danh trong [AGENTS.md](../AGENTS.md).
- Chưa xác minh lịch Scheduled Task trên máy vận hành; repository có script và runbook nhưng không đủ bằng chứng về lịch thực tế đang được cài.

## 3. Findings chi tiết

### RT-01 — P1: Portfolio guard fail-open khi MT5 không trả danh sách vị thế

**Bằng chứng:** [app/live_trading.py](../app/live_trading.py#L689) lấy `mt5.positions_get()`; chỉ thực hiện kiểm tra vị thế cùng mã, giới hạn cùng chiều và tổng số lệnh nếu giá trị là `tuple` hoặc `list` ([dòng 712–713](../app/live_trading.py#L712)). Nếu MT5 trả `None` do lỗi IPC/kết nối, khối kiểm tra bị bỏ qua và hàm đi tiếp tới lệnh đặt mới. Giới hạn tổng 8 nằm ở [dòng 757–760](../app/live_trading.py#L757).

**Tác động:** lúc không thể xác nhận trạng thái tài khoản, bot có thể mở thêm vị thế chồng lệnh hoặc vượt ngân sách portfolio. Đây là fail-open tại cổng ngay trước `order_send`.

**Đề xuất:** phân biệt rõ `None` (lỗi truy vấn) với tuple rỗng (không có vị thế); khi `None`, ném lỗi và chặn mở lệnh. Ghi rõ lỗi MT5/`last_error` để vận hành thấy nguyên nhân.

**Tiêu chí xác nhận/đóng:** test `positions_get() -> None` chứng minh không gọi `order_send`; test `positions_get() -> ()` chứng minh lệnh hợp lệ vẫn qua guard.

### RT-02 — P1: API đóng lệnh có thể ghi nhận “đã đóng” khi MT5 query lỗi

**Bằng chứng:** [app/live_trading.py](../app/live_trading.py#L1022) dùng `if not positions`, nên gom cả `None` (lỗi MT5) và tuple rỗng (không còn vị thế) vào cùng nhánh. Nếu lịch sử deal không trả dữ liệu nhưng SQLite vẫn có vị thế mở, code tạo trade `reason="manual"`, `exit_price=entry_price`, `realized_pnl=0` rồi đóng record trong SQLite ([dòng 1052–1062](../app/live_trading.py#L1052)). Ở các đường đồng bộ khác, code đã phân biệt `None` với tuple rỗng và không đóng giả ([dòng 508–510](../app/live_trading.py#L508)); `process_tick()` cũng bỏ qua khi `positions_get()` trả `None` ([dòng 1182–1187](../app/live_trading.py#L1182)).

**Tác động:** thao tác đóng từ UI có thể trả kết quả thành công và xóa trạng thái mở trong DB trong khi vị thế MT5 vẫn tồn tại. Dashboard, PnL và các guard sau đó sẽ không phản ánh đúng rủi ro thật.

**Đề xuất:** nếu kết quả query là `None`, báo lỗi truy vấn và giữ nguyên DB; chỉ coi tuple rỗng là “không còn vị thế”, sau đó mới đối soát lịch sử deal. Nếu lịch sử deal cũng không xác định được kết quả, không tạo trade giả.

**Tiêu chí xác nhận/đóng:** test có vị thế trong SQLite, `positions_get(ticket=...) -> None`, `history_deals_get(...) -> None`; thao tác phải báo lỗi và giữ vị thế mở trong SQLite.

### RT-03 — P1: Partial close có thể lặp lại nếu MT5 từ chối cập nhật SL/TP sau đó

**Bằng chứng:** khi momentum extension hợp lệ, code gửi lệnh chốt một phần ([app/live_trading.py](../app/live_trading.py#L1376)); nếu lệnh đó thành công, `did_partial=True`. Tiếp theo gửi yêu cầu sửa SL/TP (`req_ext`) ([dòng 1428–1439](../app/live_trading.py#L1428)). Trạng thái `partial_tp_done`, số volume còn lại và `tp_extensions` chỉ được cập nhật trong nhánh `res_ext` thành công ([dòng 1440–1476](../app/live_trading.py#L1440)). Nếu partial đã khớp nhưng SL/TP bị broker từ chối, trạng thái vẫn coi như chưa partial. Mốc throttle được đặt 10 giây trước khi thực hiện ([dòng 1354–1370](../app/live_trading.py#L1354)); sau thời gian đó, nếu giá và momentum vẫn thỏa điều kiện, lệnh có thể partial tiếp trên volume còn lại.

**Tác động:** thay vì chốt 50% một lần và giữ runner, bot có thể giảm vị thế nhiều lần; SQLite cũng có thể giữ volume cũ trong lúc trạng thái MT5 đã giảm. Đây là sai khác trực tiếp giữa ý định lifecycle và kết quả khớp thực tế.

**Đề xuất:** lưu và đối soát trạng thái partial ngay sau khi `res_part` thành công, độc lập với việc update SL/TP thành công; khi update SL/TP thất bại, phát cảnh báo rõ ràng, cập nhật remaining volume và không cho partial lại. Nên dùng dữ liệu vị thế/deal MT5 làm căn cứ đồng bộ sau thao tác.

**Tiêu chí xác nhận/đóng:** mock `order_send` trả thành công cho partial, thất bại cho `TRADE_ACTION_SLTP`, rồi gọi `process_tick()` sau 10 giây với điều kiện momentum còn đúng. Phải chỉ gửi một partial close và DB/metadata phải phản ánh volume còn lại.

### RT-04 — P1: Giới hạn vị thế thực tế không cùng một nguồn chuẩn

**Bằng chứng:**

- Risk config định nghĩa tối đa **5** vị thế Auto toàn danh mục tại [risk_profiles.py](../app/configs/risk_profiles.py#L19); BA cũng quy định tối đa **1 vị thế/mã** và **5 vị thế tổng** ([BA.md](../docs/BA.md#L48), [AC-3](../docs/BA.md#L68)).
- Live executor lại đặt `MAX_CONCURRENT_LIVE_AUTO = 8` và giới hạn XAU/BTC là tối đa **2 cùng chiều** ([live_trading.py](../app/live_trading.py#L684), [dòng 687](../app/live_trading.py#L687), [dòng 735–760](../app/live_trading.py#L735)).
- Các flow chuyên biệt gọi `LiveMT5TradingService.open_position_with_risk()` trực tiếp ([experimental_flows.py](../app/experimental_flows.py#L1013)); không đi qua `_entry_gate_reason()` của engine, nơi dùng giới hạn 5.

**Tác động:** hai lớp có thể cho phép những số lượng khác nhau. Trên BTC/XAU, logic cùng chiều không tương đương “1 vị thế/mã”; có thể có nhiều vị thế cùng symbol, kể cả hai phía. Nếu giới hạn 8 được dùng hết, rủi ro danh nghĩa theo cấu hình 2% mỗi lệnh có thể lên tới 16% equity trước khi tính tương quan/slippage. Tài liệu, live guard và backtest hiện không biểu đạt cùng một chính sách.

**Đề xuất:** owner cần xác nhận một chính sách portfolio duy nhất (5 hay 8; có cho phép đồng thời long/short và nhiều lệnh cùng mã không). Đưa chính sách về một cấu hình dùng chung cho SMC L1/L2, experimental flows và backtest; cập nhật BA/README/runbook nếu chủ ý là 8 và multi-position.

**Tiêu chí xác nhận/đóng:** test tích hợp mở lần lượt các flow khác origin trên cùng mã và nhiều mã; khẳng định chính xác điểm chặn theo cấu hình chuẩn, không theo từng đường gọi.

### RT-05 — P1: Credential Telegram có giá trị mặc định trong source; `.env` đang được Git theo dõi

**Bằng chứng:** [app/config.py](../app/config.py#L76) khai báo Telegram bot token mặc định không rỗng và chat ID mặc định ở [dòng 79](../app/config.py#L79). `git ls-files` xác nhận `.env` được tracked; nội dung `.env` không được mở hoặc đưa vào báo cáo.

**Tác động:** nếu token trong source hoặc `.env` còn hiệu lực, người có quyền đọc repository có thể dùng credential; cấu hình thiếu cũng có thể vô tình fallback sang giá trị trong code.

**Đề xuất:** xác minh với chủ sở hữu; nếu credential từng hoạt động thì revoke/rotate. Xóa credential thực khỏi source và lịch sử phù hợp chính sách repo; dùng secret store/environment, với hành vi khi thiếu secret được xác định rõ. Rà soát `.env` tracked mà không đưa giá trị vào issue/log/report.

**Tiêu chí xác nhận/đóng:** owner xác nhận token là placeholder vô hiệu hoặc đã rotate; code không còn secret fallback; `.env` chỉ được track nếu đã được làm sạch và chủ ý.

### RT-06 — P2: Backtest “True Live-Parity” không mô phỏng guard danh mục dùng chung

**Bằng chứng:** backtest gọi từng flow riêng; mỗi hàm duy trì `in_pos_until` cục bộ, ví dụ L1 tại [backtest_live_parity.py](../scripts/backtest_live_parity.py#L991) và experimental flow tại [dòng 1260](../scripts/backtest_live_parity.py#L1260). `main()` lặp flow rồi cộng metrics vào `grand_trades`/`grand_r` ([dòng 2087](../scripts/backtest_live_parity.py#L2087)); không tìm thấy mô phỏng `_enforce_live_portfolio_guard`, giới hạn 5/8 vị thế, giới hạn cùng symbol/cùng chiều, dedup 30 phút hoặc daily stop -3R theo BTC/XAU.

**Tác động:** flow riêng lẻ có thể cho kết quả hợp lệ, nhưng cộng kết quả của các flow chạy đồng thời không phản ánh các lệnh live bị guard từ chối, số vốn bị chiếm dụng hay rủi ro tương quan. Tổng số lệnh/PnL trong output không phải backtest portfolio nếu không có lớp điều phối chung.

**Đề xuất:** tách rõ báo cáo **per-flow** và **portfolio replay**. Muốn dùng kết quả để xác nhận portfolio/live parity, replay các ứng viên theo thời gian trên một state chung và áp dụng cùng portfolio guard/lifecycle với runtime. Ghi nhận tỷ lệ dữ liệu tick thực so với fallback.

**Giới hạn dữ liệu:** fallback OHLCV tạo bốn điểm giá theo thứ tự suy ra từ nến tăng/giảm ([backtest_live_parity.py](../scripts/backtest_live_parity.py#L177)); đây là giả định intrabar, không tương đương tick thật. Khi dùng fallback, kết quả phải được phân loại riêng, không gọi là parity tick 1:1.

**Tiêu chí xác nhận/đóng:** kiểm thử một tập sự kiện có nhiều flow cùng thời điểm, chứng minh replay portfolio từ chối đúng lệnh vượt guard và grand metrics trùng với tập lệnh được chấp nhận; báo cáo nêu rõ phần tick-exact/fallback.

### RT-07 — P2: Monthly audit không có hàng riêng cho BTC B1/B2

**Bằng chứng:** parser ánh xạ origin `auto_b1`/`auto_b2` thành `B1`/`B2` tại [monthly_strategy_audit.py](../scripts/monthly_strategy_audit.py#L253). Nhưng `flow_catalog` chỉ có `L1`, `L2`, `L4...`, `B3`, `B4`, `B5` và `UNKNOWN`; không có `B1`/`B2` ([dòng 303–321](../scripts/monthly_strategy_audit.py#L303)). Vì vậy BTC L1/L2 có origin B1/B2 không đi vào hàng L1/L2 và không có hàng B1/B2 riêng.

**Tác động:** bảng theo flow của audit tháng có thể bỏ sót hoặc không phân loại hiệu quả của hai flow BTC nền tảng, làm lệch kết luận R&D/automation. Bảng theo symbol có thể vẫn chứa giao dịch; lỗi nằm ở breakdown theo flow.

**Đề xuất:** chuẩn hóa mapping flow ID theo symbol (BTC `B1/B2`, các symbol khác `L1/L2`) và đảm bảo catalog chứa toàn bộ origin đang chạy. Có test fixture cho mỗi origin của cả 13 flow.

**Tiêu chí xác nhận/đóng:** fixture với các origin `auto_b1`, `auto_b2`, `auto_l4`...`auto_b5`, `auto_smc`, `auto_l2` xuất hiện đúng một lần trong bảng flow và không rơi vào `UNKNOWN`.

### RT-08 — P2, cần xác nhận nghiệp vụ: L2 không chạy cùng execution mode trên mọi symbol

**Bằng chứng:** `L2_PAPER_MODE=True` trong [strategy_constants.py](../app/configs/strategy_constants.py#L34). `l2_live_mode` mặc định `False` trong [symbol_profiles.py](../app/configs/symbol_profiles.py#L68); chỉ BTC và XAU override thành `True` ([dòng 118](../app/configs/symbol_profiles.py#L118), [dòng 167](../app/configs/symbol_profiles.py#L167)). `SMCAutoEngine._uses_isolated_l2_paper()` chọn Paper khi cờ global bật và profile không bật live ([smc_auto.py](../app/smc_auto.py#L1172)); `main.py` tạo store/service Paper riêng cho cả năm symbol ([main.py](../app/main.py#L151)).

**Kết quả với profile và state DB mặc định khi `TRADING_MODE=live`:** L2 BTC/XAU có thể gửi MT5; L2 GBP/EUR/JPY được route sang Paper riêng. Profile EUR/JPY tắt L1 ([symbol_profiles.py](../app/configs/symbol_profiles.py#L200), [dòng 221](../app/configs/symbol_profiles.py#L221)), nên hai mã này không có L1 live hoặc L2 live theo mặc định. `l2_live_mode` có thể được ghi đè trong state DB; cần kiểm tra giá trị runtime thực tế trước khi khẳng định trạng thái triển khai.

**Tác động:** người vận hành có thể hiểu “flow được bật” là flow đang gửi lệnh thật, trong khi engine đang thu thập paper data. Đây có thể là chủ ý thử nghiệm, không khẳng định là lỗi giao dịch.

**Đề xuất:** công bố execution mode hiệu lực theo symbol/flow trên UI/status, tách nhãn “enabled” khỏi “live”, và cập nhật BA/runbook để thể hiện rõ các flow Paper-only. Nếu chủ đích là tất cả 5 mã có flow live thì phải có xác nhận rollout trước khi bật.

**Tiêu chí xác nhận/đóng:** bảng cấu hình được owner duyệt cho từng mã × flow × execution mode; API/status phản ánh đúng mode sau khi runtime khởi động.

### RT-09 — P2: Tuning report âm thầm bỏ qua hai tham số Luồng 2

**Bằng chứng:** [tuning_report.py](../scripts/tuning_report.py#L36) khai báo `l2_swing_left` và `l2_buffer_atr_mult` trong `CLI_FLAG`/`PARAM_FLOW`. Nhưng `TUNING_RULES["step_limit"]` tại [strategy_constants.py](../app/configs/strategy_constants.py#L140) chỉ có `displacement_mult`, `max_penetration_atr`, `min_wick_body_ratio`, `eqh_tolerance_atr`, `swing_left`. `tuning_report.py` bỏ qua mọi tham số không có trong `step_limit` ([dòng 718–720](../scripts/tuning_report.py#L718)).

**Tác động:** automation không quét/đánh giá hai tham số L2 trên, dù cấu hình và định nghĩa CLI khiến chúng có vẻ được hỗ trợ. Báo cáo có thể hoàn tất mà không báo rõ những tham số bị bỏ qua.

**Đề xuất:** owner xác nhận hai tham số có nằm trong phạm vi tuning không. Nếu có, định nghĩa `step_limit`, grid và test cho từng tham số; nếu không, bỏ chúng khỏi CLI/prompt hoặc ghi rõ trạng thái disabled để không tạo cảm giác đã được đánh giá.

**Tiêu chí xác nhận/đóng:** test `tuning_report` chứng minh hai tham số được đánh giá và tạo lệnh CLI hợp lệ, hoặc kiểm tra output nêu rõ lý do không hỗ trợ.

### RT-10 — P2: Backfill có lỗi theo symbol nhưng pipeline vẫn nhận exit code thành công

**Bằng chứng:** [tuning_backfill.py](../scripts/tuning_backfill.py#L118) bắt lỗi từng symbol rồi `continue` ([dòng 120–124](../scripts/tuning_backfill.py#L120)); hàm `main()` vẫn kết thúc bằng `return 0` ([dòng 130](../scripts/tuning_backfill.py#L130)). [tuning_run.py](../scripts/tuning_run.py#L42) chỉ dừng nếu backfill trả mã khác 0, nên lỗi theo symbol không kích hoạt nhánh dừng; pipeline tiếp tục build dataset, tạo report và có thể chạy bước purge.

**Tác động:** khi MT5 unavailable hoặc một symbol thiếu nến, automation không có tín hiệu exit-code đáng tin cậy để dừng ngay. Report có thể được tạo từ cache cũ/coverage thiếu thay vì dữ liệu backfill mới; nếu có lỗi sau đó, việc dọn retention vẫn được gọi. `tuning_report.py` có coverage gate, nhưng đó không thay thế cho việc pipeline báo rõ thất bại backfill và không phân tích dữ liệu chưa được xác nhận.

**Đề xuất:** thu thập danh sách symbol backfill thất bại và trả non-zero nếu danh sách không rỗng; `tuning_run.py` dừng trước build/report/purge. Nếu chủ ý tiếp tục một phần, phải đánh dấu rõ từng symbol thất bại và không phát khuyến nghị cho các symbol đó.

**Tiêu chí xác nhận/đóng:** mock một symbol lỗi và một symbol thành công; lệnh `tuning_run.py` phải trả thất bại, không gọi bước tiếp theo cho symbol lỗi và không phát khuyến nghị như thể backfill hoàn tất.

## 4. Quan sát bổ sung cần owner xác nhận

1. **Manual positions được bot chủ động quản lý, không chỉ tránh mở chồng lệnh.** `process_tick()` mô tả theo dõi Auto & Manual, tự gắn SL/TP khi thiếu và quản lý BE ([live_trading.py](../app/live_trading.py#L1159)); test hiện tại còn khẳng định hành vi gắn SL/TP cho lệnh tay ([test_live_trading.py](../tests/test_live_trading.py#L400)). Đây có thể là nghiệp vụ mong muốn, nhưng nên ghi rõ trong runbook vì bot có quyền sửa lệnh do người dùng tạo.
2. **WebApp mặc định chỉ bind loopback, nhưng không ép buộc loopback.** `web_host` có thể cấu hình qua Settings ([config.py](../app/config.py#L71), [main.py](../app/main.py#L317)). Bridge API có kiểm tra key/loopback; chưa thấy cơ chế xác thực tương đương được áp cho các API điều khiển Paper/Plan. Với cấu hình runbook `127.0.0.1`, đây không phải lỗi mặc định; nếu đổi bind sang LAN/Internet, cần reverse proxy/auth/firewall trước khi mở port.
3. **Automation:** `tuning_run.py` thực tế gọi backfill → build dataset song song → tuning report ([tuning_run.py](../scripts/tuning_run.py#L42)); không có file `tuning_optimize.py` trong repository. [tuning_journal.md](./tuning_journal.md) có ghi lỗi `KeyError` từ các lần chạy trước; code hiện tại đã đổi sang bỏ qua tham số thiếu `step_limit`, nhưng việc bỏ qua vẫn khiến tuning coverage không đầy đủ (RT-09). `purge_old_reports()` chỉ xóa `daily_report_YYYY-MM-DD` và `trade_history_YYYY-MM-DD` quá hạn, không quét/xóa tùy ý mọi file trong `reports/`. Runbook mô tả lịch chạy, nhưng lịch Task Scheduler thực tế không được xác minh từ repository.
4. **Daily liquidity map:** script merge giữ lại các mốc manual và ghi qua file tạm trước khi replace. Chưa ghi nhận finding chức năng từ phần này trong static review.
5. **Symbol BTC trong runtime là `BTCUSDc` của MT5.** Không nên gọi dữ liệu đó là Binance `BTCUSDC`; setting `data_provider` có giá trị mô tả Binance/MT5 ([config.py](../app/config.py#L44)), nhưng runtime được review khởi tạo `MT5MarketDataService` trong [main.py](../app/main.py#L112). Nếu Binance không còn trong scope, nên bỏ hoặc làm rõ tùy chọn provider này để tránh hiểu nhầm nguồn dữ liệu.

## 5. Đánh giá kiểm thử và hành động ưu tiên

### Khoảng trống test nhắm mục tiêu

- `tests/test_live_trading.py` đã kiểm tra `positions_get() -> None` cho đường `process_tick`/sync, nhưng chưa phủ guard mở lệnh và `close_position()` khi query trả `None`.
- Chưa thấy test cho tình huống partial close thành công nhưng sửa SL/TP thất bại, sau đó tick tiếp tục thỏa điều kiện extension.
- Chưa thấy test so sánh portfolio replay với giới hạn danh mục live.
- Chưa thấy test đảm bảo báo cáo tháng có đủ origin `B1` và `B2`.

### Trình tự đề xuất cho developer

1. Khắc phục fail-open và đóng giả trong RT-01/02; thêm test vào đúng file `tests/test_live_trading.py`.
2. Khắc phục trạng thái partial độc lập với cập nhật SL/TP ở RT-03; xác minh lại lifecycle trên MT5 demo/paper trước live.
3. Owner chốt giới hạn portfolio ở RT-04 và mode theo symbol ở RT-08; đồng bộ code, backtest, docs và UI/status.
4. Bổ sung kiểm thử portfolio replay tại RT-06 và coverage origin BTC tại RT-07.
5. Khôi phục tuning coverage và dừng fail-closed tại RT-09/10; cập nhật [tests/test_tuning_pipeline.py](../tests/test_tuning_pipeline.py).
6. Xác minh/rotate credential RT-05; làm sạch file `.env` tracked theo chính sách bảo mật.

**Không nên đóng finding chỉ bằng cập nhật tài liệu** đối với RT-01, RT-02, RT-03; đây là hành vi code có thể làm sai lệch trạng thái hoặc rủi ro tài khoản.

## 6. Worktree

Tại thời điểm review, [reports/trade_history.md](./trade_history.md) và [reports/trade_history_2026-12-05.md](./trade_history_2026-12-05.md) đã có thay đổi trước đó; không chỉnh sửa hai file này. Báo cáo BTC 4H cũ vẫn được giữ nguyên và được xem là báo cáo hẹp đã bị thay thế về scope, không phải kết quả review toàn dự án.

# Báo Cáo Kiểm Toán Toàn Diện Tài Liệu, UI & Vệ Sinh Kho Mã Nguồn (Pha 1 — 100% Read-Only)

- **Ngày kiểm toán:** `2026-12-28`
- **Phạm vi:** Đối chiếu `1:1` giữa nguồn sự thật thực thi (`configs/flows_seed.json` — `34` luồng SSOT, `app/`, `scripts/`, `tools/`, `tests/`, `data/`) với toàn bộ tài liệu (`README.md`, `AGENTS.md`, `configs/*`, `.env template`, `docs/*.md`, `prompts/*.md`, `.claude/agents/*.md`, `.agents/**`), giao diện Web UI (`app/templates/*.html`, `app/static/js/*.js`) và kho dữ liệu / `scratch/`.
- **Trạng thái Pha 1:** `100% Read-Only` đối với code, cấu hình, tài liệu dự án và dữ liệu vận hành (chưa chỉnh sửa hay xóa bất kỳ file nào).

---

## 0. Xác Nhận Chuẩn SSOT Thực Tế Từ Code & Cấu Hình

| Hạng mục SSOT | Giá trị xác thực từ mã nguồn & cấu hình |
| :--- | :--- |
| **Đội hình 34 luồng ngang hàng (`configs/flows_seed.json` & `DEFAULT_EXPERIMENTAL_FLOWS`)** | **`34` luồng / `7` mã (`LIVE_SYMBOLS`)**: `XAUUSDc` (`11`: `X1..X11`), `BTCUSDc` (`12`: `B1..B12`), `GBPUSDc` (`3`: `G1, G2, G4`), `EURUSDc` (`3`: `E1, E2, E3`), `USDJPYc` (`1`: `J1`), `USTECc` (`1`: `T1`), `USOILc` (`3`: `O1, O2, O3`). Tham số chiến lược khớp `100%` giữa `DEFAULT_EXPERIMENTAL_FLOWS`, `configs/flows_seed.json` và `SQLite` (`EffectiveConfigSnapshot.degraded == False`). |
| **Luồng AI độc lập & Đánh giá đóng lệnh mở (`agy` CLI)** | 1) `BossFlowManager` (`app/boss_flow.py`, `prompts/AI_Signal_Review.md`, origin `flow_BOSS`, `data/boss_paper.db`, `data/boss_reviews.jsonl`).<br>2) `app/position_close_review.py` (`prompts/AI_Position_Close_Review.md`, `data/boss_close_reviews.jsonl`, API `/api/positions/evaluate-close*`, `/api/flows/{id}/positions/{pid}/evaluate-close`, `/api/boss/close-reviews*`). |
| **`tp_mode = "tiered_clear_path_dol"` (`7` luồng)** | Chính xác **`7` luồng**: `X2, X7, X10, X11, B2, B4, B6` (`min_effective_rr=1.22`, `max_dol_rr_cap=1.90`, `outward_extra_rr=0.28`, `dol_front_run_atr=0.11`, `wall_front_pad_atr=0.15`, `inward_min_score=2.50`, `outward_min_score=2.00`, `hard_wall_min_rr=0.85`, `block_on_4h_ob_wall=True`). `27` luồng còn lại dùng `tp_mode = "legacy_rr"`. |
| **`Mode Seed` (`live_mode` trong `configs/flows_seed.json`)** | Chỉ **`6` luồng** có `live_mode=true` trong `configs/flows_seed.json`: `X1, X5, B1, B9, T1, E1` (trong `DEFAULT_EXPERIMENTAL_FLOWS` chỉ có `T1` đặt `live_mode=True`; trong SQLite runtime hiện hành có `14` luồng bật `live_mode=True`: `X1..X11, B1, B4, B8`). |
| **Hằng số chiến lược & rủi ro** | `BUILDER_VERSION = 32`, `DEFAULT_TUNING_WINDOW_DAYS = 14`, `SPECIALIZED_15M_TUNING_WINDOW_DAYS = 28`, `PRIMARY_RR = 1.6`, `OPPOSING_RR = [1.3, 2.0]`, `BE_TRIGGER_RR = 1.2`, `TRADE_RISK_FRACTION = 0.02`, `FLOW_DAILY_STOP_R = -3.0`, `MAX_OPEN_PER_FLOW = 1`, `REGIME_ATR_WINDOW_BARS_15M = 2400` (`±10%` deadband, clamp `[0.45x, 3.00x]`). |
| **15 MCP Tools (`tools/radartrading_mcp.py`)** | Đúng **`15` tools**: `radartrading_get_roster_ssot`, `radartrading_check_open_positions`, `radartrading_evaluate_graduation_gates`, `radartrading_inspect_trade_xray`, `radartrading_apply_verified_update`, `radartrading_run_parity_drift_audit`, `radartrading_compare_manifests`, `radartrading_run_backtest`, `radartrading_bus_digest`, `radartrading_bus_flow_cards`, `radartrading_bus_detail`, `radartrading_bus_tasks`, `radartrading_boss_audit`, `radartrading_boss_pit_payload`, `radartrading_boss_replay`. |
| **Agent Bus (`data/agent_bus/`)** | Layout file thực tế: `digest_latest.json`, `flow_cards/`, `history/`, `locks.json`, `manifests_index.json` (đang trỏ tới `47` manifest trong `data/backtest_runs/` & `scratch/parity_audits/`), `tasks.json`, `events.jsonl`. |
| **Độ phủ `origin` & thông báo** | Toàn bộ `34` origin (`auto_x1..x11`, `auto_b1..b12`, `auto_g1,g2,g4`, `auto_e1..e3`, `auto_j1`, `auto_t1`, `auto_o1..o3`) + `flow_BOSS` đều được hỗ trợ đầy đủ trong `app/paper_store.py::_is_supported_position_origin`, `app/notifier.py::_format_origin_label`, `app/trading_report.py` và `scripts/monthly_strategy_audit.py`. |

---

## (A) Chỗ Thiếu Cần Bổ Sung

### A1. Hệ thống AI Đánh Giá Đóng Vị Thế Mở (`app/position_close_review.py` + `prompts/AI_Position_Close_Review.md`) chưa được ghi nhận trong tài liệu kiến trúc & kiểm thử
- **Thực tế trong code & UI:** Module `app/position_close_review.py` (`899` dòng), system prompt `prompts/AI_Position_Close_Review.md`, sổ nhật ký `data/boss_close_reviews.jsonl`, bộ API (`/api/positions/evaluate-close`, `/api/positions/evaluate-close-all`, `/api/flows/{flow_id}/positions/{position_id}/evaluate-close`, `/api/boss/positions/{position_id}/evaluate-close`, `/api/boss/close-reviews`, `/api/boss/close-reviews/{review_id}/execute`), giao diện nút `🤖 AI Đánh giá đóng` trên `xau_dashboard.html` + `report_panel.html`, và bộ test `tests/test_position_close_review.py` đang hoạt động đầy đủ.
- **Tài liệu đang thiếu hoàn toàn:**
  1. `AGENTS.md` (Mục `4.3` — Bảng ánh xạ module → test chính): Thiếu dòng ánh xạ `app/position_close_review.py` → `test_position_close_review.py` (cùng nhóm `app/boss_flow.py`).
  2. `README.md` (Bảng tài liệu & Tính năng cốt lõi): Chưa nhắc tới cơ chế AI Đánh giá Đóng Vị Thế Mở (`prompts/AI_Position_Close_Review.md`).
  3. `docs/ARCHITECTURE.md` (Mục `2` & Mục `5`): Thiếu mô tả `app/position_close_review.py` và file lưu trữ `data/boss_close_reviews.jsonl` (cũng như `data/boss_reviews.jsonl`, `data/boss_paper.db`).
  4. `docs/AI_KNOWLEDGE_TRANSFER.md` (Mục `3.2` & Bảng test Mục `8.1`): Thiếu `app/position_close_review.py` và `tests/test_position_close_review.py`.
  5. `docs/OPERATION.md` (Mục `3`): Chưa hướng dẫn tính năng `🤖 AI Đánh giá đóng vị thế mở` (tự đóng hoặc chờ xác nhận + ghi `close_note` vào nhật ký đóng lệnh).

### A2. Thiếu ánh xạ các file Unit Test mới trong `AGENTS.md` Mục 4.3 & `docs/AI_KNOWLEDGE_TRANSFER.md` Mục 8.1
- Hiện `tests/` có **`60` file `test_*.py`**, nhưng `AGENTS.md` Mục `4.3` mới liệt kê `39` file (thiếu `21` file) và `docs/AI_KNOWLEDGE_TRANSFER.md` Mục `8.1` thiếu `12` file.
- **Các file test chuyên đề quan trọng cần bổ sung vào bảng ánh xạ `AGENTS.md` Mục 4.3 (và đồng bộ sang `AI_KNOWLEDGE_TRANSFER.md` Mục 8.1):**
  - `test_tiered_dol_tp.py` (khóa cơ chế `Tiered Clear-Path DOL TP` trong `app/liquidity_context.py`, `app/experimental_flows.py`, `scripts/backtest_live_parity.py`).
  - `test_week2_silver_bullet_and_ote.py` & `test_experimental_flows_new.py` (khóa `X9..X11`, `B11..B12` trong `app/smc_strategy.py` & `app/experimental_flows.py`).
  - `test_backtest_lookahead_and_parity.py` (khóa chống look-ahead & parity `scripts/backtest_live_parity.py` — có ở `AI_KNOWLEDGE_TRANSFER.md` nhưng thiếu ở `AGENTS.md` Mục 4.3!).
  - `test_position_close_review.py` (khóa `app/position_close_review.py`).
  - `test_quant_entry_optimizer_tools.py` (khóa `.agents/skills/quant-entry-optimizer/scripts/*` — có ở `AI_KNOWLEDGE_TRANSFER.md` nhưng thiếu ở `AGENTS.md` Mục 4.3).
  - Nhóm regression/cross-audit suite (`test_audit_wave_alpha.py`, `test_audit_wave_beta.py`, `test_audit_wave_gamma.py`, `test_deep_audit_fixes.py`, `test_hidden_bug_fixes.py`, `test_coordination_and_bug_fixes.py`, `test_coordinator_patch_fixes.py`, `test_cross_audit_alpha.py`, `test_cross_audit_beta.py`, `test_subagent_*`).

### A3. Thiếu thông tin `tp_mode = "tiered_clear_path_dol"` (7 luồng `X2, X7, X10, X11, B2, B4, B6`) ở các bảng/sổ tay tra cứu chính
1. `docs/AI_KNOWLEDGE_TRANSFER.md` — **Mục 2 (Bảng Tổng Hợp Đội Hình 34 Luồng)**: Cột `Dải SL / TP Tuyệt Đối & Trần ATR` (hoặc `Đồng Thuận & Bộ Lọc Đặc Thù`) của 7 luồng `X2, X7, X10, X11, B2, B4, B6` chưa ghi nhãn **`DOL-TP` (`tiered_clear_path_dol`, `RR >= 1.22`)**, khiến AI đọc bảng tưởng nhầm cả 7 luồng này đang chạy `legacy_rr`.
2. `.agents/skills/quant-entry-optimizer/references/smc_entry_playbook.md` — **Mục 1.C (`GIVEBACK_OPPOSING_BARRIER`)**: Chưa cập nhật cơ chế `tp_mode = "tiered_clear_path_dol"` (`select_tiered_clear_path_dol_target`) đang bật trên `X2, X7, X10, X11, B2, B4, B6`, và mới chỉ nêu `min_opposing_htf_ob_room_r` trên `B7` (thực tế đang bật trên 5 luồng BTC: `B2=0.87`, `B4=0.60`, `B7=0.90`, `B9=0.80`, `B10=1.00`).
3. `prompts/monthly_strategy_audit.md` — **Trụ cột 2**: Mới nhắc `HTF TP Front-Run`, chưa nhắc kiểm toán hiệu quả nhóm 7 luồng `Tiered Clear-Path DOL TP` (`DOL-TP`) vốn đã được `scripts/monthly_strategy_audit.py` gắn nhãn `· DOL-TP` trong báo cáo tháng.

### A4. Thiếu Preset bộ khung thời gian trên UI `xau_app.js` & `strategy_constants.py`
- Trong 34 luồng hiện hành:
  - `E1` và `J1` chạy bộ khung **`30min / 1h / 4h`**.
  - `G2` chạy bộ khung **`15min / 1h / 2h`**.
  - `X6` và `X10` chạy bộ khung **`3min / 9min / 45min`**.
- `app/static/js/xau_app.js` (`PRESET_MAP` & `presetOptionsHtml`) đã có `3m_9m_45m` nhưng **thiếu `30m_1h_4h` và `15m_1h_2h`** (khi mở tab `E1`, `J1`, `G2` dropdown "Bộ khung mẫu" hiển thị `Tùy chỉnh (Custom)`). `app/configs/strategy_constants.py` (`TIMEFRAME_PRESETS`) thiếu cả 3 preset `3m_9m_45m`, `30m_1h_4h`, `15m_1h_2h`.
- Trong `.env template`: thiếu biến tùy chọn `RADAR_DISABLE_FILE_LOG` (đọc tại `app/main.py:122`).

---

## (B) Chỗ Sai / Lệch SSOT Cần Sửa

### B1. `docs/AI_KNOWLEDGE_TRANSFER.md` — Lệch tham số & `Mode Seed` so với `configs/flows_seed.json`
1. **Bảng 2 (Dòng 11 — `BTC B11`):** Ghi `disp=0.55`, nhưng SSOT `configs/flows_seed.json` và `DEFAULT_EXPERIMENTAL_FLOWS` là **`displacement_mult = 0.79`** (`disp=0.79`, đã cập nhật sau giải đấu Plateau).
2. **Bảng 2 (Cột `Mode Seed` lệch 8 luồng so với `configs/flows_seed.json`):**
   - Trong `configs/flows_seed.json`, chỉ có đúng **6 luồng** `live_mode=true`: **`B1, B9, X1, X5, E1, T1`**.
   - Bảng 2 hiện ghi sai `Mode Seed = LIVE` cho **`B2, B3, B4, B5, B7, B8, X7`** (trong `flows_seed.json` cả 7 luồng này đều là `live_mode: false` → `PAPER`) và ghi sai `Mode Seed = PAPER` cho **`T1`** (trong `flows_seed.json` và `DEFAULT_EXPERIMENTAL_FLOWS`, `T1` có `live_mode: true` → `LIVE`).
3. **Bảng 2 (Dòng 19 — `XAU X7`):** Thiếu `SL` kế thừa `RiskProfile` XAU (`max_sl=2.2x ATR`) nhưng có override `tp_floor=10.5, tp_ceiling=28.0` và `tp_mode="tiered_clear_path_dol"`.
4. **Mục 8.1 (Dòng 250 — Quy tắc chạy test cho Automations):** Ghi *"2 Scheduled Automations định kỳ trong `prompts/` giữ nguyên quy tắc gọn nhẹ, không tự ý quét full test suite"*, mâu thuẫn với **`AGENTS.md` Mục 4.1** và **`prompts/monthly_strategy_audit.md`** (chỉ riêng ca ngày `04:00` không chạy full test; ca tháng ngày `01` khi có sửa code/cấu hình **bắt buộc** chạy đầy đủ test liên quan / full test suite).

### B2. `docs/ARCHITECTURE.md` — Sai tên file trong `data/agent_bus/` & Lệch mô tả Tầng 5 Filter Funnel
1. **Mục 5.5 (Dòng 162 — Tên file `data/agent_bus/`):**
   - Tài liệu ghi: `bus_snapshot.json`, `tasks.json`, `parity_locks.json`, `manifest_index.json`, `events.jsonl`.
   - Thực tế `tools/agent_bus.py` xuất: **`digest_latest.json`** (không có `bus_snapshot.json`), **`flow_cards/`**, **`history/`**, **`locks.json`** (không phải `parity_locks.json`), **`manifests_index.json`** (số nhiều có `s`, không phải `manifest_index.json`), `tasks.json`, `events.jsonl`.
   - Mục 6 (Dòng 170) và `AGENTS.md` Mục 4.3 cũng ghi `manifest_index` (số ít) thay vì `manifests_index`.
2. **Mục 4 — Chuỗi 6 Tầng Cổng Lọc (Tầng 5, Dòng 135–139):**
   - Ghi: *"kéo TP đón đầu 0.15 ATR trước cản cứng HTF trên toàn bộ các luồng (>=1.2R)"* và chưa đề cập co giãn biên động `Rolling Median ATR_15m` 25 ngày.
   - Thực tế: 27 luồng `legacy_rr` dùng `adjust_tp_for_htf_barriers` (`0.15 ATR`, `>= 1.2R`), còn **7 luồng `X2, X7, X10, X11, B2, B4, B6`** dùng **`tp_mode = "tiered_clear_path_dol"`** (`select_tiered_clear_path_dol_target`, đệm `spread + slippage + 0.11 ATR`, chặn fail-closed tường `< 0.85R`, cổng độc lập `R:R >= 1.22R`).
3. **Mục 4 — Tầng 3 (Dòng 107):** Ghi `Macro_TF (4h / 3h / 1h)`, thiếu `2h` (`GBP G2`) và `45min` (`XAU X6, X10`).

### B3. `docs/BA.md` — Lệch phạm vi `HTF Barrier Front-Run` & Khung xung lực Nấc 4 Lifecycle
1. **Mục 3.1.2 (Dòng 36):** Ghi `HTF Barrier Front-Run` (`0.15 × ATR`) *"áp dụng cho toàn bộ 34 luồng"* — cần tách rõ `27` luồng `legacy_rr` vs `7` luồng `Tiered Clear-Path DOL TP` (`X2, X7, X10, X11, B2, B4, B6`).
2. **Mục 3.2 (Dòng 46 — Bảng quy tắc Chốt lời 50% & Nuôi sóng Runner):** Ghi *"nếu xung lực `15m` mạnh thì nới TP tối đa 3 nấc"* — thực tế code đã đồng bộ 1:1 đọc xung lực theo **`trigger_tf` thực tế của từng luồng** (chỉ fallback `15min` cho lệnh `manual` hoặc khi `< 14` nến, đúng như Mục 4.5 & Bẫy #7 trong `AI_KNOWLEDGE_TRANSFER.md`).

### B4. `docs/OPTIMIZATION.md` — Xếp nhầm luồng `O3` vào nhóm cửa sổ Tuning `28 ngày` & Chú thích phiên bản
1. **Mục 4 (Dòng 142):** Xếp `O3` vào *"nhóm luồng chuyên biệt khung `15m/30m`: `..., J1, O3`"* (`28 ngày`).
   - Thực tế trong `configs/flows_seed.json`, `O3` có **`trigger_tf = "5min"`** (`5m/15m/1h`), nên `scripts/tuning_common.py::specialized_flow_window_days("5min", 14)` trả về **`14 ngày`** (cùng nhóm khung nhỏ `3m/5m`: **17 luồng `14d`** gồm `X1, X2, X4, X6, X9, X10, X11, B1, B3, B7, B8, B11, B12, T1, O1, O2, O3`; **17 luồng `>= 15m`** gồm `X3, X5, X7, X8, B2, B4, B5, B6, B9, B10, E1, E2, E3, G1, G2, G4, J1`, trong đó `X5, E1, G1` còn có mặt ở dataset cấp mã `14d`).
2. **Bảng 1.2 (Dòng 35):** Ghi `riêng X1, X4, X9, X10: SL [10..22], TP [15..34]` — thiếu **`X11`** (cũng dùng `SL [10..22], TP [15..34]`). Dòng `BTCUSDc [B1 5m / B11 3m]` thiếu **`B12 5m`** (cũng dùng `SL [420..1000], TP [672..1750], RR = 1.6`).

### B5. `docs/OPERATION.md` & `.agents/rules/testing-rules.md` — Lệch phiên bản header & Quy tắc test ca Tháng
1. **`docs/OPERATION.md` (Dòng 3 & Dòng 172):**
   - Header ghi `v4.4` (trong khi `ARCHITECTURE.md`, `BA.md`, `OPTIMIZATION.md` đều là `v4.5`).
   - Dòng 172 vẫn ghi *"riêng 2 prompt Scheduled Automations định kỳ giữ nguyên quy tắc gọn nhẹ, không quét full test trong ca tự động"* → cần sửa khớp `AGENTS.md` Mục 4.1 (chỉ riêng ca ngày `04:00` không quét full test; ca tháng ngày `01` khi có sửa code/cấu hình bắt buộc chạy đầy đủ test liên quan / full test suite).
2. **`.agents/rules/testing-rules.md` (Dòng 12):**
   - Ghi: `Periodic operational routines (04:00 Daily Ops & Tuning, 09:00 day-01 Monthly Audit; ...) keep their lightweight operational rules and do NOT run full test sweeps during scheduled runs.` → Cần tách rõ ca tháng khi sửa code/cấu hình bắt buộc chạy full test liên quan / full suite theo `AGENTS.md` Mục 4.1.

### B6. `configs/symbol_plan_overrides.example.json` & `configs/flows_seed.json` (`G2.name`) & `README.md`
1. **`configs/symbol_plan_overrides.example.json` (Dòng 41 & 49):** Đặt `"enable_daily_anchor": true` cho `USTECc` và `USOILc`, ngược với mặc định chuẩn `enable_daily_anchor=False` trong `app/configs/plan_profiles.py` (nếu người dùng copy nguyên file mẫu sang `symbol_plan_overrides.json` sẽ vô tình bật nhầm Daily Anchor cho 2 mã này).
2. **`configs/flows_seed.json` & `app/experimental_flows.py` (`G2.name`):** Trường hiển thị `"name"` của `G2` hiện ghi `"GBP G2: Liquidity Breakout (15m/1h/4h · Âu–Mỹ)"` trong khi cấu hình thực tế của `G2` là `trigger_tf="15min", setup_tf="1h", macro_tf="2h", htf_bias_tf="4h"` (nên hiển thị trên tiêu đề UI `xau_dashboard` bị lệch chữ `4h` so với KPI `15min/1h/2h` ngay bên dưới; lưu ý `name` nằm trong `IGNORED_DIFF_KEYS` / `NON_STRATEGY_KEYS` nên sửa không làm lệch `strategy_hash`).
3. **`README.md` (Dòng 6):** Mô tả nhanh `X7` và `X8` chưa ghi nhãn `Âu–Mỹ` mặc dù cả `X7` lẫn `X8` đều bật `london_ny_only=True` trong `configs/flows_seed.json` (trong khi `X1..X4, X9, X10` ngay cùng câu đều ghi `Âu–Mỹ`).
4. **`prompts/AI_Position_Close_Review.md` (Dòng 111–119):** Ví dụ JSON minh họa `sibling_open_positions_same_symbol` ghi `flow_id: "X5"` kèm `strategy_kind: "sfp_sweep"`, `5min/15min/1h` (thực tế `X5` là `key_liquidity_sfp` `15min/1h/4h`, còn `X6` là `sfp_sweep` `3min/9min/45min`).
5. **`app/templates/monthly_audit.html` (Dòng 119):** Dải băng header trên giao diện `/monthly` ghi `🛡️ 100% Read-Only`, trong khi trang `/monthly` có nút `✅ Approve & Restart App` (`POST /api/monthly-audit/approve` ghi cấu hình & khởi động lại server) và quy trình ca tháng mới cho phép cập nhật sau kiểm chứng Backtest-first.

---

## (C) Chỗ Thừa / Lỗi Thời / Trùng Lặp Cần Bỏ Hoặc Cắt Gọn

### C1. Trùng lặp & Dài dòng trong hệ thống Tài liệu (`docs/*.md`, `README.md`)
1. **Bảng ánh xạ Unit Test bị lặp lại 2 nơi nhưng lệch nhau:** `docs/AI_KNOWLEDGE_TRANSFER.md` Mục `8.1` (dòng 252–279) chép lại toàn bộ bảng ánh xạ module → test của `AGENTS.md` Mục `4.3` (và hiện cả 2 bảng đều thiếu file test theo kiểu khác nhau). Nên để **`AGENTS.md` Mục 4.3 làm SSOT duy nhất** cho bảng ánh xạ test, còn `AI_KNOWLEDGE_TRANSFER.md` Mục `8.1` và `OPERATION.md` Mục `5.2` dẫn chiếu gọn về `AGENTS.md` Mục `4.3`.
2. **Ví dụ `.env` bị lặp 3 nơi (`README`/`.env template` vs `OPERATION.md` Mục 1.3 vs `configs/README.md`):** Khối `.env` trong `OPERATION.md` Mục `1.3` lặp lại hoàn toàn `.env template` (và dùng đường dẫn `C:\Program Files\MetaTrader 5\terminal64.exe` khác nhẹ so với `.env template`); có thể rút gọn và trỏ thẳng sang `.env template`.
3. **Đoạn lịch sử luồng cũ đã bỏ trong `docs/*.md`:**
   - `docs/OPTIMIZATION.md` Mục `3.3` (dòng 97): Ví dụ cũ *"như gộp `L1, L4, L5, L7` trên `XAU 9m/45m/3h` thành `XAU X1` ➔ gom đủ 32 lệnh..."* đã lỗi thời (hiện `X1` đã bỏ `Composite POI`, chỉ đánh `Strong OB` trên `5m/1h/4h`, còn `Breaker OB` tách riêng thành `X4`). Cần viết lại ví dụ ngắn gọn khớp kiến trúc hiện tại.
   - `docs/OPTIMIZATION.md` Mục `5` (dòng 153): Ghi nhãn cũ `L1, L2, X2–X4, X6–X8` và `L1, B2–B10` trong tiêu đề kiểm định lịch sử 60 ngày — nên chú thích rõ tương ứng `X1, X5` và `B1` để không gây hiểu nhầm tên luồng hiện hành.
   - `docs/AI_KNOWLEDGE_TRANSFER.md` Bẫy #3 & #8 (dòng 190, 195): Nhắc tới tên luồng lịch sử `T1/U1` và `{"L8","L9","L10"}` (do giải thích unit test lịch sử `test_experimental_flows_5_isolated_paper_runners`) — giữ cảnh báo kỹ thuật nhưng ghi rõ đó là fixture test tương thích ngược, còn runtime hiện dùng `configs/flows_seed.json`.

### C2. Nhánh fallback / hằng số cũ trong UI & Code cần lưu ý khi vệ sinh
1. **`app/static/js/xau_app.js` (Dòng 428):**
   - `const mt5LiveOk = Boolean(ps.live_ready || String(ps.trading_mode || '').toLowerCase() === 'live') && ps.account_equity != null;`
   - Nhánh fallback `ps.trading_mode === 'live'` là tàn dư từ kiến trúc `TRADING_MODE` cũ đã bỏ (`ps.live_ready` mới là chuẩn thực tế từ backend).
2. **`app/static/js/app.js` (Dòng 189):**
   - `if (s.includes('eurjpy')) return '💴';` — nhánh emoji cho `EURJPY` cũ không thuộc `SUPPORTED_SYMBOLS`.
3. **35 file Python còn tồn đọng comment / docstring lịch sử từ trước khi bật cổng Shift-Left (`17` file trong `app/`, `4` file trong `scripts/`, `14` file trong `tests/`):**
   - Trong đó có các docstring/comment chứa thông tin lỗi thời trực tiếp:
     - `app/routine_state.py:5`: docstring vẫn ghi `data/l1_*`, `data/l2_*`, `data/l4..l10_*`, `data/btc_b3..b7_*`.
     - `app/configs/macro_calendar_config.py:61`: comment vẫn ghi `Nhật Bản (JPY — ảnh hưởng trực tiếp USDJPYc 5min Smart Scalp)` (hiện `USDJPYc J1` là `30m/1h/4h Range Mean-Reversion`).
     - `app/configs/symbol_profiles.py:49`: comment vẫn ghi `l1_composite_poi: ... — XAU X1` (hiện `X1` đặt `l1_composite_poi=False`).
     - `app/configs/env_settings.py:62`: comment rời `#Mở ứng dụng Telegram, vào khung chat với @BotFather...` và `Settings.web_host` / `Settings.web_port` không đồng nhất tên biến với `RADAR_HOST` / `RADAR_PORT` trong `app/main.py:2008`.
   - Hằng số cũ trong `app/configs/strategy_constants.py:37–39`: `L1_PAPER_DB_PATH = "data/l1_paper_trading.sqlite3"` và `L2_PAPER_DB_PATH = "data/l2_paper_trading.sqlite3"` không còn được import ở bất kỳ file nào ngoài `strategy_constants.py` và `app/configs/__init__.py` (cần kiểm tra `app/configs/__init__.py` trước khi gỡ).
   - *(Lưu ý quan trọng)*: `SYMBOL_RISK_PROFILES["ETHUSDc"]` và `SYMBOL_RISK_PROFILES["EURJPYc"]` trong `risk_profiles.py` / `symbol_specs.py` **ĐANG ĐƯỢC TEST SỬ DỤNG** (`test_symbol_isolation.py`, `test_liquidity_context.py`, `test_tuning_pipeline.py`, `test_subagent_alpha_audit.py`) để kiểm thử khả năng mở rộng đa mã — **KHÔNG xóa** 2 profile này. Tương tự, `configs/extra_flows_config.json` (tệp tùy chọn) đang được kiểm thử trong `test_bridge_and_calendar.py` — giữ nguyên logic đọc tùy chọn.

---

## (D) Danh Sách Bảo Vệ Tuyệt Đối vs Danh Sách Dọn Dẹp An Toàn

### D1. DANH SÁCH BẢO VỆ TUYỆT ĐỐI (NGHIÊM CẤM XÓA)

1. **Toàn bộ dữ liệu vận hành trong `data/` & `reports/`:**
   - **36 kho SQLite vận hành** (+ các file `-wal`, `-shm` đi kèm): `data/paper_trading.sqlite3`, `data/boss_paper.db`, và đủ **34 DB Paper cô lập** (`data/xau_x1..x11_paper_trading.sqlite3`, `data/btc_b1..b12_paper_trading.sqlite3`, `data/gbp_g1,g2,g4_paper_trading.sqlite3`, `data/eur_e1..e3_paper_trading.sqlite3`, `data/jpy_j1_paper_trading.sqlite3`, `data/ustec_t1_paper_trading.sqlite3`, `data/usoil_o1..o3_paper_trading.sqlite3`).
   - **Kho chuỗi thời gian 1 năm (`RETENTION_DAYS=366`):** `data/ohlcv/` (`281` files, `230.97 MB`), `data/parquet_ticks/` (`1,850` files, `1,555.71 MB`), `data/map_plan_history/` (`6` files, `0.35 MB`).
   - **Sổ cái & Trạng thái Runtime:** `data/research/research_journal.jsonl` (`54` entries, `0.94 MB`), `data/tuning/` (`live_journal.jsonl`, `param_changes.jsonl`, `config_ledger.jsonl`, `recommendations.json`, `monthly_audit_summary.json`, `datasets/*`), `data/agent_bus/` (`digest_latest.json`, `flow_cards/`, `history/`, `locks.json`, `manifests_index.json`, `tasks.json`, `events.jsonl`), `data/daily_liquidity_map.json`, `data/today_events.json`, `data/econ_calendar_cache.json`, `data/routine_context_state.json`, `data/boss_settings.json`, `data/boss_reviews.jsonl`, `data/boss_close_reviews.jsonl`, `data/llm_settings.json`, `data/.last_notified_map_plan.json`.
   - **Kho Manifest đang được `data/agent_bus/manifests_index.json` tham chiếu (`47` manifests):** `data/backtest_runs/` (`16` files, `2.96 MB`) và `scratch/parity_audits/` (`41` files, `4.82 MB`).
   - **Thư mục kiểm toán hiện hành của Wave 1:** `scratch/wave1_audit/` (đang chứa kết quả làm việc của các subagent kiểm toán song song trong phiên này).

2. **Danh sách `73` đường dẫn Artifact được tham chiếu trực tiếp bởi `data/research/research_journal.jsonl` (`99` tham chiếu / `54` entries — hiện khớp `100%`, `0` missing; `research_journal.py` & `purge_old_data.py` fail-closed trên các đường dẫn này):**
   - `data/agent_bus/digest_latest.json`
   - `data/backtest_runs/run_20261226T113217Z_b4934751.json`
   - `scratch/ab_open_issues/baseline/run_20261225T203225Z_a5705612.json`
   - `scratch/ab_open_issues/candidate/run_20261225T203539Z_a5705612.json`
   - `scratch/b9_research/b9_parity_drift.md`
   - `scratch/b9_research/post_sync_verify` *(cả thư mục)*
   - `scratch/btc_ob_stretch_rnd/b2_fine_plateau.json`
   - `scratch/btc_ob_stretch_rnd/manifests/aug15/B2/B2_fine_ob_02.json`
   - `scratch/btc_ob_stretch_rnd/manifests/full1y/B2/B2_fine_ob_02.json`
   - `scratch/btc_ob_stretch_rnd/report.json`
   - `scratch/btc_ob_stretch_rnd/run_experiment.py`
   - `scratch/btc_research/final_ab_and_graduation.json`
   - `scratch/btc_research/parity_btc_24h.json`
   - `scratch/btc_research/phase1_xray_report.json`
   - `scratch/btc_research/phase2_6window_plateau_report.json`
   - `scratch/btc_research/phase3_6window_verify.json`
   - `scratch/btc_research/post_sync_verify/run_20261225T074153Z_54f1ec06.json`
   - `scratch/deep_audit/b11_b2_parity.json`
   - `scratch/deep_opt/res_h1_breaker.json`
   - `scratch/deep_opt/res_h2_mean_rev.json`
   - `scratch/deep_opt/res_h3_be_plateau.json`
   - `scratch/deep_opt/res_h4_l1.json`
   - `scratch/deep_research_32flows/autopsy_32flows.json`
   - `scratch/deep_research_32flows/graduation_32flows.json`
   - `scratch/deep_research_all_flows/ab_pwh_pwl_audit.json`
   - `scratch/deep_research_all_flows/ab_smc_logic_audit.json`
   - `scratch/deep_research_all_flows/autopsy_weak_flows.json`
   - `scratch/deep_research_all_flows/graduation_45d.json`
   - `scratch/deep_research_all_flows/run_20261227T003600Z_504335f4.json`
   - `scratch/drift_audit_20261224/run_20261224T124057Z_29a2118d.json`
   - `scratch/e1_research/blind_oos_validation_e1.py`
   - `scratch/e1_research/discovery_plateau_e1.py`
   - `scratch/exp_htf_wall_gate/baseline` *(cả thư mục)*
   - `scratch/exp_htf_wall_gate/candidate` *(cả thư mục)*
   - `scratch/exp_htf_wall_gate/run_x7_grid_live_parity.py`
   - `scratch/graduation_x11_b12/aug15/run_20261226T123411Z_b4934751.json`
   - `scratch/graduation_x11_b12/full1y/run_20261226T123612Z_b4934751.json`
   - `scratch/group1_sl_rnd/group1_ablation_45d_90d_report.json`
   - `scratch/o3_research/phase4_ablation_report.json`
   - `scratch/o3_research/post_sync_verify` *(cả thư mục)*
   - `scratch/parity_audits/latest_drift.json`
   - `scratch/parity_audits/run_20261224T211033Z_e7d8dffa.json`
   - `scratch/parity_audits/run_20261225T202422Z_e061fcef.json`
   - `scratch/plateau_x4_x10/aligned_plateau_report.json`
   - `scratch/plateau_x4_x10/formatted_aligned.txt`
   - `scratch/seed_sync_20261224/apply_results.json`
   - `scratch/seed_sync_20261224/flows_seed.before.json`
   - `scratch/sl_tp_structure_rnd/final_plateau_90d_45d_verdict.json`
   - `scratch/sl_tp_structure_rnd/geometry_autopsy_90d.json`
   - `scratch/sl_tp_structure_rnd/prod_apply_and_1to1_parity_report.json`
   - `scratch/tournaments/b11_applied_verification.json`
   - `scratch/tournaments/btc_sl_tp_28d/autopsy_28d.json`
   - `scratch/tournaments/btc_sl_tp_28d/b7_applied_verification.json`
   - `scratch/tournaments/btc_sl_tp_28d/marginal_and_oos28d/verification_report.json`
   - `scratch/tournaments/btc_sl_tp_28d/master_btc_sl_tp_28d.json`
   - `scratch/tournaments/btc_sl_tp_28d/per_flow/sl_buf_atr/B7/referee_report.json`
   - `scratch/tournaments/plateau_45d_all34/master_plateau_summary.json`
   - `scratch/tournaments/plateau_45d_all34/per_flow/axis_a/B11/referee_report.json`
   - `scratch/tournaments/plateau_97d_all34/baseline/run_20261227T085504Z_504335f4.json`
   - `scratch/tournaments/plateau_97d_sub10/master_plateau_summary.json`
   - `scratch/tournaments/plateau_97d_sub10/per_flow/axis_a/B11/referee_report.json`
   - `scratch/week2_smc_rnd/manifests/ote_btc_1.json`
   - `scratch/week2_smc_rnd/manifests/sb_xau_2.json`
   - `scratch/week2_smc_rnd/manifests/smt_xau_1.json`
   - `scratch/week2_smc_rnd/run_week2_experiments.py`
   - `scratch/week2_smc_rnd/week2_engine.py`
   - `scratch/week2_smc_rnd/week2_rnd_report.json`
   - `scratch/x1_opt/baseline` *(cả thư mục)*
   - `scratch/x1_opt/run_sweep.py`
   - `scratch/xau_research/autopsy_aug15.json`
   - `scratch/xau_research/phase2_aug15_scored.json`
   - `scratch/xau_research/phase3_6window_verify.json`
   - `scratch/xau_research/post_sync_verify/run_20261225T025051Z_d8b5d2a5.json`

---

### D2. DANH SÁCH RÁC / THƯ MỤC TẠM DƯ THỪA CÓ THỂ DỌN AN TOÀN (`~1,466 MB` = `~1.43 GB`)

| Nhóm dọn dẹp | Đường dẫn cụ thể | Dung lượng giải phóng | Kiểm chứng an toàn |
| :--- | :--- | :---: | :--- |
| **1. Cache Mmap tạm thời nằm ngoài `scratch/vector_mmap/`** | `scratch/btc_research/mmap_cache/` (`12` files) | **`1,265.64 MB`** | `0` tham chiếu trong `research_journal.jsonl` & `manifests_index.json`; là file `.npy/.mmap` nhị phân tạm thời bị bỏ quên ngoài phạm vi quét của `purge_stale_vector_mmap()`. |
| **2. Hàng nghìn manifest lưới trung gian không được tham chiếu trong `scratch/`** | • `scratch/tournaments/` *(chỉ xóa các thư mục con `grid/` không thuộc 10 file bảo vệ, cùng 3 thư mục mồ côi `deep_research_32flows`, `plateau_all_34`, `xau_deep_plateau`)*: `~40.66 MB` (`1,497` files)<br>• `scratch/btc_research/{__pycache__, baseline_aug15, phase1_manifests, phase2_manifests, phase3_manifests, autopsy_aug15.json}`: `~35.43 MB` (`770` files)<br>• `scratch/plateau_x4_x10/{baseline_full, manifests_full, deep_plateau_report.json}`: `~13.80 MB` (`270` files)<br>• `scratch/xau_research/{__pycache__, baseline_aug15, phase1_manifests, phase2_manifests, phase3_manifests}`: `~12.14 MB` (`412` files)<br>• `scratch/o3_research/{__pycache__, baseline_*, grid_manifests, phase3_manifests, phase4_manifests}`: `~7.88 MB` (`403` files)<br>• `scratch/btc_ob_stretch_rnd/baseline` & các manifest lưới ngoài 2 file `B2_fine_ob_02.json`: `~7.87 MB` (`126` files)<br>• `scratch/sl_tp_structure_rnd/{__pycache__, plateau, prod_*, v0_*, v1*, v2_*, v3_*, v4_*, verify_*}`: `~7.34 MB` (`40` files)<br>• `scratch/group1_sl_rnd/{__pycache__, g0_*, g1*}`: `~5.30 MB` (`18` files) | **`~130.42 MB`** | Đã đối chiếu từng file với `load_protected_journal_artifacts()`; giữ nguyên `100%` toàn bộ `73` đường dẫn bảo vệ và giữ nguyên `scratch/parity_audits/`. |
| **3. Các thư mục & script thử nghiệm rời rạc trong `scratch/` không có trong `research_journal.jsonl`** | • Thư mục tạm cũ: `scratch/__pycache__/`, `scratch/agent_alpha/`, `scratch/agent_beta/`, `scratch/autopsy_runs/`, `scratch/deep_research_20261228/`, `scratch/eval_live_flows/`, `scratch/sweep_ob_exp/`, `scratch/vector_parity_after/`, `scratch/vector_parity_golden/`, `scratch/weekly_smc_exp/` *(Lưu ý: KHÔNG xóa `scratch/vector_mmap/` vì là thư mục gốc cấu hình trong `.env`, và KHÔNG xóa `scratch/wave1_audit/` đang dùng cho phiên kiểm toán hiện tại)*<br>• `68` file lẻ `.py` / `.json` ở cấp gốc `scratch/*` (`ab_ob_room_filter.py`, `b1_*.py`, `b10_*.py`, `diag_*.py`, `eval_*.py`, `inspect_*.py`, `optimize_*.py`, `verify_*.py`, `wave1_audit_all_cards.json`, `wave1_audit_roster_ssot.json`, `x1_365d_xray.json`...) | **`~10.97 MB`** | `0` tham chiếu trong `research_journal.jsonl`, `manifests_index.json`, `app/`, `scripts/`, `tools/`, `tests/`. |
| **4. Bản sao lưu thư mục `data` cũ đặt ở gốc repo** | `data_backup_20261218/` (`75` files từ ngày `18/12/2026`, gồm các DB cũ trước khi có đủ 34 luồng `X9..X11, B11..B12`) | **`58.77 MB`** | `0` tham chiếu trong toàn bộ code, tests và `research_journal.jsonl` *(khuyến nghị hỏi xác nhận chủ tài khoản hoặc nén lưu trữ ngoài repo nếu không còn cần bản backup ngày 18/12)*. |
| **5. File SQLite rỗng `0 byte` & thư mục rỗng mồ côi trong `data/`** | • `data/live_trading.sqlite3` (`0 bytes`)<br>• `data/trading.sqlite3` (`0 bytes`)<br>• `data/parquet_ohlcv/` (`0 files`, thư mục rỗng)<br>• `data/tuning_ohlcv/` (`0 files`, thư mục rỗng) | `0.00 MB` *(vệ sinh cấu trúc)* | Không thuộc 36 DB vận hành (`paper_trading.sqlite3`, `boss_paper.db`, 34 DB `<prefix>_<flow>_paper_trading.sqlite3`); là file `0 byte` tạo nhầm từ phiên thử nghiệm cũ. |
| **6. Script chẩn đoán lẻ mồ côi trong `tools/`** | `tools/check_parquet.py` (`25` dòng, script chạy thẳng ở module top-level không có `def main()`, không có test và không được import/nhắc tới ở bất kỳ đâu) | `0.00 MB` *(vệ sinh repo)* | Kiểm tra `0` tham chiếu trên toàn repo (`app/`, `scripts/`, `tools/`, `tests/`, `docs/`, `prompts/`). *(Ngược lại: `scripts/backfill_1y_mt5.py`, `scripts/backfill_map_plan_history.py`, `scripts/daily_flow_promotion_audit.py`, `tools/boss_review_harness.py` là các CLI vận hành chính thức, BẮT BUỘC GIỮ).* |

> **Đề xuất cải tiến nhỏ cho `scripts/purge_old_data.py` ở Pha 2 (nếu được duyệt):** Mở rộng `purge_stale_vector_mmap()` hoặc thêm tùy chọn `--clean-scratch-caches` có kiểm tra `is_path_protected_by_journal()` để tự động dọn các thư mục `mmap_cache` nằm rải rác trong `scratch/*/` quá `24h`, tránh tích tụ hàng GB như `scratch/btc_research/mmap_cache/` (`1.26 GB`).

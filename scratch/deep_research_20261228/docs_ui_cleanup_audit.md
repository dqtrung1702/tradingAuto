# BIÊN BẢN KIỂM TOÁN TOÀN DIỆN: TÀI LIỆU, GIAO DIỆN UI & RÀ SOÁT RÁC KIẾN TRÚC
**Hệ thống:** RadarTrading (`34` Luồng Định lượng Ngang hàng / `7` Mã + Luồng độc lập `BOSS` & `AI Position Close Review`)  
**Thực hiện bởi:** Subagent Epsilon (`Docs, UI & Cleanup Scout`)  
**Ngày kiểm toán:** `2026-12-28`  
**Chế độ kiểm toán:** `100% READ-ONLY` trên toàn bộ codebase chính (`0` file bị chỉnh sửa ngoài biên bản này).

---

## TÓM TẮT ĐIỀU HÀNH (TOP 12 PHÁT HIỆN QUAN TRỌNG NHẤT)

1. **[UI BUG NGHIÊM TRỌNG — Hỏng Form Cấu Hình & Ẩn Bản Đồ Thanh Khoản trên `X5` và `E1`]** (`app/static/js/xau_app.js:1511, 1723, 1831`):
   - Sau khi hợp nhất 34 luồng về `renderExperimental()`, `X5` và `E1` mang `poi_kind = "key_liquidity_sfp"`, nhưng `xau_app.js` chỉ kiểm tra `flow.poi_kind === 'sfp_sweep'` (vốn chỉ đúng cho `X6, B8`). Hệ quả: khi mở `X5` hoặc `E1` trên Dashboard `/`, UI hiển thị sai sang form cấu hình của `OB/FVG Retest` (`Zone TTL`, `Retest Win`, `Max MSS Body`), bấm **Lưu cấu hình** sẽ gửi nhầm tham số, hộp thông tin chiến lược hiển thị sai trường, và **thẻ Bản đồ Thanh khoản (`#stageMapPlanCard`) bị ẩn hoàn toàn** trên cả `X5` lẫn `E1`!
2. **[UI BUG — Thiếu Nhánh Form Cấu Hình cho `range_mean_reversion` (`B10, J1`) & Chưa Hiển Thị `Tiered Clear-Path DOL TP` / `X11` / `B12`]** (`app/static/js/xau_app.js:1511-1707, 1720-1820`):
   - `B10` và `J1` có nhánh hiển thị thông tin ở dòng `1773`, nhưng **không có nhánh form chỉnh sửa** ở dòng `1511–1616` & `1647–1707` (rơi vào nhánh `else` của OB/FVG, thiếu `max_macro_adx`, `max_setup_adx`, `min_setup_e21_stretch_atr`, `d1_trend_align_adx`, `asia_weekend_only`). Đồng thời `tp_mode` (`legacy_rr` vs `tiered_clear_path_dol` đang chạy trên 7 luồng `X2, X7, X10, X11, B2, B4, B6`) cùng `htf_bias_tf`, `min_opposing_htf_ob_room_r` chưa hề hiển thị trên UI (`26/86` trường của `ExperimentalFlowConfig` chưa xuất hiện trong `xau_app.js`).
3. **[UI BUG — Multi-Worker Boss Ẩn Hàng Đang Chạy & Lệch Số Lẻ Giá + XSS `innerHTML`]** (`app/static/js/xau_app.js:2147-2175, 2292`; `app/static/js/app.js:1419, 2537`; `app/main.py:1098`):
   - Khi Boss chạy song song (`max_workers > 1`, `bs.active_jobs` có nhiều job), bảng `bossReviewsBody` (`xau_app.js:2292`) chỉ đọc `bs.active_job` thay vì duyệt `bs.active_jobs`, làm mất dòng trạng thái `AI ĐANG PHÂN TÍCH...` nếu worker đầu đang chạy `close_review`.
   - Bảng vị thế mở/đóng của Boss (`xau_app.js:2147-2148, 2173-2175`) hardcode `fmtNum(..., 4)` thay vì theo `digits` từng mã (`2` cho `XAU/BTC/USTEC`, `3` cho `JPY/USOIL`, `5` cho `EUR/GBP`).
   - `app/static/js/app.js:1419` nối trực tiếp `dr.low`, `dr.high`, `dr.bias_4h`, `sym` vào `innerHTML` không qua `escHtml()`; `app/main.py:1098` nối `error_msg` trực tiếp vào HTML.
4. **[UI DEAD CODE — ~510 Dòng JS Chết & 24 Class CSS Chết + ~650 Dòng SVG Lặp 3 Lần]** (`app/static/js/xau_app.js:122-139, 955-1457`; `app/static/css/styles.css:187-347`):
   - Các hàm `renderL1()`, `renderL2()`, `canRedrawConfig()`, `flowSlotCode()`, `flowFullTag()` và các biến `state.l1Status / l2Status / autoStatus` trong `xau_app.js` (~510 dòng) đã **chết 100%** không bao giờ được gọi. HTML tĩnh `xau_dashboard.html:868` vẫn in `10 Luồng Độc Lập` khi mới tải trang.
5. **[CONFIG BUG — `configs/symbol_plan_overrides.example.json` Bật Ngược `enable_daily_anchor` Cho `USTECc` & `USOILc`]** (`configs/symbol_plan_overrides.example.json:42, 49`):
   - Đặt `"enable_daily_anchor": true` cho `USTECc` và `USOILc`, ngược hoàn toàn với chuẩn `enable_daily_anchor=False` trong `app/configs/plan_profiles.py` và tài liệu `OPTIMIZATION.md` / `SMC_CONCEPT.md` (chỉ bật Điểm Tựa Ngày cho `XAUUSDc` và `BTCUSDc`). Người dùng copy file mẫu này sang `symbol_plan_overrides.json` sẽ vô tình làm sai bản đồ thanh khoản 2 mã này.
6. **[CODE DRIFT — `DEFAULT_EXPERIMENTAL_FLOWS` Lệch `configs/flows_seed.json` & `bridge_api.py` Thiếu 3 Khóa Đồng Bộ L2]** (`app/experimental_flows.py`; `app/bridge_api.py:404-417`):
   - Trong `app/experimental_flows.py` (Tầng 3 Code Default): `T1` còn giữ `buffer_atr_mult=1.1, min_rsi_diff=4.0, buffer_cap_atr=1.25` (trong khi `flows_seed.json` là `0.85, 2.0, 1.0`), `G2` còn giữ `macro_tf="4h"` (trong khi `flows_seed.json` là `"2h"`), và `X1, X5, B1, B9, E1` có `live_mode=False` (trong khi `flows_seed.json` là `True`).
   - Trong `app/bridge_api.py:404-417`: `l2_map` quên đồng bộ 3 trường `l2_min_penetration_atr -> min_penetration_atr`, `l2_min_opposing_rr -> min_opposing_rr`, `l2_max_opposing_rr -> max_opposing_rr` sang `ExperimentalFlowRunner`.
7. **[DOCS MISSING — Tính năng Mới `AI Position Close Review` & `Boss Ops / File Lock` Chưa Được Tài Liệu Hóa]** (`AGENTS.md`, `README.md`, `docs/AI_KNOWLEDGE_TRANSFER.md`, `docs/ARCHITECTURE.md`, `docs/OPERATION.md`):
   - Toàn bộ cụm tính năng đánh giá đóng lệnh đang mở bằng AI (`app/position_close_review.py` — 875 dòng, `prompts/AI_Position_Close_Review.md`, `data/boss_close_reviews.jsonl`, 5 API `/api/positions/evaluate-close*`, `/api/flows/{id}/positions/{pid}/evaluate-close`, `/api/boss/close-reviews*` và `tests/test_position_close_review.py`) **chưa xuất hiện trong bất kỳ file tài liệu nào** của `README.md`, `AGENTS.md` (Mục 4.3), hay `docs/*.md`!
8. **[DOCS DRIFT — Bảng Master 34 Luồng Trong `docs/AI_KNOWLEDGE_TRANSFER.md` Lệch `flows_seed.json`]** (`docs/AI_KNOWLEDGE_TRANSFER.md:45-74`):
   - Lệch cột `Mode Seed` ở **8 luồng** (`B2, B3, B4, B5, B7, B8, X7` trong `flows_seed.json` là `PAPER` nhưng bảng ghi `LIVE`; `T1` trong `flows_seed.json` là `LIVE` nhưng bảng ghi `PAPER`).
   - `B11` (dòng `54`) vẫn ghi `disp=0.55` thay vì `disp=0.79` trong `flows_seed.json`.
   - Chưa đánh dấu `tp_mode = "tiered_clear_path_dol"` cho 7 luồng `X2, X7, X10, X11, B2, B4, B6`.
9. **[DOCS & RULES CONFLICT — Quy Tắc Chạy Test Của Ca Kiểm Toán Tháng Mâu Thuẫn Giữa 4 File]** (`.agents/rules/testing-rules.md:13`, `docs/OPERATION.md:161`, `docs/AI_KNOWLEDGE_TRANSFER.md:264` vs `AGENTS.md:135` & `prompts/monthly_strategy_audit.md:20, 80`):
   - `AGENTS.md:135` quy định rõ chỉ riêng **ca ngày** (`daily_ops_and_tuning.md`) không quét full test suite, còn **ca tháng** khi có sửa code/cấu hình **bắt buộc chạy đầy đủ test liên quan / full test suite**. Tuy nhiên `testing-rules.md:13`, `OPERATION.md:161` và `AI_KNOWLEDGE_TRANSFER.md:264` vẫn giữ câu cũ miễn chạy full test cho cả 2 prompt định kỳ!
10. **[DOCS & SKILL STALE CONSTANTS — `cooldown 4h BTC SL`, `v4.4`, `4 cổng A/B`, `HTF Front-Run 34 luồng`, `xung lực 15m`]** (`.agents/skills/parity-drift-auditor/SKILL.md:51`, `tools/radartrading_mcp.py:138, 162`, `docs/OPERATION.md:3, 75`, `docs/BA.md:40, 50`, `docs/ARCHITECTURE.md:107-133`):
    - `parity-drift-auditor/SKILL.md:51` vẫn ghi `cooldown 4h BTC SL` (nay `BTC_SAME_SIDE_SL_COOLDOWN_HOURS = 0.0`).
    - `tools/radartrading_mcp.py:138, 162` ghi `radartrading_apply_verified_update` dùng `4 cổng kiểm định A/B` (thực tế là **5 cổng**, gồm cả `no_new_tail_sl_creep`; tổng số MCP tools trong code là **đúng 15 tools**, khớp với tài liệu).
    - `BA.md:40` & `ARCHITECTURE.md:132-133` vẫn ghi kéo TP đón đầu `0.15 ATR` áp cho toàn bộ 34 luồng (quên tách 7 luồng `Tiered Clear-Path DOL TP`), và `BA.md:50` ghi cứng `xung lực 15m` thay vì `trigger_tf` của luồng.
11. **[AGENTS.md MỤC 4.3 — Thiếu Ánh Xạ Cho `18/57` File Test & Các Module Mới]** (`AGENTS.md:153-195`):
    - Chưa ánh xạ `app/position_close_review.py` → `test_position_close_review.py`, `tools/boss_review_harness.py` & `tools/radartrading_ops/boss_ops.py` → `test_boss_flow.py` / `test_radartrading_ops.py`, `test_tiered_dol_tp.py`, `test_week2_silver_bullet_and_ote.py`, `test_experimental_flows_new.py`, `test_backtest_lookahead_and_parity.py`, `test_quant_entry_optimizer_tools.py`, `app/execution_mode.py`, `app/routine_state.py`, `app/map_plan_archive.py`.
12. **[CLEANUP & SCRATCH SAFETY — 3 File `.pyc` Mồ Côi, 3 File `0 KB`, 2 Thư Mục Rỗng & Phân Tách Rạch Ròi `22` Thư Mục `scratch/` Cần Bảo Toàn vs `65` Mục Mồ Côi Có Thể Xóa]**:
    - Phát hiện chính xác 3 file `.pyc` mồ côi (`app/__pycache__/daily_reporter.cpython-311.pyc`, `tools/__pycache__/task_queue.cpython-311.pyc`, `tests/__pycache__/test_task_queue.cpython-311.pyc`), 3 file rỗng `0 KB` (`requirements-dev.txt`, `data/live_trading.sqlite3`, `data/trading.sqlite3`), 2 thư mục rỗng cũ (`data/parquet_ohlcv/`, `data/tuning_ohlcv/`), script debug lẻ `tools/check_parquet.py`, và 19 file Python cũ còn sót comment `#` vi phạm `AGENTS.md` Mục 1.
    - Đã đối chiếu chéo 100% với `data/research/research_journal.jsonl` và `data/agent_bus/manifests_index.json` để khóa danh sách **BẢO TOÀN TUYỆT ĐỐI** tại Mục 3.5.

---

## PHẦN 1. KIỂM TOÁN BỘ TÀI LIỆU, PROMPTS, SKILLS & RULES

### 1.1. Đối chiếu Số lượng & Tên 15 MCP Tools (`tools/radartrading_mcp.py` vs Tài liệu)

Đếm trực tiếp từ `TOOL_DEFINITIONS` trong `tools/radartrading_mcp.py` (dòng `39–430`): hệ thống có chính xác **`15` MCP tools**:
1. `radartrading_get_roster_ssot` (dòng `40`)
2. `radartrading_check_open_positions` (dòng `70`)
3. `radartrading_evaluate_graduation_gates` (dòng `88`)
4. `radartrading_inspect_trade_xray` (dòng `116`)
5. `radartrading_apply_verified_update` (dòng `146`)
6. `radartrading_run_parity_drift_audit` (dòng `196`)
7. `radartrading_compare_manifests` (dòng `236`)
8. `radartrading_run_backtest` (dòng `260`)
9. `radartrading_bus_digest` (dòng `315`)
10. `radartrading_bus_flow_cards` (dòng `328`)
11. `radartrading_bus_detail` (dòng `340`)
12. `radartrading_bus_tasks` (dòng `352`)
13. `radartrading_boss_audit` (dòng `363`)
14. `radartrading_boss_pit_payload` (dòng `379`)
15. `radartrading_boss_replay` (dòng `401`)

- **Kết quả đối chiếu số lượng:** Tất cả các tài liệu (`README.md:27, 46`, `docs/ARCHITECTURE.md:165`, `.agents/plugins/radartrading-ops/plugin.json:5`, `.agents/skills/quant-entry-optimizer/SKILL.md:109`) đều đã ghi đúng **`15` MCP tools** và đúng tên (không còn sót số cũ `"11 MCP tools"`).
- **Chỗ lệch duy nhất trong `tools/radartrading_mcp.py`:**
  - **Dòng `149` & `172`:** Chuỗi mô tả `description` của `radartrading_apply_verified_update` và field `require_ab_pass` vẫn ghi *"cổng chống overfit A/B **4 tiêu chí**"* / *"vượt qua đủ **4 cổng** kiểm định A/B"*, trong khi `tools/radartrading_ops/safe_patch.py` và `SKILL.md:116` thực tế áp dụng **5 tiêu chí** (thêm cổng thứ 5 `no_new_tail_sl_creep`).
  - **Đề xuất sửa:** Đổi `"4 tiêu chí"` / `"4 cổng"` thành `"5 tiêu chí (gồm cả no_new_tail_sl_creep)"` tại `tools/radartrading_mcp.py:149, 172`.

---

### 1.2. Rà soát Chi Tiết Từng File Tài Liệu Gốc & `configs/`

#### A. `AGENTS.md`
- **Dòng `89–92` (Mục `3.1. Đồng bộ Live ↔ Backtest 1:1`):**
  - *Hiện trạng:* Danh sách nguồn runtime mới liệt kê `app/smc_auto.py, app/experimental_flows.py, app/smc_strategy.py, app/smc_risk.py, app/configs/*, configs/flows_seed.json`.
  - *Thiếu sót:* Thiếu `app/liquidity_context.py` (nơi chứa `select_tiered_clear_path_dol_target`, `adjust_tp_for_htf_barriers`, `check_htf_wall_room_gate`) và `app/lifecycle_contract.py` (`decide_near_tp_action` dùng chung 1:1), cũng như thiếu đích `scripts/portfolio_replay.py` & `scripts/tuning_build_dataset.py`.
  - *Đề xuất sửa:* Bổ sung `app/liquidity_context.py`, `app/lifecycle_contract.py` vào nguồn runtime và `scripts/portfolio_replay.py` vào đích đồng bộ.
- **Dòng `104–108` (Mục `3.3. Dọn dẹp phần liên quan`):**
  - *Thiếu sót:* Chưa liệt kê `prompts/*.md`, `.agents/skills/**`, `.agents/rules/*.md`, `app/boss_flow.py`, `app/position_close_review.py`, `app/trading_report.py` vào diện rà soát sau thay đổi.
- **Dòng `153–195` (Mục `4.3. Bảng ánh xạ module → test chính`):**
  - *Thiếu sót:* Hiện có `57` file `tests/test_*.py`, nhưng bảng `4.3` đang bỏ sót **`18` file test** và nhiều module quan trọng mới thêm:
    1. `app/position_close_review.py` (và logic đóng lệnh AI trong `app/boss_flow.py`, `app/main.py`, `app/paper_api.py`) → thiếu ánh xạ tới **`test_position_close_review.py`**.
    2. `tools/boss_review_harness.py` & `tools/radartrading_ops/boss_ops.py` → chưa ghi tên module tường minh, cần ánh xạ tới **`test_boss_flow.py`, `test_radartrading_ops.py`, `test_radartrading_mcp.py`**.
    3. `Tiered Clear-Path DOL TP` (`select_tiered_clear_path_dol_target` trong `app/liquidity_context.py`, `app/experimental_flows.py`, `scripts/backtest_live_parity.py`) → thiếu **`test_tiered_dol_tp.py`**.
    4. `X11 Silver Bullet` & `B12 OTE Confluence` (`app/smc_strategy.py`, `app/experimental_flows.py`, `scripts/backtest_live_parity.py`) → thiếu **`test_week2_silver_bullet_and_ote.py`** và **`test_experimental_flows_new.py`**.
    5. `scripts/backtest_live_parity.py` → dòng `189` mới ghi `scripts/portfolio_replay.py` → `test_portfolio_replay.py`, thiếu **`test_backtest_lookahead_and_parity.py`**.
    6. `.agents/skills/quant-entry-optimizer/scripts/*` (`entry_autopsy.py`, `ab_compare_manifests.py`) → thiếu **`test_quant_entry_optimizer_tools.py`**.
    7. `app/execution_mode.py`, `app/routine_state.py`, `app/map_plan_archive.py`, `scripts/monthly_strategy_audit.py` → chưa được liệt kê ở cột trái bảng `4.3`.
    8. Bộ test hồi quy kiểm toán chéo (`test_subagent_alpha_audit.py`, `test_subagent_beta_audit.py`, `test_cross_audit_alpha.py`, `test_cross_audit_beta.py`, `test_subagent_core_fixes.py`, `test_subagent_infra_fixes.py`, `test_subagent_cross_alpha_on_beta.py`, `test_subagent_cross_beta_on_alpha.py`, `test_coordination_and_bug_fixes.py`, `test_coordinator_patch_fixes.py`, `test_deep_audit_fixes.py`, `test_hidden_bug_fixes.py`) → nên có 1 dòng gom nhóm *"Kiểm toán chéo & Regression lõi"* để AI biết chạy khi chạm logic dùng chung.

#### B. `README.md`
- **Dòng `12`:** Mô tả `B11` ICT Unicorn `Breaker ∩ FVG` (`3m/9m/1h · 24/7`, `RR=1.6`) — nên ghi kèm `disp=0.79` (tương tự như `B2` ghi `max_mss_body=1.60`) vì `B11` đã được nâng từ `0.55` lên `0.79` sau giải đấu Plateau.
- **Dòng `22–31` (Bảng `📚 BỘ TÀI LIỆU HỆ THỐNG`):**
  - *Thiếu sót:* Chưa liệt kê [`docs/WEEKLY_SMC_ROADMAP.md`](docs/WEEKLY_SMC_ROADMAP.md), [`prompts/AI_Signal_Review.md`](prompts/AI_Signal_Review.md) và [`prompts/AI_Position_Close_Review.md`](prompts/AI_Position_Close_Review.md).
- **Dòng `35–48` (`🚀 TÍNH NĂNG CỐT LÕI HIỆN HÀNH`):**
  - *Thiếu sót:* Hoàn toàn chưa đề cập tới **Luồng Độc lập `Boss AI` (`app/boss_flow.py`)** và **Hệ thống AI Đánh giá Đóng Vị thế Đang Mở (`app/position_close_review.py` + `prompts/AI_Position_Close_Review.md` qua `agy` CLI)** cũng như `tools/boss_review_harness.py`.
  - *Đề xuất sửa:* Thêm mục nhỏ số `4` (hoặc gộp vào mục `3`) giới thiệu gọn `BossFlowManager` (`flow_BOSS`) & `AI Position Close Review` (`CLOSE_NOW / HOLD_POSITION`, tích hợp nút đánh giá đóng lệnh trực tiếp trên Web UI `/` và `/support`).

#### C. `configs/README.md`
- **Dòng `17–21`:**
  - *Thiếu sót:* Bảng cấu hình đã cập nhật tốt 34 luồng, `flows_seed.json`, `effective_config.py`, `config_ledger.py` và `research_journal.jsonl`, nhưng thiếu dòng ghi nhận cấu hình & kho lưu trữ của cụm AI (`data/boss_settings.json`, `data/boss_paper.db`, `data/boss_reviews.jsonl`, `data/boss_close_reviews.jsonl`, `data/llm_settings.json`).
  - *Đề xuất sửa:* Thêm 1 dòng vào bảng `configs/README.md` cho nhóm tệp trạng thái/cấu hình `Boss AI & Position Close Review`.

#### D. `configs/symbol_plan_overrides.example.json`
- **Dòng `42` & `49` (SAI LỆCH SO VỚI CODE THẬT):**
  - *Hiện trạng:* `"USTECc"` (dòng `42`) và `"USOILc"` (dòng `49`) đang đặt `"enable_daily_anchor": true`.
  - *Đối chiếu `app/configs/plan_profiles.py`:* Chỉ có `BTCUSDc` (`True @ 1h`) và `XAUUSDc` (`True @ 45min`) bật `enable_daily_anchor=True`; cả 5 mã còn lại (`GBPUSDc`, `EURUSDc`, `USDJPYc`, `USTECc`, `USOILc`) đều là **`enable_daily_anchor=False`** (khớp với `docs/OPTIMIZATION.md:21-26` và `docs/SMC_CONCEPT.md:82`).
  - *Đề xuất sửa:* Đổi `"enable_daily_anchor": false` ở dòng `42` (`USTECc`) và dòng `49` (`USOILc`), đồng thời thêm `"avoid_zone_min_score": 3.05` và `"prev_ny_session_score": 3.2` nếu muốn phản ánh đúng mặc định của `plan_profiles.py`.

#### E. `.env template`
- **Dòng `1–43`:** Đã cập nhật chính xác 34 luồng (`X1..X11, B1..B12, G1, G2, G4, E1..E3, J1, T1, O1..O3`) + `BOSS`, `RETENTION_DAYS=366`, `PROTECT_MANUAL_POSITIONS=false`, `RADAR_VECTOR_MMAP_DIR=scratch/vector_mmap`.
- **Đề xuất bổ sung nhỏ (dòng `43`):** Thêm biến môi trường tùy chọn `# RADAR_DISABLE_FILE_LOG=false` (đang được `app/main.py:114` đọc trực tiếp).

---

### 1.3. Rà soát Chi Tiết Bộ Tài Liệu `docs/*.md`

#### A. `docs/AI_KNOWLEDGE_TRANSFER.md`
1. **Dòng `43–77` (Bảng `MASTER FLOW MATRIX` — 3 nhóm sai lệch so với `configs/flows_seed.json`):**
   - **Lệch cột `Mode Seed` ở 8 luồng:**
     - Trong `configs/flows_seed.json`, chỉ có đúng **6 luồng** đặt `"live_mode": true`: `X1, X5, B1, B9, T1, E1` (28 luồng còn lại đều có `"live_mode": false` trong seed; việc 18 luồng đang chạy `LIVE` hiện tại là do `sqlite_override` trong `data/paper_trading.sqlite3`).
     - Tuy nhiên bảng Master Flow Matrix đang ghi `Mode Seed = LIVE` cho **`B2` (dòng `45`), `B3` (dòng `46`), `B4` (dòng `47`), `B5` (dòng `48`), `B7` (dòng `50`), `B8` (dòng `51`), `X7` (dòng `62`)** (trong `flows_seed.json` đều là `PAPER` / `false`), và ghi `Mode Seed = PAPER` cho **`T1` (dòng `74`)** (trong cả `flows_seed.json` lẫn `DEFAULT_EXPERIMENTAL_FLOWS` đều là `LIVE` / `true`!).
   - **Lệch tham số `B11` (dòng `54`):**
     - Ghi `Hợp lưu Breaker Block ∩ FVG 9m, sw=2, disp=0.55`, trong khi `configs/flows_seed.json` và `app/experimental_flows.py` đã cập nhật **`disp=0.79`** (theo mục nhật ký R&D `rj_20261227T105842Z_42ea64`).
   - **Thiếu nhãn `Tiered Clear-Path DOL TP` trên 7 luồng (`X2, X7, X10, X11, B2, B4, B6`):**
     - Các dòng `45 (B2), 47 (B4), 49 (B6), 57 (X2), 62 (X7), 65 (X10), 66 (X11)` ở cột SL/TP chưa ghi chú `Tiered DOL TP (RR>=1.22)` (dù Mục `4.4` dòng `162` bên dưới đã mô tả cơ chế này).
2. **Dòng `106–124` (Mục `3.2. Bản đồ Trách nhiệm Từng Module Runtime`):**
   - **Thiếu module mới:** Hoàn toàn chưa liệt kê **`app/position_close_review.py`** (xây dựng payload nhân quả đóng lệnh mở `build_position_close_review_payload`: hành trình `post_entry_excursion` MFE/MAE/giveback, phát hiện tường cản `opposing_wall_ahead`, phân tích xung đột đa luồng cùng mã `OPPOSING_SAME_TIER` / `OPPOSING_MULTI_TF_HEDGE` / `SAME_SIDE_STACK`, gọi `agy` CLI với `prompts/AI_Position_Close_Review.md`) và chưa liệt kê `tools/radartrading_ops/boss_ops.py` & `tools/radartrading_ops/file_io.py` (`_AtomicFileLock` chống race condition trên Windows).
3. **Dòng `140–152` (Mục `4.3. Đặc tả Mô hình Chuyên biệt`):**
   - Mới chỉ đặc tả `v_reversal_breakout` và `swing_sweep_div`. Đề xuất bổ sung tham chiếu gọn tới `docs/SMC_CONCEPT.md` Mục 6–7 cho 4 mô hình ICT mới (`unicorn`, `ict_2022`, `silver_bullet`, `ote_confluence`) để không phải chép lặp công thức dài.
4. **Dòng `190` & `195` (Mục `5. Tám Bẫy Chết Người`):**
   - **Dòng `190` (Bẫy #3):** Nhắc ví dụ cũ `T1/U1` và `"auto_u"` → nên mở ngoặc chú thích `(nay đã đổi thành O1..O3 -> "auto_o")`.
   - **Dòng `195` (Bẫy #8):** Nhắc `xau_flows.json` (`{"L8","L9","L10"}`), `btc_flows.json`, `extra_flows_config.json` → cần ghi rõ đây là **nhánh tương thích unit-test khi khởi tạo `ExperimentalFlowManager(..., _use_db_config=False)` với đường dẫn JSON tùy chỉnh**, còn production runtime chỉ đọc duy nhất `data/paper_trading.sqlite3` + `configs/flows_seed.json`.
5. **Dòng `264` & `266–293` (Mục `8.1. Luật Sắt Kiểm Thử`):**
   - **Dòng `264`:** Ghi *"2 Scheduled Automations định kỳ trong `prompts/` giữ nguyên quy tắc gọn nhẹ, không tự ý quét full test suite"* → **Sửa lại theo `AGENTS.md:135`:** chỉ riêng ca ngày (`daily_ops_and_tuning.md`) giữ gọn nhẹ không quét full test suite; riêng ca tháng (`monthly_strategy_audit.md`) khi có sửa code/cấu hình bắt buộc chạy đầy đủ test liên quan / full test suite.
   - **Dòng `266–293`:** Thay vì duy trì một bảng ánh xạ test thứ hai dễ bị lệch (hiện đang thiếu `test_position_close_review.py`, `test_tiered_dol_tp.py`, `test_week2_silver_bullet_and_ote.py`, `test_experimental_flows_new.py`, `test_infra_fixes.py`), nên gọt gọn và trỏ trực tiếp về **`AGENTS.md` Mục 4.3** sau khi cập nhật đầy đủ bảng ở `AGENTS.md`.

#### B. `docs/ARCHITECTURE.md`
1. **Dòng `85` (`app/boss_flow.py`):**
   - Chưa nhắc tới **`app/position_close_review.py`** + prompt [`prompts/AI_Position_Close_Review.md`](../prompts/AI_Position_Close_Review.md) + nhật ký `data/boss_close_reviews.jsonl` + các endpoint đánh giá/thực thi đóng lệnh mở (`/api/positions/evaluate-close`, `/api/positions/evaluate-close-all`, `/api/flows/{flow_id}/positions/{position_id}/evaluate-close`, `/api/boss/positions/{position_id}/evaluate-close`, `/api/boss/close-reviews/{review_id}/execute`).
2. **Dòng `99–139` (Mục `4. Chuỗi 6 Tầng Cổng Lọc Tín Hiệu` — Lỗi thời so với kiến trúc 34 luồng & Tiered DOL TP):**
   - **Dòng `107–118` (Tầng 3):** Vẫn chỉ vẽ `[Nhánh A] LUỒNG 1 V2 (BTC B1, XAU X1, GBP G1)` và `[Nhánh B] LUỒNG 2 V3 (XAU X5, EUR E1)`, bỏ quên **29 luồng ngang hàng còn lại** thuộc 11 họ `poi_kind` khác (`breaker_ob, unicorn, ict_2022, silver_bullet, ote_confluence, sfp_sweep, liq_breakout, liq_flip_retest, ema_pullback, range_breakout, range_mean_reversion, v_reversal_breakout, swing_sweep_div`). Đề xuất thêm `[Nhánh C] 29 LUỒNG CHUYÊN BIỆT NGANG HÀNG (ExperimentalFlowRunner — 11 họ POI SMC/ICT)` ngay trong khung Tầng 3.
   - **Dòng `128–133` (Tầng 5):**
     - Chỉ ghi `riêng X6 3min dùng dải [12..25]`, bỏ sót toàn bộ nhóm khung nhỏ `3m/5m` khác (`X1, X2, X4, X9, X10, X11, B1, B3, B7, B8, B11, B12, T1, O1..O3`).
     - Ghi *"kéo TP đón đầu 0.15 ATR trước cản cứng HTF trên toàn bộ các luồng (>=1.2R)"* → **Sai lệch trên 7 luồng** `X2, X7, X10, X11, B2, B4, B6` đang chạy `tp_mode = "tiered_clear_path_dol"` (`select_tiered_clear_path_dol_target`: Hard Wall `< 0.85R`, Inward `>= 2.50đ`, Outward Magnet `>= 2.00đ` trừ `spread + slippage + 0.11 ATR`, cổng độc lập `RR >= 1.22R`).
3. **Dòng `143–153` (Mục `5. Cấu trúc Lưu trữ Dữ liệu`):**
   - Bổ sung bảng/cột metadata đóng lệnh (`close_note`, `close_source="agy_ai"`, `close_reason_code`, `ai_close_score`) trong `PaperStore`, cùng `data/boss_paper.db`, `data/boss_reviews.jsonl`, `data/boss_close_reviews.jsonl` và `data/map_plan_history/*.parquet` (kho PIT Map Plan).
4. **Dòng `162–165` (Mục `6. Control, Observability & Research Plane`):**
   - Nêu tường minh 5 module con trong `tools/radartrading_ops/` (`roster_ssot.py`, `diagnostics.py`, `safe_patch.py`, `boss_ops.py`, `file_io.py`) và CLI `tools/boss_review_harness.py` (`audit`, `payload`, `replay`, `refresh-external`).

#### C. `docs/BA.md`
1. **Dòng `14`:** Liệt kê *"Ngắt mạch theo mã (`Circuit Breaker`) và Trần lỗ theo phiên (`Session Loss Limit`)"* như cơ chế đang hoạt động mà chưa mở ngoặc ghi chú `(hiện tạm bypass chủ đích, thay bằng ngắt mạch ngày -3.0R riêng từng luồng cho XAU/BTC/USTEC/USOIL)` — dễ gây mâu thuẫn với dòng `52`.
2. **Dòng `40` (SAI LỆCH LOGIC TP):** Ghi *"kéo TP đón đầu cản cứng `0.15 × ATR` (`HTF Barrier Front-Run`, áp dụng cho toàn bộ `34` luồng ...)"* → Cần tách rõ: `27` luồng `legacy_rr` dùng `HTF Barrier Front-Run (0.15 × ATR, >= 1.20R)`, còn **`7` luồng (`X2, X7, X10, X11, B2, B4, B6`)** dùng **`Tiered Clear-Path DOL TP` (`select_tiered_clear_path_dol_target`, `RR >= 1.22R`)**.
3. **Dòng `50` (SAI LỆCH KHUNG XUNG LỰC NEAR-TP):** Ghi *"nếu xung lực `15m` mạnh thì nới TP tối đa `3` nấc"* → Sửa thành *"nếu xung lực trên khung `trigger_tf` của luồng (fallback `15m` nếu thiếu nến hoặc lệnh Manual) mạnh..."* để khớp 1:1 với code (`live_trading.py`, `paper_api.py`, `backtest_live_parity.py`).
4. **Mục `3`:** Nên thêm tiểu mục ngắn `3.3 Luồng Độc lập Boss AI & Kiểm định Đóng lệnh Mở (agy CLI)` để BA bao phủ đủ tính năng đang có trên sản phẩm.

#### D. `docs/OPERATION.md`
1. **Dòng `3`:** Phiên bản ghi **`v4.4`** → cập nhật lên **`v4.5`** đồng bộ với `BA.md`, `ARCHITECTURE.md`, `OPTIMIZATION.md`.
2. **Dòng `75–80` (Mục `3.2` — Lệch URL giao diện thực tế):**
   - Tài liệu ghi: *"Trên giao diện `http://127.0.0.1:8000` ➔ mở tab `🗺️ Plan & Tin Đỏ`"*.
   - Thực tế trong `app/main.py:1833-1845`:
     - `http://127.0.0.1:8000/` là **Bảng điều khiển chính** (`xau_dashboard.html`: 34 luồng theo 7 mã + tab `👑 Luồng Boss` + nút `🤖 AI Đánh giá đóng`).
     - `http://127.0.0.1:8000/support` mới là trang chứa 3 tab `🗺️ 1. Bản đồ Kế hoạch & Khiên Tin Đỏ`, `📈 2. Biểu đồ Phân tích`, `📊 3. Báo cáo Giao dịch theo Mã`.
     - `http://127.0.0.1:8000/monthly` là trang **Kiểm toán Chiến lược Hàng tháng** (`monthly_audit.html`).
   - *Đề xuất sửa:* Cập nhật đúng đường dẫn 3 trang Web UI (`/`, `/support`, `/monthly`) và bổ sung hướng dẫn sử dụng nút **`👑 Kích hoạt Boss`** & **`🤖 AI Đánh giá đóng`** (chế độ tự động đóng vs chờ xác nhận thủ công trên UI).
3. **Dòng `124–138` (`Lệnh CLI Cập Nhật Tham Số & Kiểm Toán`):**
   - Bổ sung lệnh cập nhật chuẩn 3 tầng hiện hành qua MCP CLI (`radartrading_apply_verified_update`) và bổ sung đủ 4 subcommand của `tools/boss_review_harness.py` (`audit`, `payload`, `replay`, `refresh-external`).
4. **Dòng `161` (`5.2 Quy Tắc Kiểm Thử`):**
   - Đang ghi *"riêng 2 prompt Scheduled Automations định kỳ giữ nguyên quy tắc gọn nhẹ, không quét full test trong ca tự động"* → sửa lại khớp `AGENTS.md:135` (chỉ miễn cho ca ngày `04:00`; ca tháng khi có sửa code/cấu hình vẫn phải chạy đầy đủ test liên quan / full suite).

#### E. `docs/OPTIMIZATION.md`
1. **Dòng `32` & `33` (Bảng `1.2 Sàn / Trần SL, TP`):**
   - Dòng `32` (`BTCUSDc [B1 5m / B11 3m]`): thiếu **`B12 5m`** (cũng dùng đúng `SL [420..1000], TP [672..1750], RR=1.6`).
   - Dòng `33` (`XAUUSDc`): ghi `*(riêng X1, X4, X9, X10: SL [10..22], TP [15..34])*` — thiếu **`X11`** (cũng dùng đúng `SL [10..22], TP [15..34], RR=1.6`).
2. **Dòng `97` (`3.3 Thủ thuật 3`):**
   - Ví dụ ghi *"như gộp `L1, L4, L5, L7` trên `XAU 9m/45m/3h` thành `XAU X1`"* → nên thêm chữ `*(ví dụ lịch sử trước khi tách X1 Strong OB & X4 Breaker OB trên 5m/1h/4h)*` để người đọc không nhầm khung hiện tại của `X1` là `9m/45m/3h`.
3. **Dòng `138` (`Mục 5 — Kiểm chứng MarketContext`):**
   - Ghi chú rõ tập `XAUUSDc (L1, L2, X2–X4, X6–X8)` và `BTCUSDc (L1, B2–B10)` là *bằng chứng lịch sử tại thời điểm chốt bộ lọc MarketContext 60 ngày*.

#### F. `docs/SMC_CONCEPT.md`
1. **Dòng `5` (Mục tiêu đầu trang):** Danh sách mô hình chuyên biệt thiếu **`ICT Silver Bullet`** và **`ICT OTE + POI Confluence`**.
2. **Dòng `101` & `103` (Mục `6`):**
   - Tiêu đề đang viết `## 6. MÔ HÌNH ICT CHUYÊN BIỆT (ICT UNICORN & 2022 ICT MODEL)` và dòng `103` chỉ dẫn `find_unicorn_zones, find_ict_2022_zones cho các luồng X9, X10 và B11`, trong khi ngay dòng `107–108` bên dưới đã trình bày mục `3. ICT Silver Bullet (find_silver_bullet_zones — X11)` và `4. ICT OTE + POI Confluence (find_ote_confluence_zones — B12)`!
   - *Đề xuất sửa:* Đổi tiêu đề Mục 6 thành `## 6. BỘ MÔ HÌNH ICT CHUYÊN BIỆT (UNICORN, 2022 MODEL, SILVER BULLET & OTE CONFLUENCE)` và bổ sung `find_silver_bullet_zones`, `find_ote_confluence_zones` (`X11`, `B12`) vào câu dẫn dòng `103`.

#### G. `docs/WEEKLY_SMC_ROADMAP.md`
- **Dòng `19` (`X11`):** Ghi `Đã triển khai ủ PAPER` với `rr=1.6`; có thể bổ sung 1 dòng cập nhật ngắn ngày `28/12/2026` rằng `X11` đã được nâng cấp sang `tp_mode = "tiered_clear_path_dol"` (tăng hiệu suất trên cả 45d & 90d).

---

### 1.4. Rà soát `prompts/*.md`, `.agents/skills/**` & `.agents/rules/*.md`

| File & Số dòng | Vấn đề phát hiện | Đề xuất sửa chính xác |
| :--- | :--- | :--- |
| `prompts/monthly_strategy_audit.md:56` | Nhắc kiểm toán `BTC Same-Side SL Cooldown (BTC_SAME_SIDE_SL_COOLDOWN_HOURS trên Live MT5)` như cơ chế đang bật, dễ làm AI ca tháng hiểu lầm. | Ghi rõ `BTC_SAME_SIDE_SL_COOLDOWN_HOURS` hiện đang đặt `0.0` (tắt chủ đích theo kiến trúc 34 luồng độc lập), chỉ đánh giá lại nếu phát hiện chuỗi thua cộng hưởng cùng chiều bất thường trên BTC Live. |
| `prompts/monthly_strategy_audit.md:33` | Bước 1 mới đọc `detail --flow ALL --section boss` cho tín hiệu vào lệnh của Boss, chưa nhắc kiểm tra nhật ký AI đánh giá đóng lệnh mở (`data/boss_close_reviews.jsonl`) nếu trong tháng có lệnh đóng bởi `agy_ai`. | Thêm ghi chú đối chiếu nhanh hiệu quả các quyết định `CLOSE_NOW` / `HOLD_POSITION` trong `data/boss_close_reviews.jsonl` (nếu có phát sinh trong kỳ 30 ngày). |
| `prompts/AI_Signal_Review.md:364, 382–388` | Tổng điểm mẫu `26 + 17 + 12 + 16 + 15 = 86` khớp 100%, nhưng ở ví dụ `setup` (dòng `364` kết hợp `round_trip_cost: 0.35` ở dòng `193`): `entry=2498.4, sl=2495.8, tp=2506.5` cho `net_rr = (8.1 - 0.35) / (2.6 + 0.35) = 7.75 / 2.95 = 2.627` (`2.63`), trong khi JSON mẫu ghi `"net_rr": 2.64`. | Đổi `"net_rr": 2.63` ở dòng `364` để ví dụ mẫu khớp tuyệt đối 100% với công thức toán học ở Mục 3 (dòng `249–251`). |
| `prompts/AI_Position_Close_Review.md:1–251` | Prompt mới rất chặt chẽ, tổng điểm ví dụ mẫu `22 + 22 + 18 + 16 = 78` khớp 100% với `close_confidence_score: 78`. Không có lỗi logic. | Giữ nguyên; chỉ cần liên kết file này vào `README.md`, `ARCHITECTURE.md`, `AI_KNOWLEDGE_TRANSFER.md`, `OPERATION.md`. |
| `prompts/daily_ops_and_tuning.md:1–119` | Khớp 100% với pipeline `tuning_run.py`, `parity_drift_audit.py`, `daily_flow_promotion_audit.py`, `agent_bus.py` và `research_journal.py`. | Giữ nguyên. |
| `.agents/skills/parity-drift-auditor/SKILL.md:51` | Bảng `BT_ONLY_DATA_OR_GATE` vẫn liệt kê **`cooldown 4h BTC SL`** (hằng số cũ đã tắt về `0.0`). | Xóa cụm `cooldown 4h BTC SL,` hoặc ghi rõ `same_side_sl_cooldown_hours (nếu luồng có bật > 0)`. |
| `.agents/skills/quant-entry-optimizer/references/smc_entry_playbook.md:45–46, 62` | 1) Mục `GIVEBACK_OPPOSING_BARRIER` (dòng `45`) chỉ nhắc `min_opposing_htf_ob_room_r đang có trên B7` (thiếu `B2=0.87R, B4=0.60R, B9=0.80R, B10=1.0R`) và thiếu hẳn cơ chế **`tp_mode = "tiered_clear_path_dol"`**.<br>2) Dòng `62` chưa ghi `B11 (disp=0.79)` và chưa đánh dấu 7 luồng `tiered_clear_path_dol`. | Cập nhật dòng `45–46` bổ sung giải pháp `tp_mode = "tiered_clear_path_dol"` + danh sách `B2, B4, B7, B9, B10`; cập nhật dòng `62` cho `B11` và 7 luồng Tiered DOL. |
| `.agents/rules/testing-rules.md:13` | Ghi `09:00 day-01 Monthly Audit ... do NOT run full test sweeps during scheduled runs` — **trái ngược** với `AGENTS.md:135` và `prompts/monthly_strategy_audit.md:20, 80`. | Sửa dòng `13` thành: chỉ riêng `04:00 Daily Ops & Tuning` (`prompts/daily_ops_and_tuning.md`) không chạy full test suite; riêng `09:00 day-01 Monthly Audit` khi có sửa code/cấu hình bắt buộc chạy đầy đủ test liên quan / full test suite theo `AGENTS.md` Mục 4.1. |

---

### 1.5. Đề xuất Gọt Gọn Trùng Lặp Tài Liệu (DRY Documentation)

1. **Trùng lặp bảng danh mục 34 luồng ở 5 nơi:** Hiện tại chi tiết tham số từng luồng (`SL/TP`, `RR`, `disp`, `TF`, `Mode`) đang bị chép lặp tại `README.md:5-14`, `docs/AI_KNOWLEDGE_TRANSFER.md:43-77`, `docs/BA.md:23-31`, `docs/OPTIMIZATION.md:18-26`, và `smc_entry_playbook.md:55-70`. Mỗi lần R&D đổi 1 con số (như `B11 disp 0.55 -> 0.79` hay bật `Tiered DOL TP`) là các file lệch nhau.
   - **Đề xuất:** Chỉ giữ **bảng thông số chi tiết 34 luồng** tại `docs/AI_KNOWLEDGE_TRANSFER.md` Mục 2 (và nhắc lệnh `.venv\Scripts\python.exe tools/radartrading_mcp.py --cli radartrading_get_roster_ssot` làm nguồn sống); rút gọn phần liệt kê trong `README.md` và `docs/BA.md` về mức nhóm chiến lược + khung thời gian.
2. **Trùng lặp bảng ánh xạ Unit Test ở 3 nơi:** `AGENTS.md:155-195`, `docs/AI_KNOWLEDGE_TRANSFER.md:268-293`, `docs/OPERATION.md:163-175`.
   - **Đề xuất:** Cập nhật đầy đủ 100% tại `AGENTS.md` Mục `4.3` làm SSOT duy nhất; ở `AI_KNOWLEDGE_TRANSFER.md` và `OPERATION.md` xóa bảng lặp, chỉ dẫn trực tiếp về `AGENTS.md` Mục `4.3`.

---

## PHẦN 2. KIỂM TOÁN GIAO DIỆN UI (`app/templates/*.html`, `app/static/js/*.js`, `app/static/css/styles.css`)

### 2.1. Các Bug Logic & Hiển Thị Trên Giao Diện (`UI Bugs`)

#### 1. `[CRITICAL]` Hỏng giao diện cấu hình, bảng tham số và ẩn Bản đồ Thanh khoản trên `X5` & `E1` (`app/static/js/xau_app.js`)
- **Vị trí:**
  - Dòng `1511`: `const isSfp = flow.poi_kind === 'sfp_sweep';`
  - Dòng `1723`: `rows: flow.poi_kind === 'sfp_sweep' ? [ ... ]`
  - Dòng `1831`: `const isSweepFlow = activeFlow === 'L2' || (expFlow && ['sfp_sweep', 'liq_breakout', 'liq_flip_retest'].includes(expFlow.poi_kind));`
- **Nguyên nhân gốc:** Trong `configs/flows_seed.json` và `app/experimental_flows.py`, hai luồng SFP chủ lực **`X5` (`XAUUSDc`)** và **`E1` (`EURUSDc`)** có `poi_kind = "key_liquidity_sfp"` (khác với `X6` và `B8` là `"sfp_sweep"`). Trước đây `X5` và `E1` được vẽ bằng hàm `renderL2()`, nhưng sau khi hợp nhất 34 luồng sang `renderExperimental()` (`xau_app.js:2402`), cả 3 chỗ kiểm tra trên đều quên thêm `'key_liquidity_sfp'`!
- **Hậu quả thực tế trên trình duyệt:**
  1. Mở tab `X5` hoặc `E1`: Khu vực Cấu hình hiển thị nhầm các ô của `OB/FVG Retest` (`Biên độ xung lực`, `Đuổi giá tối đa`, `Thân nến phá cấu trúc tối đa`, `Tuổi thọ vùng`, `Cửa sổ chờ hồi`, `Đồng pha Setup == Macro`) thay vì các ô của SFP (`Điểm vùng thanh khoản tối thiểu`, `Độ xuyên tối thiểu/tối đa`, `Tỷ lệ râu/thân`, `Dung sai EQH`, `Ngược khung cấu trúc`, `Bỏ đỉnh/đáy khung lớn`).
  2. Bấm nút **`Lưu cấu hình X5 / E1`** sẽ gửi payload của OB/FVG lên `/api/flows/X5/config`!
  3. Hộp thông tin `2. Tham số Chiến lược đang dùng` hiển thị sai tham số.
  4. Thẻ **`🗺️ Bản đồ thanh khoản` (`#stageMapPlanCard`)** bị `display: none` trên cả `X5` lẫn `E1`!
- **Đề xuất sửa:**
  - Dòng `1511` & `1723`: Đổi thành `const isSfp = ['sfp_sweep', 'key_liquidity_sfp'].includes(flow.poi_kind);` (và bổ sung ô chỉnh `htf_bias_tf` / `max_setup_adx` nếu có cho `E1`).
  - Dòng `1831`: Đổi thành `['key_liquidity_sfp', 'sfp_sweep', 'liq_breakout', 'liq_flip_retest', 'ict_2022', 'silver_bullet'].includes(expFlow.poi_kind)` để các luồng quét thanh khoản đều xem được Map Plan trực quan.

#### 2. `[HIGH]` Thiếu nhánh Form Cấu hình cho `range_mean_reversion` (`B10`, `J1`) và thiếu thông tin đặc thù cho `X11`, `B12`, `X10`, `X9/B11`, `Tiered Clear-Path DOL TP` (`app/static/js/xau_app.js`)
- **Vị trí:** Dòng `1511–1616` (render HTML form), `1647–1707` (submit payload), `1720–1820` (render `infoGroups`).
- **Chi tiết lỗi:**
  - Với `B10` và `J1` (`poi_kind === "range_mean_reversion"`): dòng `1773` có nhánh hiển thị thông tin (`ADX Macro/Setup`, `Bollinger Bands`, `Giãn EMA21 Setup`, `Khiên 1D ADX`), nhưng ở form chỉnh sửa (dòng `1511–1616`) **hoàn toàn không có biến `isMeanRev`**! Khi mở `B10` hoặc `J1`, form cấu hình hiển thị nhầm các ô `Tuổi thọ vùng`, `Cửa sổ chờ hồi`, `Thân nến MSS` và `Phiên Âu–Mỹ` (trong khi `B10` chạy `asia_weekend_only = true`!).
  - Với `X11` (`silver_bullet`), `B12` (`ote_confluence`), `X10` (`ict_2022`), `X9/B11` (`unicorn`): rơi chung vào nhánh `else` mặc định; đặc biệt `X11` chạy theo 2 cửa sổ Killzone NY DST (`03:00–04:30 & 09:30–11:00 NY`) chứ không phải toàn bộ phiên Âu–Mỹ `13:00–03:00 VN`, nhưng hộp thông tin dòng `1804` vẫn in `Chỉ đánh phiên Âu–Mỹ (13:00–03:00 VN): Bật`.
  - Với **7 luồng `Tiered Clear-Path DOL TP` (`X2, X7, X10, X11, B2, B4, B6`)**: Hộp `3. Quản trị Rủi ro & Hằng số SL/TP` (dòng `1814–1825`) chưa hiển thị chế độ `Chế độ định giá TP` (`Tiered Clear-Path DOL (RR >= 1.22, Cap 1.90R)` vs `Legacy R:R + HTF Front-Run`), và hộp `2` chưa hiển thị `htf_bias_tf` (`X2=2h, G2=4h, O2=4h, E1=1d`) hay `min_opposing_htf_ob_room_r` (`B2=0.87R, B4=0.60R, B7=0.90R, B9=0.80R, B10=1.00R`).
- **Đề xuất sửa:** Thêm nhánh `isMeanRev` vào form cấu hình & payload lưu của `renderExperimental`, hiển thị đúng cửa sổ Killzone cho `silver_bullet`, và bổ sung dòng `Chế độ TP (tp_mode)`, `Khiên xu hướng HTF (htf_bias_tf)`, `Khoảng trống cản OB HTF (min_opposing_htf_ob_room_r)` vào `renderInfoGroups`.

#### 3. `[MEDIUM]` Lỗi Multi-Worker Boss ẩn dòng `AI ĐANG PHÂN TÍCH...` và lệch bộ đếm giây trên bảng Boss (`app/static/js/xau_app.js`)
- **Vị trí:** Dòng `2033`, `2075`, `2163`, `2292`, `2539`.
- **Chi tiết lỗi:**
  - `BossFlowManager` hỗ trợ chạy đa luồng (`bs.active_jobs` là mảng các job đang thực thi song song, trong đó `bs.active_job` chỉ là phần tử đầu tiên).
  - Ở bảng `bossCloseReviewsBody` (dòng `2204`), code đã duyệt đúng mảng `actList` (`bs.active_jobs`). Nhưng ngay bên dưới ở bảng `bossReviewsBody` (dòng `2292`), code lại chỉ kiểm tra đơn lẻ `if (actJob && actJob.job_kind !== 'close_review')`! Nếu worker 1 đang chấm `close_review` (`actJob.job_kind === 'close_review'`) và worker 2 đang chấm tín hiệu `trigger-boss`, dòng trạng thái đang chạy của worker 2 **bị biến mất** khỏi bảng `bossReviewsBody`.
  - Tương tự ở dòng `2539`: `const busy = Boolean(bs.active_job) || ...` nên đổi sang kiểm tra cả `(Array.isArray(bs.active_jobs) && bs.active_jobs.length > 0)`.
  - Ở bảng `bossOpenBody` (dòng `2163`): nút `⏳ AI chấm (${cJob.live_seconds}s)` thiếu thẻ `<span class="boss-live-timer" data-base-sec="...">` (khác với dòng `915`), khiến đồng hồ đếm giây trên tab Boss đứng yên 5 giây mới nhảy 1 lần thay vì nhảy mỗi 1 giây.

#### 4. `[MEDIUM]` Hardcode `4` chữ số thập phân cho giá Entry / Exit / SL / TP của Boss (`app/static/js/xau_app.js`)
- **Vị trí:** Dòng `2147–2148` (`bossHistoryBody`: `fmtNum(h.entry_price, 4)`, `fmtNum(h.exit_price, 4)`) và dòng `2173–2175` (`bossOpenBody`: `fmtNum(p.entry_price, 4)`, `fmtNum(p.stop_loss, 4)`, `fmtNum(p.take_profit, 4)`).
- **Hậu quả:** Vi phạm quy ước Bẫy #2 trong `AI_KNOWLEDGE_TRANSFER.md:189`: `XAUUSDc / BTCUSDc / USTECc` bị in thừa thành `2501.2000`, trong khi `EURUSDc / GBPUSDc` (`5` số lẻ) bị **cắt mất pipette thứ 5** (`1.08634 -> 1.0863`).
- **Đề xuất sửa:** Tạo hàm `symbolDigits(sym)` dùng chung trong `xau_app.js` (giống dòng `1841` và `app.js:146`) rồi gọi `fmtNum(price, symbolDigits(row.symbol))`.

#### 5. `[MEDIUM]` Chèn `innerHTML` chưa escape (Tiềm ẩn XSS khi dữ liệu JSON/Query chứa ký tự HTML) (`app/static/js/app.js` & `app/main.py`)
- **Vị trí 1 (`app/static/js/app.js:1418-1420`):**
  ```javascript
  drBar.innerHTML = dr.high
    ? `📐 <b>Dealing Range ${mLbl} (${sym}):</b> Đáy <code>${dr.low}</code> — Cân bằng (EQ) <code>${dr.equilibrium}</code> — Đỉnh <code>${dr.high}</code> &nbsp;|&nbsp; Bias ${mLbl}: <b>${dr.bias_4h || 'neutral'}</b> / ${sLbl}: <b>${dr.bias_1h || 'neutral'}</b> &nbsp;|&nbsp; 🎯 Ngưỡng L2 cơ sở: <b>&ge; ${minPoolSc}đ</b>`
    : `📐 <b>${sym}:</b> ...`;
  ```
  Toàn bộ các biến `mLbl, sym, dr.low, dr.equilibrium, dr.high, dr.bias_4h, sLbl, dr.bias_1h, minPoolSc` đọc từ `/api/plan` (`daily_liquidity_map.json`) đều nối thẳng vào `innerHTML` không bọc `escHtml(...)`.
- **Vị trí 2 (`app/main.py:1098-1102`):**
  `_render_remote_pin_login_html(error_msg)` nối thẳng `{error_msg}` vào f-string HTML mà không qua `html.escape(error_msg)` (hiện chỉ truyền hằng chuỗi nội bộ nhưng nên bọc `html.escape()` để an toàn tuyệt đối).
- *(Các chỗ `innerHTML` khác trong `xau_app.js` và `monthly_audit.js` đều đã bọc `esc(...)` / `escHtml(...)` tốt).*

#### 6. `[LOW]` Polling 15s trên trang `/support` không có khóa chống chồng Request (`app/static/js/app.js`)
- **Vị trí:** Dòng `2537–2543`.
- **Chi tiết:** `setInterval(..., 15000)` gọi `loadHeaderStatus()` và `loadSnapshot()` / `loadTradingReport()` / `loadPlanManager()` mà không có cờ `isPolling` (khác với `isFetching` trong `xau_app.js:2436`) và `apiRequest` (`app.js:187`) không gắn `AbortController` timeout. Nếu server bận nạp Parquet lớn khiến `/api/snapshot` mất `> 15s`, các request sẽ xếp chồng lên nhau.
- **Đề xuất sửa:** Thêm cờ `isSupportPolling` + `AbortController` timeout `12s` cho `apiRequest` trong `app.js`.

#### 7. `[LOW]` Nhãn HTML tĩnh SSR cũ trên `app/templates/xau_dashboard.html`
- **Vị trí:**
  - Dòng `868`: `<span class="brand-tag" id="brandTag">10 Luồng Độc Lập</span>` (số cũ thời XAU có 10 luồng `X1..X10`; nay XAU có **`11 Luồng Độc Lập`** `X1..X11`).
  - Dòng `904–1039`: Các nhãn phụ tĩnh ban đầu (`sub-X6`, `sub-X7`, `sub-X8`, `sub-B2`..`sub-B10`, `sub-E2`, `sub-E3`, `sub-O2` gắn cứng `Live MT5 • ...` và class `flow-dot live`) nhấp nháy ~200ms trước khi JS fetch `/api/flows` về ghi đè.
- **Đề xuất sửa:** Đổi dòng `868` thành `11 Luồng Độc Lập`, và đồng bộ trạng thái tĩnh ban đầu của các thẻ `flow-tab` theo `configs/flows_seed.json`.

---

### 2.2. Mã Nguồn UI Chết (`Dead JS / CSS / Duplicated SVG`)

1. **`~510` dòng JS chết hoàn toàn trong `app/static/js/xau_app.js`:**
   - Từ khi toàn bộ 34 luồng chuyển sang `renderExperimental(activeFlow, forceConfig)` tại dòng `2402`:
     - `canRedrawConfig(flowId)` (dòng `955–960`): **0 nơi gọi**.
     - `renderL1(forceConfig)` (dòng `962–1219` — 258 dòng, gọi `/api/paper/auto/l1-config`, `/api/paper/auto/timeframes`, `/api/l1-paper/positions/.../close`): **0 nơi gọi**.
     - `renderL2(forceConfig)` (dòng `1221–1457` — 237 dòng, gọi `/api/paper/auto/l2-config`, `/api/l2-paper/positions/.../close`): **0 nơi gọi**.
     - `flowFullTag(sym, slotNum)` (dòng `137–139`): chỉ được gọi bên trong `renderL1`/`renderL2` đã chết.
     - `flowSlotCode(sym, slotNum)` (dòng `122–135`, bên trong còn sót nhánh cũ `if (u.startsWith('USDJPY')) return 'J1'` ở `slotNum === 1`): chỉ còn 1 tham chiếu thừa tại dòng `408` (`f === 'L1' ? ...` nhưng `flowsForSymbol` không bao giờ trả `'L1'` hay `'L2'`).
     - `state.l1Status`, `state.autoStatus`, `state.l2Status` (dòng `154–156`): luôn bằng `null`, không bao giờ được gán giá trị.
     - Dòng `1831` trong `renderMapPlan()`: nhánh `activeFlow === 'L2'` không bao giờ xảy ra vì `ALL_FLOW_IDS` không có `'L2'`.
2. **`24` class CSS chết (~155 dòng) trong `app/static/css/styles.css`:**
   - Các class của giao diện Paper Trading cũ không còn xuất hiện trong bất kỳ file `.html` hay `.js` nào:
     - Dòng `141`: `.paper-success`
     - Dòng `157–158`: `.stat`, `.stat strong`
     - Dòng `187–188`, `195–196`: `.paper-card`, `.paper-toolbar`, `.paper-form`, `.paper-actions`, `.paper-auto`
     - Dòng `197–281`: Toàn bộ cụm `.flow-config-card` (`.l1`, `.l2`), `.flow-config-header`, `.flow-config-title`, `.flow-config-badge`, `.flow-config-groups`, `.flow-config-group`, `.flow-config-group-title`, `.flow-config-fields`, `.flow-config-footer`
     - Dòng `298–335`: `.paper-toggle`, `.paper-switch-track`, `.paper-switch-thumb`, `.paper-toggle-label`, `.paper-stats`, `.paper-error`, `.paper-table-wrap`
     - Dòng `395`: `.subtab-note`
3. **`~650` dòng SVG trang trí Tết (`tet-peach-tree-bg` & `tet-swallows-bg`) bị chép lặp nguyên khối ở 2–3 template:**
   - Khối `<svg class="tet-peach-tree-bg">...</svg>` + `<svg class="tet-swallows-bg">...</svg>` (~190 dòng/file) đang chép lặp ở cả `app/templates/xau_dashboard.html:1233-1420` và `app/templates/index.html:82-256` (cùng bộ CSS `.tet-peach-tree-bg`, `.tet-swallows-bg`, `.tet-lion-bg` lặp giữa `xau_dashboard.html:727-810` và `styles.css:410-498`). Có thể tách thành 1 partial HTML / file SVG tĩnh trong `app/static/img/` để giảm hơn 400 dòng HTML/CSS trùng lặp.

---

## PHẦN 3. KIỂM TOÁN DỌN DẸP KIẾN TRÚC (`AGENTS.md` MỤC 3.3) & PHÂN LOẠI AN TOÀN `scratch/`

### 3.1. Hằng số Fallback, Nhánh Code & Đồng bộ Phụ trợ (`app/`, `scripts/`, `tools/`)

1. **Lệch `DEFAULT_EXPERIMENTAL_FLOWS` (Tầng 3 Code Default) so với `configs/flows_seed.json` (Tầng 2 JSON Seed) trong `app/experimental_flows.py`:**
   - `T1`: Code default đang để `buffer_atr_mult=1.1, min_rsi_diff=4.0, buffer_cap_atr=1.25`, trong khi `flows_seed.json` là `buffer_atr_mult=0.85, min_rsi_diff=2.0, buffer_cap_atr=1.0`.
   - `G2`: Code default đang để `macro_tf="4h"`, trong khi `flows_seed.json` là `macro_tf="2h"` (kèm `htf_bias_tf="4h"`).
   - `X1, X5, B1, B9, E1`: Code default để `live_mode=False`, trong khi `flows_seed.json` là `live_mode=True`.
   - *Hệ quả:* Làm `config_sources` trong `radartrading_get_roster_ssot` báo chênh giữa `code_default` và `json_seed`/`sqlite_override`. Đề xuất đồng bộ `DEFAULT_EXPERIMENTAL_FLOWS` khớp 1:1 với `configs/flows_seed.json` (sau khi kiểm tra không ảnh hưởng unit test nào).
2. **Thiếu 3 trường trong `l2_map` của `app/bridge_api.py` (dòng `404–417`):**
   - Endpoint `POST /api/bridge/smc-params` cho phép cập nhật `l2_min_penetration_atr`, `l2_min_opposing_rr`, `l2_max_opposing_rr` vào bảng `paper_symbol_auto_state`, nhưng dict `l2_map` đồng bộ sang `ExperimentalFlowRunner` (`X5` / `E1`) lại quên ánh xạ 3 khóa này (`min_penetration_atr`, `min_opposing_rr`, `max_opposing_rr`)! Cần bổ sung đủ 3 khóa vào `l2_map`.
3. **Các hằng số / bảng / file fallback cũ (Phân loại giữ tương thích test vs dọn dẹp):**
   - `L1_PAPER_DB_PATH = "data/l1_paper_trading.sqlite3"` và `L2_PAPER_DB_PATH = "data/l2_paper_trading.sqlite3"` (`app/configs/strategy_constants.py:35-37`, `app/main.py:27-28, 1321`): Không còn tồn tại trên đĩa `data/` (mọi luồng đã dùng `data/<prefix>_<flow_id>_paper_trading.sqlite3`), chỉ còn làm giá trị fallback dự phòng trong `_slot_flow_status()` khi không truyền dict `db_paths`.
   - `configs/extra_flows_config.json` được tham chiếu fallback tại `app/effective_config.py:205`, `app/experimental_flows.py:215, 4758`, `scripts/research_journal.py:210`: File này không tồn tại trong `configs/`, nhưng nhánh `self.extra_config_path` khi `_use_db_config=False` đang được unit test `test_experimental_flows_5_isolated_paper_runners` kiểm tra (Bẫy #8 `AI_KNOWLEDGE_TRANSFER.md:195`) → **KHÔNG tự ý xóa nhánh `extra_config_path` nếu chưa cập nhật unit test đó**.
   - Bảng đơn `paper_auto_state (id=1)` trong `app/paper_store.py:373-441, 774, 970`: Đang giữ cho các unit test gọi `store.get_auto_state()` không truyền `symbol`.
   - Các tiền tố origin lịch sử `auto_l4..auto_l10, auto_u1, auto_u2, auto_scalp` trong `paper_store.py`, `routine_state.py:665-669`, `monthly_strategy_audit.py:214-218`, `backtest_live_parity.py:4861-4865`, `roster_ssot.py:40-44`: Đang đóng vai trò ánh xạ đọc lịch sử lệnh cũ trong SQLite → **nên giữ tương thích đọc**.
4. **Script debug lẻ trong `tools/` & Logic dọn báo cáo cũ trong `scripts/purge_old_data.py`:**
   - `tools/check_parquet.py` (25 dòng): Script chạy thẳng ở mức module (`root = Path('data/parquet_ticks')`, không có hàm `main()`, không có CLI args, không có unit test, không được nơi nào import). Đề xuất chuyển vào `scratch/` hoặc xóa bỏ (hoặc chuẩn hóa thành subcommand có test nếu muốn giữ).
   - `scripts/purge_old_data.py:125-132`: Hàm `purge_old_reports()` chỉ quét xóa `daily_report_*` (của module cũ `app/daily_reporter.py` đã bị xóa) và `trade_history_*`, nhưng chưa quét xóa các file `tuning_report_YYYY-MM-DD.md` quá hạn `report_days` (trong `reports/` hiện đang sinh ra mỗi ngày ~190 KB/file).
5. **Các file Python cũ còn sót comment `#` / docstring giải thích (Lưu ý theo `AGENTS.md` Mục 1):**
   - `scripts/shift_left_check.py --no-comments` chặn comment trên file sửa mới; hiện vẫn còn `14` file cũ từ các giai đoạn trước còn chứa comment giải thích tiếng Việt (không tính `# noqa` / `# type: ignore` / `# pragma: no cover`):
     - `app/configs/strategy_constants.py` (50 dòng `#`), `app/liquidity.py` (56 dòng `#`), `app/configs/symbol_profiles.py` (32 dòng `#`), `app/ingestion.py` (29 dòng `#`), `scripts/tuning_build_dataset.py` (18 dòng `#`), `scripts/tuning_report.py` (15 dòng `#`), `app/configs/macro_calendar_config.py` (11 dòng `#`), `app/configs/env_settings.py` (12 dòng `#`), `app/configs/symbol_specs.py` (7 dòng `#`), `app/smc_risk.py` (6 dòng `#`), `app/analyzer.py` (4 dòng `#`), `app/routine_state.py` (2 dòng `#`), `scripts/purge_old_data.py` (2 dòng `#` + 3 docstring; trong đó dòng `311` còn ghi tên luồng cũ `XAU L4..L10 / BTC B3..B7`), `app/bridge_api.py` (1 dòng `#`).
   - *Khuyến nghị:* Bất kỳ khi nào chạm sửa một trong các file trên ở Pha sau, nhớ dọn sạch luôn các dòng `#` cũ trong file đó để qua cổng `--no-comments`.

---

### 3.2. Danh sách File `.pyc` Mồ Côi, File Rỗng `0 KB` & Thư Mục Rỗng Cần Dọn Ngay

#### A. Bytecode `.pyc` mồ côi (File nguồn `.py` đã bị xóa nhưng `.pyc` vẫn nằm trong `__pycache__`)
1. `app/__pycache__/daily_reporter.cpython-311.pyc` *(mồ côi — `app/daily_reporter.py` đã xóa)*
2. `tools/__pycache__/task_queue.cpython-311.pyc` *(mồ côi — `tools/task_queue.py` đã xóa, thay bằng `tools/agent_bus.py`)*
3. `tests/__pycache__/test_task_queue.cpython-311.pyc` *(mồ côi — `tests/test_task_queue.py` đã xóa)*
4. `scratch/__pycache__/eval_live_morning.cpython-311.pyc` *(cache bytecode tạm trong `scratch/`)*

#### B. File rỗng `0.0 KB` & Thư mục rỗng lỗi thời ngoài `scratch/`
1. `requirements-dev.txt` (`0.0 KB` ở thư mục gốc — rỗng hoàn toàn, cấu hình lint nằm trong `pyproject.toml`).
2. `data/live_trading.sqlite3` (`0.0 KB` — file SQLite rỗng mồ côi; dịch vụ Live dùng `data/paper_trading.sqlite3`).
3. `data/trading.sqlite3` (`0.0 KB` — file SQLite rỗng mồ côi).
4. `data/parquet_ohlcv/` (`0 files` — thư mục rỗng lỗi thời; kho OHLCV thật là `data/ohlcv/` với 281 files).
5. `data/tuning_ohlcv/` (`0 files` — thư mục rỗng không sử dụng).

---

### 3.3. Phân Loại An Toàn 100% Thư Mục `scratch/` (Đối Chiếu `research_journal.jsonl` & `agent_bus`)

> **NGUYÊN TẮC AN TOÀN FAIL-CLOSED:** `scripts/research_journal.py` và `tools/agent_bus.py` kiểm tra sự tồn tại của các đường dẫn `artifacts` đã lưu trong `data/research/research_journal.jsonl` và `data/agent_bus/manifests_index.json`. **TUYỆT ĐỐI CẤM XÓA** bất kỳ thư mục/file nào thuộc **Nhóm A** dưới đây!

#### 🛡️ NHÓM A — BẮT BUỘC BẢO TOÀN TUYỆT ĐỐI (`DO NOT DELETE` — `22` Thư mục)

| STT | Đường dẫn trong `scratch/` | Dung lượng | Lý do Bảo toàn & Mã Nhật ký R&D / Hệ thống Tham chiếu |
| :-: | :--- | :---: | :--- |
| 1 | `scratch/ab_open_issues/` | `539.7 KB` | Tham chiếu bởi `rj_20261225T203757Z_2a0ebe` (`baseline/run_*.json`, `candidate/run_*.json`) |
| 2 | `scratch/b9_research/` | `1,084.1 KB` | Tham chiếu bởi `rj_20261223T231010Z_39e745` (`b9_parity_drift.md`, `post_sync_verify/`) |
| 3 | `scratch/btc_ob_stretch_rnd/` | `8,805.4 KB` | Tham chiếu bởi `rj_20261225T160811Z_d20003`, `rj_20261225T163337Z_86cbb2`, `rj_20261225T163341Z_9791ea` |
| 4 | `scratch/btc_research/` | `1,335,863.2 KB` | Tham chiếu bởi `rj_20261225T074706Z_247c92`, `4c8b1f`, `addf0c`, `6bcad1`, `18bcfa` *(Lưu ý: chỉ riêng các file JSON báo cáo + `post_sync_verify/run_20261225T074153Z_54f1ec06.json` được journal trỏ trực tiếp; các file mmap/grid phụ bên trong ~1.3 GB nếu muốn tỉa gọn phải giữ lại toàn bộ 5 file JSON mà 5 mục `rj_*` trên tham chiếu!)* |
| 5 | `scratch/deep_audit/` | `10.5 KB` | Tham chiếu bởi `rj_20261227T003057Z_71cac3` (`b11_b2_parity.json`) |
| 6 | `scratch/deep_opt/` | `934.5 KB` | Tham chiếu bởi `rj_20261223T231011Z_96a298` (`res_h1..h4_*.json`) |
| 7 | `scratch/deep_research_20261228/` | `~1,250 KB` | **Thư mục làm việc của phiên Deep Research hiện hành (`2026-12-28`)** — chứa `roster_ssot.json`, `docs_ui_cleanup_audit.md`, v.v. |
| 8 | `scratch/deep_research_32flows/` | `1,860.8 KB` | Tham chiếu bởi `rj_20261223T231010Z_60f6bd` (`autopsy_32flows.json`, `graduation_32flows.json`) |
| 9 | `scratch/deep_research_all_flows/` | `573.6 KB` | Tham chiếu bởi `rj_20261227T003742Z_04c720`, `ebb1be`, `469ea9`, `de8ead`, `8dc0a6` |
| 10 | `scratch/drift_audit_20261224/` | `116.8 KB` | Tham chiếu bởi `rj_20261224T124134Z_d47b57` |
| 11 | `scratch/e1_research/` | `572.4 KB` | Tham chiếu bởi `rj_20261223T231010Z_db1caa` |
| 12 | `scratch/exp_htf_wall_gate/` | `257.6 KB` | Tham chiếu bởi `rj_20261223T231012Z_07325a` |
| 13 | `scratch/graduation_x11_b12/` | `287.6 KB` | Tham chiếu bởi `rj_20261226T124030Z_565aa3` |
| 14 | `scratch/group1_sl_rnd/` | `5,870.8 KB` | Tham chiếu bởi `rj_20261228T102510Z_b9ed8e` (`group1_ablation_45d_90d_report.json`) |
| 15 | `scratch/o3_research/` | `8,601.2 KB` | Tham chiếu bởi `rj_20261223T231030Z_298c71` |
| 16 | `scratch/parity_audits/` | `4,673.4 KB` | Tham chiếu bởi `rj_20261224T211514Z_3ea638`, `addf0c`, `bac636`, `0a2ba4` **VÀ** `data/agent_bus/digest_latest.json` + `manifests_index.json` (`31` manifests) + `tools/parity_drift_audit.py` |
| 17 | `scratch/plateau_x4_x10/` | `14,545.5 KB` | Tham chiếu bởi `rj_20261223T231030Z_773477` |
| 18 | `scratch/seed_sync_20261224/` | `74.1 KB` | Tham chiếu bởi `rj_20261223T233034Z_afc0fa` |
| 19 | `scratch/sl_tp_structure_rnd/` | `7,579.3 KB` | Tham chiếu bởi `rj_20261228T081844Z_6f2422`, `2c0210`, `cdd2ec` (`Tiered Clear-Path DOL TP`) |
| 20 | `scratch/tournaments/` | `43,568.7 KB` | Tham chiếu bởi `rj_20261227T105842Z_42ea64`, `56f9bf`, `b1f25d`, `a80dc0`, `5ea2fb`, `8ef8f6` |
| 21 | `scratch/vector_mmap/` | `0.0 KB` | Thư mục cache mặc định của `RADAR_VECTOR_MMAP_DIR` (`.env template`, `scripts/purge_old_data.py`, `app/main.py`) |
| 22 | `scratch/week2_smc_rnd/`, `scratch/x1_opt/`, `scratch/xau_research/` | `15,343.7 KB` | Tham chiếu bởi `rj_20261226T095214Z_dc2f8c`..`5202f3` (`week2_smc_rnd`), `rj_20261223T231011Z_0e1ec2` (`x1_opt`), `rj_20261225T025432Z_0ffde9`..`d5fd7a` (`xau_research`) *(tổng cộng 24 thư mục gốc cần giữ nguyên)* |

*(Ghi chú chính xác: Tổng số thư mục con cần bảo toàn trong `scratch/` là **24 thư mục**: 22 thư mục có `JOURNAL_REFERENCED=True` + `scratch/deep_research_20261228/` + `scratch/vector_mmap/`).*

---

#### 🧹 NHÓM B — SCRIPT LẺ & THƯ MỤC TẠM MỒ CÔI KHÔNG ĐƯỢC THAM CHIẾU (`SAFE TO DELETE` — `9` Thư mục con & `58` File lẻ ở gốc `scratch/`)

1. **9 Thư mục tạm không có bất kỳ tham chiếu nào trong `research_journal.jsonl`, `agent_bus` hay `tests/` (`~4.27 MB`):**
   - `scratch/__pycache__/` (`16.0 KB`)
   - `scratch/agent_alpha/` (`2,000.1 KB`, 37 files nháp cũ)
   - `scratch/agent_beta/` (`134.8 KB`, 2 files nháp cũ)
   - `scratch/autopsy_runs/` (`672.6 KB`, 6 files chạy thử cũ)
   - `scratch/eval_live_flows/` (`269.1 KB`, 1 file)
   - `scratch/sweep_ob_exp/` (`434.3 KB`, 7 files)
   - `scratch/vector_parity_after/` (`150.2 KB`, 1 file)
   - `scratch/vector_parity_golden/` (`712.4 KB`, 5 files)
   - `scratch/weekly_smc_exp/` (`28.3 KB`, 2 files)

2. **58 File `.py` / `.json` nháp một lần nằm rời rạc ngay dưới gốc `scratch/` (0 tham chiếu trong `research_journal.jsonl` & `agent_bus`, tổng `~485 KB`):**
   - Nhóm script thử nghiệm A/B & tối ưu cũ: `ab_ob_room_filter.py`, `ab_pwh_pwl_audit.py`, `ab_smc_logic_audit.py`, `analyze_btc_1y.py`, `analyze_plateau_results.py`, `apply_b11_verified.py`, `apply_b7_verified.py`, `audit_l1_parity.py`, `b10_2step_test.py`, `b10_ab_sim.py`, `b10_redesign_test.py`, `b10_research.py`, `b10_xray.py`, `b1_analyze.py`, `b1_cooldown.py`, `b1_sweep.py`, `b1_sweep2.py`, `b4_ab_manifest.py`, `backtest_3_btc_candidates.py`, `backtest_b1_compare.py`, `backtest_btc_3m9m1h_compare.py`, `btc_summary.py`, `build_and_run_34flow_plateau.py`, `check_btc_triggers.py`, `check_market_regime.py`, `compare_45d_vs_97d_plateau.py`, `debug_bt_frames.py`, `diag_btc_b1.py`, `diag_btc_buy.py`, `diag_btc_history.py`, `diag_btc_sl_tp_28d.py`, `diag_x1_parity.py`, `diagnose_context_matrix.py`, `eval_live_morning.py`, `eval_mr_1y.py`, `eval_new_flows_1y.py`, `eval_new_flows_1y_part2.py`, `eval_plateau_winners.py`, `eval_xau_3m_9m_1h.py`, `exp_macro_bias_ab.py`, `exp_sl_drift_tuning_wf.py`, `inspect_b4.py`, `inspect_btc_state.py`, `inspect_live_db.py`, `inspect_recent_trades.py`, `inspect_xau_recent.py`, `market_context.py`, `opt_m4_ab.py`, `optimize_all_gates.py`, `optimize_b10_mr.py`, `optimize_b4.py`, `optimize_b6.py`, `optimize_market_context.py`, `patch_live_lifecycle.py`, `plateau_all_34_inspect.py`, `plateau_b10.py`, `print_btc_28d_autopsy.py`, `print_btc_sl_tp_plateau_28d.py`, `probe_45d_timing.py`, `regime_label.py`, `research_usdjpyc.py`, `research_usdjpyc_winners.py`, `run_btc_sl_tp_plateau_28d.py`, `run_plateau_97d_baseline.py`, `run_sharded_plateau_34flows.py`, `test_b10_mr.py`, `test_x1_live_engine.py`, `verify_btc_marginal_and_prior28d.py`, `verify_btc_no_hedge.py`, `verify_market_context.py`, `verify_optimized_context.py`, `verify_parity_fixes.py`.
   - Nhóm JSON lẻ không được journal tham chiếu: `b1_compare_results.json`, `btc_3m9m1h_compare_results.json`, `x1_365d_xray.json`.

---

## PHỤ LỤC: CHECKLIST THỰC THI ĐỀ XUẤT CHO PHA CHỐT CUỐI (SAU KHI ALPHA, BETA, GAMMA & PHA 3 HOÀN TẤT)

- [ ] **UI Fix 1 (`app/static/js/xau_app.js`):** Sửa `isSfp` bao gồm `'key_liquidity_sfp'` ở cả form cấu hình, bảng thông tin lẫn `renderMapPlan()` để khôi phục hoàn toàn UI + Map Plan cho `X5` và `E1`; thêm nhánh form cấu hình `isMeanRev` cho `B10, J1`; hiển thị `tp_mode` (`Tiered Clear-Path DOL TP`), `htf_bias_tf`, `min_opposing_htf_ob_room_r` và cửa sổ Killzone `X11`.
- [ ] **UI Fix 2 (`app/static/js/xau_app.js`, `app/static/js/app.js`, `app/templates/xau_dashboard.html`, `app/main.py`):** Duyệt `bs.active_jobs` trong `bossReviewsBody`, thêm `.boss-live-timer` vào `bossOpenBody`, dùng `symbolDigits(sym)` thay cho `fmtNum(..., 4)` trên bảng Boss, bọc `escHtml()` tại `app.js:1419` + `html.escape()` tại `app/main.py:1098`, thêm khóa `isSupportPolling` cho `setInterval` 15s ở `app.js:2537`, sửa `10 Luồng Độc Lập` → `11 Luồng Độc Lập` ở `xau_dashboard.html:868`, và xóa ~510 dòng JS chết (`renderL1`, `renderL2`, `canRedrawConfig`, `flowSlotCode`, `flowFullTag`) + 24 class CSS chết trong `styles.css`.
- [ ] **Config & Code Sync (`configs/symbol_plan_overrides.example.json`, `app/experimental_flows.py`, `app/bridge_api.py`, `tools/radartrading_mcp.py`):** Đổi `enable_daily_anchor` của `USTECc` & `USOILc` thành `false` trong `symbol_plan_overrides.example.json:42,49`; đồng bộ `DEFAULT_EXPERIMENTAL_FLOWS` khớp `configs/flows_seed.json`; thêm 3 khóa L2 còn thiếu vào `l2_map` của `bridge_api.py:404`; sửa chuỗi mô tả `"4 cổng A/B"` → `"5 cổng A/B"` trong `radartrading_mcp.py:149,172`.
- [ ] **Docs, Prompts, Skills & Rules Sync (`AGENTS.md`, `README.md`, `configs/README.md`, `docs/*.md`, `prompts/*.md`, `.agents/**`):** Tài liệu hóa đầy đủ `app/position_close_review.py` + `prompts/AI_Position_Close_Review.md` + `tools/boss_review_harness.py` + `boss_ops.py`/`file_io.py`; cập nhật bảng ánh xạ test Mục `4.3` trong `AGENTS.md` (và gọt bảng lặp ở `AI_KNOWLEDGE_TRANSFER.md` & `OPERATION.md`); sửa cột `Mode Seed`, `B11 disp=0.79` và nhãn `Tiered DOL TP` trong Master Flow Matrix; đồng bộ quy tắc chạy test ca tháng trong `.agents/rules/testing-rules.md:13`, `OPERATION.md:161`, `AI_KNOWLEDGE_TRANSFER.md:264`; xóa `cooldown 4h BTC SL` trong `parity-drift-auditor/SKILL.md:51`; nâng `OPERATION.md:3` lên `v4.5` và sửa hướng dẫn URL `/support`.
- [ ] **Safe Cleanup:** Xóa 4 file `.pyc` mồ côi, 3 file rỗng `0 KB` (`requirements-dev.txt`, `data/live_trading.sqlite3`, `data/trading.sqlite3`), 2 thư mục rỗng (`data/parquet_ohlcv/`, `data/tuning_ohlcv/`), dọn `tools/check_parquet.py` và các file/thư mục thuộc **Nhóm B** của `scratch/` (giữ nguyên 100% **24 thư mục Nhóm A** được `research_journal.jsonl` & `agent_bus` tham chiếu).

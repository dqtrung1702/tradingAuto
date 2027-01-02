# AGENTS.md

Quy tắc **bắt buộc** cho mọi trợ lý AI làm việc trong dự án (Antigravity, Cursor, Claude, Copilot...).

## 0. Tóm tắt quy trình

1. **Trước khi sửa** logic chiến lược, bộ lọc hoặc rủi ro: thẩm định cơ sở lý thuyết SMC/học thuật và backtest chứng minh hiệu quả (mục 2).
2. **Khi sửa:** giữ đúng kiến trúc và quy ước code (mục 1).
3. **Sau khi sửa:** đồng bộ và rà soát end-to-end (mục 3).
4. **Kiểm thử:** viết và chạy test đầy đủ mọi ngóc ngách, bao phủ toàn bộ file test liên quan và full suite khi chạm logic dùng chung — tuyệt đối không để lọt bug hay logic sai (mục 4).
5. **Kết thúc:** báo cáo kết quả (mục 5).

---

## 1. Kiến trúc và quy ước code

- Tập trung 100% vào **FastAPI WebApp** (`app/main.py`) và **Python CLI scripts** (`scripts/`).
- **Không viết comment hoặc giải thích trong code.**

---

## 2. Backtest-first: kiểm chứng trước, sửa code sau

**Phạm vi:** logic chiến lược, bộ lọc, khung thời gian, SL/TP, Break-Even, Trailing, quản trị rủi ro.

**Cấm** sửa trực tiếp vào `app/` hoặc SQLite khi chưa thẩm định cơ sở lý thuyết và chưa có số liệu kiểm chứng.

### 2.1. Kiểm định cơ sở lý thuyết học thuật & bản chất SMC (First-Principles Gate)

Trước khi thiết kế hoặc thêm **bất kỳ** bộ lọc (`filter`), chốt chặn (`gate`), hay điều kiện hủy vùng/mốc nào, bắt buộc rà soát đủ 4 điểm:

1. **Cơ chế vi cấu trúc thị trường (*Market Microstructure / Auction Market Theory*):** Chỉ rõ bộ lọc phản ánh hành vi dòng tiền tổ chức, hấp thụ thanh khoản hay bẫy giá nào. **Cấm** đặt ngưỡng/điều kiện cơ học chỉ để gọt bỏ vài lệnh thua trong quá khứ (*ad-hoc curve-fitting*) mà không có cơ sở học thuật.
2. **Đúng ngữ nghĩa SMC / ICT (`Wick` ≠ `Body Close`):**
   - Phân biệt rạch ròi giữa **Râu nến thăm dò / quét thanh khoản (`Wick Probe / Sweep / Rejection`)** và **Thân nến đóng cửa chấp nhận giá / phá cấu trúc (`Body Close / Acceptance / Invalidation`)**.
   - Không dùng râu nến đơn lẻ để xóa sổ mốc thanh khoản hoặc vùng POI khi chưa có thân nến đóng phá vỡ, trừ khi chứng minh được bằng lý thuyết và dữ liệu trên đúng khung thời gian đó.
3. **Không tạo điểm mù kỹ thuật giữa các điều kiện:** Kiểm tra trường hợp chuyển tiếp (ví dụ: nhịp nhử đầu tiên chưa đủ điều kiện vào lệnh nhưng lại vô hiệu hóa đáy/đỉnh cũ, trong khi đáy/đỉnh mới chưa đủ `swing_left` nến xác nhận — gây bỏ lỡ mô hình *Double-Sweep / Inducement*).
4. **Tính đối xứng & phân tách có kiểm soát:**
   - Đối xứng hợp lý giữa `BUY ↔ SELL` và tái sử dụng các hàm lõi trong `app/smc_strategy.py` ở những phần có thể dùng chung.
   - **Cho phép tách hành vi/tham số riêng theo từng mã** (`app/configs/symbol_profiles.py`) **hoặc từng luồng** (`configs/flows_seed.json`) khi đặc thù vi cấu trúc tài sản khác nhau và được chứng minh bằng số liệu backtest-first ưu tiên lợi nhuận/rủi ro, miễn là phải **đồng bộ 1:1** giữa runtime và `scripts/backtest_live_parity.py`.

### 2.2. Thử nghiệm trong `scratch/`

- Dựng script chạy trên **Backtest True Live-Parity** (Tick + Lifecycle 1:1).
- Khi chạy backtest lặp hoặc nhiều biến thể/luồng, ưu tiên dùng **`MmapBundle`** (`app/vector_core`, biến môi trường `RADAR_VECTOR_MMAP_DIR`) để nạp dữ liệu zero-copy và đảm bảo kết quả khớp 1:1 với đường nạp trực tiếp từ `data/ohlcv` + `data/parquet_ticks`.
- Lập bảng so sánh `Baseline (Trước)` và `Phương án đề xuất (Sau)`.
- Chỉ số bắt buộc: `Net R`, `PF`, `Win%`, `MaxDD`, `Saved SL` so với `Clipped Win`.

### 2.3. Kiểm định chống overfit

| Kiểm định | Yêu cầu |
| :--- | :--- |
| Cơ sở học thuật & SMC | Đạt đủ 4 tiêu chí mục `2.1` (không mâu thuẫn lý thuyết SMC / vi cấu trúc) |
| Walk-Forward | Ổn định giữa `Half-1` và `Half-2` |
| Tham số | Nằm trong vùng phẳng (`Plateau`) |
| Nhóm lệnh bị loại | `Rejected Expectancy < 0` |
| Kết hợp nhiều bộ lọc | Từng bộ lọc có đóng góp biên (`Marginal Value`) dương |

Không giữ bộ lọc phụ cắt nhầm lệnh thắng mà không giảm Drawdown, và không áp dụng bộ lọc thiếu cơ sở lý thuyết dù số liệu mẫu ngắn hạn có vẻ dương.

### 2.4. Trung thực và sai lệch Backtest ↔ Live

- **Mọi sai lệch** giữa backtest và live đều phải tìm nguyên nhân gốc và báo cáo, dù nhỏ. Chưa tìm ra thì ghi rõ là chưa xác định.
- **Cấm look-ahead:** chỉ dùng dữ liệu đã có tại thời điểm ra quyết định, không dùng nến chưa đóng như nến đã đóng.
- **Cấm gian lận kết quả:** không loại lệnh thua, chọn lọc giai đoạn đẹp hoặc chỉnh backtest cho khớp kỳ vọng.
- **Cấm giấu lỗi:** lỗi phát hiện trong code, dữ liệu hoặc kết quả đã báo trước đó phải được báo lại ngay, kèm mức ảnh hưởng.
- Kết quả có look-ahead hoặc sai lệch ảnh hưởng đến kết luận thì **không được dùng** để áp dụng thay đổi.

### 2.5. Quyết định

- **Thắng rõ ràng:** áp dụng vào `app/` và SQLite.
- **Số liệu âm hoặc đánh đổi bất lợi:** báo cáo bảng so sánh để người dùng quyết định, giữ nguyên code.

### 2.6. Nhật ký R&D bắt buộc (nguồn thẩm định cho Daily Ops & Monthly Audit)

- **Mọi** phiên R&D, kiểm định sâu, quét plateau, walk-forward, autopsy, tournament, A/B, kiểm định rollback, điều tra parity hoặc đổi cấu hình thủ công (kể cả Timeframe) đều phải kết thúc bằng 1 mục nhật ký — **kể cả khi kết quả `REJECTED` / `INCONCLUSIVE`** (giả thuyết thất bại cũng là bằng chứng).
- Lệnh ghi (fail-closed: flow phải tồn tại trong `configs/flows_seed.json`, artifact phải tồn tại, `ADOPTED` bắt buộc `--params-proven`):

```powershell
.venv\Scripts\python.exe scripts/research_journal.py add --kind <rnd|deep_audit|plateau|walk_forward|autopsy|tournament|ab_test|rollback_test|parity_investigation|config_change> --flows <X5,X7|ALL> --title "..." --hypothesis "..." --params-tested "..." --verdict <ADOPTED|REJECTED|INCONCLUSIVE|IN_PROGRESS|MONITOR> [--params-proven "..."] [--applied] [--metrics '<JSON Baseline vs Đề xuất>'] [--artifacts scratch/...] [--review-after-days 14] --summary "..."
```

- Lưu trữ: `data/research/research_journal.jsonl` (SSOT cho AI đọc) + bản đọc `reports/research_journal.md`. Tra cứu: `scripts/research_journal.py query --flows <...> --days 30 [--format json]`.
- **Ảnh chụp cấu hình chốt:** lệnh `add` tự chụp cấu hình hiệu lực runtime (`app/effective_config.py`: SQLite override + seed; fallback `configs/flows_seed.json` kèm lý do degraded) của các luồng liên quan vào `config_snapshot` + `config_hash` (bỏ qua khóa vận hành `enabled`, `live_mode`, `db_path`, `name`, `initial_balance`), kèm `config_before` / `config_changed_keys` so với snapshot gần nhất. Nhật ký chỉ là bằng chứng lịch sử — SSOT cấu hình vẫn là SQLite + `configs/flows_seed.json`. Ghi mục `add` **sau khi** áp dụng cấu hình để snapshot phản ánh đúng trạng thái đã chốt; dùng `--no-config-snapshot` khi backfill nghiên cứu cũ.
- **Kiểm tra lệch:** `scripts/research_journal.py drift [--flows ...] [--format json] [--strict]` so cấu hình hiện hành với snapshot mục neo (ưu tiên `ADOPTED` gần nhất) → `MATCH` / `DRIFTED` (kèm khóa lệch) / `NO_SNAPSHOT` / `NO_ENTRY`. Mọi `DRIFTED` chưa có mục nhật ký giải thích là thay đổi không được ghi nhận và phải báo cáo.
- Hook `Stop` trong `tools/agent_hooks.py` tự nhắc nếu lượt làm việc có ghi file trong `scratch/` hoặc chạy `scripts/backtest_live_parity.py`, tournament, autopsy, A/B mà chưa gọi `research_journal.py add`.

---

## 3. Đồng bộ và rà soát sau thay đổi

Áp dụng cho **mọi** lần cập nhật tính năng, optimize, thêm/bớt luồng giao dịch, đổi logic chiến lược hoặc rủi ro. Phải hoàn thành đủ 3 bước trước khi kết thúc công việc.

### 3.1. Đồng bộ Live ↔ Backtest 1:1

**Nguồn runtime:**

- `app/smc_auto.py`, `app/experimental_flows.py`, `app/smc_strategy.py`, `app/smc_risk.py`
- `app/configs/*`, `configs/flows_seed.json`

**Đích:** `scripts/backtest_live_parity.py`

**Nội dung:** tín hiệu, bộ lọc, ngữ cảnh thị trường (`MarketContext`), khung thời gian, cơ chế vào lệnh, SL/TP, Break-Even, Partial Close, Defensive Lock, Trailing SL, khiên bảo vệ. Không để lệch logic giữa Live và Backtest.

### 3.2. Rà soát các Routine & Scheduled Automations

| Automation / Routine | Lịch chạy | File cần kiểm tra | Điểm cần đảm bảo |
| :--- | :--- | :--- | :--- |
| Daily Ops: Kiểm toán Parity 24h, Tinh chỉnh SMC & Cổng `Paper ⇄ Live` | `04:00` hàng ngày | `prompts/daily_ops_and_tuning.md`, `tools/parity_drift_audit.py`, `scripts/tuning_*.py` (`backfill`, `build_dataset`, `report`, `common`, `run`), `scripts/update_smc_params.py`, `scripts/daily_flow_promotion_audit.py`, `scripts/research_journal.py`, `tools/agent_bus.py` | Kéo đủ khung nến, kiểm toán Parity `Backtest ↔ Live` 24h trước khi đổi tham số, chấm điểm đúng logic hiện hành, chấm cổng `Paper ⇄ Live` 100% Read-Only, không xóa nhầm kho dữ liệu |
| Bản đồ Key Liquidity & Khiên Tin Đỏ Nội tại | Tự động `XX:00:05 UTC` hàng giờ trong `app/main.py` | `app/main.py`, `app/plan_api.py`, `app/econ_calendar.py`, `app/liquidity_context.py`, `scripts/build_daily_liquidity_map.py` | Khớp với logic hiện hành, bảo toàn mốc ghim thủ công và các sự kiện chưa hết hạn trong `today_events.json` |
| Kiểm toán chiến lược hàng tháng & R&D | `09:00` ngày `01` hàng tháng | `prompts/monthly_strategy_audit.md`, `scripts/monthly_strategy_audit.py` | Bao phủ đủ `origin` của mọi luồng đang chạy; mọi cập nhật sau kiểm toán tuân thủ Backtest-first, đồng bộ `1:1` và kiểm thử đầy đủ |

### 3.3. Dọn dẹp phần liên quan

**Rà soát:**

- **Luồng phụ trợ:** `app/notifier.py`, `app/bridge_api.py`, `app/plan_api.py`, `app/paper_store.py`, `app/paper_api.py`, `app/live_trading.py`, `scripts/purge_old_data.py`
- **UI:** `app/templates/*.html`, `app/static/js/*.js`
- **Tài liệu:** `README.md`, `.env template`, `configs/README.md`, `docs/*.md`

**Tìm:** hằng số fallback, nhánh code, bảng/cột DB, thư mục dữ liệu, tài liệu bị thừa, lỗi thời hoặc không còn hợp kiến trúc.

**Xử lý:** báo cáo rõ, đánh dấu và loại bỏ gọn gàng.

### 3.4. Bản đồ Điều phối Đa-Agent & Vòng đời Sự kiện (`tools/agent_bus.py`)

Mọi phiên tự động hóa định kỳ và phiên R&D đa-agent đều giao tiếp qua **Agent Bus** (`L0 Digest → L1 Flow Card → L2 Detail`) và đóng vòng bằng bằng chứng trong `research_journal.jsonl`:

| Sự kiện / Cờ trên Bus | Nguồn phát sinh | Agent / Skill xử lý | Hành động & Cổng bằng chứng đóng khóa |
| :--- | :--- | :--- | :--- |
| `PARITY_LOGIC_ALERT` + `PARITY_LOCKED` / `LIFECYCLE_DRIFT` | Ca ngày `04:00` (`parity_drift_audit.py`) → `agent_bus.py build` | Skill `parity-drift-auditor` | `task claim --kind parity_investigation --agent parity-auditor` → đối chiếu `app/ ↔ backtest_live_parity.py` → `research_journal.py add --kind parity_investigation` → `task complete --agent parity-auditor` → chạy lại parity/build (hạ cờ xuống `PARITY_RESOLVED_PENDING_REAUDIT` hoặc xóa sạch) |
| `DEMOTE_CANDIDATE` / `CREEPING_SL` / `LOW_SAMPLE_BLEED` | Ca ngày `04:00` (`daily_flow_promotion_audit.py` / `tuning_run.py`) | Skill `quant-entry-optimizer` / `quant-mathematician` | `task claim --kind <autopsy\|tournament> --agent quant-optimizer` (cấm tối ưu khi còn `PARITY_LOCKED`) → X-Quang `entry_autopsy.py` → A/B + Plateau 5 cổng trong `scratch/` → `research_journal.py add` (mọi kết cục kể cả `REJECTED`) → `task complete --agent quant-optimizer` |
| `CONFIG_DRIFTED` / `REVIEW_DUE` | `research_journal.py drift` / mục `ADOPTED` đến hạn review | `quant-entry-optimizer` / `bot-coder` | Kiểm toán Trước ↔ Sau (`rollback_test` hoặc `config_change`), đồng bộ 3 tầng qua MCP `radartrading_apply_verified_update` (tự động rebuild digest) → ghi `research_journal.py add` chốt `config_hash` → `task complete` |
| Đề xuất R&D / Kiến trúc tháng | Ca tháng `09:00` ngày `01` (`monthly_strategy_audit.py` + `prompts/monthly_strategy_audit.md`) | `strategy-scout` → `quant-mathematician` → `bot-coder` → `code-reviewer` → `qa-tester` | Ca tháng kiểm toán 30 ngày → kiểm chứng Backtest-first & xử lý trực tiếp (đồng bộ `1:1`, 0 comment, full test liên quan + `research_journal.py add`) hoặc đẩy `agent_bus.py task add` với mục cần theo dõi thêm |

---

## 4. Kiểm thử

### 4.1. Nguyên tắc

- **Đầy đủ, vét cạn mọi ngóc ngách — không giới hạn thời gian chạy test (không áp trần 5s/10s):** Không vì muốn test chạy nhanh mà cắt bớt kịch bản hoặc dừng test giữa chừng. Test phải phủ kín luồng chính, giá trị biên (`boundary`), trạng thái chuyển tiếp, dữ liệu rỗng/lỗi (`fail-closed`), tính đối xứng `BUY ↔ SELL`, chống `look-ahead`, cô lập đa mã/đa luồng và đồng bộ `Live ↔ Paper ↔ Backtest`. Tuyệt đối không để lọt bug hay logic sai.
- **Bắt buộc có test khóa chặt mọi thay đổi và bug fix:** Khi thêm/sửa logic hoặc vá lỗi, phải bổ sung unit test / regression test kiểm chứng triệt để cả nhánh đúng lẫn nhánh chặn/lỗi.
- **Phạm vi chạy test khi phát triển / sửa code:**
  - Chạy **đầy đủ tất cả các file test liên quan** tới module vừa sửa (tra cứu bảng `4.3`).
  - Khi sửa **logic dùng chung hoặc lõi hệ thống** (`app/configs/*`, `app/smc_strategy.py`, `app/smc_risk.py`, `app/smc_auto.py`, `app/experimental_flows.py`, `app/live_trading.py`, `app/paper_store.py`, `app/liquidity_context.py`, `scripts/backtest_live_parity.py`...) hoặc thay đổi có nguy cơ ảnh hưởng chéo, **chạy toàn bộ các file test bị ảnh hưởng hoặc quét full test suite** để đảm bảo không lọt lỗi hồi quy chéo.
  - *(Riêng ca vận hành định kỳ hàng ngày trong `prompts/daily_ops_and_tuning.md`: giữ nguyên quy tắc vận hành gọn nhẹ, không quét full test suite trong ca chạy tự động hàng ngày; riêng ca tháng khi có sửa code/cấu hình vẫn chạy đầy đủ test liên quan / full test suite theo quy tắc trên).*
- **Lint & Shift Left trước khi chạy test / commit:** Sau khi sửa code Python, luôn chạy `scripts/shift_left_check.py --quick` (chuẩn `pyproject.toml`) và kiểm tra strict (`--extend-select F401,F841,F811,B023`) trên các file vừa sửa để chặn sớm lỗi cú pháp, undefined name, import/biến thừa.
- Báo cáo rõ các bộ test đã chạy và kết quả kiểm chứng.

### 4.2. Lệnh chạy

```powershell
.venv\Scripts\python.exe scripts\shift_left_check.py --quick

.venv\Scripts\python.exe scripts\shift_left_check.py --no-comments <file_vua_sua>

.venv\Scripts\ruff.exe check --extend-select F401,F841,F811,B023 <file_vua_sua>

.venv\Scripts\python.exe -m unittest tests/<file_test_1> tests/<file_test_2>

.venv\Scripts\python.exe -m unittest discover -s tests -p "test_*.py"
```

### 4.3. Bảng ánh xạ module → test chính

| Module vừa sửa | `<file_test>` |
| :--- | :--- |
| **Chiến lược & rủi ro** | |
| `app/smc_strategy.py` | `test_smc_strategy.py`, `test_market_context.py`, `test_week2_silver_bullet_and_ote.py` |
| `app/smc_risk.py`, logic SL/TP/Risk trong `app/smc_auto.py` | `test_smc_risk.py` |
| `SMCAutoManager` / cô lập đa mã trong `app/smc_auto.py`, `app/experimental_flows.py` | `test_symbol_isolation.py`, `test_experimental_flows_new.py`, `test_week2_silver_bullet_and_ote.py`, `test_tiered_dol_tp.py`, `test_cross_audit_core.py` |
| `app/indicators.py` | `test_indicators.py` |
| `app/lifecycle_contract.py`, `app/sl_drift.py` | `test_lifecycle_contract.py`, `test_sl_drift.py` |
| `app/vector_core/*` | `test_vector_market_tensor.py`, `test_vector_feature_bank.py`, `test_vector_ledger_and_excursion.py`, `test_mmap_cleanup.py` |
| **Thanh khoản & dữ liệu** | |
| `app/liquidity.py` | `test_liquidity.py` |
| `app/liquidity_context.py`, `scripts/build_daily_liquidity_map.py` | `test_liquidity_context.py`, `test_tiered_dol_tp.py` |
| `app/smc_data_quality.py` | `test_smc_data_quality.py` |
| `app/ohlcv_store.py`, `app/parquet_store.py` | `test_ohlcv_store.py`, `test_infra_fixes.py` |
| **Giao dịch & cấu hình** | |
| `app/effective_config.py`, `app/flow_storage_identity.py` | `test_effective_config.py`, `test_unified_flows.py`, `test_cross_audit_infra.py` |
| `app/live_trading.py` | `test_live_trading.py`, `test_cross_audit_infra.py` |
| `app/paper_trading.py`, `app/paper_api.py` | `test_paper_trading.py`, `test_paper_partial_lifecycle.py` |
| `app/paper_store.py` | `test_paper_store.py`, `test_cross_audit_infra.py` |
| `app/boss_flow.py`, `app/llm_audit.py`, `app/position_close_review.py` | `test_boss_flow.py`, `test_position_close_review.py` |
| **API, báo cáo & thông báo** | |
| `app/bridge_api.py`, `app/plan_api.py`, `app/econ_calendar.py` | `test_bridge_and_calendar.py` |
| `app/trading_report.py` | `test_trading_report.py` |
| `app/notifier.py` | `test_notifier.py` |
| **Tuning, replay & MCP Ops** | |
| `app/tuning_journal.py` | `test_tuning_journal.py` |
| `scripts/tuning_*.py`, `scripts/update_smc_params.py`, `scripts/daily_flow_promotion_audit.py` | `test_tuning_pipeline.py` |
| `scripts/portfolio_replay.py`, `scripts/backtest_live_parity.py` (Portfolio Replay, Look-Ahead & Parity) | `test_portfolio_replay.py`, `test_backtest_lookahead_and_parity.py`, `test_tiered_dol_tp.py` |
| `tools/parity_drift_audit.py` | `test_parity_drift_audit.py` |
| `scripts/research_journal.py` | `test_research_journal.py` |
| `tools/radartrading_ops/*`, `tools/radartrading_mcp.py`, `tools/quant_tournament_harness.py`, `tools/agent_hooks.py`, `scripts/shift_left_check.py`, `.agents/skills/quant-entry-optimizer/scripts/*` | `test_radartrading_ops.py`, `test_radartrading_mcp.py`, `test_quant_tournament_harness.py`, `test_agent_hooks.py`, `test_shift_left_check.py`, `test_quant_entry_optimizer_tools.py`, `test_anti_hunt_forensics.py` |
| `tools/agent_bus.py`, `app/config_ledger.py` (Agent Bus: digest, flow card, `manifests_index` cache, boss scorecard, sổ cái cấu hình PIT, khóa parity) | `test_agent_bus.py`, `test_parity_drift_audit.py`, `test_radartrading_mcp.py` |
| **Regression, Cross-Audit & Wave Verification Suites** | `test_wave3_core_parity_fixes.py`, `test_wave3_infra_exec_fixes.py`, `test_wave3_ops_tools_fixes.py`, `test_wave3_cross_qa_verification.py`, `test_wave2_core_infra_fixes.py`, `test_wave2_ops_tuning_fixes.py`, `test_wave2_cross_qa_verification.py`, `test_audit_wave_alpha.py`, `test_audit_wave_beta.py`, `test_audit_wave_gamma.py`, `test_cross_audit_alpha.py`, `test_cross_audit_beta.py`, `test_cross_audit_core.py`, `test_cross_audit_infra.py`, `test_deep_audit_fixes.py`, `test_hidden_bug_fixes.py`, `test_coordination_and_bug_fixes.py`, `test_coordinator_patch_fixes.py`, `test_subagent_alpha_audit.py`, `test_subagent_beta_audit.py`, `test_subagent_core_fixes.py`, `test_subagent_infra_fixes.py`, `test_subagent_cross_alpha_on_beta.py`, `test_subagent_cross_beta_on_alpha.py` |

---

## 5. Báo cáo cuối công việc

Trước khi kết thúc, báo cáo ngắn gọn:

- **File đã sửa** và thay đổi chính.
- **Test đã chạy** và kết quả.
- **Cơ sở lý thuyết SMC / học thuật** và **bảng backtest** `Baseline` so với `Đề xuất` (nếu thuộc phạm vi mục 2).
- **Phần chưa kiểm chứng**, rủi ro còn lại hoặc việc cần người dùng quyết định.
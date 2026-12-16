# KẾ HOẠCH TRIỂN KHAI AGENT HARNESS & LOCAL MCP SERVER (`RadarTrading 24 Flows`)

Tài liệu đặc tả kỹ thuật và phân rã công việc tuần tự (**5 Sub-Agent Sessions: `Session 1 ➔ Session 5`**) để tích hợp **Local MCP Server (`radartrading-ops-mcp`)** và **Bộ 3 Agent Harness** (Governance Hooks, Parity Drift Auditor, Multi-Agent Quant Tournament) vào hệ thống `tradingAuto`.

---

## Giao thức Nhận & Chốt Việc Tự Động Cho Mọi Model (`tools/task_queue.py`)

Bạn có thể mở phiên chat với **bất kỳ model nào** (Claude, Gemini, Hydrogen...) và chỉ cần dán **đúng 1 câu lệnh duy nhất** dưới đây:

> `Đọc AGENTS.md và docs/HARNESS_MCP_PLAN.md, sau đó chạy .venv\Scripts\python.exe tools/task_queue.py claim để nhận đúng 1 task khả dụng tiếp theo, triển khai trọn vẹn task đó và chốt bàn giao bằng tools/task_queue.py complete.`

### Quy tắc bắt buộc cho Model thực thi (Không tự ý sửa tay trạng thái!)
1. **Bước 1 — Nhận việc nguyên tử (`claim`):**
   ```powershell
   .venv\Scripts\python.exe tools/task_queue.py claim --agent "<ten_model_hoac_session>"
   ```
   - Lệnh này dùng khóa file nguyên tử trên `docs/harness_tasks_state.json`, kiểm tra đồ thị phụ thuộc (`S1` xong mới mở `S2, S3, S4`; cả `S2, S3, S4` xong mới mở `S5`), cấp đúng **1 task `PENDING` hợp lệ** và khóa ngay sang `IN_PROGRESS` để phiên khác vào sau không bao giờ nhận trùng.
   - Nếu lệnh trả về `BLOCKED_BY_IN_PROGRESS` (exit code `3`) hoặc `ALL_DONE`: **dừng lại ngay và báo cho người dùng**, tuyệt đối không làm tràn sang task chưa mở khóa.
2. **Bước 2 — Triển khai đúng phạm vi file sở hữu của task vừa `claim`:**
   - Chỉ tạo/sửa các file được giao trong mục tương ứng (`SESSION 1..5`), tuân thủ nghiêm ngặt Mục 0 bên dưới.
3. **Bước 3 — Chốt bàn giao qua Trọng tài Tự động (`complete`):**
   ```powershell
   .venv\Scripts\python.exe tools/task_queue.py complete --task <S1|S2|S3|S4|S5> --note "<tóm tắt ngắn kết quả>"
   ```
   - **Cấm sửa tay** `docs/harness_tasks_state.json` hay tích `[x]` thủ công vào file Markdown này.
   - `task_queue.py complete` sẽ tự động kiểm tra đủ 3 cổng cứng: **(a)** đủ toàn bộ file đầu ra hợp lệ, **(b)** quét `tokenize + ast` xác nhận **0 `# comment` và 0 docstring** trong code Python, **(c)** tự chạy `unittest` của task đạt `exit_code == 0` và `tests_ran >= 1`. Chỉ khi vượt đủ 3 cổng, hệ thống mới chuyển task sang `DONE`, mở khóa task kế tiếp và tự động cập nhật bảng tiến độ cuối file này.
4. **Lệnh tra cứu & cứu hộ cho Người dùng (khi 1 phiên bị tắt ngang giữa chừng):**
   - Xem bảng tiến độ: `.venv\Scripts\python.exe tools/task_queue.py status`
   - Thu hồi task bị treo để giao cho model khác: `.venv\Scripts\python.exe tools/task_queue.py reclaim --task <ID>` (hoặc `--stale-minutes 90`).

---

## 0. Nguyên tắc Kiến trúc & Hiến pháp Bất biến (Mọi Sub-Agent Bắt Buộc Tuân Thủ)

1. **Cách ly tuyệt đối đường khớp lệnh Runtime (`100% Zero Hot-Path Interference`):**
   - **CẤM** import, gọi hoặc chèn bất kỳ logic MCP, Hook hay LLM nào vào luồng khớp lệnh trực tiếp (`app/main.py`, `app/smc_auto.py`, `app/experimental_flows.py`, `app/live_trading.py`, `app/smc_strategy.py`, `app/smc_risk.py`).
   - Toàn bộ hệ thống Harness & MCP hoạt động ở **Control, Observability & Research Plane** (`tools/`, `.agents/`, `tests/`).
2. **Quy ước Code theo [AGENTS.md](../AGENTS.md) Mục 1:**
   - **Tuyệt đối không viết `# comment` hoặc `"""docstring"""`** trong bất kỳ file `.py` nào được tạo mới hoặc chỉnh sửa (kể cả trong `tools/`, `tests/`, `scratch/`).
3. **Không cài đặt thêm thư viện ngoài (`Zero External PyPI Dependency`):**
   - Chỉ sử dụng Python 3.11 Standard Library và các gói đã có sẵn trong `.venv` (`pydantic`, `pandas`, `numpy`, `pyarrow`, `fastapi`, `httpx`). Không cài `mcp` hay `fastmcp` từ PyPI để đảm bảo chạy 100% offline trong Terminal Sandbox.
4. **An toàn Dữ liệu Thật khi Kiểm thử:**
   - Mọi unit test phải tạo dữ liệu giả lập trong `tempfile.TemporaryDirectory()`. Tuyệt đối không ghi đè, xóa hay làm bẩn `data/*.sqlite3`, `configs/*.json` hoặc `data/parquet_*` trong quá trình chạy test.
5. **Giao thức Bàn giao giữa các Sub-Agent Session:**
   - Các Session chạy **tuần tự `1 ➔ 2 ➔ 3 ➔ 4 ➔ 5`**.
   - Trước khi kết thúc ca, mỗi Sub-Agent bắt buộc:
     1. Quét kiểm tra 0 comment/docstring trên mọi file `.py` vừa viết.
     2. Chạy pass `100%` bộ unit test của Session đó + các Session trước.
     3. Chạy `.venv\Scripts\python.exe tools/task_queue.py complete --task <ID> --note "..."` để trọng tài tự động nghiệm thu, khóa `DONE` vào `docs/harness_tasks_state.json` và đồng bộ bảng tiến độ cuối file này.

---

## Tổng quan Chuỗi Phụ thuộc & Phân quyền Sở hữu File

```mermaid
flowchart LR
    S1["Session 1: Core Ops & SSOT Library\n(tools/radartrading_ops/*)"] --> S2["Session 2: Stdio MCP Server & Plugin\n(tools/radartrading_mcp.py, .agents/plugins/*)"]
    S1 --> S3["Session 3: Governance Hooks\n(tools/agent_hooks.py, .agents/hooks.json)"]
    S1 --> S4["Session 4: Live-Backtest Parity Harness\n(tools/parity_drift_audit.py)"]
    S2 --> S5["Session 5: Quant Tournament Harness & E2E\n(tools/quant_tournament_harness.py)"]
    S3 --> S5
    S4 --> S5
```

| Thứ tự | Tên Session / Vai trò Sub-Agent | Mức Thinking khuyến nghị | File sở hữu chính (Tạo mới / Cập nhật) | File Test bắt buộc Pass |
| :-: | :--- | :-: | :--- | :--- |
| **1** | **Core SSOT, Diagnostics & Safe-Patch Library** | `High` | `tools/radartrading_ops/__init__.py`, `roster_ssot.py`, `diagnostics.py`, `safe_patch.py` | `tests/test_radartrading_ops.py` |
| **2** | **Zero-Dep Stdio MCP Server & Plugin Bundle** | `Medium` | `tools/radartrading_mcp.py`, `.agents/plugins/radartrading-ops/plugin.json`, `mcp_config.json` | `tests/test_radartrading_mcp.py` |
| **3** | **Governance Lifecycle Hooks (`AGENTS.md` Guard)** | `High` | `tools/agent_hooks.py`, `.agents/hooks.json` | `tests/test_agent_hooks.py` |
| **4** | **Live ↔ Backtest Parity Drift Harness** | `High` | `tools/parity_drift_audit.py`, `.agents/skills/parity-drift-auditor/SKILL.md` | `tests/test_parity_drift_audit.py` |
| **5** | **Quant Tournament Harness & E2E Integration** | `High` | `tools/quant_tournament_harness.py`, cập nhật `tools/radartrading_mcp.py`, `.agents/skills/quant-entry-optimizer/SKILL.md`, `docs/ARCHITECTURE.md` | `tests/test_quant_tournament_harness.py` + Full Test Suite |

---

## SESSION 1: Xây dựng Lõi Nghiệp vụ SSOT, X-Ray & Safe-Patch (`tools/radartrading_ops/`)

### 1.1. Mục tiêu
Gom toàn bộ nghiệp vụ đọc hợp nhất 3 tầng cấu hình của 24 luồng, kiểm tra vị thế mở trên 25 file SQLite, chấm cổng tốt nghiệp `PAPER ⇄ LIVE`, chụp X-Quang lát cắt nến nhân quả quanh lệnh thua và ghi cấu hình đồng bộ 2 tầng có khóa an toàn về một package chuẩn duy nhất `tools/radartrading_ops/`.

### 1.2. Danh sách File cần tạo
1. `tools/radartrading_ops/__init__.py`
2. `tools/radartrading_ops/roster_ssot.py`
3. `tools/radartrading_ops/diagnostics.py`
4. `tools/radartrading_ops/safe_patch.py`
5. `tests/test_radartrading_ops.py`

### 1.3. Đặc tả Kỹ thuật Chi tiết

#### A. `tools/radartrading_ops/roster_ssot.py`
* **`get_flows_roster_ssot(*, root_dir: Path | None = None) -> dict[str, Any]`**:
  - Đọc hợp nhất cả **6 luồng lõi** (`SMCAutoManager` Slot 1 & Slot 2: `B1, X1, X5, E1, G1, J1` từ `app.configs.symbol_profiles` + bảng `paper_symbol_auto_state` trong `data/paper_trading.sqlite3`) và **18 luồng chuyên biệt** (`resolve_effective_flow_configs(root_dir=...)` từ `app.experimental_flows`).
  - Với từng luồng trong 24 luồng, trả về bản ghi chuẩn hóa gồm:
    - `flow_id`, `symbol`, `engine` (`"core_slot_1" | "core_slot_2" | "experimental"`), `poi_kind`, `enabled`, `requested_mode` (`"LIVE" | "PAPER"`),
    - `timeframes`: `{"trigger_tf": ..., "setup_tf": ..., "macro_tf": ..., "htf_bias_tf": ...}`,
    - `key_params`: `{"swing_left": ..., "displacement_mult": ..., "buffer_atr_mult": ..., "primary_rr": ..., "max_chase_atr": ..., "align_setup_bias": ..., "london_ny_only": ...}`,
    - `config_sources`: chỉ rõ giá trị đang đến từ `"sqlite_override"`, `"json_seed"`, hay `"code_default"` (phát hiện ngay trường hợp lệch giữa Code Default và SQLite),
    - `open_positions`: danh sách vị thế đang mở thuộc đúng `origin` / file SQLite Paper cô lập của luồng đó,
    - `today_realized_r_est` & `today_closed_count`: thống kê lệnh đóng trong ngày UTC hiện tại từ SQLite của luồng.
  - Tổng hợp ở cấp root: `{"generated_at_utc": ..., "live_count": ..., "paper_count": ..., "total_open_positions": ..., "flows": {...}}`.
* **`check_open_positions_for_flow(flow_id: str, *, root_dir: Path | None = None) -> list[dict[str, Any]]`**:
  - Kiểm tra đồng thời cả bảng `paper_positions` (+ `paper_position_origins`) trong `data/paper_trading.sqlite3` (cho lệnh Live/chung khớp `origin` chuẩn của luồng theo `core_slot_matching_origins` hoặc `auto_<flow_id>`) LẪN file SQLite Paper cô lập `data/<prefix>_<flow_id>_paper_trading.sqlite3` của luồng đó.
  - Trả về danh sách dict `{"db_file": ..., "position_id": ..., "symbol": ..., "side": ..., "volume": ..., "entry_price": ..., "stop_loss": ..., "take_profit": ..., "origin": ...}`. Mở SQLite ở chế độ an toàn không khóa ghi khi chỉ đọc.

#### B. `tools/radartrading_ops/diagnostics.py`
* **`evaluate_graduation_gates(manifest_path: Path, *, root_dir: Path | None = None, min_trades: int = 15, min_pf: float = 1.30, max_dd_r: float = 6.5) -> dict[str, Any]`**:
  - Đọc các lệnh đã đóng (`outcome != "OPEN"`) từ `manifest_path` (`run_*.json` của `scripts/backtest_live_parity.py`) kết hợp trạng thái `LIVE / PAPER` hiện hành từ `get_flows_roster_ssot(root_dir=root_dir)`.
  - Tính cho từng luồng trong 24 luồng: `n`, `net_r`, `pf`, `wr_pct`, `max_dd_r`, `h1_net_r`, `h2_net_r` (chia đôi cửa sổ theo trung điểm thời gian), `tick_n`, `tick_net_r`, `tick_pf`.
  - Áp dụng luật phân loại chuẩn Mục `3.5` `docs/OPTIMIZATION.md`:
    - Đủ chuẩn `LIVE` khi: `n >= min_trades`, `pf >= min_pf`, `net_r > 0`, `max_dd_r <= max_dd_r`, và (`tick_net_r >= 0` nếu `tick_n >= 3`).
    - Trả về `recommendation` thuộc 1 trong 4 nhãn: `"PROMOTE_TO_LIVE"` (đang `PAPER` và đạt chuẩn), `"KEEP_LIVE"` (đang `LIVE` và đạt chuẩn), `"DEMOTE_TO_PAPER"` (đang `LIVE` nhưng trượt chuẩn: `net_r <= 0`, `pf < 1.20`, `n < 10`, hoặc `tick_n >= 4 and tick_net_r < -0.5`), `"KEEP_PAPER"` (còn lại), kèm mảng `reasons` nêu rõ tiêu chí đạt/trượt.
* **`inspect_trade_xray(manifest_path: Path, *, flow_id: str | None = None, outcome_filter: str | None = "SL", limit: int = 5, root_dir: Path | None = None) -> dict[str, Any]`**:
  - Lọc các lệnh khớp `flow_id` và `outcome_filter` (lấy `limit` lệnh gần nhất).
  - Nạp khung nến từ `ParquetOHLCVStore` (`data/parquet_ohlcv` + `data/tuning/ohlcv`, dùng `_ensure_tf_frame` từ `scripts/backtest_live_parity.py` nếu cần resample).
  - **Chống Look-Ahead 100%:** Tại thời điểm `entry_utc` của từng lệnh, chỉ cắt các cây nến thỏa mãn `bar_open_utc + timeframe_delta <= entry_utc` (tối đa 12 cây nến cuối của `trigger_tf`, 8 cây của `setup_tf`, 6 cây của `macro_tf` và `htf_bias_tf` nếu có).
  - Đính kèm kết quả nhân quả tại `entry_utc`: `structure_bias` trên từng khung, khoảng cách từ `entry` tới `EMA21_setup` / `EMA21_macro` (tính bằng `ATR`), các `Order Block` ngược chiều gần nhất (tính bằng `R`), và `mfe_r / mae_r / sl_pathology` (tái sử dụng hàm `_enrich_excursions` hoặc logic tương đương từ `.agents/skills/quant-entry-optimizer/scripts/entry_autopsy.py`).

#### C. `tools/radartrading_ops/safe_patch.py`
* **`compare_manifests_programmatic(baseline_path: Path, candidate_path: Path, flows: set[str] | None = None) -> dict[str, Any]`**:
  - Trả về dict kết quả đối chứng A/B khớp 1:1 với `.agents/skills/quant-entry-optimizer/scripts/ab_compare_manifests.py`: `net_r_improved`, `max_dd_ok`, `rejected_expectancy_negative`, `walk_forward_stable`, `all_gates_passed`, kèm số liệu `baseline`, `candidate`, `removed`, `added`.
* **`apply_verified_flow_update(flow_id: str, updates: dict[str, Any], *, baseline_manifest: Path | None = None, candidate_manifest: Path | None = None, require_ab_pass: bool = True, root_dir: Path | None = None) -> dict[str, Any]`**:
  - **Chốt 1 (Open-Position Lock):** Nếu `updates` chạm vào chế độ thực thi (`live_mode`, `execution_mode`, `l1_live_mode`, `l2_live_mode`) hoặc khung thời gian (`trigger_tf`, `setup_tf`, `macro_tf`, `htf_bias_tf`, `l2_trigger_tf`, `l2_setup_tf`, `l2_macro_tf`), gọi `check_open_positions_for_flow(flow_id, root_dir=root_dir)`. Nếu có bất kỳ vị thế mở nào ➔ raise `RuntimeError` fail-closed.
  - **Chốt 2 (Anti-Overfit Gate):** Nếu `updates` thay đổi bất kỳ tham số chiến lược/rủi ro nào ngoài `enabled`/`live_mode` (hoặc khi `require_ab_pass=True`), bắt buộc phải truyền `baseline_manifest` và `candidate_manifest`, đồng thời `compare_manifests_programmatic(..., flows={flow_id.upper()})["all_gates_passed"]` phải là `True`. Nếu trượt ➔ raise `ValueError` kèm chi tiết cổng bị trượt.
  - **Chốt 3 (Atomic 2-Layer Sync):**
    - Nếu `flow_id` là luồng chuyên biệt (`ExperimentalFlow`): validate qua `ExperimentalFlowConfig` (kiểm tra thứ tự `trigger_tf < setup_tf <= macro_tf <= htf_bias_tf`, `sl_min <= sl_max`, `tp_floor <= tp_ceiling`), lưu vào bảng `experimental_flow_configs` của `data/paper_trading.sqlite3`, và nếu `flow_id` thuộc `XAU_FLOW_IDS` hoặc `BTC_FLOW_IDS` thì đồng bộ luôn vào file `configs/experimental_flows_config.json` hoặc `configs/btc_flows_config.json`.
    - Nếu `flow_id` là luồng lõi (`B1, X1, X5, E1, G1, J1`): ánh xạ đúng thuộc tính Slot 1 / Slot 2 trên `PaperAutoState` và gọi `PaperStore.save_auto_state(new_state, symbol=symbol)`.

### 1.4. Kiểm thử Bàn giao (`tests/test_radartrading_ops.py`)
- Kiểm tra `get_flows_roster_ssot` trên thư mục tạm có đủ 24 luồng, phát hiện đúng override từ SQLite đè lên JSON seed và Code Default.
- Kiểm tra `check_open_positions_for_flow` bắt dính cả vị thế mở trong `paper_trading.sqlite3` (theo `origin`) lẫn vị thế mở trong `<prefix>_<fid>_paper_trading.sqlite3`.
- Kiểm tra `apply_verified_flow_update`:
  1. Từ chối đổi `live_mode` / `trigger_tf` khi đang có vị thế `OPEN` (không sửa bất kỳ file nào).
  2. Từ chối đổi `displacement_mult` / `htf_bias_tf` khi thiếu manifest A/B hoặc khi manifest Candidate trượt cổng `Rejected Expectancy < 0` / `MaxDD`.
  3. Ghi đồng bộ cả JSON seed lẫn SQLite khi Candidate PASS đủ 4/4 cổng.
- Kiểm tra `inspect_trade_xray` không bao giờ lọt nến có `bar_open + tf_delta > entry_utc` (0 look-ahead).
- Lệnh chạy: `.venv\Scripts\python.exe -m unittest tests/test_radartrading_ops.py`

### 1.5. Prompt mẫu giao việc cho Sub-Agent Session 1
> Đọc kỹ `AGENTS.md` và mục **SESSION 1** trong `docs/HARNESS_MCP_PLAN.md`. Triển khai trọn vẹn package `tools/radartrading_ops/` (`__init__.py`, `roster_ssot.py`, `diagnostics.py`, `safe_patch.py`) và bộ unit test `tests/test_radartrading_ops.py`. Lưu ý tuyệt đối không viết bất kỳ `# comment` hay docstring nào trong code Python, không sửa code trong `app/`, mọi unit test chạy trên `tempfile.TemporaryDirectory()`. Chạy pass `tests/test_radartrading_ops.py`, kiểm tra 0 comment, và đánh dấu `[x]` vào Nhật ký Tiến độ cuối `docs/HARNESS_MCP_PLAN.md`.

---

## SESSION 2: Local Stdio MCP Server & Workspace Plugin (`radartrading-ops`)

### 2.1. Điều kiện tiên quyết
Session 1 đã hoàn tất (`tests/test_radartrading_ops.py` PASS).

### 2.2. Mục tiêu
Đóng gói `tools/radartrading_ops/` thành một **Stdio MCP Server** chuẩn JSON-RPC 2.0 không phụ thuộc thư viện ngoài (`tools/radartrading_mcp.py`, có kèm chế độ `--cli` dự phòng) và đăng ký tự động qua Workspace Plugin `.agents/plugins/radartrading-ops/`.

### 2.3. Danh sách File cần tạo
1. `tools/radartrading_mcp.py`
2. `.agents/plugins/radartrading-ops/plugin.json`
3. `.agents/plugins/radartrading-ops/mcp_config.json`
4. `tests/test_radartrading_mcp.py`

### 2.4. Đặc tả Kỹ thuật Chi tiết

#### A. Giao thức JSON-RPC 2.0 Stdio trong `tools/radartrading_mcp.py`
- Giao tiếp qua `sys.stdin` / `sys.stdout` theo chuẩn MCP Stdio (**newline-delimited JSON-RPC 2.0**, UTF-8, flush sau mỗi dòng phản hồi; mọi log bất ngờ nếu có chỉ được đẩy ra `sys.stderr`).
- Hỗ trợ các method chuẩn:
  1. `initialize`: Nhận `protocolVersion` từ client (hỗ trợ `"2024-11-05"` và `"2025-03-26"`, trả lại phiên bản tương ứng), `capabilities: {"tools": {}}`, `serverInfo: {"name": "radartrading-ops-mcp", "version": "1.0.0"}`.
  2. `notifications/initialized` (và mọi notification không có `id`): Không gửi response trên `stdout`.
  3. `ping`: Trả về `{"jsonrpc": "2.0", "id": req_id, "result": {}}`.
  4. `tools/list`: Trả về danh sách 5 tools kèm `name`, `description` (tiếng Việt/Anh ngắn gọn rõ ràng) và `inputSchema` (JSON Schema Draft-07 chuẩn):
     - `radartrading_get_roster_ssot` (`flow_id?: string`, `only_open?: boolean`)
     - `radartrading_check_open_positions` (`flow_id: string`)
     - `radartrading_evaluate_graduation_gates` (`manifest_path: string`, `min_trades?: integer`, `min_pf?: number`, `max_dd_r?: number`)
     - `radartrading_inspect_trade_xray` (`manifest_path: string`, `flow_id?: string`, `outcome_filter?: string`, `limit?: integer`)
     - `radartrading_apply_verified_update` (`flow_id: string`, `updates: object`, `baseline_manifest?: string`, `candidate_manifest?: string`, `require_ab_pass?: boolean`)
  5. `tools/call`: Thực thi hàm tương ứng trong `tools.radartrading_ops`, trả về `{"content": [{"type": "text", "text": json.dumps(res, ensure_ascii=False, indent=2)}], "isError": false}`. Nếu xảy ra ngoại lệ nghiệp vụ (`ValueError`, `RuntimeError`, `FileNotFoundError`), bắt gọn và trả về kết quả MCP hợp lệ với `"isError": true` kèm thông báo lỗi rõ ràng (không làm sập tiến trình server!). Method lạ trả lỗi JSON-RPC `-32601`.
- **Chế độ CLI song hành:** Nếu gọi `python tools/radartrading_mcp.py --cli <tool_name> --args '{"flow_id": "X2"}'`, thực thi trực tiếp tool đó, in JSON ra `stdout` và thoát với exit code `0` (hoặc `1` nếu lỗi).

#### B. Cấu hình Workspace Plugin `.agents/plugins/radartrading-ops/`
- `plugin.json` (tuân thủ nghiêm ngặt schema Antigravity Plugin — không thêm key lạ):
  ```json
  {
    "name": "radartrading-ops",
    "displayName": "RadarTrading Quant & Ops",
    "version": "1.0.0",
    "description": "Bộ công cụ MCP chuẩn SSOT cho hệ thống AutoTrading 24 luồng: tra cứu trạng thái 3 tầng, kiểm tra vị thế mở, X-Quang lệnh thua, chấm cổng tốt nghiệp Live/Paper và đồng bộ cấu hình an toàn.",
    "suggestedPrompts": [
      "Kiểm tra trạng thái SSOT và vị thế mở của toàn bộ 24 luồng",
      "Chấm điểm cổng tốt nghiệp LIVE/PAPER từ manifest backtest mới nhất",
      "Chụp X-Quang 5 lệnh SL gần nhất của luồng đang suy yếu"
    ]
  }
  ```
- `mcp_config.json`:
  - Đặt tên server toàn cục không trùng lặp: `"radartrading-ops-mcp"`.
  - Trỏ tới `.venv\Scripts\python.exe` và `tools/radartrading_mcp.py` với `env: {"PYTHONIOENCODING": "utf-8", "PYTHONUNBUFFERED": "1"}`.

### 2.5. Kiểm thử Bàn giao (`tests/test_radartrading_mcp.py`)
- Khởi chạy `tools/radartrading_mcp.py` thật qua `subprocess.Popen` (stdio pipes), gửi tuần tự `initialize` ➔ `notifications/initialized` ➔ `ping` ➔ `tools/list` ➔ `tools/call` cho cả 5 tools trên workspace giả lập (`--root-dir` hoặc biến môi trường `RADARTRADING_ROOT` để cô lập tuyệt đối với `data/` thật!).
- Kiểm chứng nhánh lỗi (`method` không tồn tại trả `-32601`, `apply_verified_update` bị chặn trả `isError: true` mà server vẫn sống tiếp để xử lý lệnh `ping` kế tiếp!).
- Kiểm chứng chế độ `--cli` hoạt động khớp 1:1.
- Kiểm chứng `plugin.json` và `mcp_config.json` parse hợp lệ, đúng schema.
- Lệnh chạy: `.venv\Scripts\python.exe -m unittest tests/test_radartrading_ops.py tests/test_radartrading_mcp.py`

### 2.6. Prompt mẫu giao việc cho Sub-Agent Session 2
> Đọc kỹ `AGENTS.md` và mục **SESSION 2** trong `docs/HARNESS_MCP_PLAN.md`. Xây dựng `tools/radartrading_mcp.py`, đóng gói Workspace Plugin tại `.agents/plugins/radartrading-ops/` (`plugin.json`, `mcp_config.json`), và viết bộ test `tests/test_radartrading_mcp.py`. Không dùng thư viện ngoài PyPI, không viết `# comment` hay docstring trong file `.py`, cô lập thư mục dữ liệu bằng `RADARTRADING_ROOT` khi test. Chạy pass cả `test_radartrading_ops.py` và `test_radartrading_mcp.py`, rồi cập nhật `[x]` vào Nhật ký Tiến độ cuối `docs/HARNESS_MCP_PLAN.md`.

---

## SESSION 3: Governance Lifecycle Hooks — Chốt chặn Vật lý hóa `AGENTS.md`

### 3.1. Điều kiện tiên quyết
Session 1 đã hoàn tất (`tools/radartrading_ops/roster_ssot.py` đã có `check_open_positions_for_flow`).

### 3.2. Mục tiêu
Cài đặt Lifecycle Hooks (`.agents/hooks.json` + `tools/agent_hooks.py`) chạy tự động dưới `< 150ms` để chặn cứng 3 rủi ro vi phạm quy chuẩn lớn nhất: (1) viết `# comment` / docstring vào code Python, (2) chạy lệnh ghi đè cấu hình SQLite khi đang có lệnh `OPEN`, và (3) kết thúc turn sau khi sửa logic chiến lược trong `app/` mà quên đồng bộ `scripts/backtest_live_parity.py`.

### 3.3. Danh sách File cần tạo
1. `tools/agent_hooks.py`
2. `.agents/hooks.json`
3. `tests/test_agent_hooks.py`

### 3.4. Đặc tả Kỹ thuật Chi tiết

#### A. Hợp đồng I/O Nghiêm ngặt của Antigravity Hooks (`hooks.json`)
- Khi Antigravity gọi hook trong `.agents/hooks.json` trên Windows (`cmd /c`), thư mục làm việc của tiến trình hook là `.agents/`, vì vậy lệnh gọi Python chuẩn là:
  `"..\\.venv\\Scripts\\python.exe ..\\tools\\agent_hooks.py"` (timeout `10` giây).
- Dữ liệu vào trên `stdin` là JSON **camelCase** (`hookEventName`, `conversationId`, `cwd`, `transcriptPath`, `toolCall.name`, `toolCall.args`, `terminationReason`, `continuationActive`).
- Dữ liệu ra trên `stdout` phải tuân thủ **strict protojson** (không in thêm bất kỳ ký tự thừa hay key lạ nào):
  - Với `PreToolUse`: `{"decision": "allow"}` hoặc `{"decision": "deny", "reason": "..."}` (luôn `sys.exit(0)` để thông báo `deny` hiển thị rõ cho Agent tự sửa ngay trong lượt kế tiếp).
  - Với `Stop`: `{"decision": "continue", "reason": "..."}` hoặc `{"decision": "allow"}`.

#### B. Logic 3 Cổng Kiểm soát trong `tools/agent_hooks.py`
1. **Cổng 1 — `PreToolUse` (matcher: `write_file|edit_file`): Chặn Comment & Docstring Python mới:**
   - Kiểm tra `args.get("Path", "")`: chỉ áp dụng nếu kết thúc bằng `.py`.
   - Trích xuất phần code **mới đưa vào**:
     - Với `write_file`: kiểm tra toàn bộ `Content` bằng cả `tokenize` (bắt mọi `tokenize.COMMENT` thật — tự động bỏ qua dấu `#` nằm bên trong chuỗi string literal!) VÀ `ast.parse` (bắt docstring đầu module, class, function/async function).
     - Với `edit_file`: gom các đoạn `Replacement` (hoặc `Edits[*].Replacement`) và so với `Target` tương ứng — chỉ báo lỗi nếu `Replacement` **đưa thêm** `tokenize.COMMENT` mới không có trong `Target`, hoặc chứa khối `"""..."""` / `'''...'''` đóng vai trò docstring mới! (Nhờ so sánh delta `Replacement` vs `Target`, khi Agent sửa 1 dòng code cạnh dòng comment legacy có sẵn trong file cũ, hook vẫn cho phép mượt mà!).
   - Nếu vi phạm ➔ trả `{"decision": "deny", "reason": "Chặn bởi AGENTS.md Mục 1: Không viết comment (#) hoặc docstring trong code Python. Hãy xóa comment/docstring và gọi lại công cụ."}`.
2. **Cổng 2 — `PreToolUse` (matcher: `run_command`): Khóa an toàn SQLite khi có Vị thế Mở:**
   - Đọc `args.get("CommandLine", "")`. Nếu câu lệnh chứa từ khóa ghi cấu hình trực tiếp vào kho thật `data/paper_trading.sqlite3` (như `save_auto_state`, `save_experimental_flow_config`, `save_all_experimental_flow_configs`, hoặc SQL `UPDATE`/`DELETE`/`DROP` nhắm vào `paper_symbol_auto_state` / `experimental_flow_configs` không nằm trong `unittest`):
     - Quét nhanh tất cả vị thế mở qua `get_flows_roster_ssot` (hoặc truy vấn trực tiếp `SELECT COUNT(*) FROM paper_positions` trên các DB thật trong `<cwd>/data/`).
     - Nếu `total_open_positions > 0` ➔ trả `{"decision": "deny", "reason": "Đang có vị thế OPEN trong data/*.sqlite3. Hãy dùng MCP tool radartrading_apply_verified_update để kiểm tra khóa vị thế từng luồng trước khi ghi SQLite."}`.
3. **Cổng 3 — `Stop`: Nhắc đồng bộ `Live ↔ Backtest 1:1` (Mục 3.1 `AGENTS.md`):**
   - Kiểm tra ngay lập tức: nếu `payload.get("continuationActive") is True` hoặc `payload.get("terminationReason") != "NO_TOOL_CALL"` ➔ trả `{"decision": "allow"}` ngay (tuyệt đối không bao giờ gây vòng lặp vô hạn!).
   - Nếu `transcriptPath` tồn tại: đọc các dòng cuối của turn hiện tại trong `transcriptPath` để xem trong turn này Agent có gọi `edit_file` / `write_file` sửa các file chiến lược lõi (`app/smc_auto.py`, `app/experimental_flows.py`, `app/smc_strategy.py`, `app/smc_risk.py`) hay không.
   - Nếu **có** sửa ít nhất 1 trong 4 file chiến lược trên trong turn đó, nhưng trong cùng turn **chưa** chạm/sửa `scripts/backtest_live_parity.py` ➔ trả `{"decision": "continue", "reason": "Nhắc nhở AGENTS.md Mục 3.1: Bạn vừa sửa logic chiến lược trong app/ trong lượt này. Hãy kiểm tra đồng bộ 1:1 với scripts/backtest_live_parity.py (hoặc xác nhận không ảnh hưởng parity) và chạy unittest liên quan trước khi kết thúc."}`.

### 3.5. Kiểm thử Bàn giao (`tests/test_agent_hooks.py`)
- Kiểm chứng Cổng 1:
  - Chặn `write_file` file `.py` có `# comment` hoặc `"""docstring"""`.
  - Cho qua `write_file` file `.py` có ký tự `#` nằm trong chuỗi `print("### HEADER ###")` hoặc regex `r"#\d+"` (không báo nhầm!).
  - Cho qua `write_file` file `.md` / `.json` có `#`.
  - Cho qua `edit_file` giữ nguyên dòng comment cũ sẵn có trong cả `Target` và `Replacement`, nhưng chặn ngay nếu `Replacement` chèn thêm comment `#` mới.
- Kiểm chứng Cổng 2: Chặn lệnh ghi SQLite khi DB tạm có 1 dòng trong `paper_positions`; cho qua khi `paper_positions` rỗng hoặc khi chạy lệnh `unittest`.
- Kiểm chứng Cổng 3: Trả `continue` đúng 1 lần khi transcript ghi nhận sửa `app/smc_strategy.py` mà chưa sửa `scripts/backtest_live_parity.py`; trả `allow` ngay khi `continuationActive=True` hoặc khi cả hai file đều đã được cập nhật.
- Kiểm chứng `.agents/hooks.json` đúng cấu trúc `PreToolUse` (có `matcher` + `hooks`) và `Stop` (mảng phẳng handler).
- Lệnh chạy: `.venv\Scripts\python.exe -m unittest tests/test_agent_hooks.py`

### 3.6. Prompt mẫu giao việc cho Sub-Agent Session 3
> Đọc kỹ `AGENTS.md` và mục **SESSION 3** trong `docs/HARNESS_MCP_PLAN.md`. Xây dựng `tools/agent_hooks.py`, cấu hình `.agents/hooks.json` đúng chuẩn protojson camelCase của Antigravity, và viết bộ unit test đầy đủ `tests/test_agent_hooks.py` bao phủ mọi biên (string literal chứa `#`, delta comment trong `edit_file`, khóa vị thế mở SQLite, chống lặp `continuationActive` ở `Stop` hook). Không viết `# comment` hay docstring trong code `.py`. Chạy pass test và đánh dấu `[x]` vào Nhật ký Tiến độ cuối `docs/HARNESS_MCP_PLAN.md`.

---

## SESSION 4: Harness Kiểm toán Trượt Khớp Lệnh `Live ↔ Backtest Parity Drift`

### 4.1. Điều kiện tiên quyết
Session 1 đã hoàn tất.

### 4.2. Mục tiêu
Tự động hóa yêu cầu Mục `2.4` & `3.1` của `AGENTS.md`: đối chiếu từng lệnh thực tế đã đóng/mở trong 25 file SQLite (`Live` + `24 Paper DB`) với kết quả tái hiện từ `scripts/backtest_live_parity.py` trên đúng cửa sổ lịch sử gần nhất, tự động phân loại sai lệch do trượt giá/spread, lệch vòng đời `BE/Trail`, gap dữ liệu tick hay lỗi lệch logic code.

### 4.3. Danh sách File cần tạo
1. `tools/parity_drift_audit.py`
2. `.agents/skills/parity-drift-auditor/SKILL.md`
3. `tests/test_parity_drift_audit.py`

### 4.4. Đặc tả Kỹ thuật Chi tiết

#### A. Engine đối chiếu trong `tools/parity_drift_audit.py`
- Hỗ trợ cả 2 chế độ đầu vào:
  - `--manifest <path>`: Đối chiếu một manifest `run_*.json` có sẵn với dữ liệu SQLite trong `--data-dir` (mặc định `data/`).
  - `--run-backtest --days <float>` (hoặc `--since-vn`): Tự gọi `scripts/backtest_live_parity.py --seed-carry-from-db` xuất manifest ra `scratch/parity_audits/` rồi đối chiếu ngay.
- **Bộ đọc Lệnh Thực tế Chuẩn hóa (`load_closed_and_open_db_trades`):**
  - Với luồng đang `LIVE`: đọc từ `data/paper_trading.sqlite3` (`paper_trade_history` + `paper_positions` lọc theo `origin` chuẩn của luồng).
  - Với luồng đang `PAPER`: đọc từ file SQLite cô lập `data/<prefix>_<flow_id>_paper_trading.sqlite3`.
  - Lưu ý cả trường hợp luồng vừa chuyển đổi chế độ trong cửa sổ kiểm toán (quét bổ sung kho còn lại để không báo giả `MISSING_IN_LIVE`).
- **Thuật toán Ghép cặp & Phân loại 5 Nhóm Sai lệch (`classify_parity_drift`):**
  - Ghép cặp tối ưu theo `(flow_id, side)` với độ lệch thời điểm mở lệnh `|entry_db - entry_bt| <= max(10min, 2 * trigger_tf_delta)`:
    1. `MATCHED_CLEAN`: Khớp tín hiệu, cùng `outcome`, `|r_db - r_bt| <= 0.15`.
    2. `EXECUTION_COST_DRIFT`: Khớp thời điểm mở lệnh nhưng lệch giá khớp hoặc `|r_db - r_bt| > 0.15` (do giãn spread / trượt khớp tick thực tế).
    3. `LIFECYCLE_DRIFT`: Khớp điểm vào lệnh nhưng khác chuỗi thoát lệnh (`BE` vs `SL`, `TRAIL` vs `TP`).
    4. `BT_ONLY_DATA_OR_GATE`: Có trong Backtest nhưng không có trong DB, và rơi đúng vào khoảng `tick_gap > 120s`, cửa sổ `news_blackout`, hoặc thời điểm luồng đang bị ngắt mạch ngày `-3.0R` / bận lệnh nối ca.
    5. `LOGIC_PARITY_ALERT` (`BT_ONLY_UNEXPLAINED` hoặc `DB_ONLY_UNEXPLAINED`): Sai lệch không giải thích được bằng gap tick hay cổng rủi ro ➔ đánh cờ cảnh báo ưu tiên cao để kiểm tra code `app/` ↔ `scripts/backtest_live_parity.py`.
- Xuất báo cáo JSON ra `--out-json` (mặc định `scratch/parity_audits/latest_drift.json`) và báo cáo bảng Markdown trực quan ra `--out-md` (mặc định `reports/parity_drift_latest.md`). Hỗ trợ `--strict` (trả exit code `2` nếu `LOGIC_PARITY_ALERT > 0`).

#### B. Skill vận hành `.agents/skills/parity-drift-auditor/SKILL.md`
- Viết hướng dẫn ngắn gọn cho AI biết khi nào cần kích hoạt kiểm toán Parity Drift, lệnh chạy chuẩn và bảng giải mã 5 nhóm sai lệch để khoanh vùng nhanh file cần kiểm tra.

### 4.5. Kiểm thử Bàn giao (`tests/test_parity_drift_audit.py`)
- Dựng thư mục `data/` tạm chứa SQLite Live + SQLite Paper cô lập và file `manifest.json` giả lập bao phủ đủ cả 5 kịch bản (`MATCHED_CLEAN`, `EXECUTION_COST_DRIFT`, `LIFECYCLE_DRIFT`, `BT_ONLY_DATA_OR_GATE`, `LOGIC_PARITY_ALERT`).
- Kiểm chứng chế độ `--strict` trả exit code `0` khi không có `LOGIC_PARITY_ALERT` và `2` khi xuất hiện lệnh `DB_ONLY_UNEXPLAINED`.
- Lệnh chạy: `.venv\Scripts\python.exe -m unittest tests/test_parity_drift_audit.py`

### 4.6. Prompt mẫu giao việc cho Sub-Agent Session 4
> Đọc kỹ `AGENTS.md` và mục **SESSION 4** trong `docs/HARNESS_MCP_PLAN.md`. Triển khai `tools/parity_drift_audit.py`, tài liệu skill `.agents/skills/parity-drift-auditor/SKILL.md`, và bộ unit test `tests/test_parity_drift_audit.py` kiểm chứng đủ 5 nhóm phân loại sai lệch `Live ↔ Backtest` cùng cờ `--strict`. Không viết `# comment` hay docstring trong code `.py`. Chạy pass test và cập nhật `[x]` vào Nhật ký Tiến độ cuối `docs/HARNESS_MCP_PLAN.md`.

---

## SESSION 5: Multi-Agent Quant Tournament Harness & Nghiệm thu Toàn Hệ thống

### 5.1. Điều kiện tiên quyết
Các Session 1, 2, 3, 4 đều đã hoàn tất và pass test riêng.

### 5.2. Mục tiêu
1. Xây dựng **Quant Tournament Harness** (`tools/quant_tournament_harness.py`) giúp điều phối nghiên cứu tối ưu hóa chiến lược đa luồng có **điều tiết số tiến trình theo RAM trống (chống tràn máy 16GB)** và **Trọng tài Định lượng 5 cổng (bắt tự động cả lỗi `Spike Overfit` không có vùng phẳng `Plateau`)**.
2. Nối thêm MCP tool thứ 6 `radartrading_run_parity_drift_audit` vào `tools/radartrading_mcp.py`.
3. Cập nhật `.agents/skills/quant-entry-optimizer/SKILL.md` và `docs/ARCHITECTURE.md`, sau đó chạy nghiệm thu E2E toàn bộ test suite của dự án.

### 5.3. Danh sách File tạo mới & cập nhật
1. `tools/quant_tournament_harness.py` *(tạo mới)*
2. `tests/test_quant_tournament_harness.py` *(tạo mới)*
3. `tools/radartrading_mcp.py` & `tests/test_radartrading_mcp.py` *(bổ sung tool `radartrading_run_parity_drift_audit`)*
4. `.agents/skills/quant-entry-optimizer/SKILL.md` & `docs/ARCHITECTURE.md` *(cập nhật hướng dẫn dùng MCP + Harness)*

### 5.4. Đặc tả Kỹ thuật Chi tiết

#### A. Ba Pha Điều phối trong `tools/quant_tournament_harness.py`
1. **Subcommand `scout` (`--manifest <baseline_json> --top <k>`):**
   - Kết hợp `evaluate_graduation_gates` + thống kê `sl_pathology` theo từng luồng để chọn ra top `k` luồng ưu tiên tối ưu hóa (điểm ưu tiên cao cho luồng `Net R < 0`, `PF < 1.30`, `MaxDD` cao hoặc một bệnh lý SL đơn lẻ chiếm `>= 40%`).
   - Nhóm các luồng mục tiêu theo **họ bản chất POI** (`ob`, `sfp`, `breaker`, `liq_breakout`, `liq_flip`, `ema`, `div`, `v_rev`) và xuất gói đề bài JSON (`scratch/tournaments/<id>/scout_briefs.json`) để Coordinator có thể giao song song cho các Sub-Agent chuyên trách từng họ POI mà không giẫm chân nhau.
2. **Subcommand `run-grid` (`--spec <grid_spec.json>`):**
   - Nhận danh sách các cấu hình thử nghiệm (ví dụ quét 5 điểm lân cận của một tham số trên cùng `start_utc`), chạy các tiến trình con với **Memory-Aware Semaphore**:
     - Đọc RAM vật lý khả dụng qua `ctypes.windll.kernel32.GlobalMemoryStatusEx` trên Windows (có fallback an toàn nếu khác OS).
     - Ước lượng RAM tiêu thụ mỗi worker dựa trên mã giao dịch (`XAUUSDc / BTCUSDc` full ticks: `~1.8 GB/worker`; các mã FX/Index khác: `~0.8 GB/worker`), giữ lại tối thiểu `2.5 GB` headroom cho OS & MT5/WebApp đang chạy, từ đó tự quyết định số tiến trình chạy song song an toàn (`1..5` workers).
3. **Subcommand `referee` (`--baseline <json> --grid-dir <dir> --flows <csv>`):**
   - Chấm từng điểm trong lưới tham số bằng `compare_manifests_programmatic` (4 cổng chuẩn: `Net R`, `MaxDD`, `Rejected Expectancy < 0`, `Walk-Forward`).
   - **Cổng thứ 5 — Kiểm định Bình nguyên Tự động (`Plateau Gate`):** Với lưới tham số số học đã sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$ ($m \ge 3$), một điểm ứng viên $p_k$ chỉ được công nhận `PLATEAU_PASS` nếu tồn tại dải liên tiếp **tối thiểu 3 điểm lân cận chứa $p_k$** cùng có `dNet_R > 0`, `MaxDD` không xấu đi và `Rejected Expectancy < 0`. Nếu $p_k$ thắng lớn nhưng cả 2 điểm kề bên đều âm (`Spike Overfit`) ➔ tự động đánh `REJECTED_SPIKE`!
   - Xuất bảng xếp hạng Markdown + JSON minh bạch để trình người dùng duyệt.

#### B. Tích hợp & Nghiệm thu Toàn bộ Hệ thống
- Bổ sung tool `radartrading_run_parity_drift_audit` vào `tools/radartrading_mcp.py` (gọi hàm kiểm toán từ `tools/parity_drift_audit.py` trên manifest có sẵn).
- Bổ sung ghi chú công cụ MCP & Harness vào `.agents/skills/quant-entry-optimizer/SKILL.md` và một mục ngắn trong `docs/ARCHITECTURE.md`.
- Quét AST/tokenize trên toàn bộ `tools/**/*.py` và `tests/test_*radartrading*.py`, `tests/test_agent_hooks.py`, `tests/test_parity_drift_audit.py`, `tests/test_quant_tournament_harness.py` xác nhận **0 `# comment` và 0 docstring**.
- Chạy full test suite toàn dự án: `.venv\Scripts\python.exe -m unittest discover -s tests -p "test_*.py"`.

### 5.5. Prompt mẫu giao việc cho Sub-Agent Session 5
> Đọc kỹ `AGENTS.md` và mục **SESSION 5** trong `docs/HARNESS_MCP_PLAN.md`. Triển khai `tools/quant_tournament_harness.py` (gồm `scout`, `run-grid` có điều tiết RAM Windows, và `referee` có cổng chống `Spike Overfit` bằng `Plateau Gate` >= 3 điểm liên tiếp), tích hợp tool `radartrading_run_parity_drift_audit` vào `tools/radartrading_mcp.py`, cập nhật `.agents/skills/quant-entry-optimizer/SKILL.md` cùng `docs/ARCHITECTURE.md`, và viết `tests/test_quant_tournament_harness.py`. Xác nhận 0 comment/docstring trên toàn bộ code mới, chạy pass full test suite `unittest discover -s tests -p "test_*.py"`, và đánh dấu hoàn tất `[x]` vào Nhật ký Tiến độ cuối `docs/HARNESS_MCP_PLAN.md`.

---

## Nhật ký Tiến độ Thực thi (Đồng bộ tự động bởi `tools/task_queue.py`)

<!-- TASK_QUEUE_STATUS_START -->
- [x] **S1 (SESSION 1):** Core SSOT, Diagnostics & Safe-Patch Library — `DONE` *(completed `2026-12-16T08:04:16+00:00` — Triển khai tools/radartrading_ops (roster_ssot, diagnostics, safe_patch) và pass 7/7 tests/test_radartrading_ops.py (0 comment/docstring))*
- [x] **S2 (SESSION 2):** Zero-Dep Stdio MCP Server & Plugin Bundle — `DONE` *(completed `2026-12-16T09:02:55+00:00` — Triển khai Zero-Dep Stdio MCP Server tools/radartrading_mcp.py (5 tools + --cli), Workspace Plugin .agents/plugins/radartrading-ops và pass 11/11 tests S1+S2 (0 comment/docstring))*
- [x] **S3 (SESSION 3):** Governance Lifecycle Hooks — `DONE` *(completed `2026-12-16T09:18:20+00:00` — Triển khai Governance Lifecycle Hooks tools/agent_hooks.py + .agents/hooks.json (3 cổng AGENTS.md) và pass 12/12 tests/test_agent_hooks.py + 23/23 S1-S3 (0 comment/docstring))*
- [x] **S4 (SESSION 4):** Live-Backtest Parity Drift Harness — `DONE` *(completed `2026-12-16T12:47:10+00:00` — Triển khai Live-Backtest Parity Drift Harness tools/parity_drift_audit.py, skill .agents/skills/parity-drift-auditor/SKILL.md và pass 6/6 tests/test_parity_drift_audit.py + 29/29 S1-S4 (0 comment/docstring))*
- [x] **S5 (SESSION 5):** Multi-Agent Quant Tournament Harness & E2E Full-Suite Verification — `DONE` *(completed `2026-12-16T13:23:40+00:00` — Triển khai Quant Tournament Harness tools/quant_tournament_harness.py (scout, run-grid RAM Windows, referee Plateau Gate 5 cổng), tích hợp MCP tool thứ 6 radartrading_run_parity_drift_audit, cập nhật SKILL.md + ARCHITECTURE.md và pass 318/318 full test suite (0 comment/docstring))*
<!-- TASK_QUEUE_STATUS_END -->

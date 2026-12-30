# Báo Cáo Kiểm Toán Pha 1 — Infrastructure, Execution, Config SSOT, Data Pipeline & FastAPI/Boss AI

- **Phạm vi kiểm toán:** Toàn bộ tầng Thực thi Lệnh Live/Paper, 35 Kho SQLite (`paper_trading.sqlite3`, 33/34 kho Paper luồng SMC, `boss_paper.db`), Quản lý Cấu hình 3 tầng SSOT & PIT Config Ledger, Kho Parquet Tick/OHLCV & `Vector Core` (`MmapBundle`), Boss AI, Map Plan 1H (`XX:00:05 UTC`), Báo cáo & Telegram Notifier.
- **Chế độ hoạt động:** `100% Read-Only` đối với `app/`, `scripts/`, `tools/`, `tests/`, `configs/` và `data/*.sqlite3`.
- **Tổng hợp phát hiện:** **4 BLOCKER**, **11 MAJOR**, **5 MINOR**.

---

## Bảng Tổng Hợp Mức Độ Ưu Tiên

| Mã | Mức độ | Phân hệ | Tóm tắt phát hiện | Vị trí chính (`file:dòng`) |
| :--- | :---: | :--- | :--- | :--- |
| **BLOCKER-01** | `BLOCKER` | Execution / Report / Ops | Lệch đơn vị tiền tệ `USD` vs `USC` (100x): nhân 100x khối lượng lot Paper khi restart lúc mất MT5; lệch 100x PnL/MaxDD làm khóa chết cổng `PROMOTE_TO_LIVE` và sai báo cáo/Telegram | `app/main.py:472-509, 623-630`, `app/paper_api.py:669-702, 1032, 1086, 1703-1708`, `app/live_trading.py:391-403, 500`, `app/routine_state.py:555-556, 691`, `app/trading_report.py:553`, `app/notifier.py:908-921` |
| **BLOCKER-02** | `BLOCKER` | Live Execution / Boss AI | Thiếu chốt chặn `fail-closed` kiểm tra quote quá hạn (`MAX_QUOTE_AGE_SECONDS`) và `market_data.connected` trước khi tính lot và bắn lệnh thị trường MT5 (`TRADE_ACTION_DEAL`) | `app/live_trading.py:1825-1834, 1999-2003`, `app/market_data.py:338-347`, `app/boss_flow.py:3264-3277` |
| **BLOCKER-03** | `BLOCKER` | Paper Lifecycle / Threading | Khởi tạo **2 instance `PaperTradingService` độc lập** cùng trỏ vào 1 file SQLite cho 5 luồng lõi (`X1`, `X5`, `B1`, `E1`, `G1`) và cùng chạy `process_tick` song song → cắt Partial Close 50% **2 lần** | `app/main.py:59-89, 574-627`, `app/experimental_flows.py:1730-1739`, `app/paper_api.py:296-303, 558-635` |
| **BLOCKER-04** | `BLOCKER` | Paper Risk / Parity | Hàm `_require_daily_loss_allowed` trong `PaperTradingService` là stub rỗng (không chặn `DAILY_LOSS_FRACTION` lẫn ngắt mạch luồng `-3.0R` `FLOW_DAILY_STOP_R`) → vỡ Parity `Paper ↔ Live` | `app/paper_api.py:854, 911-934, 991`, `app/experimental_flows.py:4420-4465`, `app/live_trading.py:1735-1813` |
| **MAJOR-01** | `MAJOR` | PIT Config Ledger | `/api/bridge/smc-params` ghi khóa `l2_*` của `PaperAutoState` vào `config_ledger.jsonl` dưới `flow_id="X5"/"E1"` → `reconstruct_pit_config_at_msc` không thể rollback đúng tham số `ExperimentalFlowConfig` | `app/bridge_api.py:468-513`, `app/config_ledger.py:345-377` |
| **MAJOR-02** | `MAJOR` | 3-Tier Config SSOT | Cập nhật cấu hình khi `_use_db_config=True` không ghi đồng bộ xuống Tier-2 (`configs/flows_seed.json`) và bảng `paper_symbol_auto_state`; lỗi `sqlite3.OperationalError` ở `ExperimentalFlowManager.__init__` làm sập startup | `app/experimental_flows.py:4846, 5340-5345`, `app/paper_api.py:2174-2320`, `app/effective_config.py:113-163` |
| **MAJOR-03** | `MAJOR` | Vector Core / Windows `mmap` | Job `daily-mmap-cleanup` xóa nhầm thư mục `RADAR_VECTOR_MMAP_DIR` đang mount khi `st_mtime > 24h`; rò rỉ handle `np.memmap` trên Windows khi mở dở cột lỗi hoặc còn slice view | `app/vector_core/market_tensor.py:162-164, 478-546, 572-606, 800-829`, `app/main.py:833-857` |
| **MAJOR-04** | `MAJOR` | Vector Core / Tick Alignment | `PriceStreamTensor.slice_after` bỏ qua lỗ hổng mất tick nhiều giờ nằm **giữa** `[start_msc, horizon_msc]` (không chèn `sub_msc` bù) và làm rơi tick biên tại `tick_msc == start_msc` (`side="right"`) | `app/vector_core/market_tensor.py:153-186` |
| **MAJOR-05** | `MAJOR` | Manual Isolation | `_default_manual_sl_tp` hardcode `entry ± 10` làm lỗi âm SL trên FX (`EURUSDc`/`GBPUSDc`) và quá sát spread trên `BTCUSDc`; lệnh Manual MT5 vẫn bắn Telegram khi kéo SL/TP và nguy cơ gán nhầm origin khi thiếu `magic` | `app/live_trading.py:235-253, 2017-2021, 2536-2556`, `app/paper_api.py:936, 984, 2835-2840` |
| **MAJOR-06** | `MAJOR` | Boss AI Lifecycle | `BossFlowManager._manage_break_even_on_tick` tự dời SL về đúng `entry_price` (0 offset) ở `1.0R` không qua `_lock` cho riêng Paper, lệch chuẩn `1.2R + be_offset` của Boss Live và 34 luồng SMC | `app/boss_flow.py:2550-2625, 2827-2830` |
| **MAJOR-07** | `MAJOR` | Cooldown / Restart State | Đổi `Paper ⇄ Live` giữa phiên làm mất lịch sử `same_side_sl_cooldown_hours` & `failed_pool_cooldown_hours` của luồng; restart app giữa killzone xóa tập dedup vùng ICT 2022 / Silver Bullet / OTE trên RAM | `app/experimental_flows.py:1750-1753, 3878-3900, 4091-4119`, `app/live_trading.py:1756-1813` |
| **MAJOR-08** | `MAJOR` | FastAPI `XX:00:05 UTC` Job | `sync_htf_ohlcv_periodically` chốt `now_dt` **trước** khi gọi 56 lượt `fetch_rates` MT5 → khi chạy sát `XX:59:55`, Map Plan 1H bỏ lỡ nến đóng đầu giờ mới và trễ 15 phút tới `XX:15:05 UTC` | `app/main.py:184-235, 755-788` |
| **MAJOR-09** | `MAJOR` | Flow Roster / Notifier / Ops | Thiếu luồng thứ 35 (`BOSS`) trong `collect_runtime_flow_modes` và `discover_peer_flows_readonly`; `notifier.py` gán sai chiến lược `J1` thành OB Retest, đọc TF cũ từ default code và nuốt cảnh báo CB cùng mã | `app/execution_mode.py:55-82`, `app/routine_state.py:617-676, 916-955`, `app/notifier.py:809-831, 1022-1043, 1079-1085` |
| **MAJOR-10** | `MAJOR` | FastAPI Ops Restart | `_restart_uvicorn_process` spawn tiến trình `uvicorn` con trước khi tiến trình cha nhả cổng TCP `8000` → lỗi `WinError 10048` làm sập hoàn toàn WebApp sau khi duyệt bản vá tháng | `app/main.py:1989-2009` |
| **MAJOR-11** | `MAJOR` | Live Partial Close / Rounding | Lệnh Live đã chốt lời 50% ở `+1.5R` sau đó phần dư cắn BE SL bị `classify_close_outcome` gán nhãn `"break_even"` dù lãi ròng `+0.75R` (lệch với Paper gán `"win"`); lệch chuẩn hóa `digits` trong `_snap_price` | `app/live_trading.py:57-59, 451-528`, `app/smc_risk.py:510-532`, `app/paper_api.py:1138, 2829-2832` |
| **MINOR-01** | `MINOR` | Vector Core / Indicators | Giá trị `±Inf` trong chuỗi giá làm nhiễm độc vĩnh viễn toàn bộ đuôi chuỗi `ewm()` (`EMA`, `Wilder RSI`, `ADX`) thành `NaN` | `app/vector_core/feature_bank.py:20-169`, `app/indicators.py:24-156` |
| **MINOR-02** | `MINOR` | Parquet / OHLCV Storage | `ParquetTickStore.purge_older_than` không xóa file `.parquet.lock` đi kèm; `ParquetOHLCVStore._tf_dir` tiềm ẩn va chạm hoa-thường NTFS nếu mở rộng khung `Xm`/`XM`; `_resample_rates_frame` cắt cứng `iloc[0]` | `app/parquet_store.py:143, 474-494`, `app/ohlcv_store.py:55-76`, `app/ingestion.py:139-155` |
| **MINOR-03** | `MINOR` | Core Slot Delegation | `SMCAutoEngine._try_mss_entry` vẫn tính toán chiến lược L1/L2 và ghi trùng sự kiện `"signal"` vào `tuning_journal` ngay cả khi đã ủy quyền cho `ExperimentalFlowManager` | `app/smc_auto.py:715-720, 3067, 3214, 4280-4480` |
| **MINOR-04** | `MINOR` | File Locks / CWD / Orphans | Dùng `Path(os.getcwd())` thay vì `ROOT_DIR`; rò rỉ file `.tmp` khi `os.replace` lỗi trên Windows trong `refresh_cftc_cot_cache`; giữ `threading.Lock` khi chờ `msvcrt.LK_LOCK`; dư 2 file 0-byte `data/live_trading.sqlite3` & `data/trading.sqlite3` | `app/llm_audit.py:27`, `app/main.py:1705`, `app/trading_report.py:482`, `app/boss_flow.py:1487-1495`, `app/config_ledger.py:57-59`, `app/map_plan_archive.py:101-103` |
| **MINOR-05** | `MINOR` | Tick Ingestion / Downsample | `downsample_per_second_extremes` dời `time_msc` của tick về `sec*1000` / `sec*1000+1` (lệch tối đa `-998ms` khi truy vấn `equity_at`), và `MT5Feed.fetch_range` cắt phần lẻ ms (`start_msc // 1000`) | `app/parquet_store.py:55-84, 194, 300`, `app/ingestion.py:293-297, 323-328` |

---

## Chi Tiết Phát Hiện & Bản Thiết Kế Khắc Phục

---

### [BLOCKER-01] Lệch đơn vị tiền tệ `USD` vs `USC` (100x) giữa Live DB, Paper DBs, Restart Offline, Báo cáo & Cổng Thăng Hạng `Paper ⇄ Live`

- **Vị trí:**
  - `app/main.py:472-509, 623-630` (`sync_all_paper_balances_to_live`)
  - `app/paper_api.py:669-702` (`PaperTradingService.__init__`), `1032, 1086, 1703-1708` (`_currency_to_account`)
  - `app/paper_store.py:105-120` (bảng `paper_account` không lưu cột `currency`)
  - `app/live_trading.py:391-403, 500` (`_convert_deal_profit_to_usd`), `1681-1690` (`_read_isolated_paper_guard_stats_readonly`)
  - `app/routine_state.py:550-558` (`load_closed_trades_readonly`), `685-696` (`evaluate_promotion_gate`)
  - `app/trading_report.py:553` (`build_trading_report`)
  - `app/notifier.py:908-921` (`format_position_closed_message`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  1. **Kịch bản A — Khối lượng lot Paper phình gấp 100 lần khi khởi động lại lúc MT5 mất kết nối:**
     - Khi kết nối tài khoản Exness Cent (`currency = "USC"`, ví dụ số dư `4,000 USC` = `$40 USD`), `sync_all_paper_balances_to_live` (`app/main.py:472-509`) ghi `balance = 4000` vào bảng SQLite `paper_account` của toàn bộ 35 kho Paper và gán thuộc tính trên RAM `svc.account_currency = "USC"`.
     - Tuy nhiên, bảng `paper_account` trong SQLite **không có cột `currency`**. Nếu lần sau khởi động lại FastAPI đúng lúc MT5 đang bảo trì/mất mạng tạm thời (`sync_res.get("ok") == False` tại `app/main.py:628`), `PaperTradingService.__init__` giữ mặc định `self.account_currency = "USD"` nhưng nạp `balance = 4000` từ SQLite → hiểu nhầm tài khoản có **`$4,000 USD` thay vì `$40 USD`** và tính khối lượng vào lệnh gấp **100 lần**!
  2. **Kịch bản B — Trộn trực tiếp `USD` (Live DB) với `USC` (Paper DB) gây tê liệt cổng `PROMOTE_TO_LIVE` và sai lệch báo cáo 100x:**
     - Trong **Live DB** (`data/paper_trading.sqlite3`), `LiveMT5TradingService._summarize_closed_deals` (`app/live_trading.py:500`) gọi `_convert_deal_profit_to_usd` chia `100` cho tài khoản `USC`, nên `closed_trades.realized_pnl` trong Live DB **luôn mang đơn vị `USD`**.
     - Ngược lại, trong **34+1 kho Paper DB**, khi `svc.account_currency == "USC"`, `PaperTradingService._currency_to_account(..., live=True)` (`app/paper_api.py:1706`) **nhân `100`** nên `closed_trades.realized_pnl` trong Paper DB **mang đơn vị `USC` (Cent)**.
     - Hệ quả dây chuyền:
       - `app/routine_state.py:555-556` đọc `closed_trades.realized_pnl` từ cả Live DB và Paper DB nhưng mặc định coi tất cả là `USD`, rồi nhân tiếp với `100.0` (`"pnl_usc": float(pnl_dec) * 100.0`). Một lệnh Paper thua `-50 USC` (`-$0.50 USD`) bị thổi phồng thành `-5,000 USC` (`-$50 USD`). Tại cổng thăng hạng `evaluate_promotion_gate` (`app/routine_state.py:691`), `p_dd_usc = max_dd_usd * 100.0` bị nhân kép `10,000x` so với USD (`100x` so với USC), vượt trần `dd_cap = 12% * live_equity_usc` chỉ sau 1 lệnh thua nhỏ → **khóa vĩnh viễn không cho bất kỳ luồng Paper nào được `PROMOTE_TO_LIVE` trên tài khoản Cent**!
       - `app/trading_report.py:553` gộp `filtered_closed = live_closed + paper_closed` cộng thẳng số `USD` của Live với số `USC` của Paper trên cùng biểu đồ Equity và bảng tổng kết ngày.
       - `app/notifier.py:908-921` in cứng ký hiệu `$` (`+$60.00`) cho lệnh Paper lãi `60 USC` (`$0.60`).
- **Thiết kế khắc phục triệt để:**
  1. **Chuẩn hóa SSOT đơn vị lưu trữ trong tất cả kho Paper/Live về `USD` (hoặc lưu kèm `account_currency` rõ ràng trong bảng `paper_account`):**
     - Cách sạch và đồng nhất nhất với Live DB & `FLOW_PAPER_INITIAL_BALANCE = 40.0` (USD): bổ sung cột `currency TEXT NOT NULL DEFAULT 'USD'` vào `paper_account` (migration tự động an toàn trong `PaperStore._migrate_schema`), VÀ trong `sync_all_paper_balances_to_live` quy đổi `live_balance` của tài khoản Cent (`USC`/`CENT`/`EUC`) về `USD` (`live_balance / 100`, giữ `account_currency = "USD"`) trước khi ghi vào các kho Paper. Khi đó 100% kho SQLite (cả Live DB lẫn 35 kho Paper) đều lưu `balance`, `realized_pnl`, `partial_realized_pnl` và `initial_risk` theo chuẩn **`USD` duy nhất**!
  2. Nếu vẫn muốn giữ hiển thị `USC` cho Paper: bắt buộc lưu cột `currency` trong bảng `paper_account` và cột `pnl_currency` (hoặc chuẩn hóa trong `load_closed_trades_readonly` / `trading_report.py` / `notifier.py` dựa trên `paper_account.currency` của từng DB để chia `100` về `USD` trước khi cộng gộp hay chấm cổng `evaluate_promotion_gate`).

---

### [BLOCKER-02] Thiếu kiểm tra `fail-closed` đối với Quote cũ (Stale Quote) và mất kết nối MT5 trong `LiveMT5TradingService` & `BossFlowManager`

- **Vị trí:**
  - `app/live_trading.py:1825-1834` (`open_position_with_risk`), `1999-2003` (`open_position`)
  - `app/market_data.py:338-347` (`MT5MarketDataService.get_latest_quote`)
  - `app/boss_flow.py:3264-3277` (`BossFlowManager._execute_decision`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  - `MT5MarketDataService.get_latest_quote` (`app/market_data.py:338-347`) bắt toàn bộ `Exception` khi `self.feed.latest_quote(symbol)` thất bại và **trả về bản ghi cũ lưu trong cache `self._latest_quotes.get(quote_key)`** (có thể đã cũ hàng phút hoặc hàng giờ khi terminal MT5 treo/mất mạng).
  - Trong khi `PaperTradingService._fresh_quote` (`app/paper_api.py:1686-1695`) kiểm tra chặt `self.market_data.connected` và `get_quote_age_seconds(symbol) <= MAX_QUOTE_AGE_SECONDS` (`15s`), thì `LiveMT5TradingService.open_position_with_risk` (`app/live_trading.py:1826`) và `LiveMT5TradingService.open_position` (`dòng 2000`) **không hề kiểm tra kết nối hay tuổi của quote**!
  - Nguy hiểm hơn:
    - Ở `app/live_trading.py:1831`, `now_ref_msc = int(quote.time_msc)` dùng chính mốc thời gian cũ của quote bị treo để kiểm tra ngắt mạch `-3.0R` và `cooldown`, tính `entry` + khối lượng `volume` trên giá cũ rồi bắn thẳng lệnh thị trường `mt5.TRADE_ACTION_DEAL` (khớp ở giá thị trường thật có thể đã trượt rất xa SL/TP dự tính).
    - Ở `app/boss_flow.py:3264-3277`, sau khi chờ LLM suy luận mất `5–35 giây`, Boss AI gọi `get_latest_quote(symbol)` để lấy giá khớp mà không kiểm tra `get_quote_age_seconds(symbol) <= MAX_QUOTE_AGE_SECONDS` hay `market_data.connected`.
- **Thiết kế khắc phục triệt để:**
  - Tạo hàm helper chuẩn `LiveMT5TradingService._require_fresh_quote(symbol: str) -> Quote` kiểm tra bắt buộc:
    1. `bool(getattr(self.market_data, "connected", False)) is True`
    2. `quote = self.market_data.get_latest_quote(symbol)` khác `None`, giá `bid > 0`, `ask >= bid` hữu hạn.
    3. `age = self.market_data.get_quote_age_seconds(symbol)` khác `None` và `age <= MAX_QUOTE_AGE_SECONDS`, đồng thời kiểm tra chéo `wall_age = time.time() - (quote.time_msc / 1000.0)` không vượt ngưỡng khi thị trường đang mở.
    4. Nếu vi phạm bất kỳ điều kiện nào → raise `PaperTradingError("A fresh live MT5 quote is required (fail-closed).")`.
  - Áp dụng `_require_fresh_quote` tại `LiveMT5TradingService.open_position_with_risk`, `LiveMT5TradingService.open_position`, và kiểm tra tương đương trong `BossFlowManager._execute_decision` ngay trước khi gọi executor.

---

### [BLOCKER-03] Hai instance `PaperTradingService` cùng trỏ vào 1 file SQLite cho các luồng lõi (`X1`, `X5`, `B1`, `E1`, `G1`) gây Race Condition cắt Partial Close 50% hai lần

- **Vị trí:**
  - `app/main.py:59-89` (`_process_market_tick`), `574-627` (`_init_slot_paper` + `ExperimentalFlowManager`)
  - `app/experimental_flows.py:1730-1739` (`ExperimentalFlowRunner.__init__`)
  - `app/paper_api.py:296-303` (`_hydrate_paper_lifecycle`), `558-635` (`process_tick`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  - Khi khởi tạo app, `app/main.py:574-605` tạo `PaperStore` + `PaperTradingService` cho `l1_services_by_symbol` và `l2_services_by_symbol` trỏ tới `core_slot_paper_db_relpath(sym, slot)`:
    - `data/xau_x1_paper_trading.sqlite3`, `data/xau_x5_paper_trading.sqlite3`, `data/btc_b1_paper_trading.sqlite3`, `data/eur_e1_paper_trading.sqlite3`, `data/gbp_g1_paper_trading.sqlite3`.
  - Ngay sau đó tại `app/main.py:620`, `ExperimentalFlowManager` tạo các `ExperimentalFlowRunner` cho `X1`, `X5`, `B1`, `E1`, `G1`, và mỗi runner lại tự khởi tạo **một `PaperStore` + `PaperTradingService` thứ hai hoàn toàn độc lập** trỏ vào **chính xác 5 file SQLite đó** (`app/experimental_flows.py:1730-1739`)!
  - Trên **mọi tick thị trường**, `_process_market_tick` (`app/main.py:72-88`) gọi tuần tự/đồng thời:
    1. `target_l1_svc.process_tick(quote)` và `target_l2_svc.process_tick(quote)`
    2. `experimental_flows.process_tick(quote)` (gọi `runner.service.process_tick(quote)`)
  - Mỗi `PaperTradingService` giữ một `self._lock = threading.RLock()` riêng trên RAM và bộ dictionary trạng thái vòng đời riêng (`_lifecycle_hydrated`, `_paper_partial_done`, `_paper_tp_extensions`, `_paper_defensive_locked`). Do `_hydrate_paper_lifecycle` (`app/paper_api.py:298`) thoát sớm ngay khi `position_id in self._lifecycle_hydrated`:
    - Ở tick `T0` ngay sau khi mở lệnh `pos_1` (khối lượng `0.04` lot), cả Service A (`l1_services_by_symbol`) và Service B (`runners["X1"].service`) đều nạp `pos_1` vào `_lifecycle_hydrated` của riêng mình với `_paper_partial_done["pos_1"] = False`, `_paper_tp_extensions["pos_1"] = 0`.
    - Ở tick `T1` khi giá chạm TP/1.5R: Service A chạy trước, chốt lời 50% (`0.02` lot, còn `0.02` lot) và nới TP lần 1 trong SQLite. Ngay lập tức trong cùng `_process_market_tick`, Service B chạy `process_tick(quote)`: Service B đọc `open_positions` từ SQLite (thấy vị thế vẫn mở với `0.02` lot), gọi `_hydrate_paper_lifecycle("pos_1")` nhưng bị bỏ qua vì `"pos_1"` đã nằm trong `Service_B._lifecycle_hydrated` với `_paper_partial_done["pos_1"] == False`! Thế là Service B **cắt tiếp 50% lần thứ hai** (`0.01` lot) và ghi đè `partial_volume` / `partial_realized_pnl` / `tp_extensions` của lần cắt đầu tiên trong bảng `paper_position_lifecycle`!
- **Thiết kế khắc phục triệt để:**
  - Chia sẻ **duy nhất 1 instance `(PaperStore, PaperTradingService)` cho mỗi đường dẫn file SQLite đã chuẩn hóa (`Path.resolve()`)**:
    - Truyền registry `shared_paper_services_by_db_path` từ `app/main.py` vào `ExperimentalFlowManager` (hoặc để `l1_services_by_symbol` / `l2_services_by_symbol` tham chiếu thẳng tới `experimental_flows.runners[fid].service` và `runner.store`).
    - Trong `_process_market_tick` (`app/main.py:72-89`), khử trùng lặp `id(svc)` (dùng tập `visited_service_ids: set[int]`) để mỗi `PaperTradingService` chỉ được gọi `process_tick(quote)` **đúng 1 lần duy nhất** trên mỗi tick.

---

### [BLOCKER-04] `PaperTradingService._require_daily_loss_allowed` là hàm rỗng — toàn bộ chế độ Paper không chặn ngắt mạch ngày `-3.0R` (`FLOW_DAILY_STOP_R`) lẫn `DAILY_LOSS_FRACTION`

- **Vị trí:**
  - `app/paper_api.py:854, 911-934, 991` (`_require_daily_loss_allowed`)
  - `app/experimental_flows.py:4420-4465` (`ExperimentalFlowRunner._execute_entry`)
  - Đối chiếu với Live: `app/live_trading.py:1735-1813` (`_enforce_live_portfolio_guard`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  - Trong `app/paper_api.py:911-934`, hàm `_require_daily_loss_allowed(reference_time_msc)` chỉ tính `baseline_equity` đầu phiên rồi lưu vào DB, sau đó **kết thúc hàm mà không hề gọi `daily_loss_reached(...)` hay kiểm tra ngưỡng lỗ ngày nào**!
  - Đồng thời, khi một luồng chạy ở chế độ Paper (`use_live=False`), `ExperimentalFlowRunner._execute_entry` gọi `self.service.open_position_with_risk(...)` mà không có bất kỳ chốt chặn `FLOW_DAILY_STOP_R = -3.0R` nào (trong khi ở chế độ Live, `LiveMT5TradingService._enforce_live_portfolio_guard` chặn cứng ở `-3.0R/ngày` cho các mã trụ cột `XAU`, `BTC`, `USTEC`, `USOIL`).
  - Hệ quả: Trong một ngày thị trường quét hai đầu, luồng Paper có thể vào liên tiếp và thua `-5R`, `-8R`, lệch hoàn toàn với Live MT5 và làm nhiễu thống kê `daily_flow_promotion_audit.py` / `parity_drift_audit.py`.
- **Thiết kế khắc phục triệt để:**
  - Kiểm tra đối chiếu với `scripts/backtest_live_parity.py`:
    1. Đồng bộ chốt chặn `FLOW_DAILY_STOP_R` (`-3.0R` trong ngày UTC dựa trên tổng `realized_pnl / initial_risk` của các lệnh đóng trong ngày thuộc cùng luồng) giữa `LiveMT5TradingService`, `ExperimentalFlowRunner` (chế độ Paper) và `scripts/backtest_live_parity.py`.
    2. Hoàn thiện `_require_daily_loss_allowed` trong `PaperTradingService` gọi `daily_loss_reached(current_equity, baseline, DAILY_LOSS_FRACTION)` (có tôn trọng cờ `bypass_daily_loss` khi người dùng bật thủ công).

---

### [MAJOR-01] Hỏng tái dựng cấu hình lịch sử PIT (`reconstruct_pit_config_at_msc`) khi cập nhật tham số L2 qua `/api/bridge/smc-params`

- **Vị trí:**
  - `app/bridge_api.py:468-513` (`bridge_update_smc_params`)
  - `app/config_ledger.py:217-293, 345-377` (`append_config_ledger_entry`, `reconstruct_pit_config_at_msc`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  - Khi pipeline tự tinh chỉnh lúc `04:00` gọi `POST /api/bridge/smc-params` để cập nhật tham số cho luồng khe 2 (`X5` hoặc `E1`), `bridge_update_smc_params` (`app/bridge_api.py:468-510`) chụp `old_vals` / `new_vals` từ `PaperAutoState` với tên cột `l2_trigger_tf`, `l2_setup_tf`, `l2_macro_tf`, `l2_buffer_atr_mult`, `l2_swing_left`, rồi ghi thẳng các tên khóa `l2_*` này vào `data/config_ledger.jsonl` dưới `flow: "X5"` (hoặc `"E1"`).
  - Ngoài ra ở `dòng 495`, tập `l1_keys = {"displacement_mult", "buffer_atr_mult", "swing_left"}` bỏ sót `trigger_tf`, `setup_tf`, `macro_tf`, `max_penetration_atr`, `min_wick_body_ratio`, `eqh_tolerance_atr` của khe 1 (`X1`, `B1`, `G1`, `J1`).
  - Khi `tools/parity_drift_audit.py` gọi `reconstruct_pit_config_at_msc(current_cfg, ledger_rows, at_msc, flow_id="X5")` với `current_cfg` là dictionary `ExperimentalFlowConfig` (dùng tên trường chuẩn `trigger_tf`, `buffer_atr_mult`, `swing_left`), hàm rollback sẽ chèn các khóa rác `l2_buffer_atr_mult` vào `pit` và **giữ nguyên giá trị mới của `buffer_atr_mult`, `swing_left`, `trigger_tf`** → tái dựng sai cấu hình quá khứ và báo động giả `PARITY_LOGIC_ALERT`!
- **Thiết kế khắc phục triệt để:**
  - Trong `bridge_update_smc_params`, chụp `old_exp_cfg = asdict(runner.config)` trước khi gọi `_sync_exp_runner_for_core_slot` và `new_exp_cfg = asdict(runner.config)` sau khi đồng bộ (hoặc ánh xạ chuẩn 1:1 tên khóa `l2_buffer_atr_mult -> buffer_atr_mult`, `l2_swing_left -> swing_left`, `l2_trigger_tf -> trigger_tf`...) trước khi ghi `append_config_ledger_entry`.
  - Trong `reconstruct_pit_config_at_msc`, bổ sung bảng ánh xạ tương thích ngược `_LEGACY_LEDGER_KEY_ALIASES = {"l2_buffer_atr_mult": "buffer_atr_mult", "l2_swing_left": "swing_left", "l2_trigger_tf": "trigger_tf", "l2_setup_tf": "setup_tf", "l2_macro_tf": "macro_tf"}` để các dòng lịch sử đã ghi trong `config_ledger.jsonl` vẫn rollback chính xác.

---

### [MAJOR-02] Split-Brain Cấu Hình 3 Tầng SSOT (`experimental_flow_configs` ↔ `flows_seed.json` ↔ `paper_symbol_auto_state`) & Crash Startup Khi SQLite Bị Khóa Tạm Thời

- **Vị trí:**
  - `app/experimental_flows.py:4846` (`ExperimentalFlowManager.__init__`), `5340-5345` (`_save_overrides`), `5592-5876` (`update_flow_config`)
  - `app/paper_api.py:2174-2320` (`update_auto_l1_config`, `update_auto_l2_config`, `update_auto_timeframes`)
  - `app/effective_config.py:24, 113-163` (`_load_db_flow_overrides`, `resolve_effective_config_snapshot`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  1. **Không đồng bộ xuống Tier-2 (`configs/flows_seed.json`) và `SMCAutoEngine`:** Khi chạy WebApp (`_use_db_config=True`), `ExperimentalFlowManager._save_overrides` (`app/experimental_flows.py:5340-5345`) chỉ ghi vào bảng SQLite `experimental_flow_configs` rồi `return` ngay ở dòng `5344` mà không ghi xuống `configs/flows_seed.json`. Đồng thời, gọi `PUT /api/flows/{flow_id}/config` cho các luồng lõi (`X1`, `X5`, `B1`, `E1`, `G1`, `J1`) không cập nhật ngược sang `paper_symbol_auto_state` của `SMCAutoEngine`, gây lệch trạng thái giữa giao diện 34 luồng (`/api/flows`) và thẻ Auto L1/L2 (`/api/paper/auto`) cũng như gây cờ `CONFIG_DRIFTED` trong `research_journal.py drift`.
  2. **Crash FastAPI lúc khởi động khi SQLite bận:** `resolve_effective_config_snapshot` (`app/effective_config.py:140-150`) bọc `try/except sqlite3.Error` để chuyển sang trạng thái `degraded`, nhưng ngay sau đó `ExperimentalFlowManager.__init__` (`app/experimental_flows.py:4846`) gọi thẳng `self.config_store.get_experimental_flow_configs()` không có `try/except` → nếu tiến trình kiểm toán/CLI bên ngoài đang giữ khóa ghi SQLite quá timeout ngắn, toàn bộ WebApp sập ngay khi boot.
- **Thiết kế khắc phục triệt để:**
  - Khi `_save_overrides` lưu cấu hình runtime vào SQLite `experimental_flow_configs`, thực hiện ghi nguyên tử (`atomic_write_json`) đồng bộ xuống `configs/flows_seed.json` (khi không phải custom test path) và đồng bộ 2 chiều với `paper_symbol_auto_state` cho 6 luồng khe lõi (`X1`, `X5`, `B1`, `E1`, `G1`, `J1`).
  - Bọc `try/except sqlite3.Error` tại `ExperimentalFlowManager.__init__` (dùng dữ liệu từ `effective_config_snapshot` đã nạp và đánh dấu `degraded_reasons` để chặn Live fail-closed nhưng không làm crash WebApp).

---

### [MAJOR-03] Rò rỉ File Handle `np.memmap` trên Windows & Job `daily-mmap-cleanup` Xóa Hỏng `MmapBundle` Đang Hoạt Động

- **Vị trí:**
  - `app/vector_core/market_tensor.py:162-164, 478-546, 572-606, 800-829`
  - `app/main.py:833-857` (`cleanup_stale_mmaps_daily`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  1. **Job dọn dẹp 20:45 UTC xóa nhầm bundle đang mount:** `cleanup_stale_mmap_dirs` (`app/vector_core/market_tensor.py:800-829`) quét `scratch/` và `%TEMP%`, tìm mọi thư mục có chuỗi `"mmap"` trong tên mà `child.stat().st_mtime <= now - 24h`, rồi gọi `shutil.rmtree(child, ignore_errors=True)`. Trên Windows NTFS, việc đọc dữ liệu zero-copy từ `MmapBundle` **không cập nhật `st_mtime` của thư mục cha**. Nếu hệ thống hoặc tiến trình nghiên cứu dài ngày mount `RADAR_VECTOR_MMAP_DIR=scratch/mmap_bundle_prod` quá 24 giờ, job `daily-mmap-cleanup` sẽ xóa mất `manifest.json` và các file `.bin` chưa nạp vào cache, trong khi các file `.bin` đang mở `mmap` bị Windows giữ lại → biến thư mục bundle thành trạng thái hỏng nửa vời!
  2. **Rò rỉ handle `mmap` khi mở cột lỗi giữa chừng:** Trong `MmapBundle.get_ohlcv_tensor` (`dòng 572-578`) và `get_stream_tensor` (`dòng 601-606`), 5–6 mảng `np.memmap` được mở nối tiếp nhau mà không có khối `try/except` đóng các mảng đã mở trước đó nếu file cột thứ 4 hoặc thứ 5 bị thiếu/hỏng. Trên Windows, handle file `mmap` chưa đóng sẽ chặn xóa file/thư mục (`PermissionError: [WinError 32]`) cho tới khi bộ thu gom rác chạy. Ngoài ra, `PriceStreamTensor.slice_after` (`dòng 162-164`) trả về lát cắt `np.memmap` view giữ tham chiếu `.base._mmap` sống ngoài `MmapBundle`.
- **Thiết kế khắc phục triệt để:**
  - Trong `cleanup_stale_mmap_dirs`:
    1. Bỏ qua tuyệt đối thư mục trùng với `os.getenv("RADAR_VECTOR_MMAP_DIR")` (sau khi `.resolve()`).
    2. Chỉ xóa thư mục chứa `manifest.json` đúng định dạng `radar_mmap_bundle_v1` (tránh xóa nhầm thư mục nghiên cứu có chữ `"mmap"` trong tên), và dùng cơ chế file khóa `.active.lock` (`msvcrt.locking`) khi `MmapBundle` đang mở để `cleanup_stale_mmap_dirs` kiểm tra non-blocking lock trước khi xóa bất kỳ file nào bên trong.
  - Trong `get_ohlcv_tensor` và `get_stream_tensor`: thu thập từng `np.memmap` vào danh sách tạm `opened_cols` trong khối `try/except`; nếu có bất kỳ lỗi nào khi mở các cột tiếp theo thì gọi `_close_memmap_array` cho toàn bộ `opened_cols` trước khi raise lỗi. Trong `PriceStreamTensor.slice_after`, trả về `np.asarray(..., copy=False)` hoặc view `np.ndarray` thuần (`tk_t.view(np.ndarray)`) khi kích thước lát cắt nhỏ để tránh phát tán đối tượng subclass `np.memmap`.

---

### [MAJOR-04] Điểm mù lỗ hổng mất Tick nhiều giờ nằm giữa `[start_msc, horizon_msc]` và rớt Tick biên trong `PriceStreamTensor.slice_after`

- **Vị trí:**
  - `app/vector_core/market_tensor.py:153-186` (`PriceStreamTensor.slice_after`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  - `slice_after(start_msc, horizon_msc)` chỉ kiểm tra 2 đầu mút:
    1. Tick đầu tiên cách `start_msc` không quá `120_000 ms` (`(int(self.tick_msc[i_tk]) - s_ms) <= 120_000`).
    2. Nếu `int(tk_t[-1]) < horizon_msc` thì mới nối thêm chuỗi giá nến tổng hợp `sub_msc` vào **phía sau `tk_t[-1]`** (`dòng 165-177`).
  - **Kịch bản lỗi nghiêm trọng:** Giả sử lệnh mở lúc `10:00`, Parquet có tick từ `10:00` đến `10:15`, sau đó VPS/MT5 mất kết nối 6 tiếng (`10:15 -> 16:15` không có file/dữ liệu tick nhưng có nến `1min` OHLCV backfill), rồi từ `16:15 -> 22:00` lại có tick bình thường. Khi `horizon_msc = 20:00`:
    - Tick đầu tiên cách `start_msc` = `1s <= 120s` (Đạt).
    - Tick cuối cùng `tk_t[-1] = 20:00 >= horizon_msc` (Đạt).
    - Hàm trả về `is_tick=True` với **khoảng trống mù 6 tiếng (`10:15 -> 16:15`) hoàn toàn không có giá nào**, bỏ sót toàn bộ các pha quét SL/TP/BE diễn ra trong 6 tiếng đó!
  - Ngoài ra, ở `dòng 159`, `np.searchsorted(self.tick_msc, s_ms, side="right")` loại bỏ các tick có `tick_msc == start_msc` (tick đầu tiên của mili-giây đóng nến), trong khi `sub_msc` ở `dòng 180` cũng dùng `side="right"`.
- **Thiết kế khắc phục triệt để:**
  - Khi trích xuất `tk_t = self.tick_msc[i_tk:i_end]`, kiểm tra khoảng cách lớn nhất giữa các tick liên tiếp `np.diff(tk_t)` (và khoảng cách từ `tk_t[-1]` tới `horizon_msc`). Nếu xuất hiện bất kỳ khoảng trống nội tại `gap > 120_000 ms` nào mà `self.sub_msc` có dữ liệu trong khoảng trống đó, tự động ghép xen kẽ (`merge` theo thứ tự thời gian) các điểm `sub_msc` lấp đầy đúng những khoảng trống `> 120s` đó.
  - Rà soát mốc `start_msc`: đảm bảo nhất quán quy ước sau khi khớp lệnh tại `entry_time_msc` (nếu lệnh khớp ở tick đầu tiên sau `bar_close_msc`, truyền đúng `fill_tick_msc` để chỉ xét các tick sau thời điểm khớp mà không bỏ sót tick hợp lệ).

---

### [MAJOR-05] Vi phạm cô lập lệnh Manual (`PROTECT_MANUAL_POSITIONS=false`) & Lỗi Hardcode `entry ± 10` trong `_default_manual_sl_tp`

- **Vị trí:**
  - `app/paper_api.py:936, 984, 2835-2840` (`_default_manual_sl_tp`, `MANUAL_SL_TP_OFFSET = Decimal("10")`)
  - `app/live_trading.py:39, 235-253` (`_position_origin`), `2017-2021` (`open_position`), `2536-2556` (`process_tick`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  1. **Hardcode `±10` phá hỏng lệnh Manual trên FX, Dầu và Crypto:** Khi mở lệnh Manual không nhập SL/TP trên UI Paper hoặc Live, `_default_manual_sl_tp` cộng/trừ cứng `Decimal("10")` vào giá khớp:
     - Với `EURUSDc` (`1.0850`) hoặc `GBPUSDc` (`1.3000`): lệnh BUY có `SL = 1.0850 - 10 = -8.9150` → văng lỗi `PaperTradingError("Stop Loss must be positive")` (không thể đặt lệnh Manual BUY không SL!). Lệnh SELL có `SL = 11.0850` (cách `100,000 pips`!).
     - Với `BTCUSDc` (`90,000`): `±10 USD` nhỏ hơn cả spread + broker stops level → bị MT5 từ chối ngay lập tức!
  2. **Rò rỉ thông báo & nguy cơ nhận nhầm lệnh Manual trên MT5:**
     - Tại `app/live_trading.py:2536-2550`, ngay cả khi `settings.protect_manual_positions = False`, vòng lặp `process_tick` vẫn theo dõi và bắn thông báo Telegram `notify_sltp_modified` mỗi khi nhà giao dịch kéo tay SL/TP của lệnh Manual (`magic=0`) trên biểu đồ MT5.
     - Tại `app/live_trading.py:246-252`, điều kiện `if magic in (None, self.magic): return core_slot_primary_origin(sym_up, slot)` gán mọi lệnh có `magic is None` (khi payload/struct thiếu trường `magic`) và không có comment `SMC_` thành lệnh Auto của bot (`auto_x1`, `auto_b1`...) thay vì `"manual"`, dẫn tới nguy cơ bot can thiệp BE/Trailing/Partial Close lên lệnh không phải của bot!
- **Thiết kế khắc phục triệt để:**
  - Trong `_position_origin` (`app/live_trading.py:235-253`): fail-closed về `"manual"` khi `magic is None` và không có comment định danh hợp lệ `SMC_...` hay bản ghi `position_origins` trong DB (chỉ nhận diện là lệnh Auto khi `magic == self.magic` một cách tường minh hoặc đã lưu `origin != "manual"` trong SQLite).
  - Khi `not self.settings.protect_manual_positions` và `pos_origin == "manual"`: bỏ qua luôn cả nhánh `notify_sltp_modified` (không làm phiền thao tác tay của trader trên MT5).
  - Thay hằng số cứng `MANUAL_SL_TP_OFFSET = Decimal("10")` bằng khoảng cách động dựa trên `get_risk_profile(symbol)` (ví dụ `sl_dist = max_dist` và `tp_dist = tp_floor` hoặc `1.5 * min_dist`, làm tròn chuẩn qua `_snap_price`), đảm bảo hợp lệ trên mọi tài sản từ `EURUSDc` (`0.00150`) tới `BTCUSDc` (`800.0`).

---

### [MAJOR-06] Lệch chuẩn vòng đời `Paper ↔ Live` của Boss AI: `_manage_break_even_on_tick` dời SL sớm ở `1.0R` với `0 offset` không khóa luồng

- **Vị trí:**
  - `app/boss_flow.py:2550-2625` (`_manage_break_even_on_tick`), `2827-2830` (`BossFlowManager.process_tick`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  - Trong `BossFlowManager.process_tick(quote)` (`app/boss_flow.py:2827-2830`):
    1. Dòng `2827` gọi `self.service.process_tick(quote)` — áp dụng hợp đồng vòng đời chuẩn toàn hệ thống (`BE_TRIGGER_RR = 1.2R` kèm `be_offset` bù phí spread/commission, Pre-News Shield, Partial Close 50%, Trailing).
    2. Ngay dòng `2829`, Boss gọi tiếp `self._manage_break_even_on_tick(quote)`: hàm này kiểm tra nếu giá đạt **`1.0R`** thì gọi thẳng `self.store.update_position_stop_loss(pid, p.entry_price)` (**dời SL về đúng giá Entry với `0 offset`**, không đi qua `self.service._lock`, và không gửi thông báo chuẩn)!
  - Trong khi đó, khi Boss chạy ở chế độ **Live MT5**, vị thế của Boss (`origin="flow_BOSS"`) được quản lý hoàn toàn bởi `LiveMT5TradingService.process_tick` ở ngưỡng **`1.2R + be_offset`**. Điều này tạo ra độ lệch vòng đời trực tiếp giữa **Boss Paper (`1.0R`, `offset=0`)** và **Boss Live (`1.2R`, `offset=be_offset`)**, đồng thời gây tranh chấp ghi SQLite ngoài `PaperTradingService._lock`.
- **Thiết kế khắc phục triệt để:**
  - Loại bỏ hàm dư thừa `_manage_break_even_on_tick` khỏi `BossFlowManager.process_tick` để Boss Paper dùng chung 100% hợp đồng vòng đời `PaperTradingService.process_tick` (`1.2R + be_offset`), khớp `1:1` với `LiveMT5TradingService` của Boss Live.

---

### [MAJOR-07] Mất trạng thái Cooldown khi chuyển đổi `Paper ⇄ Live` giữa phiên & Mất tập Dedup vùng Killzone khi Restart App

- **Vị trí:**
  - `app/experimental_flows.py:1750-1753` (`_ict_2022_seen_zones`, `_silver_bullet_seen_zones`, `_silver_bullet_used_windows`, `_ote_seen_zones`)
  - `app/experimental_flows.py:3878-3900` (`failed_pool_cooldown_hours`), `4091-4119` (`_is_in_same_side_sl_cooldown`)
  - `app/live_trading.py:1756-1813` (`_enforce_live_portfolio_guard`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  1. **Mất cooldown khi đổi chế độ `Paper ⇄ Live`:** Khi `use_live=True`, `ExperimentalFlowRunner._is_in_same_side_sl_cooldown` (`dòng 4098`) và bộ lọc `failed_pool_cooldown_hours` (`dòng 3879`) **chỉ đọc `self.live_executor.store`** (`data/paper_trading.sqlite3`) mà bỏ qua `self.store` (kho Paper riêng của luồng). Nếu một luồng vừa cắn SL trên Paper lúc `08:00` rồi được thăng hạng lên Live lúc `09:00` (hoặc ngược lại vừa cắn SL trên Live rồi bị giáng xuống Paper), bộ đếm `same_side_sl_cooldown_hours` và `failed_pool_cooldown_hours` bị xóa trắng, cho phép vào lại ngay cùng chiều/cùng mỏ thanh khoản vừa thua!
  2. **Mất dedup cửa sổ Killzone khi khởi động lại app:** Các tập `_silver_bullet_used_windows`, `_silver_bullet_seen_zones`, `_ict_2022_seen_zones`, `_ote_seen_zones` chỉ nằm trên RAM. Nếu FastAPI restart lúc `14:35 UTC` ngay sau khi luồng Silver Bullet vừa mở và đóng 1 lệnh lúc `14:15 UTC` trong cùng cửa sổ `14:00–15:00 UTC`, sau khi khởi động lại luồng sẽ bắn thêm lệnh thứ 2 trong cùng cửa sổ Silver Bullet (vượt giới hạn 1 lệnh/cửa sổ của chiến lược).
  3. **Fallback mẫu số `1R` sau thua lỗ trong `_enforce_live_portfolio_guard`:** Tại `app/live_trading.py:1760`, khi thiếu `initial_risk` trong bảng `paper_position_lifecycle`, `one_r_usd = risk_equity * TRADE_RISK_FRACTION` dùng `risk_equity` **hiện tại (đã bị trừ lỗ)** thay vì vốn đầu ngày, và mốc cắt ngày dùng `00:00 UTC` trong khi `DAILY_LOSS_FRACTION` dùng mốc phiên `GMT+7`.
- **Thiết kế khắc phục triệt để:**
  - Trong `_is_in_same_side_sl_cooldown` và nhánh kiểm tra `failed_pool_cooldown_hours`: đọc hợp nhất lịch sử lệnh đóng trong cửa sổ cooldown từ **cả hai kho** (`self.store` + các lệnh có `origin == self.origin_tag` trong `self.live_executor.store`).
  - Khôi phục (`hydrate`) `_silver_bullet_used_windows` / `_seen_zones` khi khởi động `ExperimentalFlowRunner` từ lịch sử các lệnh đã mở trong vòng `24h` gần nhất của cả kho Paper và kho Live (dựa theo `opened_at_msc` quy về cửa sổ Killzone).

---

### [MAJOR-08] Job hàng giờ `XX:00:05 UTC` chốt `now_dt` *trước* 56 cuộc gọi đồng bộ MT5, làm trễ cập nhật Map Plan 1H & Khiên Tin Đỏ tới 15 phút

- **Vị trí:**
  - `app/main.py:184-235` (`_run_htf_ohlcv_sync_cycle`), `755-788` (`sync_htf_ohlcv_periodically`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  - Tại `app/main.py:757`, `now_dt = datetime.now(timezone.utc)` được lấy **trước** khi gọi `_run_htf_ohlcv_sync_cycle`. Bên trong `_run_htf_ohlcv_sync_cycle`, vòng lặp đồng bộ tới `7 mã × 8 khung = 56` lượt `fetch_rates` từ MT5 và ghi Parquet, sau đó mới dùng lại biến `now_dt` cũ ở `dòng 211` (`cur_hour_epoch = int(now_dt.timestamp()) // 3600`) và `dòng 220` (`as_of_utc=now_dt`)!
  - **Kịch bản lỗi thực tế:** Khi khởi động/restart server vào lúc `11:59:53 UTC`, sau `await asyncio.sleep(3.0)` (`dòng 746`), chu kỳ đầu tiên bắt đầu lúc `11:59:56 UTC` (`now_dt = 11:59:56`, `cur_hour_epoch = 11`). Quá trình kéo 56 khung nến MT5 mất `10–15 giây`, kết thúc lúc `12:00:08 UTC`:
    1. `rebuild_plan_fn(..., as_of_utc=11:59:56)` chạy lúc `12:00:08` nhưng cắt bỏ toàn bộ nến `1H` / `4H` vừa đóng lúc `12:00:00 UTC` vì `as_of_utc` vẫn là `11:59:56`!
    2. `last_rebuilt_hour_epoch` chỉ được cập nhật thành `11`.
    3. Tới `dòng 781`, `now_ep = datetime.now(timezone.utc).timestamp()` đã là `12:00:09` (vượt qua mốc `12:00:05`), nên `sleep_s` ngủ một mạch tới **`12:15:05 UTC`**! Toàn bộ 35 luồng giao dịch suốt 15 phút đầu giờ mới (`12:00:05 -> 12:15:05 UTC`) với bản đồ thanh khoản cũ và lịch tin đỏ chưa làm mới!
- **Thiết kế khắc phục triệt để:**
  - Trong `_run_htf_ohlcv_sync_cycle`: lấy lại thời gian thực `post_sync_dt = datetime.now(timezone.utc)` **ngay sau khi** hoàn tất vòng lặp đồng bộ nến OHLCV từ MT5, rồi dùng `post_sync_dt` để tính `cur_hour_epoch` và truyền `as_of_utc=post_sync_dt` vào `rebuild_plan_fn`.

---

### [MAJOR-09] Thiếu luồng thứ 35 (`BOSS`) trong `execution_mode.py` & `routine_state.py`; Lỗi phân loại sai `J1` và nuốt cảnh báo đa luồng trong `notifier.py`

- **Vị trí:**
  - `app/execution_mode.py:55-82` (`collect_runtime_flow_modes`)
  - `app/routine_state.py:617-676` (`discover_peer_flows_readonly`), `916-955` (`update_routine_context_state`)
  - `app/notifier.py:809-831` (`_resolve_flow_entry_profile`), `1022-1043` (`format_circuit_breaker_blocked_message`), `1079-1085` (`notify_circuit_breaker_blocked`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  1. **Bỏ sót luồng `BOSS` trong trạng thái thực thi tổng thể:** `collect_runtime_flow_modes` (`app/execution_mode.py:55-82`) chỉ gom `auto_engine` và `experimental_flows` (34 luồng SMC), không truyền `boss_flow`. Nếu 34 luồng SMC đều đang ở `PAPER` nhưng `BOSS` đang bật `LIVE` (hoặc bị `BLOCKED`), `/api/bridge/status` báo sai `effective_trading_mode = "paper"` thay vì `"mixed"` / `"blocked"`.
  2. **Bất đối xứng thống kê `BOSS` trong `routine_state.py`:** Ở `app/routine_state.py:926`, `live_all_7d` cộng gộp cả các lệnh `flow_BOSS` trong Live DB vào tổng PnL 7 ngày, nhưng `discover_peer_flows_readonly` (`dòng 617`) không quét kho thứ 35 `data/boss_paper.db`, khiến `paper_isolated_7d`, `losing_streak_flows` và `evaluate_all_flows_promotion` hoàn toàn mù trước hiệu suất của `BOSS`.
  3. **Gán nhầm chiến lược `J1` và dùng Timeframe cũ trên Telegram:**
     - Tại `app/notifier.py:809`, `if flow_id in ("L1", "X1", "B1", "J1", "G1"):` gán cứng `J1` là `"Strong Order Block Retest"`, trong khi `J1` hiện hành là **`"range_mean_reversion"` (`JPY J1: Range Mean-Reversion 30m/1h/4h`)**!
     - Tại `app/notifier.py:822`, hàm tra cứu `DEFAULT_EXPERIMENTAL_FLOWS` (hằng số cứng trong code Python) thay vì cấu hình hiệu lực từ `resolve_effective_flow_configs()`, khiến thông báo Telegram in sai khung thời gian nếu luồng đã được đổi TF trong SQLite/`flows_seed.json`.
     - Tại `app/notifier.py:1079-1085`, `_last_sent_cb_blocked_keys` chỉ dùng khóa `sym_key` (`symbol.upper()`) mà không kèm `flow`: nếu `X1` và `X4` (cùng `XAUUSDc`) cùng bị Circuit Breaker chặn ở cùng thời điểm đóng nến `5min`, thông báo của luồng thứ hai bị nuốt mất.
- **Thiết kế khắc phục triệt để:**
  - Bổ sung tham số tùy chọn `boss_flow: Any | None = None` vào `collect_runtime_flow_modes` (ghi nhận khóa `"BOSS"`), truyền từ `bridge_api.py` và `main.py`.
  - Tách bạch hoặc bổ sung đầy đủ `BOSS` (`data/boss_paper.db` + `origin="flow_boss"`) vào `routine_state.py` để số liệu `live_7d` và `paper_isolated_7d` đối xứng 1:1.
  - Trong `notifier.py`: tra cứu trực tiếp cấu hình hiệu lực runtime từ `resolve_effective_flow_configs()` cho mọi `flow_id` (kể cả `X1`, `B1`, `G1`, `J1`, `X5`, `E1`...), ánh xạ tên chiến lược theo `cfg.poi_kind` thay vì hardcode danh sách ID, và đổi khóa dedup `_last_sent_cb_blocked_keys` thành `(sym_key, (flow or "").upper())`.

---

### [MAJOR-10] Race Condition Chiếm Cổng TCP `8000` trong `_restart_uvicorn_process` Làm Sập Hoàn Toàn Server Khi Duyệt Bản Vá Tháng

- **Vị trí:**
  - `app/main.py:1989-2009` (`_restart_uvicorn_process`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  - Khi người dùng bấm duyệt áp dụng cấu hình kiểm toán tháng (`/api/audit/monthly-report/approve`), `_restart_uvicorn_process` gọi `subprocess.Popen([sys.executable, "-m", "uvicorn", "app.main:app", "--host", host, "--port", port])` **ngay khi tiến trình cha vẫn đang mở và giữ socket lắng nghe trên cổng `8000`**, rồi mới ngủ `0.4s` và tự gửi `SIGTERM` (`os.kill(os.getpid(), signal.SIGTERM)`).
  - Trên Windows, tiến trình con `uvicorn` khởi tạo socket và gọi `bind((host, 8000))` trước khi tiến trình cha kịp đóng hoàn toàn lifespan (vốn phải chờ dừng background tasks, MT5 feed, Boss worker mất vài giây) → tiến trình con văng `OSError: [WinError 10048] Only one usage of each socket address is normally permitted` và chết ngay lập tức, trong khi tiến trình cha cũng tắt theo `SIGTERM` → **hệ thống ngừng hoạt động hoàn toàn**!
- **Thiết kế khắc phục triệt để:**
  - Khởi chạy một tiến trình trampoline Python siêu nhẹ (`subprocess.Popen([sys.executable, "-c", ...], creationflags=DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP, close_fds=True)`) nhận `--parent-pid`, chờ tiến trình cha (`os.getpid()`) thoát hẳn và cổng `port` thực sự được giải phóng (kiểm tra đóng socket thành công với timeout 30s), sau đó mới `exec` / spawn `uvicorn app.main:app`.

---

### [MAJOR-11] Phân loại sai kết quả lệnh Live có Partial Close (`+0.75R` bị gán `"break_even"`) & Lệch chuẩn hóa `digits` trong `_snap_price`

- **Vị trí:**
  - `app/live_trading.py:57-59` (`_snap_price`), `451-528` (`_summarize_closed_deals`), `592-625`
  - `app/smc_risk.py:510-532` (`classify_close_outcome`)
  - `app/paper_api.py:1135-1145` (Paper runner close), `2829-2832` (`_snap_price`)
- **Phân tích nhân quả & kịch bản gây lỗi:**
  1. **Lệch phân loại `win` vs `break_even` giữa Live và Paper cho lệnh đã chốt lời 50%:**
     - Ở **Paper** (`app/paper_api.py:1138`), khi lệnh đã cắt `partial_done=True` (chốt 50% ở `+1.5R`) và sau đó 50% runner còn lại quay về cắn BE SL, tổng `total_pnl > 0` nên Paper tự nâng `final_reason = "take_profit"` (ghi `close_note = "partial_tp_runner_sl"`), được chấm là **`"win"`**.
     - Ngược lại ở **Live MT5** (`app/live_trading.py:451-528`), `_summarize_closed_deals` cộng tổng PnL của cả 2 deal OUT (`+0.75R > 0`), nhưng lấy `reason` từ deal cuối cùng `out_deals[-1]` (`DEAL_REASON_SL` → `"stop_loss"`), đồng thời `pos.stop_loss` lúc đó đang nằm tại `entry + be_offset`. Khi truyền vào `classify_close_outcome` (`app/smc_risk.py:527`), do `r == "stop_loss"`, `pnl_val > 0` và `abs(sl - entry) <= be_offset * 1.35`, hàm trả về **`"break_even"`** thay vì **`"win"`**! Điều này làm tụt `Winrate` thống kê của Live so với Paper/Backtest và gửi sai tiêu đề thông báo Telegram (`HÒA VỐN (BE)` cho một lệnh lãi `+0.75R`!).
  2. **Lệch hàm làm tròn giá `_snap_price` giữa `live_trading.py` và `paper_api.py`:**
     - `app/live_trading.py:57-59` tính `(value / spec.tick_size).quantize(Decimal("1")) * spec.tick_size` mà không chuẩn hóa exponent theo `spec.digits`.
     - `app/paper_api.py:2829-2832` thêm bước `.quantize(Decimal(1).scaleb(-spec.digits))`. Nếu `spec.tick_size` có số chữ số thập phân khác `spec.digits` (ví dụ `tick_size = Decimal("0.05")` hoặc `Decimal("0.10")` với `digits = 2`), `live_trading._snap_price` có thể tạo `Decimal` có bậc mũ không khớp `decimal_quantum` trong `paper_trading._validate_price` (`app/paper_trading.py:262`).
- **Thiết kế khắc phục triệt để:**
  - Trong `LiveMT5TradingService` khi đồng bộ lệnh đóng (`_reconcile_closed_position` / `_summarize_closed_deals`): tra cứu `lc = self.store.get_position_lifecycle(str(ticket))` (hoặc nhận biết có `len(out_deals) >= 2`); nếu `partial_tp_done` hoặc `len(out_deals) >= 2` mà `realized_pnl > be_fee_band` (lãi ròng thực sự vượt biên phí BE), nâng `reason` / `outcome` thành `"win"` kèm `close_note = "partial_tp_runner_sl"` đồng bộ 1:1 với `PaperTradingService`.
  - Hợp nhất `_snap_price` về một hàm dùng chung duy nhất trong `app/symbol_specs.py` (dùng `ROUND_HALF_UP` hoặc `ROUND_HALF_EVEN` thống nhất và luôn `.quantize(Decimal(1).scaleb(-spec.digits))`).

---

### [MINOR-01] Giá trị `±Inf` làm nhiễm độc vĩnh viễn chuỗi chỉ báo `ewm()` (`EMA`, `Wilder RSI`, `ADX`) thành `NaN`

- **Vị trí:** `app/vector_core/feature_bank.py:20-169`, `app/indicators.py:24-156`
- **Nguyên nhân:** Nếu dữ liệu đầu vào có 1 phần tử `np.inf` hoặc `-np.inf` (ví dụ lỗi chia 0 hoặc dữ liệu ngoại lai chưa lọc qua `smc_data_quality`), phép đệ quy IIR của `pd.Series.ewm(adjust=False).mean()` biến toàn bộ tất cả các nến phía sau thành `NaN` vĩnh viễn tới cuối mảng.
- **Khắc phục:** Sanitize mảng giá đầu vào trong `OHLCVTensor.from_dataframe` và đầu các hàm `indicators.py` bằng cách thay `±np.inf` thành `np.nan` (`np.where(np.isfinite(arr), arr, np.nan)`).

---

### [MINOR-02] Rò rỉ hàng nghìn file `.parquet.lock` khi dọn dữ liệu cũ, rủi ro va chạm hoa-thường NTFS ở `_tf_dir` & cắt cứng `iloc[0]` khi resample

- **Vị trí:** `app/parquet_store.py:143, 474-494`, `app/ohlcv_store.py:55-76`, `app/ingestion.py:139-155`
- **Nguyên nhân:**
  1. `ParquetTickStore.purge_older_than` (`app/parquet_store.py:474-494`) xóa `YYYYMMDD.parquet` quá hạn nhưng bỏ quên file khóa `YYYYMMDD.parquet.lock` nằm cạnh nó.
  2. `ParquetOHLCVStore._tf_dir` (`app/ohlcv_store.py:55-66`) chỉ đổi riêng `"1m" -> "1min"`, còn nếu truyền `"3m"` vs `"3M"` trên ổ đĩa NTFS không phân biệt hoa-thường của Windows thì hai đường dẫn sẽ đè lên nhau (khác với `MmapBundle.export` đã đổi hậu tố `"M"` tháng thành `"mo"`).
  3. `_resample_rates_frame` (`app/ingestion.py:149`) luôn cắt bỏ `res.iloc[1:]` ngay cả khi bucket đầu tiên bắt đầu tròn giờ/khung và giữ lại nến cuối chưa đóng (cần đảm bảo bên tiêu thụ luôn lọc `dt + tf_delta <= as_of_utc`).
- **Khắc phục:** Xóa kèm `pq_file.with_name(pq_file.name + ".lock")` trong `purge_older_than` (sau khi thử lock non-blocking); chuẩn hóa hậu tố tháng `"1M" -> "1mo"` (có fallback đọc thư mục `"1M"` cũ để tương thích ngược) trong `ParquetOHLCVStore._tf_dir`.

---

### [MINOR-03] `SMCAutoEngine._try_mss_entry` tính toán thừa và ghi trùng sự kiện `"signal"` vào `tuning_journal` khi đã ủy quyền cho `ExperimentalFlowManager`

- **Vị trí:** `app/smc_auto.py:715-720, 3067, 3214, 4280-4480`
- **Nguyên nhân:** Khi `_flow_delegated_to_unified(1)` và `_flow_delegated_to_unified(2)` đều là `True`, `SMCAutoEngine.on_quote` đã chặn không đặt lệnh ở `dòng 715-725`, nhưng `_process_closed_frames` (`dòng 3214`) vẫn chạy toàn bộ `_try_mss_entry`, vừa tốn CPU tính lại POI/MSS/SFP trùng với `ExperimentalFlowRunner`, vừa gọi `tuning_journal.append_event("signal", ...)` tại các dòng `4294, 4324, 4438, 4462`.
- **Khắc phục:** Trong `_process_closed_frames` / `_try_mss_entry`, nếu cả khe 1 và khe 2 của mã đó đều đã `_flow_delegated_to_unified`, chỉ cập nhật trạng thái hiển thị nhẹ hoặc đọc snapshot từ runner tương ứng, tuyệt đối không ghi trùng sự kiện vào `tuning_journal`.

---

### [MINOR-04] Phụ thuộc `os.getcwd()`, rò rỉ file tạm `.tmp` trong `refresh_cftc_cot_cache`, giữ `threading.Lock` khi chờ `msvcrt.LK_LOCK` & File SQLite 0-byte mồ côi

- **Vị trí:** `app/llm_audit.py:27`, `app/main.py:1705`, `app/trading_report.py:482`, `app/boss_flow.py:1487-1495`, `app/config_ledger.py:57-59`, `app/map_plan_archive.py:101-103`, thư mục `data/`
- **Nguyên nhân & Khắc phục:**
  1. Thay `Path(os.getcwd())` ở `app/llm_audit.py:27`, `app/main.py:1705`, `app/trading_report.py:482` bằng `ROOT_DIR` (`Path(__file__).resolve().parent.parent` / `RADAR_WORKSPACE_DIR`).
  2. Bọc `try/finally` xóa `tmp_p` và thêm retry ngắn `os.replace` trong `refresh_cftc_cot_cache` (`app/boss_flow.py:1487-1495`) giống `atomic_write_json`.
  3. Trong `_ledger_file_lock` (`app/config_ledger.py:57-59`) và `_archive_file_lock` (`app/map_plan_archive.py:101-103`), thay `msvcrt.LK_LOCK` bằng vòng lặp retry `LK_NBLCK` có timeout rõ ràng và giải phóng handle an toàn để không treo cứng toàn bộ các thread khác trong cùng tiến trình.
  4. Dọn dẹp 2 file rỗng 0-byte mồ côi đang nằm trong `data/`: `data/live_trading.sqlite3` (`0 bytes`) và `data/trading.sqlite3` (`0 bytes`).

---

### [MINOR-05] Dịch chuyển mốc thời gian mili-giây của Tick (`-998ms`) khi Downsample lưu Parquet & Cắt phần lẻ giây trong `MT5Feed.fetch_range`

- **Vị trí:** `app/parquet_store.py:55-84, 194, 219, 300, 355`, `app/ingestion.py:293-297, 323-328`
- **Nguyên nhân:**
  - `downsample_per_second_extremes` (`app/parquet_store.py:55-84`) nén mỗi giây còn tối đa 2 tick cực trị và ghi đè `time_msc` thành `sec * 1000` và `sec * 1000 + 1` (làm dịch thời gian thực của tick tối đa `-998ms`), đồng thời `_append_ticks_locked` gọi `drop_duplicates(subset=["time_msc"], keep="last")`.
  - `MT5Feed.fetch_range` (`app/ingestion.py:293`) dùng `cur_sec = int(start_msc // 1000)` truyền số nguyên epoch giây vào `mt5.copy_ticks_range` (khác với `live_trading.py:986` truyền `datetime(..., tz=timezone.utc)`).
- **Khắc phục:** Trong `downsample_per_second_extremes`, giữ nguyên `time_msc` gốc của 2 tick cực trị (chỉ cộng `+1ms` nếu 2 tick cực trị rơi trùng đúng cùng 1 mili-giây và không vượt sang giây kế tiếp, hoặc dedup theo tổ hợp `["time_msc", "bid", "ask"]`); trong `MT5Feed.fetch_range`, chuẩn hóa truyền `datetime.fromtimestamp(..., tz=timezone.utc)` đồng nhất với `live_trading.py` và lọc chính xác `df["time_msc"] >= start_msc`.

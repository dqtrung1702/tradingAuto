# Giao dịch giả lập MT5 cục bộ — Kế hoạch triển khai

> **Dành cho tác nhân lập trình:** BẮT BUỘC dùng tiểu kỹ năng `superpowers:subagent-driven-development` (được khuyến nghị) hoặc `superpowers:executing-plans` để thực hiện kế hoạch này theo từng task. Các bước dùng cú pháp checkbox (`- [ ]`) để theo dõi tiến độ.

**Mục tiêu:** Bổ sung bảng giao dịch giả lập chạy cục bộ, lấy giá từ MT5 nhưng không gửi lệnh tới broker hoặc đọc trạng thái tài khoản thật.

**Kiến trúc:** Một bộ điều phối dữ liệu thị trường dùng chung vòng đời kết nối MT5 với ingest hiện tại, phát tick thô cho bộ xử lý giao dịch giả lập và tiếp tục ghi dữ liệu phân tích theo cách cũ. Bộ xử lý dùng SQLite để lưu tài khoản 500 USD, leverage 1:200, vị thế, lịch sử và mốc tick; FastAPI cung cấp API cùng giao diện giao dịch trên localhost.

**Công nghệ:** Python 3.10+, FastAPI, Pydantic v2, thư viện MetaTrader5 trên Windows, SQLite tích hợp trong Python, `unittest`, `httpx` chỉ dùng cho kiểm thử API.

**Spec:** [`docs/superpowers/specs/2026-10-26-paper-trading-design.md`](../specs/2026-10-26-paper-trading-design.md)

## Ràng buộc chung

- MT5 chỉ cung cấp giá và metadata sản phẩm; tuyệt đối không gửi lệnh broker hoặc đọc balance/positions của tài khoản thật.
- Máy chủ web chỉ lắng nghe tại `127.0.0.1`; từ chối mọi địa chỉ bind không phải loopback.
- Tài khoản giả lập có vốn ban đầu `500 USD`, leverage `1:200`; chỉ khởi tạo vốn lần đầu, không reset khi khởi động lại.
- Hỗ trợ lệnh thị trường Mua/Bán, đóng thủ công; bắt buộc nhập lot, SL, TP; mặc định chọn `XAUUSDm`; không có lệnh chờ hay tự động chạy chiến lược.
- Dùng tick Bid/Ask thô để khớp và xử lý SL/TP; parquet gộp theo giây chỉ phục vụ phân tích hiện tại.
- Phát lại tick MT5 sau mốc đã lưu khi khởi động lại; nếu không khôi phục đủ thì giữ vị thế, báo lỗi và chặn mở lệnh mới.
- Từ chối lệnh khi quote quá 5 giây, thiếu metadata/quy đổi USD hoặc margin khả dụng không đủ.
- Khớp Mua tại Ask, Bán tại Bid; đóng vị thế Mua theo Bid, Bán theo Ask; khi gap thì dùng quote đầu tiên quan sát được vượt mức SL/TP.
- Phiên bản đầu không mô phỏng hoa hồng, swap, phí tài chính hoặc thanh lý khi margin call; hiển thị P&L trước phí và chỉ từ chối lệnh mới khi thiếu margin.
- Giữ nguyên chart, phân tích vùng, parquet, CLI và thay đổi sẵn có trong `app/main.py`, `README.md`, `logs/app.log`.
- Cấu hình web dùng cùng origin; bỏ secret Telegram khỏi giá trị mặc định và hướng dẫn người dùng rotate mã đã lộ.

## Trọng tâm rà soát

1. Bid/Ask không hợp lệ (0, âm, NaN, vô cực hoặc Bid lớn hơn Ask) không được tạo vị thế hay làm sai P&L — kiểm thử trong Task 2.
2. Tick trùng hoặc không đúng thứ tự, đặc biệt nhiều tick cùng `time_msc`, không được làm mất sự kiện SL/TP hoặc xử lý lặp — kiểm thử trong Task 4.
3. Lỗi SQLite giữa lúc đóng lệnh không được làm lệch balance, lịch sử và trạng thái vị thế — kiểm thử trong Task 3.
4. Lịch sử MT5 bị giới hạn theo batch hoặc thiếu một đoạn phải được phát hiện; không báo khôi phục thành công giả — kiểm thử trong Task 4.
5. Double-click/đóng đồng thời cùng vị thế không được ghi P&L hai lần; API trả lỗi rõ nếu vị thế đã đóng — kiểm thử trong Task 5.

## An toàn khi commit

README và `app/main.py` đã có chỉnh sửa từ trước. Trước mỗi commit, kiểm tra diff và chỉ stage phần do task hiện tại tạo ra; không stage hoặc commit các hunks có sẵn. Xem `git diff --cached` trước khi commit. Nếu không thể tách an toàn phần sửa trong cùng tệp, giữ thay đổi đó chưa commit và báo lại thay vì đưa thay đổi có sẵn vào commit.

---

## Cấu trúc file

- **Tạo `app/paper_trading.py`:** Kiểu dữ liệu giao dịch và các phép tính/luật mô phỏng thuần, không phụ thuộc MT5 hay SQLite.
- **Tạo `app/paper_store.py`:** Schema và thao tác SQLite nguyên tử cho tài khoản, vị thế, lịch sử và cursor tick.
- **Tạo `app/market_data.py`:** Bộ điều phối duy nhất sở hữu MT5 feed trong tiến trình web; phát tick thô, quote/metadata, đăng ký symbol, replay và tiếp tục ghi parquet.
- **Tạo `app/paper_api.py`:** Pydantic request/response và router cho API paper trading; dùng service từ `app.state`.
- **Sửa `app/config.py`, `app/cli.py`:** Mặc định localhost, kiểm tra loopback, bỏ giá trị Telegram token khỏi source và cấu hình đường dẫn database.
- **Sửa `app/ingestion.py`:** Tái sử dụng luồng ingest/backfill hiện tại mà không khởi tạo feed MT5 thứ hai trong webapp; giữ hành vi CLI.
- **Sửa `app/main.py`:** Khởi tạo/dừng các service theo vòng đời app, gắn router, bỏ CORS rộng và thêm panel vào `HTML_PAGE`.
- **Tạo `tests/`:** Các test `unittest` với MT5 giả lập; dùng `httpx` trong `requirements-dev.txt` để kiểm tra API FastAPI.
- **Sửa `README.md`:** Hướng dẫn bật paper trading cục bộ, giới hạn truy cập, chạy test và rotate Telegram token; giữ các chỉnh sửa hiện có của người dùng.

### Task 1: Khóa cấu hình truy cập cục bộ và bỏ secret mặc định

**Files:**
- Sửa: `app/config.py`
- Sửa: `app/cli.py`
- Tạo: `tests/__init__.py`
- Tạo: `tests/test_local_access.py`

**Giao diện:**
- Cung cấp `validate_local_host(host: str) -> None` trong `app/cli.py`; chấp nhận `localhost`, `127.0.0.1` và `::1`, còn lại ném `ValueError`.
- `Settings.web_host` mặc định là `127.0.0.1` trong cả Pydantic Settings và fallback `Settings`.
- `Settings.telegram_bot_token` mặc định là `None`; không thay đổi cách Telegram notifier tắt khi thiếu token/chat ID.

- [ ] **Bước 1: Viết test thất bại trước**

Tạo `test_settings_default_to_loopback`, `test_telegram_token_defaults_to_none`, `test_validate_local_host_accepts_loopback`, `test_validate_local_host_rejects_non_loopback` và `test_serve_rejects_non_loopback_before_starting_server`.

- [ ] **Bước 2: Chạy test để xác nhận lỗi**

Chạy:

```powershell
 on.exe -m unittest tests.test_local_access -v
```

Kỳ vọng: FAIL vì host mặc định và hàm kiểm tra chưa đáp ứng yêu cầu.

- [ ] **Bước 3: Cập nhật cấu hình và CLI**

Đặt mặc định `web_host` thành `127.0.0.1`, xóa token Telegram khỏi source, thêm `validate_local_host` dùng `ipaddress`, và gọi hàm này trong `cmd_serve` trước `uvicorn.run`.

- [ ] **Bước 4: Chạy lại test mục tiêu**

Chạy:

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_local_access -v
```

Kỳ vọng: PASS; `cmd_serve` không khởi chạy server nếu host là `0.0.0.0`, địa chỉ LAN hoặc hostname không phải loopback.

- [ ] **Bước 5: Commit**

```bash
git add app/config.py app/cli.py tests
git commit -m "fix: restrict paper trading to localhost"
```

### Task 2: Xây dựng mô hình và luật paper trading thuần

**Files:**
- Tạo: `app/paper_trading.py`
- Tạo: `tests/test_paper_trading.py`

**Giao diện:**
- `Side = Literal["buy", "sell"]`; `ExitReason = Literal["manual", "stop_loss", "take_profit"]`.
- `Quote(symbol: str, time_msc: int, bid: Decimal, ask: Decimal, cursor: str)`; `cursor` is a canonical identity of the complete raw MT5 tick.
- `SymbolSpec(symbol: str, digits: int, tick_size: Decimal, volume_min: Decimal, volume_max: Decimal, volume_step: Decimal, contract_size: Decimal, currency_base: str, currency_profit: str, currency_margin: str, trade_calc_mode: int)`.
- `PaperAccount(balance: Decimal, leverage: Decimal)`; `PaperAccountSummary(balance: Decimal, equity: Decimal, margin_used: Decimal, margin_available: Decimal, leverage: Decimal)`.
- `PaperPosition(position_id: str, symbol: str, side: Side, volume: Decimal, entry_price: Decimal, stop_loss: Decimal, take_profit: Decimal, opened_at_msc: int, margin_used: Decimal)`.
- `PaperTrade(position: PaperPosition, exit_price: Decimal, closed_at_msc: int, reason: ExitReason, realized_pnl: Decimal)`.
- Hàm thuần `entry_price(side: Side, quote: Quote) -> Decimal`, `validate_open_order(side: Side, volume: Decimal, stop_loss: Decimal, take_profit: Decimal, quote: Quote, spec: SymbolSpec, margin_available: Decimal, margin_to_usd: Decimal) -> None`, `required_margin(spec: SymbolSpec, price: Decimal, volume: Decimal, leverage: Decimal, margin_to_usd: Decimal) -> Decimal`, `unrealized_pnl(position: PaperPosition, quote: Quote, spec: SymbolSpec, profit_to_usd: Decimal) -> Decimal` và `protective_exit(position: PaperPosition, quote: Quote) -> tuple[Decimal, ExitReason] | None`.
- Chỉ chấp nhận chế độ tính sản phẩm có thể định giá/ký quỹ bằng USD từ metadata và quote quy đổi; báo lỗi rõ cho chế độ chưa hỗ trợ.
- MVP hỗ trợ các chế độ tuyến tính MT5 Forex, Forex No Leverage, CFD, CFD Index và CFD Leverage; các chế độ khác bị vô hiệu hóa thay vì dùng công thức ước lượng.
- Với chế độ tính tuyến tính được hỗ trợ, tính P&L bằng chênh lệch giá × contract size × volume, quy đổi từ tiền tệ lợi nhuận sang USD. Tính margin native bằng `volume × contract_size` nếu `currency_margin == currency_base`, hoặc `volume × contract_size × entry_price` nếu `currency_margin == currency_profit`; quy đổi sang USD rồi chia leverage 200. Từ chối các chế độ phi tuyến hoặc đơn vị margin khác thay vì ước lượng.

- [ ] **Bước 1: Viết test thất bại trước**

Tạo các test `test_buy_and_sell_use_executable_entry_quotes`, `test_pnl_uses_executable_close_side`, `test_valid_order_is_accepted`, `test_sl_tp_must_straddle_entry`, `test_volume_must_match_symbol_step`, `test_prices_must_match_tick_size_and_digits`, `test_insufficient_margin_is_rejected`, `test_unsupported_currency_conversion_is_rejected`, `test_unsupported_trade_calc_mode_is_rejected`, `test_invalid_or_crossed_quote_is_rejected`, `test_gap_exit_uses_first_observed_quote` và `test_sell_gap_exit_uses_first_observed_quote`. Dùng `Decimal` và metadata giả lập cố định; khẳng định leverage `200`.

- [ ] **Bước 2: Chạy test để xác nhận lỗi**

Chạy:

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_paper_trading -v
```

Kỳ vọng: FAIL vì mô hình và các hàm nghiệp vụ chưa tồn tại.

- [ ] **Bước 3: Viết kiểu dữ liệu và phép tính trong `app/paper_trading.py`**

Dùng `Decimal` cho giá/volume/tiền; kiểm tra Bid/Ask hữu hạn, dương và không chéo; kiểm tra lot theo min/max/step; dùng Ask/Bid đúng phía; quy đổi qua USD theo quote được cung cấp; kiểm tra SL/TP theo phía vị thế; tính margin với leverage 200; không hỗ trợ thì ném lỗi nghiệp vụ có thông báo rõ.

- [ ] **Bước 4: Chạy lại test mục tiêu**

Chạy:

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_paper_trading -v
```

Kỳ vọng: PASS toàn bộ phép tính và validation, không có phụ thuộc MT5/SQLite trong module nghiệp vụ.

- [ ] **Bước 5: Commit**

```bash
git add app/paper_trading.py tests/test_paper_trading.py
git commit -m "feat: add paper trading rules"
```

### Task 3: Lưu tài khoản và giao dịch bằng SQLite

**Files:**
- Tạo: `app/paper_store.py`
- Sửa: `app/config.py`
- Tạo: `tests/test_paper_store.py`

**Giao diện:**
- `PaperStore(db_path: Path)`.
- `initialize(initial_balance: Decimal = Decimal("500"), leverage: int = 200) -> None`; chỉ seed tài khoản nếu chưa có.
- `get_account() -> PaperAccount`; `get_open_positions() -> list[PaperPosition]`; `get_history(limit: int = 100) -> list[PaperTrade]`.
- `open_position(position: PaperPosition) -> None`; `close_position(position_id: str, trade: PaperTrade) -> None`.
- `get_tick_cursor(symbol: str) -> str | None`; `set_tick_cursor(symbol: str, cursor: str) -> None`. Persist the full canonical tick identity, not only its timestamp.
- Ghi đóng vị thế, P&L, lý do đóng và trạng thái vị thế trong cùng một SQLite transaction; đóng lại vị thế đã đóng phải phát sinh lỗi miền nghiệp vụ, không ghi P&L lần hai.
- Thêm `Settings.paper_db_path: str = "data/paper_trading.sqlite3"` vào cả Pydantic Settings và fallback `Settings`; lưu DB dưới `data/` (đã bị `.gitignore` loại trừ).

- [ ] **Bước 1: Viết test thất bại trước**

Tạo `test_db_path_setting_is_available`, `test_initialize_seeds_500_usd_and_1_to_200_once`, `test_positions_and_history_survive_reopen`, `test_close_position_is_atomic`, `test_close_already_closed_position_fails`, `test_close_rejects_non_finite_realized_pnl` và `test_tick_cursor_persists`. Dùng database tạm trong `tempfile.TemporaryDirectory`.

- [ ] **Bước 2: Chạy test để xác nhận lỗi**

Chạy:

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_paper_store -v
```

Kỳ vọng: FAIL vì `PaperStore` chưa tồn tại.

- [ ] **Bước 3: Tạo schema và thao tác transaction trong `app/paper_store.py`**

Thêm `paper_db_path` vào cả Pydantic Settings và fallback Settings; tạo bảng account một hàng, vị thế mở, giao dịch đã đóng và mốc tick; đặt khóa/unique constraint cho ID vị thế; khởi tạo schema an toàn khi chạy lại; thao tác đóng phải rollback toàn bộ nếu một bước ghi thất bại.

- [ ] **Bước 4: Chạy lại test mục tiêu**

Chạy:

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_paper_store -v
```

Kỳ vọng: PASS, gồm test rollback khi giả lập lỗi ghi giữa transaction.

- [ ] **Bước 5: Commit**

```bash
git add app/paper_store.py tests/test_paper_store.py
git commit -m "feat: persist paper trading account"
```

### Task 4: Hợp nhất MT5 feed, ingest và khôi phục tick

**Files:**
- Tạo: `app/market_data.py`
- Sửa: `app/ingestion.py`
- Tạo: `tests/test_market_data.py`

**Giao diện:**
- `MT5MarketDataService(settings: Settings)`.
- `async start() -> None`; `set_watchlist(symbols: set[str]) -> None`; `get_symbols() -> list[SymbolSpec]`; `get_latest_quote(symbol: str) -> Quote | None`.
- `get_quote_age_seconds(symbol: str) -> float | None`, lấy tuổi tick UTC tại lần nhận đầu tiên rồi tăng bằng đồng hồ monotonic; không làm mới tuổi chỉ vì poll lặp lại cùng tick.
- `async run(on_tick: Callable[[Quote], None]) -> None`; `async replay_ticks(symbol: str, after_cursor: str | None, end_msc: int) -> AsyncIterator[Quote]`; `async stop() -> None`. Replay truy vấn có overlap từ timestamp của cursor, bỏ qua chính xác tick cursor nhưng giữ các tick khác cùng `time_msc`. `start()` sở hữu lần khởi tạo MT5; lỗi MT5 dự kiến được ghi vào trạng thái rõ ràng; `run()` chạy sau khi lượt recovery kết thúc và thử kết nối lại với backoff khi terminal mất kết nối.
- Dùng một đối tượng `MT5Feed` trong tiến trình web; luồng runtime vừa phát tick thô cho paper engine, vừa tiếp tục ghi parquet đã gộp theo giây. Giữ các lệnh ingest/backfill CLI hiện có.
- Watchlist phải gồm `XAUUSDm`/mã mặc định, mã đang chọn, mã của mọi vị thế mở và mọi mã chuyển đổi tiền tệ cần để quy đổi sang USD.

- [ ] **Bước 1: Viết test thất bại trước**

Tạo `test_runtime_initializes_and_shuts_down_mt5_once`, `test_watchlist_includes_default_selected_and_open_positions`, `test_symbols_and_latest_quote_use_feed_only`, `test_quote_age_does_not_refresh_for_repeated_tick`, `test_replay_pages_all_ticks_in_timestamp_order`, `test_same_millisecond_ticks_are_not_lost`, `test_overlapping_ticks_are_deduplicated`, `test_history_gap_reports_incomplete_recovery` và `test_disconnect_marks_feed_unavailable_and_reconnects`. Tiêm MT5 giả lập; xác nhận có thể lấy symbols/specs và quote mà không gọi API account/order.

- [ ] **Bước 2: Chạy test để xác nhận lỗi**

Chạy:

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_market_data -v
```

Kỳ vọng: FAIL vì runtime/adapter dùng chung chưa được triển khai.

- [ ] **Bước 3: Tạo bộ điều phối trong `app/market_data.py`**

Dùng một `MT5Feed` duy nhất để khởi tạo/kết thúc MT5; quản lý watchlist từ mã mặc định, mã đang chọn, vị thế mở và cặp quy đổi USD; đọc tick thô theo batch, sắp thứ tự ổn định, loại dữ liệu chồng lấn bằng định danh tick đầy đủ; phát tick cho callback và giữ nguyên bước gộp parquet theo giây.

- [ ] **Bước 4: Refactor đường web trong `app/ingestion.py` và xử lý replay**

Thay đường khởi động web đang gọi bootstrap/backfill và tạo ingest task riêng bằng runtime dùng chung. Replay theo khoảng thời gian và batch có giới hạn từ cursor đã lưu; chỉ báo sẵn sàng sau khi phát lại đủ dữ liệu. Nếu thiếu lịch sử, phát lỗi trạng thái rõ và không đánh dấu cursor vượt qua vùng thiếu. Giữ các entrypoint CLI một-shot tương thích.

- [ ] **Bước 5: Chạy lại test mục tiêu**

Chạy:

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_market_data -v
```

Kỳ vọng: PASS; test chứng minh chỉ một lần `initialize`/`shutdown`, mọi tick theo đúng thứ tự và vùng lịch sử thiếu không được coi là đã khôi phục.

- [ ] **Bước 6: Commit**

```bash
git add app/market_data.py app/ingestion.py tests/test_market_data.py
git commit -m "feat: share MT5 market data lifecycle"
```

### Task 5: Tích hợp service, API và bảng giao dịch web

**Files:**
- Tạo: `app/paper_api.py`
- Sửa: `app/main.py`
- Tạo: `tests/test_paper_api.py`
- Tạo: `requirements-dev.txt`

**Giao diện:**
- `PaperTradingService(store: PaperStore, market_data: MT5MarketDataService)`.
- `async recover() -> None`; `open_position(symbol: str, side: Side, volume: Decimal, stop_loss: Decimal, take_profit: Decimal) -> PaperPosition`; `close_position(position_id: str) -> PaperTrade`; `process_tick(quote: Quote) -> None`; `account_summary() -> PaperAccountSummary`.
- `select_symbol(symbol: str) -> None` xác minh mã được hỗ trợ rồi cập nhật watchlist mặc định/đang chọn/vị thế mở/cặp quy đổi.
- `OpenPositionRequest` dùng `symbol`, `side`, `volume`, `stop_loss`, `take_profit`; `POST /api/paper/preview` xác thực và trả giá vào/margin ước tính mà không ghi vị thế; sau xác nhận, `POST /api/paper/positions` mở mô phỏng; `POST /api/paper/positions/{position_id}/close` đóng mô phỏng.
- `POST /api/paper/watch` cập nhật mã đang chọn; GET `/api/paper/status`, `/api/paper/symbols`, `/api/paper/account`, `/api/paper/positions`, `/api/paper/history`. Status nêu `connected`, `recovery_complete`, `recovery_error`, mã đang chọn, tuổi quote và `can_open`; symbol chưa hỗ trợ có lý do vô hiệu hóa cụ thể.

- [ ] **Bước 1: Viết test API thất bại trước**

Tạo `test_status_exposes_feed_recovery_and_quote_age`, `test_watch_subscribes_selected_symbol`, `test_preview_validates_without_opening_position`, `test_open_requires_valid_order_and_fresh_quote`, `test_open_returns_virtual_position_without_mt5_order`, `test_manual_close_uses_current_close_side_quote`, `test_manual_close_requires_fresh_quote`, `test_closed_position_cannot_realize_pnl_twice` và `test_missing_recovery_history_blocks_new_opens`. Dùng `FastAPI TestClient`, SQLite tạm và MT5 giả lập.

- [ ] **Bước 2: Khai báo dependency kiểm thử và chạy test**

Thêm `httpx>=0.27,<1` vào `requirements-dev.txt`, cài từ file này trong môi trường test, rồi chạy:

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_paper_api -v
```

Kỳ vọng: FAIL vì router và service chưa tồn tại.

- [ ] **Bước 3: Thêm `PaperTradingService` và router**

Service điều phối store/engine/feed; seed tài khoản một lần; phục hồi vị thế trước khi cho phép mở mới; kiểm tra quote mới hơn 5 giây, metadata, SL/TP và margin ở backend; xử lý từng tick và ghi đóng vị thế trong transaction. Route trả status code/lỗi rõ ràng cho input không hợp lệ, quote cũ, thiếu margin, vị thế không còn mở và lỗi recovery.

- [ ] **Bước 4: Gắn service theo vòng đời FastAPI**

Trong `app/main.py`, tạo store/feed/service một lần khi startup, gắn vào `app.state`, rồi lần lượt `await market_data.start()`, `await paper_service.recover()` và tạo task nền `market_data.run(paper_service.process_tick)`. Lỗi MT5 mất kết nối hoặc thiếu lịch sử được ghi vào status/API để giao diện vẫn khởi động nhưng chặn mở lệnh; lỗi bất ngờ phải được log rõ và dừng startup sau khi dọn tài nguyên, không được bị che bởi catch chung. Khi shutdown, hủy task và gọi `stop()` đúng một lần. Giữ notifier hiện tại nhưng chỉ chạy nếu cấu hình có token. Bỏ CORS wildcard vì UI và API cùng nguồn; giữ nguyên các chỉnh sửa tên app đã có sẵn.

- [ ] **Bước 5: Thêm panel giao dịch vào `HTML_PAGE`**

Hiển thị trạng thái MT5/độ mới báo giá; danh sách symbol được hỗ trợ và lý do mã bị vô hiệu hóa; form Mua/Bán với lot, SL, TP; gọi API preview để xác thực và hiển thị giá/margin trước khi xác nhận; số dư/equity/margin; vị thế mở với P&L và nút đóng; lịch sử kèm lý do thoát. Vô hiệu hóa mở lệnh khi feed cũ/recovery chưa xong và hiển thị lỗi API bằng tiếng Việt.

- [ ] **Bước 6: Chạy test API và kiểm tra ranh giới MT5**

Chạy:

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_paper_api -v
```

Kỳ vọng: PASS; kiểm tra không có lời gọi `order_send`, `account_info` hoặc `positions_get` trong luồng paper trading; thao tác đóng lặp không làm đổi realized P&L lần hai.

- [ ] **Bước 7: Commit**

```bash
# Stage only the new task hunks from app/main.py; preserve pre-existing hunks.
git add app/paper_api.py tests/test_paper_api.py requirements-dev.txt
git add -p app/main.py
git commit -m "feat: add local paper trading API and UI"
```

### Task 6: Cập nhật hướng dẫn và kiểm tra nghiệm thu

**Files:**
- Sửa: `README.md`
- Có thể sửa: `tests/test_paper_api.py` (chỉ nếu phát hiện thiếu kiểm thử nghiệm thu)

**Giao diện:**
- Không thêm API hoặc quy tắc giao dịch mới; chỉ ghi lại cách cài dependencies kiểm thử, chạy app local và giới hạn mô phỏng.

- [ ] **Bước 1: Bổ sung hướng dẫn paper trading**

Ghi rõ MT5 phải chạy trên cùng máy Windows; app chỉ đọc giá, không gửi lệnh; địa chỉ `http://127.0.0.1:8000`; vốn ảo 500 USD/leverage 1:200; tick offline/replay; cài `requirements-dev.txt`; và yêu cầu người dùng rotate Telegram token đã lộ. Khi stage README, chỉ đưa hunks mới của hướng dẫn paper trading vào commit.

- [ ] **Bước 2: Chạy toàn bộ unit test**

Chạy:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

Kỳ vọng: PASS toàn bộ test cục bộ, không yêu cầu MT5 đang chạy.

- [ ] **Bước 3: Chạy kiểm tra API/UI cuối**

Khởi tạo FastAPI bằng dependency MT5 giả lập, kiểm tra `/`, `/api/snapshot`, `/api/liquidity-pools` và các route `/api/paper/*`; xác minh UI dùng cùng nguồn, còn CLI từ chối host không phải loopback. Kỳ vọng: chart và API phân tích hiện tại còn hoạt động, lệnh giả chỉ đổi SQLite.

- [ ] **Bước 4: Kiểm tra diff và trạng thái Git**

Chạy `git diff --check` và `git status --short`; xác nhận không thay đổi ngoài scope, không đưa DB/log/secret vào Git, đồng thời giữ nguyên các chỉnh sửa người dùng có trước.

- [ ] **Bước 5: Commit tài liệu**

```bash
# Stage only the new paper-trading documentation hunks; preserve pre-existing hunks.
git add -p README.md
git commit -m "docs: describe local paper trading"
```

# RadarTrading

Thu thập tick (min/max mỗi giây), resample đa khung, dựng swing Fractal/ZigZag + ATR buffer để tạo vùng thanh khoản/kháng cự-hỗ trợ, kết hợp Fibonacci & phân kỳ, và hiển thị trên webapp candlestick.

## Tính năng chính
- **Ingest tick → parquet**: lấy dữ liệu từ MT5, giữ min/max mỗi giây, tự động dọn file quá **90 ngày (≈ 3 tháng)**.
- **Resample sẵn**: 9m / 45m / 6h / 1d (kèm 1h/4h nội bộ) với ATR, EMA 50/200, RSI, MACD.
- **Swing & zones**:
  - Fractal (2-2) + ZigZag (depth 12, deviation 0.15%) để tìm swing high/low.
  - Buffer ATR cho liquidity/supply-demand; hợp nhất vùng chồng lấn.
  - Nhận diện **tích luỹ** (ATR percentile thấp + tick_count cao), **cây quét** quanh swing gần nhất (±0.3 ATR), pivot N phiên.
  - **Fibonacci** retracement (38.2/50/61.8/78.6) và extension (127/141/161/200) chuyển thành vùng giá.
  - **Phân kỳ** RSI giữa các swing high/low, ưu tiên nếu sát mức Fib quan trọng.
  - **Bias xu hướng**: EMA50/200 + cấu trúc HH/HL vs LH/LL trên 4H & 1H.
- **Sinh chú thích**: liệt kê vùng từ dưới lên với bias/trend/khuyến nghị chờ chạm/phá, thêm cảnh báo “cây quét” gần nhất.
- **Webapp**: Lightweight Charts hiển thị nến, overlay vùng/Fib, danh sách zone & chú thích realtime.

## Cài đặt nhanh
```bash
cd RadarTrading
python -m venv .venv
source .venv/bin/activate  # hoặc .venv\Scripts\activate trên Windows
pip install -r requirements.txt
```

## Lệnh CLI
Chạy với `python -m app.cli <command> [options]`.

- **Ingest realtime** (min/max mỗi giây, dọn retention tự động):
  ```bash
  python -m app.cli ingest-live --symbol XAUUSDm
  ```
  > Cần MetaTrader5 cài trên máy, terminal đang chạy và thư viện `MetaTrader5`.

- **Backfill lịch sử**:
  ```bash
  python -m app.cli backfill --symbol XAUUSDm --start 2025-09-01 --end 2025-12-01 --chunk 5
  ```

- **Phân tích offline & in zones**:
  ```bash
  python -m app.cli analyze --symbol XAUUSDm
  ```

- **Webapp**:
  ```bash
  python -m app.cli serve --reload  # mặc định chỉ lắng nghe trên 127.0.0.1:8000
  # Mở trình duyệt: http://127.0.0.1:8000
  ```

## Paper trading demo với MT5

1. Trên Windows, cài MetaTrader 5, đăng nhập tài khoản demo trong terminal và mở các symbol muốn giao dịch trong Market Watch.
2. Nếu cần chọn terminal hoặc đăng nhập qua cấu hình ứng dụng, khai báo `MT5_TERMINAL_PATH`, `MT5_LOGIN`, `MT5_PASSWORD` và `MT5_SERVER` trong file `.env`. Không commit thông tin đăng nhập; chỉ nên dùng tài khoản demo.
3. Chạy webapp và mở `http://127.0.0.1:8000`. Giao diện Paper Trading mặc định chọn `XAUUSDm`; bạn có thể chọn symbol khác được hỗ trợ, đặt Buy/Sell, khối lượng, Stop Loss và Take Profit rồi xem preview trước khi mở vị thế.
4. Danh sách symbol được tải từ MT5 và hiển thị bằng đúng tên broker, bao gồm chữ hoa/thường và hậu tố. Nếu symbol cấu hình không có hoặc không được hỗ trợ, ứng dụng tự chọn symbol được hỗ trợ đầu tiên; nếu MT5 không trả danh sách hoặc không có symbol hỗ trợ, trạng thái sẽ báo lỗi và khóa lệnh mới.
5. Một lựa chọn symbol trong giao diện điều khiển đồng thời lệnh paper mới, biểu đồ snapshot và liquidity pools. Khi đổi symbol, ứng dụng tải lại chart/phân tích cho lựa chọn mới; nếu chưa có dữ liệu lịch sử của symbol đó thì hiển thị dữ liệu trống/lỗi tương ứng, không thay bằng dữ liệu của symbol khác. Các vị thế đang mở vẫn được theo dõi sau khi đổi symbol.

Số dư ảo khởi tạo là 500 USD, leverage mô phỏng 1:200; vị thế và lịch sử được lưu cục bộ trong `data/paper_trading.sqlite3`. Giá vào/đóng dùng đúng phía Bid/Ask; Stop Loss và Take Profit chỉ được xử lý khi ứng dụng nhận được tick MT5. Mở hoặc đóng vị thế bị từ chối nếu báo giá cũ hơn 5 giây. Khi khởi động lại, nếu không thể xác nhận đầy đủ lịch sử tick cho vị thế đang mở, ứng dụng sẽ báo lỗi phục hồi và khóa lệnh mở mới.

**Đây chỉ là paper trading:** ứng dụng đọc báo giá và metadata symbol từ MT5 nhưng không đọc số dư/vị thế MT5, không gửi lệnh thật; mọi số dư, vị thế, margin và P&L đều mô phỏng trong SQLite cục bộ. Server chỉ bind vào loopback; không mở cổng này ra mạng.

### Auto-paper theo SMC

Trong phần **SMC auto paper** của giao diện Paper Trading, chọn symbol muốn theo dõi rồi nhấn **Enable auto** để cho phép engine tìm setup và mở paper position. Trạng thái `Mode`, symbol, H4 bias, setup stage, Day P&L, daily loss limit và lý do chặn entry hiển thị ngay bên dưới. Nhấn **Pause auto** để ngừng entry mới; engine vẫn theo dõi và xử lý SL/TP cho paper position đang mở. Nhấn **Enable auto** để tiếp tục sau khi pause. Pause chỉ có hiệu lực trong phiên chạy hiện tại; trạng thái ON/OFF được lưu trong SQLite, vì vậy nếu ứng dụng được restart khi đang ON thì auto được khôi phục và chỉ tiếp tục tìm entry sau khi các kiểm tra phục hồi an toàn hoàn tất.

Quy tắc tín hiệu:
- Chỉ dùng nến đã đóng của symbol đang chọn; swing chỉ được xác nhận khi có hai nến ở mỗi phía. **Macro TF (1H / 4H)** là khung quyết định bias chính (Primary Bias): cấu trúc HH/HL đã xác nhận cho hướng BUY, LL/LH đã xác nhận cho SELL; nếu Macro chưa rõ thì không vào lệnh. Khung Setup (9m / 15m) bắt buộc chỉ tìm các vùng POI thuận theo Macro Bias.
- Theo Macro Bias, tìm Order Block (nến ngược chiều cuối cùng trước khi giá đóng vượt swing đã xác nhận) hoặc Fair Value Gap (FVG; khoảng trống giữa nến thứ nhất và thứ ba trong mẫu ba nến) trên khung Setup (9m); chờ nến Setup retest vùng đóng. Sau đó, chỉ khi một nến Trigger (3m) đóng muộn hơn xác nhận MSS — đóng vượt swing đã xác nhận — và displacement cùng hướng có thân nến ít nhất `0.5 × ATR(14)` của khung Trigger, engine mới chuẩn bị entry paper tại báo giá mới đầu tiên.
- Stop Loss nằm ngoài mép xa của vùng setup, thêm buffer `0.2 × ATR(14)` của khung Trigger. Take Profit đặt tại liquidity pool đối diện gần nhất; nếu không có pool hợp lệ thì tự động phóng chiếu R:R tối thiểu `1:1`.
- **Thông báo Telegram tức thì:** Tự động gửi thông báo chi tiết khi Mở vị thế (Entry, SL, TP, RR) và khi Đóng vị thế (Lý do đóng, P&L) qua luồng ngầm không chặn.
- Rủi ro tối đa mỗi lệnh là `2%` equity paper hiện tại; khối lượng được làm tròn xuống theo bước lot của symbol, và không vào nếu khối lượng nhỏ hơn mức tối thiểu. Chỉ cho phép một paper position mở trên toàn tài khoản tại một thời điểm.
- Giới hạn lỗ ngày là `2%` equity đầu ngày theo `Asia/Ho_Chi_Minh` (ngày mới bắt đầu lúc 00:00). Day P&L tính cả lãi/lỗ đã chốt và chưa chốt. Khi chạm giới hạn, auto chặn entry mới trong ngày nhưng không tự đóng position; SL/TP và đóng thủ công vẫn hoạt động.

Khi khởi động, ứng dụng khôi phục trạng thái auto ON/OFF, setup đang chờ và daily equity baseline từ SQLite, sau đó dựng lại khung nến từ tick history. Engine fail-closed và không mở entry nếu history khởi động không đủ (ít nhất 14 nến 3m, 5 nến 9m và 9 nến H4), paper positions chưa khôi phục xong, MT5 mất kết nối, chưa có báo giá mới trong vòng 5 giây, không xác minh được baseline đầu ngày, equity hiện tại không khả dụng, đã chạm daily loss limit, đã có paper position khác đang mở, symbol/metadata không được hỗ trợ, không đủ margin, không quy đổi được tiền tệ, hoặc không có target/SL hợp lệ hay không đạt RR tối thiểu. Trạng thái sẽ hiển thị lý do chặn; các điều kiện này không tự chuyển giao dịch sang live.

**Ranh giới paper-only:** auto-paper chỉ dùng MT5 để nhận báo giá và metadata symbol, không đọc số dư/vị thế tài khoản MT5 và không bao giờ gửi, sửa hoặc đóng lệnh MT5 thật. Entry, sizing, SL/TP, vị thế, margin và P&L đều được xử lý trong paper trading cục bộ.

### Chạy kiểm thử

```bash
pip install -r requirements-dev.txt
python -m unittest discover -v
```

## Cách tính zone & annotation
- **Liquidity/supply-demand**: swing high/low → buffer = ATR * `atr_buffer_mult` (mặc định 0.3). High → bias SELL, Low → bias BUY.
- **Accumulation**: ATR dưới `atr_percentile` (mặc định 30%) + tick_count >= median → gom range, tạo zone “Range tích luỹ”.
- **Sweep**: swing cao/thấp gần nhất ± `sweep_buffer_atr` (mặc định 0.3 ATR) để phát hiện “cây quét”.
- **Pivot merge**: pivot gần nhất (Fractal/ZigZag) hợp nhất nếu chồng lấn trong sai số `touch_tolerance_ratio` (0.1% giá).
- **Fibonacci**: lấy leg gần nhất (Low→High hoặc High→Low) để dựng retracement/extension, overlay làm zone mỏng.
- **Divergence**: kiểm tra 2 swing high/low cuối với RSI; nếu phân kỳ và sát mức Fib sẽ ghi chú.
- **Bias**: EMA50/200 và cấu trúc HH/HL vs LH/LL trên H4/H1. H4 ưu tiên, H1 là tie-breaker.

## Cấu trúc code
- `app/config.py`: thông số ingest/analysis/web, retention_days, ATR buffers, Fib list.
- `app/ingestion.py`: MT5 feed, downsample per-second, purge cũ.
- `app/indicators.py`: resample ticks, EMA/ATR/RSI/MACD, fractal & zigzag.
- `app/liquidity.py`: tạo swings, zones, Fib, sweep, chú thích, build snapshot.
- `app/analyzer.py`: load parquet window + trả snapshot.
- `app/main.py`: FastAPI API `/api/snapshot` + trang web chart.
- `app/parquet_store.py`: đọc/ghi parquet và dọn file cũ.

## Gợi ý vận hành
- Ingest/backfill xong hãy chạy `analyze` để kiểm tra zones trước khi mở webapp.
- Nếu muốn giữ dữ liệu lâu hơn, chỉnh `retention_days` trong `.env` hoặc `app/config.py`.
- Webapp tự refresh snapshot mỗi 20s; chọn timeframe ngay trên giao diện (9m/45m/6h/1d).

## Yêu cầu môi trường
- Python 3.10+
- MetaTrader5 (chỉ khi cần ingest/backfill trực tiếp). Parquet được lưu tại `data/parquet_ticks/<SYMBOL>/YYYYMMDD.parquet`.

## Báo cáo Tổng kết Giao dịch Cuối ngày & Phân tích AI (Antigravity Automation)

Hệ thống kết hợp 2 quy trình làm việc tự động chuyên biệt giữa **Báo cáo Cuối ngày** và **Kế hoạch Đầu phiên**:

### 1. Báo cáo Cuối ngày & Tinh chỉnh tham số (`prompts/daily_report_prompt.md`)
- **Thời điểm chạy:** `22:00 (GMT+7)` mỗi ngày (thông qua Automation hoặc gọi trực tiếp trong chat).
- **Quy trình:**
  1. Trích xuất số liệu giao dịch trong ngày bằng `scripts/run_daily_report.py`.
  2. Phân tích nguyên nhân các lệnh dính SL (lệch pha Macro, Displacement quá nhạy, SL Buffer quá mỏng...).
  3. Lưu toàn bộ phân tích vào `reports/daily_report_<YYYY-MM-DD>.md` và `.txt` (không gửi Telegram).
  4. **Tự động tinh chỉnh tham số trên app**: Chạy `scripts/update_smc_params.py` để cập nhật trực tiếp các thông số tối ưu (`Trigger TF`, `Setup TF`, `Macro TF`, `Displacement`, `SL Buffer`, `Swing Left`) vào SQLite DB và sync sang server live.

### 2. Kế hoạch Giao dịch Đầu mỗi Phiên (`prompts/session_plan_prompt.md`)
- **Thời điểm chạy:** Đầu các phiên giao dịch: **Phiên Á** (~06:00-07:00), **Phiên Âu** (~13:00-14:00), **Phiên Mỹ** (~19:00-20:00).
- **Quy trình:**
  1. Dùng `search_web` quét tin tức vĩ mô mới nhất: Fed, DXY, US10Y, dòng tiền Spot BTC ETF, thanh lý, đáo hạn quyền chọn, lịch kinh tế tác động cao trong phiên.
  2. Xác định Dealing Range, Equilibrium, OTE Premium/Discount, BSL/SSL, FVG, Order Block.
  3. **Điền trực tiếp kết quả vào code**: Cập nhật các vùng `BASE_SELL_ZONES`, `BASE_BUY_ZONES`, `PLAN_KEYS`, `SMC_LIQUIDITY`, `SMC_SCENARIOS` và `EVENT_RISK_WINDOWS` vào thẳng 2 file `app/daily_plan_xau.py` và `app/daily_plan_btc.py` để bot và cảnh báo Telegram áp dụng trong phiên.

### 3. Lệnh CLI hỗ trợ
```bash
# Xuất số liệu giao dịch ngày hôm nay ra thư mục reports/
.venv\Scripts\python.exe scripts/run_daily_report.py

# Cập nhật nhanh tham số SMC cho BTCUSDc hoặc XAUUSDc
.venv\Scripts\python.exe scripts/update_smc_params.py --symbol BTCUSDc --macro-tf 1h --displacement 0.65 --sl-buffer 0.85

# Xem lại số liệu của một ngày cụ thể trong quá khứ
.venv\Scripts\python.exe scripts/run_daily_report.py --date 2026-11-19
```

### 3. Khuyến nghị cấu hình tham số SMC tối ưu trên UI
Dựa trên phân tích hành vi nến và cơ chế R:R mới (`1:1.3 - 1:2.0`):

| Cặp giao dịch | Trigger TF | Setup TF | Macro TF | Displacement Mult | SL Buffer (ATR) | Swing Left |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **BTCUSDc** | `3min` | `15min` | **`1h`** | **`0.60`** | `0.80` | `2` |
| **XAUUSDc** | `2min` | `6min` (hoặc `9min`) | **`1h`** | **`0.70`** | `0.80` | `3` |


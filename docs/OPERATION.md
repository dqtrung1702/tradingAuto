# OPERATION - SỔ TAY VẬN HÀNH & CẨM NANG HÀNG NGÀY (RUNBOOK)

> **Dự án:** RadarTrading - Hệ thống SMC 2 Luồng.  
> **Mục tiêu:** Hướng dẫn chi tiết quy trình cài đặt môi trường, kết nối MT5, khởi động/dừng bot, quản trị dữ liệu SQLite, và xử lý sự cố thực tế.  
> **Tài liệu tham chiếu:** [BA.md](BA.md) | [OPTIMIZATION.md](OPTIMIZATION.md) | [SMC_CONCEPT.md](SMC_CONCEPT.md) | [ARCHITECTURE.md](ARCHITECTURE.md)

---

## 1. CÀI ĐẶT MÔI TRƯỜNG & CẤU HÌNH HỆ THỐNG

### 1.1 Yêu cầu hệ thống
- **Hệ điều hành:** Windows 10/11 hoặc Windows Server (Bắt buộc để chạy MetaTrader 5).
- **Python:** Phiên bản `3.10` trở lên.
- **Terminal:** MetaTrader 5 cài sẵn trên máy (Đăng nhập tài khoản Exness Cent hoặc Demo).

### 1.2 Cài đặt thư viện
```powershell
# Di chuyển vào thư mục dự án
cd c:\Users\trung\Desktop\tradingAuto

# Tạo và kích hoạt môi trường ảo Python
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# Cài đặt toàn bộ dependencies
pip install -r requirements.txt
pip install -r requirements-dev.txt
```

### 1.3 Cấu hình tệp tin `.env`
Tạo hoặc chỉnh sửa file `.env` tại thư mục gốc của dự án:

```ini
# =========================================================================
# 1. CẤU HÌNH KẾT NỐI METATRADER 5 (MT5)
# =========================================================================
MT5_TERMINAL_PATH="C:\Program Files\MetaTrader 5\terminal64.exe"
MT5_LOGIN=123456789
MT5_PASSWORD="YourPasswordHere"
MT5_SERVER="Exness-MT5Trial10"
MT5_TIMEOUT_MS=60000

# =========================================================================
# 2. CẤU HÌNH CẢNH BÁO TELEGRAM (ALERTS)
# =========================================================================
TELEGRAM_BOT_TOKEN="1234567890:ABCdefGhIJKlmNoPQRstuVWXyz"
TELEGRAM_CHAT_ID="-1001234567890"
TELEGRAM_ALERTS_ENABLED=true

# =========================================================================
# 3. QUẢN TRỊ RỦI RO & BỘ NHỚ LƯU TRỮ
# =========================================================================
AUTO_MAX_CONCURRENT_POSITIONS=3
AUTO_DAILY_LOSS_LIMIT=0.02
RETENTION_DAYS=90
```

---

## 2. KHỞI CHẠY HỆ THỐNG & GIAO DIỆN WEB

### 2.1 Khởi động Web App điều khiển
Chạy lệnh khởi động giao diện điều khiển (FastHTML / FastAPI):

```powershell
.venv\Scripts\python.exe -m app.cli serve --reload
```
- Truy cập trình duyệt: `http://127.0.0.1:8000`
- Giao diện cung cấp biểu đồ nến Lightweight Charts thời gian thực, bảng quản lý vị thế Paper Trading và bảng điều khiển **SMC Auto Paper**.

### 2.2 Thu thập dữ liệu Tick trực tiếp (Live Ingestion)
Để bot liên tục cập nhật tick nến từ MT5 vào file Parquet:

```powershell
# Chạy ingest cho mã đang theo dõi (ví dụ XAUUSDc hoặc BTCUSDc)
.venv\Scripts\python.exe -m app.cli ingest-live --symbol XAUUSDc
```

### 2.3 Kích hoạt chế độ Tự động (Auto Mode)
Trên giao diện Web `http://127.0.0.1:8000`:
1. Chọn mã giao dịch muốn chạy (ví dụ `XAUUSDc`, `EURUSDc`, `BTCUSDc`).
2. Chọn Preset khung thời gian mong muốn (ví dụ `3m_9m_1h`).
3. Nhấn nút **`Enable auto`** để khởi động bot.
   - Nhãn trạng thái sẽ chuyển sang màu xanh: `Mode: smc (active)`.
   - Bot sẽ tự động khôi phục cấu hình và bắt đầu chu trình tìm setup.
4. Muốn tạm dừng vào lệnh mới: Nhấn **`Pause auto`** (vị thế đang mở vẫn được tiếp tục gồng lãi/dời SL bình thường).

---

## 3. QUẢN TRỊ DỮ LIỆU SQLITE & CÁC TÌNH HUỐNG KHẨN CẤP

Mọi vị thế, số dư và trạng thái bot được lưu trữ tại file SQLite cục bộ: `data/paper_trading.sqlite3`.

### 3.1 Cấu trúc các bảng dữ liệu chính:
- **`open_positions`**: Chứa các vị thế paper đang mở (ID, Symbol, Side, Volume, Entry, SL, TP, Open Time).
- **`closed_trades`**: Nhật ký toàn bộ các lệnh đã chốt (Exit Price, Exit Time, PnL USD, Outcome: WIN/LOSS/BE).
- **`paper_symbol_auto_state`**: Lưu trạng thái runtime của bot từng mã (ON/OFF, Setup zone, Stage: zone/retest/mss, Khung thời gian).

### 3.2 Xử lý khẩn cấp: Đóng cưỡng bức lệnh bị kẹt hoặc hủy setup lỗi
Nếu có một lệnh paper bị ngâm quá lâu hoặc setup bị kẹt trạng thái:

```powershell
# Chạy script Python đóng nhanh lệnh hoặc xóa setup kẹt
.venv\Scripts\python.exe -c "
import sqlite3
con = sqlite3.connect('data/paper_trading.sqlite3')
cur = con.cursor()

# 1. Đóng mọi vị thế mở của EURUSDc
cur.execute(\"DELETE FROM open_positions WHERE symbol = 'EURUSDc'\")

# 2. Xóa sạch setup pending đang kẹt
cur.execute(\"UPDATE paper_symbol_auto_state SET setup_json = NULL WHERE symbol = 'EURUSDc'\")

con.commit()
print('Đã dọn dẹp thành công!')
"
```

---

## 4. QUY TRÌNH TÁC NGHIỆP HÀNG NGÀY (DAILY RUNBOOK)

```
┌────────────────────────────────────────────────────────────────────────┐
│              LỊCH TRÌNH TỰ ĐỘNG HÀNG NGÀY (SWING INTRADAY)             │
├───────────────┬────────────────────────────────────────────────────────┤
│ 04:00 (Sáng)  │ Tinh chỉnh tham số SMC định lượng 14 ngày (L1 + L2)    │
│ 06:30 (Sáng)  │ Dựng Bản đồ Key Liquidity D1/W1/M1 & Khóa Tin Đỏ (5 mã)│
└───────────────┴────────────────────────────────────────────────────────┘
```

### 4.1 Quy trình Tinh chỉnh Tham số SMC Định lượng 14 Ngày (04:00 GMT+7)
1. Automation hàng ngày sử dụng Prompt chuẩn tại [prompts/smc_param_tuning_prompt.md](../prompts/smc_param_tuning_prompt.md).
2. Chạy `.venv\Scripts\python.exe scripts/tuning_run.py` để kéo nến 14 ngày từ MT5, dựng dataset ứng viên L1/L2 và kiểm định 7 cổng thống kê + cooldown 3 ngày.
3. Chỉ thực thi các lệnh `scripts/update_smc_params.py` nằm trong mục `TỔNG HỢP LỆNH ĐƯỢC PHÉP ÁP DỤNG` của `reports/tuning_report_latest.md`.

### 4.2 Quy trình Bản đồ Key Liquidity HTF & Khóa Tin Đỏ Hàng ngày (06:30 GMT+7)
1. Automation hàng ngày sử dụng Prompt chuẩn tại [prompts/daily_liquidity_map_prompt.md](../prompts/daily_liquidity_map_prompt.md).
2. Tra cứu lịch kinh tế High-Impact (`USD`, `EUR`, `JPY`, `XAU`, `BTC`) & ngày nghỉ lễ ngân hàng vào `data/today_events.json`.
3. Chạy [scripts/build_daily_liquidity_map.py](../scripts/build_daily_liquidity_map.py) để trích xuất thuần toán học từ nến MT5 (`1M`, `1w`, `1d`, `4h`) toàn bộ mốc `PMH/PML`, `PWH/PWL`, `PDH/PDL`, `D1 Swings`, `D1 OB/FVG` và xuất ra `data/daily_liquidity_map.json` (tự động hot-reload vào `SMCAutoEngine` qua [app/liquidity_context.py](../app/liquidity_context.py)).

---

## 5. XỬ LÝ SỰ CỐ THƯỜNG GẶP (TROUBLESHOOTING CHECKLIST)

| Hiện tượng lỗi | Nguyên nhân gốc rễ | Cách xử lý ngay |
| :--- | :--- | :--- |
| **`MT5 terminal disconnected`** | Terminal MT5 bị tắt hoặc mất mạng internet | Khởi động lại phần mềm MT5, kiểm tra kết nối mạng dưới góc phải MT5. |
| **`Quote older than 5.0 seconds`** | Thị trường đóng cửa (cuối tuần với Forex) hoặc luồng tick bị treo | Kiểm tra xem mã có đang trong giờ giao dịch không; khởi động lại tiến trình `ingest-live`. |
| **`History warmup not satisfied`** | Thiếu dữ liệu nến tối thiểu (cần 14 nến 3m, 5 nến 9m, 9 nến 1h) | Chạy lệnh `backfill` bổ sung nến lịch sử cho mã đó. |
| **`Daily loss limit reached`** | Tài khoản đã lỗ quá 2% trong mốc phiên hiện tại | Bot tự động khóa an toàn để bảo vệ vốn. Chờ đến mốc phiên kế tiếp bot sẽ tự mở khóa. |
| **`Circuit breaker active`** | Dính 2 lệnh SL liên tiếp trên mã đó | Bot tự động tạm dừng 2 giờ để tránh bão. Không can thiệp cưỡng bức. |

---

## 6. DANH MỤC CÁC SCRIPTS CLI VẬN HÀNH & TỐI ƯU HỆ THỐNG

Thư mục `scripts/` chứa đầy đủ các công cụ dòng lệnh phụ trợ cho việc vận hành hàng ngày:

### 6.1 Cập nhật Tham số & Bản đồ Key Liquidity Vận hành
- **`build_daily_liquidity_map.py`**: Trích xuất thuần toán học từ nến MT5 (`1M`, `1w`, `1d`, `4h`) các mốc `PMH/PML`, `PWH/PWL`, `PDH/PDL`, `D1 Swings`, `D1 OB/FVG` và ghép lịch tin đỏ High-Impact vào `data/daily_liquidity_map.json`:
  ```powershell
  .venv\Scripts\python.exe scripts/build_daily_liquidity_map.py --events-json data/today_events.json
  ```
- **`update_smc_params.py`**: Cập nhật trực tiếp các thông số chiến lược SMC (chế độ Swing Intraday `15min / 1h / 4h`) vào SQLite Database và đồng bộ tức thì sang app đang chạy:
  ```powershell
  .venv\Scripts\python.exe scripts/update_smc_params.py --symbol BTCUSDc --trigger-tf 15min --setup-tf 1h --macro-tf 4h --displacement 1.10 --sl-buffer 0.45 --swing-left 2 --max-penetration 0.70 --min-wick-ratio 1.1 --eqh-tolerance 0.12
  .venv\Scripts\python.exe scripts/update_smc_params.py --symbol XAUUSDc --trigger-tf 15min --setup-tf 1h --macro-tf 4h --displacement 1.00 --sl-buffer 0.45 --swing-left 2 --max-penetration 0.70 --min-wick-ratio 1.1 --eqh-tolerance 0.12
  ```

### 6.2 Tinh chỉnh Tham số SMC Swing Intraday bằng dữ liệu 2 tuần (Luồng 1 + Luồng 2)
Bộ công cụ `scripts/tuning_*.py` là nguồn dữ liệu DUY NHẤT cho automation tinh chỉnh lúc 04:00 GMT+7 (xem `prompts/smc_param_tuning_prompt.md`):
- **`tuning_run.py`** *(lệnh chính, 1 lệnh chạy đủ backfill → dataset → report → auto-purge)* → `reports/tuning_report_latest.md` + `data/tuning/recommendations.json`:
  ```powershell
  .venv\Scripts\python.exe scripts/tuning_run.py            # incremental, cửa sổ 14 ngày (2 tuần)
  .venv\Scripts\python.exe scripts/tuning_run.py --full     # build lại toàn bộ dataset 14 ngày
  ```
- `tuning_backfill.py`: kéo nến cuốn chiếu 14 ngày (+ đệm khởi động) từ MT5 vào `data/tuning/ohlcv` theo đúng Trigger/Setup/Macro TF đang chạy.
- `tuning_build_dataset.py`: replay chiến lược không nhìn trước tương lai → `data/tuning/datasets/<SYMBOL>_signals.parquet` & `*_meta.json` (mọi ứng viên L1/L2 + Key Liquidity Score + Opposing Draw TP `[1.5R, 2.5R]` + kết quả SL/TP `1.8R` / BE `1.2R` khớp 100% live).
- `tuning_report.py`: ghép chuỗi 1 lệnh/symbol, quét lưới 5 tham số, kiểm định 7 cổng thống kê + cooldown 3 ngày (`data/tuning/param_changes.jsonl`) → in danh sách lệnh `update_smc_params.py` được phép áp dụng.
- **Live journal** `data/tuning/live_journal.jsonl`: engine tự ghi tín hiệu / bị gate chặn / khớp lệnh trực tiếp khi chạy thật.

### 6.3 Quản lý & Dọn dẹp Dữ liệu Lưu trữ
- **`purge_old_data.py`**: Dọn dẹp các tệp dữ liệu tick và báo cáo quá hạn lưu trữ (tự động được gọi cuối `tuning_run.py` hoặc chạy độc lập):
  ```powershell
  .venv\Scripts\python.exe scripts/purge_old_data.py --dry-run
  .venv\Scripts\python.exe scripts/purge_old_data.py --days 14
  ```

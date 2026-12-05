# OPERATION - SỔ TAY VẬN HÀNH, QUẢN TRỊ PLAN & AUTOMATION 3 TẦNG (RUNBOOK)

> **Dự án:** RadarTrading — Hệ thống SMC Hybrid Đa Khung Thời Gian (`v3.2`).  
> **Mục tiêu:** Hướng dẫn cài đặt, cấu hình `.env` & `app/configs/`, vận hành **RadarTrading WebApp (`app/main.py`)**, quản trị Bản đồ Plan thời gian thực và quy trình tự động hóa 3 tầng.  
> **Tài liệu tham chiếu:** [BA.md](BA.md) | [ARCHITECTURE.md](ARCHITECTURE.md) | [SMC_CONCEPT.md](SMC_CONCEPT.md) | [OPTIMIZATION.md](OPTIMIZATION.md) | [AGENTS.md](../AGENTS.md)

---

## 1. CÀI ĐẶT MÔI TRƯỜNG & CẤU HÌNH HẠ TẦNG

### 1.1 Yêu cầu hệ thống
- **Hệ điều hành:** Windows 10 / 11 hoặc Windows Server (bắt buộc cho thư viện `MetaTrader5`).
- **Python:** `3.10+` (khuyến nghị `3.11+` trong `.venv`).
- **Terminal:** MetaTrader 5 đăng nhập tài khoản Exness Cent (`BTCUSDc`, `XAUUSDc`, `GBPUSDc`, `EURUSDc`, `USDJPYc`) hoặc tài khoản chuẩn USD.

### 1.2 Cài đặt môi trường ảo
```powershell
cd c:\Users\trung\Desktop\tradingAuto
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 1.3 Cấu hình tệp `.env` (Hạ tầng kết nối — đọc bởi [`app/config.py`](../app/config.py))
```ini
# 1. Kết nối MetaTrader 5 & Chế độ Giao dịch
DATA_PROVIDER=mt5
TRADING_MODE=live                   # "live" (đặt lệnh MT5 thật) hoặc "paper" (giả lập tick thật)
RETENTION_DAYS=90                   # Giữ đủ 90 ngày Parquet ticks cho Backtest True Live-Parity
LIVE_MAGIC_NUMBER=888999
MT5_TERMINAL_PATH="C:\Program Files\MetaTrader 5\terminal64.exe"
MT5_LOGIN=123456789
MT5_PASSWORD="YourPassword"
MT5_SERVER="Exness-MT5Real"

# 2. Cảnh báo Telegram Đa Kênh Theo Mã
TELEGRAM_BOT_TOKEN="YOUR_BOT_TOKEN"
TELEGRAM_CHAT_ID="DEFAULT_CHAT_ID"
TELEGRAM_CHAT_ID_BTC=""
TELEGRAM_CHAT_ID_XAU=""
TELEGRAM_CHAT_ID_GBP=""
TELEGRAM_CHAT_ID_EUR=""
TELEGRAM_CHAT_ID_JPY=""

# 3. Khóa bảo mật REST Bridge API (tùy chọn khi gọi từ xa)
BRIDGE_API_KEY="optional-secret-for-remote-vps"
```

---

## 2. TÙY BIẾN HỒ SƠ TỪNG MÃ TRONG `app/configs/` & GHI ĐÈ NÓNG

Toàn bộ cấu hình nghiệp vụ nằm độc lập tại [`app/configs/`](../app/configs/) (xem chi tiết tại [`configs/README.md`](../configs/README.md)):
1. **Chỉnh sửa cấu hình chuẩn dài hạn:** Sửa trực tiếp hồ sơ từng mã tại [`symbol_profiles.py`](../app/configs/symbol_profiles.py), [`plan_profiles.py`](../app/configs/plan_profiles.py), [`risk_profiles.py`](../app/configs/risk_profiles.py), [`macro_calendar_config.py`](../app/configs/macro_calendar_config.py) hoặc [`strategy_constants.py`](../app/configs/strategy_constants.py).
2. **Ghi đè nóng thông số Plan không cần khởi động lại (`0ms Hot-Override`):**
   - Sao chép [`configs/symbol_plan_overrides.example.json`](../configs/symbol_plan_overrides.example.json) thành `configs/symbol_plan_overrides.json`.
   - Thay đổi bất kỳ trường nào (ví dụ `base_min_pool_score`, `avoid_zone_min_score`, `enable_daily_anchor`); Engine tự nhận diện `mtime` mới ngay ở tick kế tiếp.

---

## 3. KHỞI CHẠY HỆ THỐNG & QUẢN LÝ TRỰC QUAN TRÊN GIAO DIỆN WEB

### 3.1 Khởi chạy RadarTrading WebApp
```powershell
# Khởi động Web Server & Động cơ SMC tại http://127.0.0.1:8000
.\Launch_RadarTrading_Core.bat
# Hoặc chạy trực tiếp qua uvicorn:
.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

### 3.2 Quản lý Bản đồ Plan & Khiên Tin Đỏ Trực Tiếp Trên UI (`Tab Plan`)
Trên giao diện `http://127.0.0.1:8000` ➔ mở tab **`🗺️ Plan & Tin Đỏ`**:
- **Ghim mốc thủ công (`📌`):** Chọn `🎯 Điểm Tựa Vòng Lặp Tuần`, `🎯 Điểm Tựa Ngày (Quét 1 lần)` hoặc `📌 Cản Đơn` để thêm mốc ngay lập tức. Mọi mốc gắn `📌` và trạng thái bật/tắt đều được bảo toàn `100%` khi hệ thống tự tính lại đầu phiên.
- **Khóa Tin Đỏ Khẩn Cấp 1-Click:** Khóa ngay `30 phút / 60 phút / 2 giờ` theo nhóm tiền tệ (`ALL`, `USD & XAU`, `GBP`, `EUR`, `JPY`, `BTC`) — vừa chặn vào lệnh mới vừa kích hoạt `Pre-News Shield` kéo SL về Hòa vốn cho vị thế đang lãi `>= +0.35R`.
- **Nút `🔄 Tự tính lại Plan 5 mã`:** Quét lại lịch kinh tế quốc tế (`Fed / BoE / ECB / BoJ`) và trích xuất lại toàn bộ mốc toán học cho cả 5 mã trong vài giây.

---

## 4. LỊCH TRÌNH VẬN HÀNH TỰ ĐỘNG HÓA 3 TẦNG (AUTOMATION RUNBOOK)

| Thời Điểm (`GMT+7`) | Tác Vụ Tự Động | Lệnh CLI & Prompt Chuẩn |
| :---: | :--- | :--- |
| **`04:00` Hàng ngày** | **Tự Tinh Chỉnh Tham Số SMC 14 Ngày (`7 Hard Gates`)** | `.venv\Scripts\python.exe scripts/tuning_run.py`<br>Prompt: [smc_param_tuning_prompt.md](../prompts/smc_param_tuning_prompt.md) |
| **`06:30` Hàng ngày** | **Cập nhật Plan & Tin Đỏ Đầu Phiên Á (`Tokyo`)** | `.venv\Scripts\python.exe scripts/build_daily_liquidity_map.py --events-json data/today_events.json`<br>Prompt: [daily_liquidity_map_prompt.md](../prompts/daily_liquidity_map_prompt.md) |
| **`13:30` Hàng ngày** | **Chốt Đỉnh/Đáy Phiên Á & Mở Phiên Âu (`London`)** | Chạy lại lệnh trên để chốt `Asian H/L`, tự hủy `Điểm Tựa Ngày` đã thủng & nạp tin `EUR/GBP`. |
| **`18:30` Hàng ngày** | **Chốt Đỉnh/Đáy Phiên Âu & Mở Phiên Mỹ (`NY / ETF`)** | Chạy lại lệnh trên để chốt `London H/L` & kiểm tra tin bão tối Mỹ (`USD / XAU / BTC`). |
| **`09:00` Ngày `01` hàng tháng** | **Kiểm Toán Sức Khỏe Chiến Lược 30 Ngày (Read-Only)** | `.venv\Scripts\python.exe scripts/monthly_strategy_audit.py --days 30`<br>Prompt: [monthly_strategy_audit_prompt.md](../prompts/monthly_strategy_audit_prompt.md) |

### Lệnh CLI Cập Nhật Tham Số Riêng Từng Mã (Khi Đã Qua 7 Cổng Kiểm Định)
```powershell
# Ví dụ cập nhật tham số cho từng mã theo đúng bộ khung gốc trong SymbolStrategyProfile:
.venv\Scripts\python.exe scripts/update_smc_params.py --symbol BTCUSDc --trigger-tf 5min --setup-tf 1h --macro-tf 4h --displacement 0.80 --sl-buffer 0.60 --swing-left 3
.venv\Scripts\python.exe scripts/update_smc_params.py --symbol XAUUSDc --trigger-tf 9min --setup-tf 45min --macro-tf 3h --displacement 0.60 --sl-buffer 0.55 --swing-left 2
.venv\Scripts\python.exe scripts/update_smc_params.py --symbol GBPUSDc --trigger-tf 15min --setup-tf 1h --macro-tf 4h --displacement 0.65 --sl-buffer 0.45 --swing-left 2
.venv\Scripts\python.exe scripts/update_smc_params.py --symbol EURUSDc --trigger-tf 15min --setup-tf 1h --macro-tf 4h --max-penetration 0.70 --min-wick-ratio 1.00
.venv\Scripts\python.exe scripts/update_smc_params.py --symbol USDJPYc --trigger-tf 5min --setup-tf 15min --macro-tf 1h --max-penetration 0.70 --min-wick-ratio 1.10

# Chạy Backtest True Live-Parity 1:1 (Tick bid/ask + toàn bộ Lifecycle Live)
# Cuối output có thêm khối PORTFOLIO REPLAY: replay mọi luồng trên trạng thái chung (mỗi luồng 1 lệnh, ngắt mạch ngày -3R riêng từng luồng,
# vốn dùng chung lãi kép 2%/lệnh): equity cuối, MaxDD, số lệnh mở đồng thời tối đa, tỷ lệ lệnh tick thật so với suy từ nến OHLC.
.venv\Scripts\python.exe -u scripts/backtest_live_parity.py --symbols XAUUSDc,BTCUSDc --flows L1,L2,L4,L5,L7,L8,L9,L10,B1,B2,B3,B4,B5 --full --compare-db
```

---

## 5. XỬ LÝ SỰ CỐ & QUY TẮC KIỂM THỬ BẮT BUỘC

### 5.1 Bảng Chẩn Đoán Nhanh Các Trạng Thái Chặn Cổng (`Gate Reason`)
| Thông báo trên UI / Journal | Ý nghĩa Vận hành & Cách Xử lý |
| :--- | :--- |
| **`News blackout active for ...`** | Đang nằm trong cửa sổ khóa Tin Đỏ Tier-1 (`-20p` đến `+25..45p`); bot tự mở lại ngay khi hết giờ tin. |
| **`Session loss limit reached`** *(đang tạm bypass)* | Vốn giảm chạm trần `8%` so với đầu phiên; tự động mở lại ở mốc phiên kế tiếp (`00h, 07h, 14h, 19h VN`). |
| **`Circuit breaker / cooldown`** *(đang tạm bypass)* | Mã vừa dính `2` lệnh SL liên tiếp ➔ nghỉ mát bảo vệ tài khoản `120 phút` trên riêng mã đó. |
| **`Giá rời xa OB/FVG (>3.5 ATR)`** | Chốt chặn chống mua/bán đuổi cuối sóng của Luồng 1 V2 đang hoạt động đúng thiết kế; chờ giá hồi lại hoặc tạo POI mới. |
| **`Khiên chống bẫy: ...`** | Tín hiệu bị chặn bởi `dead_rollover_session` (`04:00–07:30 VN`), `weak_doji_vs_impulse`, `weekend_crypto_no_mss` hoặc `fvg_inducement_under_ob`. |

### 5.2 Quy Tắc Chạy Unit Test Đích Danh ([AGENTS.md](../AGENTS.md))
- **Tuyệt đối không** quét toàn bộ thư mục test (`unittest discover`, `pytest tests/`). Chỉ chạy **đích danh file unit test** tương ứng module vừa chỉnh sửa (`< 5 giây/file`), ví dụ:
  ```powershell
  .venv\Scripts\python.exe -m unittest tests/test_liquidity_context.py
  .venv\Scripts\python.exe -m unittest tests/test_smc_strategy.py
  .venv\Scripts\python.exe -m unittest tests/test_smc_risk.py
  .venv\Scripts\python.exe -m unittest tests/test_tuning_pipeline.py
  ```

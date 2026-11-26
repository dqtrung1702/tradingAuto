# RadarTrading - Hệ Thống Giao Dịch Tự Động SMC 2 Luồng

> Hệ thống giao dịch tự động và mô phỏng thực chiến (Paper Trading) theo trường phái **Smart Money Concepts (SMC)** trên nền tảng MetaTrader 5 (MT5). Hỗ trợ danh mục đa tài sản: Forex Cent (`EURUSDc`, `EURJPYc`, `USDJPYc`), Vàng (`XAUUSDc`) và Crypto (`BTCUSDc`, `ETHUSDc`).

---

## 📚 BỘ TÀI LIỆU HỆ THỐNG TOÀN DIỆN (5 TÀI LIỆU CHUẨN HÓA)

Toàn bộ tài liệu kỹ thuật, nghiệp vụ và vận hành đã được chuẩn hóa thành **5 tài liệu trọng tâm** trong thư mục [`docs/`](docs/):

| Tài liệu | Nội dung chính |
| :--- | :--- |
| 🎯 **[BA.md](docs/BA.md)** | **Phân tích Nghiệp vụ & Yêu cầu Hệ thống**: Mục tiêu kinh doanh, quy tắc quản lý vốn (1% risk, max 3 lệnh đồng thời, Circuit Breaker, Session Loss 2%), tiêu chí nghiệm thu. |
| 🏗️ **[ARCHITECTURE.md](docs/ARCHITECTURE.md)** | **Kiến trúc Kỹ thuật Hệ thống**: Tech stack (FastHTML, SQLite, Parquet, MT5), Data Pipeline, cơ chế State Machine 4 tầng lọc, Dual-Model engine và Database schema. |
| 🧠 **[SMC_CONCEPT.md](docs/SMC_CONCEPT.md)** | **Nguyên lý & Mô hình Smart Money Concepts**: Động cơ cấu trúc 4 trường hợp, Order Block (OB), Fair Value Gap (FVG), Standalone SFP Sweep và phân tích đa khung thời gian. |
| ⚡ **[OPTIMIZATION.md](docs/OPTIMIZATION.md)** | **Tối ưu hóa Tham số & Chiến lược Thực chiến**: Bảng tham số chuẩn cho Forex (SL/TP Pip Clamps), Vàng và Crypto; xử lý trượt giá/spread, và bài học kinh nghiệm backtest. |
| 🛠️ **[OPERATION.md](docs/OPERATION.md)** | **Sổ tay Vận hành & Cẩm nang Hàng ngày**: Hướng dẫn cài đặt (.env), kết nối MT5, khởi động/dừng bot, quản trị dữ liệu SQLite, quy trình báo cáo hàng ngày và khắc phục sự cố. |

---

## 🚀 TÍNH NĂNG NỔI BẬT

1. **Kiến trúc 2 Luồng Setup Độc lập (Dual-Model SMC):**
   - **Luồng 1 (POI Retest):** Đón các nhịp hồi sâu về Order Block (OB) hoặc Fair Value Gap (FVG) hợp lệ $\rightarrow$ Retest $\rightarrow$ Kích hoạt Entry qua MSS Displacement hoặc SFP.
   - **Luồng 2 (Standalone SFP Liquidity Sweep):** Săn các pha quét râu thanh khoản (BSL/SSL) của khung Setup (9m/15m) hoặc Macro (1h) mà không cần chờ giá hồi về OB/FVG.
2. **Bộ Quản trị Rủi ro Tự Động (Strict Risk Management):**
   - **Dynamic Position Sizing:** Tự động tính khối lượng (Lot) theo khoảng cách Stop Loss thực tế để rủi ro luôn cố định đúng 1% Equity (hoặc 10 USD).
   - **Giới hạn đồng thời an toàn:** Tối đa 1 lệnh / mã và tối đa 3 lệnh trên toàn bộ danh mục.
   - **Auto Break-Even Trailing:** Đạt +1.0R lợi nhuận $\rightarrow$ Tự động dời SL về Entry (+1 tick bù spread) để đưa vị thế về trạng thái Risk-Free.
   - **Circuit Breaker:** Thua 2 lệnh liên tiếp $\rightarrow$ Tự động ngắt mạch dừng mở lệnh trong 2 giờ.
   - **Session Loss Limit:** Khống chế mức lỗ tối đa 2% Equity theo 4 mốc phiên trong ngày (`00:00`, `07:00`, `14:00`, `19:00` GMT+7).
3. **Cơ chế Clamping SL/TP chuyên biệt cho từng mã:**
   - `EURUSDc`: SL 6–25 pips, TP 9–35 pips (Khắc phục triệt để lỗi ngâm lệnh, đạt Winrate 100%).
   - `USDJPYc` / `EURJPYc`: SL 7–30 pips, TP 10–45 pips.
   - `XAUUSDc`: SL 1.8–5.0 USD, TP 2.4–8.0 USD.
   - `BTCUSDc`: SL 120–400 USD, TP 160–600 USD.
4. **Giao diện Web FastHTML & Lightweight Charts:**
   - Trực quan hóa nến đa khung, hiển thị vùng thanh khoản, Order Block, FVG theo thời gian thực.
   - Bảng điều khiển bật/tắt Auto mode, theo dõi Gate blocker và lịch sử lệnh chi tiết.
5. **Cảnh báo Đa kênh Telegram:**
   - Thông báo tức thời khi mở lệnh, dời Break-Even, chốt lời hoặc cắt lỗ kèm thông số chi tiết.

---

## ⚡ KHỞI ĐỘNG NHANH

### 1. Cài đặt môi trường
```powershell
# Kích hoạt môi trường ảo
.\.venv\Scripts\Activate.ps1

# Cài đặt thư viện
pip install -r requirements.txt
pip install -r requirements-dev.txt
```

### 2. Khởi chạy Web App điều khiển
```powershell
.venv\Scripts\python.exe -m app.cli serve --reload
# Truy cập giao diện: http://127.0.0.1:8000
```

### 3. Thu thập dữ liệu Tick trực tiếp từ MT5
```powershell
.venv\Scripts\python.exe -m app.cli ingest-live --symbol XAUUSDc
```

---

## 🧪 CHẠY KIỂM THỬ (TESTING GUIDELINES)

Tuân thủ nghiêm ngặt quy tắc tại [AGENTS.md](AGENTS.md) - **CHỈ CHẠY TARGETED TESTS** theo module vừa sửa:

```powershell
# Kiểm tra logic SMC chiến lược:
.venv\Scripts\python.exe -m unittest tests/test_smc_strategy.py

# Kiểm tra logic quản trị rủi ro & SL/TP:
.venv\Scripts\python.exe -m unittest tests/test_smc_risk.py

# Kiểm tra module thông báo Telegram:
.venv\Scripts\python.exe -m unittest tests/test_notifier.py
```

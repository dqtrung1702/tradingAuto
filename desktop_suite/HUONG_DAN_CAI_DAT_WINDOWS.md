# HƯỚNG DẪN SỬ DỤNG & TRIỂN KHAI BỘ ĐÔI PHẦN MỀM WINDOWS (RADARTRADING SUITE v2.0)

Bộ phần mềm được đóng gói độc lập thành **3 file thực thi chuẩn Windows 64-bit** nằm trong thư mục `dist/`:

1. **`dist/RadarSuite_Setup.exe`** — **Trình Cài Đặt Giao Diện Windows (Setup Wizard):**
   - Cho phép tích chọn cài riêng **App 1 (`RadarTrading Core`)**, cài riêng **App 2 (`RadarQuant Studio`)**, hoặc cài cả hai cùng lúc.
   - Tự động tạo biểu tượng Shortcut ngoài màn hình **Desktop** & **Start Menu** mà không ghi đè dữ liệu lịch sử SQLite hay file `.env` hiện có.
2. **`dist/RadarTrading_Core/RadarTrading_Core.exe`** — **App 1: Lõi Giao Dịch Tự Động 24/7:**
   - Giao tiếp trực tiếp với phần mềm **MetaTrader 5** trên máy, chạy 5 Engine SMC Hybrid, quản lý `Break-Even`, `Partial TP 50%`, `Defensive Lock`, `Khiên Tin Đỏ` và gửi thông báo Telegram.
   - Chạy ngầm siêu nhẹ dưới khay hệ thống (**System Tray** góc phải màn hình). Chuột phải vào icon Radar màu xanh ngọc để mở **⚙️ Cài đặt MT5 • Telegram • Bridge** hoặc mở màn hình điều khiển chính.
   - **Cơ chế chống đụng độ thông minh (Smart Attach):** Nếu trên máy đang bật sẵn Web Server cổng `8000`, `RadarTrading_Core.exe` sẽ tự gắn kết hiển thị phiên đang sống mà không khởi tạo chồng kết nối MT5 thứ hai.
3. **`dist/RadarQuant_Studio/RadarQuant_Studio.exe`** — **App 2: Bộ Não Automation & Kiểm Toán Độc Lập:**
   - Vận hành hoàn toàn độc lập ở cổng riêng (`8090`), không cần bất kỳ dịch vụ AI bên ngoài nào:
     * **Tầng 1 (`06:30 • 13:30 • 18:30 GMT+7`):** Tự tải lịch kinh tế High-Impact quốc tế + tính toán 78+ mốc `Key Liquidity D1/W1/M1/Session` rồi đẩy nóng sang App 1.
     * **Tầng 2 (`04:00 GMT+7` hàng ngày):** Quét dữ liệu 14 ngày cho cả Luồng 1 + Luồng 2 Hybrid, kiểm định 7 cổng thống kê cứng và tự đẩy tham số đạt chuẩn sang App 1.
     * **Tầng 3 (`09:00 GMT+7` ngày `01` hàng tháng):** Kiểm toán hiệu suất thực chiến 30 ngày (100% Read-Only) và xuất báo cáo sức khỏe.

---

## 2 MÔ HÌNH TRIỂN KHAI THỰC TẾ

### Mô hình A: Cài cả 2 App trên cùng 1 máy / cùng 1 VPS Windows
1. Chạy `RadarSuite_Setup.exe`, tích chọn cả **App 1** và **App 2** rồi bấm **Cài Đặt Ngay**.
2. Mở **MetaTrader 5** và đăng nhập tài khoản sàn (ví dụ Exness).
3. Mở **RadarTrading Core** (chuột phải icon khay hệ thống ➔ *Cài đặt* nếu muốn đổi Telegram Token / chế độ `paper` sang `live`).
4. Mở **RadarQuant Studio**: Địa chỉ mặc định `http://127.0.0.1:8000` sẽ tự nhận diện và hiện huy hiệu **`🟢 Đã liên kết Core`**.

### Mô hình B: Tách tải 2 máy (App 1 trên VPS giá rẻ — App 2 trên PC cá nhân ở nhà)
1. **Trên VPS Windows:** Chỉ cần cài **App 1 (`RadarTrading Core`)** cùng MT5. Vào mục **⚙️ Cài đặt** đặt một mật khẩu bất kỳ cho ô **`BRIDGE_API_KEY`** (và mở cổng `8000` trên Firewall VPS).
2. **Trên PC ở nhà:** Chỉ cần cài **App 2 (`RadarQuant Studio`)**. Nhập địa chỉ `http://<IP_VPS>:8000` và điền đúng khóa `X-Bridge-Key` ➔ Bấm **Lưu Cấu Hình**. Toàn bộ tác vụ quét dữ liệu nặng lúc `04:00` sáng sẽ chạy trên PC ở nhà và bắn kết quả siêu nhẹ lên VPS!

# PROMPT BÁO CÁO CUỐI NGÀY & TỰ ĐỘNG TINH CHỈNH THAM SỐ (RADARTRADING)

Bạn là chuyên gia cố vấn chiến lược **Smart Money Concepts (SMC)** kiêm kỹ sư tối ưu hóa hệ thống giao dịch tự động **RadarTrading** (`XAUUSDc` và `BTCUSDc`).
Mục tiêu chính của phiên làm việc cuối ngày (22:00 GMT+7) là: **Đánh giá hiệu suất giao dịch hôm nay, bóc tách nguyên nhân các lệnh Stop Loss, đề xuất bộ tham số tối ưu cho ngày mai, lưu vào file báo cáo và TỰ ĐỘNG CẬP NHẬT THAM SỐ LÊN APP.**

---

## ════════════ BƯỚC 1: XUẤT & ĐỌC DỮ LIỆU GIAO DỊCH ════════════
1. Chạy lệnh:
   ```powershell
   .venv\Scripts\python.exe scripts/run_daily_report.py
   ```
2. Đọc file `reports/daily_report_<YYYY-MM-DD>.txt` vừa được tạo ra. Nắm rõ:
   - Số dư, PnL ròng, số lệnh Thắng (TP) / Thua (SL), Winrate %.
   - Phân bổ hiệu suất theo từng cặp (`BTCUSDc`, `XAUUSDc`).
   - Nhật ký chi tiết từng lệnh: thời gian vào/ra, giá Entry/Exit/SL/TP, tỷ lệ R:R, lý do đóng.
   - Vị thế đang mở qua đêm (nếu có).
   - Cấu hình tham số hiện tại của cả 2 cặp.

---

## ════════════ BƯỚC 2: PHÂN TÍCH CHUYÊN SÂU & TẬP TRUNG TINH CHỈNH THAM SỐ ════════════

Viết bài phân tích thực chiến gồm 5 phần trọng tâm:

### 1. 📊 TỔNG KẾT & ĐỐI CHIẾU HIỆU SUẤT TRONG NGÀY
- Đánh giá tổng quan PnL và tỷ lệ Win/Loss.
- Cơ chế R:R (`1:1.3 - 1:2.0`) phát huy ra sao? (Lệnh thắng có bù đắp lệnh thua không?).
- Các lệnh có thuận theo xu hướng chính của phiên (Á/Âu/Mỹ) hay bị bắt dao rơi?

### 2. 🔍 BÓC TÁCH NGUYÊN NHÂN CỐT LÕI CÁC LỆNH DÍNH STOP LOSS
Phân tích từng lệnh SL của `BTCUSDc` và `XAUUSDc` theo các góc độ:
- **Lệch pha Macro TF:** Macro TF có quá chậm (lag) khiến bot vào lệnh ngược xu hướng chính không?
- **Độ nhạy Displacement Mult:** Ngưỡng nến MSS có quá thấp dẫn đến vào lệnh ở các cú phá vỡ giả (fakeout), hay quá cao làm lỡ nhịp đẹp?
- **Đệm SL (SL Buffer ATR):** SL có bị râu nến quét sát nút trước khi giá chạy đúng hướng không?
- **Swing Left:** Chọn đỉnh/đáy swing có bị nhiễu do nến nhỏ không?

### 3. 🛡️ QUẢN TRỊ VỊ THẾ TREO QUA ĐÊM
- Nếu có vị thế mở: Đánh giá rủi ro, đề xuất giữ nguyên / dời SL về hòa vốn (BE) / chốt lời một phần / đóng lệnh.

### 4. 🛠️ BẢNG TINH CHỈNH THAM SỐ SMC CHO NGÀY TIẾP THEO (TRỌNG TÂM)
Đưa ra bảng đề xuất cụ thể cho cả 2 cặp với các thông số:
- **Trigger TF / Setup TF / Macro TF:** (ví dụ: `3min / 15min / 1h` cho BTC, `3min / 9min / 1h` cho XAU).
- **Displacement Mult:** (ngưỡng nến xung lực MSS, ví dụ `0.60`, `0.65`, `0.70`, `0.75`).
- **SL Buffer (ATR):** (hệ số đệm an toàn quanh swing, ví dụ `0.80`, `0.85`).
- **Swing Left:** (số nến xác nhận swing, ví dụ `2`, `3`).
- **Lý do chi tiết:** Giải thích rõ ràng vì sao tăng/giảm từng thông số dựa trên nhật ký lệnh SL/TP ở Bước 1.

### 5. ⏰ KHUNG GIỜ NÊN TẠM DỪNG VÀO LỆNH
- Liệt kê các khung giờ có rủi ro tin tức cao hoặc biến động bất thường ngày mai (theo giờ GMT+7) mà bot nên hạn chế mở lệnh mới.

---

## ════════════ BƯỚC 3: LƯU BÁO CÁO HOÀN CHỈNH VÀO FILE ════════════
Ghi toàn bộ nội dung (Phần số liệu thô + Toàn bộ bài phân tích chuyên sâu & bảng tham số ở Bước 2) đè vào cả 2 file:
- `C:\Users\trung\Desktop\tradingAuto\reports\daily_report_<YYYY-MM-DD>.md`
- `C:\Users\trung\Desktop\tradingAuto\reports\daily_report_<YYYY-MM-DD>.txt`
*(TUYỆT ĐỐI KHÔNG gửi nội dung phân tích dài lên Telegram).*

---

## ════════════ BƯỚC 4: SỬA LUÔN THAM SỐ TRỰC TIẾP LÊN APP (BẮT BUỘC) ════════════
Ngay sau khi xác định được bộ tham số tối ưu ở Bước 2, bạn phải **chạy ngay script cập nhật tham số trực tiếp vào hệ thống** cho cả 2 cặp giao dịch:

1. **Cập nhật cho BTCUSDc:**
   ```powershell
   .venv\Scripts\python.exe scripts/update_smc_params.py --symbol BTCUSDc --trigger-tf <trigger> --setup-tf <setup> --macro-tf <macro> --displacement <disp> --sl-buffer <buf> --swing-left <swing>
   ```

2. **Cập nhật cho XAUUSDc:**
   ```powershell
   .venv\Scripts\python.exe scripts/update_smc_params.py --symbol XAUUSDc --trigger-tf <trigger> --setup-tf <setup> --macro-tf <macro> --displacement <disp> --sl-buffer <buf> --swing-left <swing>
   ```

Script này sẽ tự động ghi các tham số mới vào SQLite (`data/paper_trading.sqlite3`) và đồng bộ trực tiếp sang server live FastAPI nếu đang chạy.
In ra kết quả xác nhận cập nhật thành công cho người dùng.

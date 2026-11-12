# CẨM NANG TINH CHỈNH CHIẾN LƯỢC SMC & BỘ LỌC THEO TỪNG GIAI ĐOẠN THỊ TRƯỜNG

Tài liệu này tổng hợp toàn bộ các phân tích chuyên sâu, kinh nghiệm thực chiến và các mẹo (tips) tinh chỉnh bộ lọc **Displacement, ATR, Phân kỳ (Divergence)** và **Cấu trúc SMC** để hệ thống Auto Trading thích ứng tối ưu với mọi kịch bản của thị trường (đặc biệt là Vàng - XAUUSD).

---

## MỤC LỤC
1. [Bản chất & Tinh chỉnh Bộ lọc Displacement (Nến xung lực)](#1-bản-chất--tinh-chỉnh-bộ-lọc-displacement-nến-xung-lực)
2. [Có nên kết hợp Phân kỳ (Divergence) vào SMC không?](#2-có-nên-kết-hợp-phân-kỳ-divergence-vào-smc-không)
3. [Giai đoạn 1: Thị trường Quét mạnh 2 đầu (Whipsaw / Choppy)](#3-giai-đoạn-1-thị-trường-quét-mạnh-2-đầu-whipsaw--choppy)
4. [Giai đoạn 2: Thị trường Tăng mạnh / Sập mạnh một chiều (Trend Day)](#4-giai-đoạn-2-thị-trường-tăng-mạnh--sập-mạnh-một-chiều-trend-day)
5. [Giai đoạn 3: Thị trường Sideway hẹp / Thanh khoản cạn kiệt](#5-giai-đoạn-3-thị-trường-sideway-hẹp--thanh-khoản-cạn-kiệt)
6. [Ma trận Tổng hợp Tinh chỉnh theo 4 Chế độ Thị trường](#6-ma-trận-tổng-hợp-tinh-chỉnh-theo-4-chế-độ-thị-trường)
7. [Hướng dẫn Cấu hình Thông báo Telegram](#7-hướng-dẫn-cấu-hình-thông-báo-telegram)

---

## 1. BẢN CHẤT & TINH CHỈNH BỘ LỌC DISPLACEMENT (NẾN XUNG LỰC)

### 1.1. Bản chất trong SMC
* **Định nghĩa:** Displacement là sự dịch chuyển giá đột ngột, dứt khoát do dòng tiền lớn (Smart Money / Market Maker) tung ra các lệnh Market khối lượng lớn (Aggressive Orders).
* **Mục đích:** Phân biệt một cú **đảo chiều cấu trúc thật (MSS)** với một cái **bẫy quét râu thanh khoản (Liquidity Sweep / SFP)** của nhỏ lẻ.

### 1.2. Thuật toán trong Code (`app/smc_strategy.py:has_mss_displacement`)
1. **Phá Swing (BOS/MSS):** Nến Trigger đóng cửa (`close`) vượt qua đỉnh Swing High gần nhất (với lệnh Buy) hoặc đáy Swing Low gần nhất (với lệnh Sell).
2. **Cùng chiều xu hướng:** Nến Buy phải là nến xanh (`close > open`), nến Sell phải là nến đỏ (`close < open`).
3. **Độ lớn thân nến:** 
   $$\text{Body} = |\text{Close} - \text{Open}| \ge 0.5 \times \text{ATR}(14)_{\text{Trigger}}$$

> **Ưu điểm của tỷ lệ ATR:** Giúp bộ lọc **tự co giãn (Adaptive)**: Lúc thị trường êm thì thân nến nhỏ là đủ, lúc thị trường bão thì bắt buộc thân nến phải cực lớn mới đạt điều kiện.

---

## 2. CÓ NÊN KẾT HỢP PHÂN KỲ (DIVERGENCE) VÀO SMC KHÔNG?

### 2.1. Đánh giá: CÓ NÊN, nhưng KHÔNG NÊN làm Hard Filter (Bộ lọc bắt buộc)
* **Vì sao không làm Hard Filter?**
  * Hệ thống hiện tại đã có 6–7 tầng lọc rất khắt khe. Nếu bắt buộc phải có phân kỳ mới vào lệnh, bot sẽ **rất hiếm khi ra lệnh (tê liệt giao dịch)**.
  * Nhiều setup SMC chuẩn sách giáo khoa dạng **chữ V (V-shape reversal / Sweep & Run)** chỉ bật mạnh trong 1–2 nến, thị trường không kịp tạo 2 nhịp swing để sinh ra phân kỳ RSI/MACD $\rightarrow$ Bị bỏ lỡ lệnh đẹp.
* **Giá trị thực tế của Phân kỳ:**
  * Giúp **chống bắt dao rơi** khi giá lao vào vùng Order Block (OB).
  * Xác nhận động lượng phe đối diện đã suy kiệt (Momentum Exhaustion).

### 2.2. Ba kiểu Phân kỳ phù hợp nhất với SMC
1. **RSI Divergence (Khung Trigger 1m/3m):** Giá tạo Lower Low khi đâm vào OB nhưng RSI tạo Higher Low $\rightarrow$ Dễ nhận biết, xác nhận cạn kiệt lực bán.
2. **SMT Divergence (Smart Money Tool - Phân kỳ liên thị trường XAU vs DXY):** Chuẩn mực SMC cao cấp nhất. Ví dụ DXY lập đỉnh mới nhưng Vàng không lập đáy mới $\rightarrow$ Smart Money đang âm thầm đỡ giá Vàng.
3. **Volume / CVD Divergence:** Giá tạo đáy mới nhưng Volume bán cạn kiệt $\rightarrow$ Báo hiệu phe bán đã hết đạn.

### 2.3. Cơ chế ứng dụng tối ưu
* **Cơ chế Phân hạng Setup:**
  * Đủ MSS + Displacement = **Setup B** (Giao dịch với 0.5% - 1% Risk).
  * Đủ MSS + Có thêm Phân kỳ tại OB = **Setup A+** (Tự tin nâng R:R hoặc tăng khối lượng).
* **Cơ chế Đánh đổi (Trade-off):**
  * Không có phân kỳ: Yêu cầu nến Displacement phải mạnh ($\ge 0.7 \times \text{ATR}$).
  * Có phân kỳ: Chỉ cần Displacement vừa phải ($\ge 0.35 \times \text{ATR}$).

---

## 3. GIAI ĐOẠN 1: THỊ TRƯỜNG QUÉT MẠNH 2 ĐẦU (WHIPSAW / CHOPPY)

### 3.1. Có nên hạ chu kỳ ATR xuống dưới 10 cây nến không?
> **TUYỆT ĐỐI KHÔNG NÊN HẠ ATR CHU KỲ XUỐNG DƯỚI 10.**

* **Lý do:** True Range của các cây nến quét râu rất lớn. Nếu chu kỳ ATR $< 10$ (ví dụ ATR 5 hoặc 7), chỉ số ATR sẽ **bị thổi phồng vọt lên cực nhanh**.
* Khi ATR quá to, ngưỡng `0.5 × ATR` đòi hỏi cây nến vào lệnh phải khổng lồ $\rightarrow$ Bạn sẽ vào lệnh ở tít đỉnh/đáy con sóng giật $\rightarrow$ Stop Loss quá xa, R:R rất xấu hoặc bot bị khóa cứng.
* **Quy tắc:** Giữ nguyên **`ATR(14)`** để làm mịn (smooth) các cây nến dị biệt (outliers).

### 3.2. Ba Tips chuẩn để xử lý thị trường quét 2 đầu
* **Tip 1: Tinh chỉnh Hệ số Multiplier (không đổi chu kỳ):**
  * Tăng ngưỡng từ `0.5` lên **`0.7 – 0.8 × ATR(14)`**. Buộc nến phải thực sự dứt khoát mới vào lệnh.
* **Tip 2: Bổ sung Bộ lọc Râu nến (Wick Ratio Filter):**
  * Nến quét 2 đầu thường có râu rất dài. Cài đặt điều kiện:
    $$\frac{|\text{Close} - \text{Open}|}{\text{High} - \text{Low}} \ge 0.6 \quad (\text{Thân nến phải chiếm ít nhất 60\% chiều dài nến})$$
  * Nếu nến có râu chiếm trên 40% $\rightarrow$ Dù thân to vẫn loại vì có dấu hiệu tranh chấp/từ chối giá.
* **Tip 3: Nhận diện cấu trúc quét đỉnh/đáy:**
  * Nếu nến Trigger vừa quét đỉnh cũ rồi lập tức đảo chiều quét đáy cũ $\rightarrow$ Khóa tín hiệu trong ít nhất 3 cây nến tiếp theo.

---

## 4. GIAI ĐOẠN 2: THỊ TRƯỜNG TĂNG MẠNH / SẬP MẠNH MỘT CHIỀU (TREND DAY)

### 4.1. Vì sao Bot SMC dễ bị "đứng nhìn" khi thị trường sập/tăng mạnh?
* Trong ngày Trend mạnh (Runaway Market), giá rơi tự do hoặc tăng dựng đứng.
* Vùng Order Block nằm mãi ở đỉnh/đáy gốc sóng. Giá di chuyển theo quán tính và **không có nhịp hồi sâu (deep pullback)** về chạm OB.
* Điều kiện `Retest` của bot không được kích hoạt $\rightarrow$ **Bot đứng nhìn xu hướng chạy 30–50 giá mà không vào được lệnh.**

### 4.2. Cách xử lý ATR & Displacement
* **Vẫn giữ nguyên `ATR(14)`:** Không đổi chu kỳ.
* **Giữ hệ số Displacement ở mức vừa phải (`0.4 – 0.5 × ATR`):**
  * Sau cây nến xả đầu tiên, các nến tiếp theo trong trend mạnh thường có kích thước đều đặn vừa phải. Nếu để hệ số quá cao ($0.8 \times \text{ATR}$), bạn sẽ bị đuổi theo nến xả cuối cùng (Climax Candle) ngay trước nhịp hồi.
* **Ứng dụng vũ khí đắt giá: ATR Trailing Stop (Chandelier Exit):**
  * Đừng chốt lời cố định (1:1 hay 1:2).
  * Trong ngày Trend Day, hãy thả trôi TP và dời Stop Loss theo sau giá bằng **`2.0 × ATR`** sau mỗi nến đóng cửa $\rightarrow$ Ăn trọn con sóng dài 20–40 giá.

### 4.3. Ba Bí quyết SMC đánh ngày Trend mạnh
1. **Khóa chặt một chiều (One-way Bias Lock):**
   * Khi H1/H4 dốc đứng tạo chuỗi nến cùng màu, **CẤM TUYỆT ĐỐI** các lệnh bắt đáy/bắt đỉnh ngược trend dù khung nhỏ có xuất hiện phân kỳ hay MSS.
2. **Bỏ qua Order Block, chỉ dùng FVG Continuation (Hồi nông):**
   * Chỉ cần giá có nhịp chững lại thò râu test vào FVG nhỏ trên 1m/3m là vào lệnh bồi ngay theo xu hướng, không đợi hồi về OB.
3. **Chuyển sang bộ Timeframe Scalp nhanh:**
   * Đổi từ `3m - 9m - 1h` sang bộ **`1m - 3m - 15m`** hoặc **`1m - 5m - 30m`** để bot bắt kịp tốc độ các nhịp hồi chớp nhoáng của thị trường.

---

## 5. GIAI ĐOẠN 3: THỊ TRƯỜNG SIDEWAY HẸP / THANH KHOẢN CẠN KIỆT

* **Nguy cơ tiềm ẩn:** Vào phiên Á hoặc nửa đêm, ATR(14) khung 3m của Vàng tụt xuống mức cực thấp (chỉ $0.3 - $0.5).
  * Cây nến thân chỉ $0.2$ đã đạt điều kiện $\ge 0.5 \times \text{ATR}$.
  * Nhưng với biên độ $0.2$, **phí Spread của sàn ($0.25 - $0.35)** sẽ nuốt sạch lợi nhuận và cắn Stop Loss ngay khi vừa khớp.
* **Giải pháp: Cài đặt Sàn ATR tối thiểu (ATR Floor):**
  ```python
  if current_atr < 0.6:  # Ngưỡng tối thiểu an toàn cho XAUUSD khung 3m
      # Thị trường quá trầm lắng, khóa bot để tránh bẫy spread
      return
  ```

---

## 6. MA TRẬN TỔNG HỢP TINH CHỈNH THEO 4 CHẾ ĐỘ THỊ TRƯỜNG

| Chế độ Thị trường | Hành vi Giá | Khuyến nghị ATR (Period / Mult) | Bộ Timeframe phù hợp | Hành động Chiến lược SMC |
| :--- | :--- | :---: | :---: | :--- |
| **1. Sóng xu hướng êm (Standard SMC)** | Sóng có nhịp đẩy và nhịp hồi rõ ràng (HH-HL / LH-LL) | • Period: **14**<br/>• Multiplier: **`0.5`** | `3m - 9m - 1h` *(Mặc định)* | Áp dụng đúng 7 lớp phễu lọc SMC tiêu chuẩn (OB $\rightarrow$ Retest $\rightarrow$ MSS). |
| **2. Tăng/Sập mạnh một chiều (Trend Day)** | Rơi/tăng thẳng đứng, nến cùng màu liên tục, không hồi sâu | • Period: **14**<br/>• Multiplier: **`0.4 – 0.5`** | **`1m - 3m - 15m`** *(Scalp nhanh)* | • Khóa 1 chiều theo Macro<br/>• Bỏ qua OB, dùng FVG Continuation<br/>• Bật ATR Trailing Stop gồng lãi. |
| **3. Quét 2 đầu (Whipsaw / Choppy)** | Nến giật 2 chiều, râu dài, liên tục quét đỉnh rồi quét đáy | • Period: **14** *(Cấm giảm <10)*<br/>• Multiplier: **`0.7 – 0.8`** | `5m - 15m - 1h` *(Nâng TF để lọc nhiễu)* | • Thêm điều kiện Thân nến $\ge 60\%$ Range<br/>• Yêu cầu có Phân kỳ RSI tại OB để tránh bắt dao rơi. |
| **4. Sideway hẹp (Low Volatility / Phiên Á)** | Nến li ti, giá đi ngang, thanh khoản cạn kiệt | • Period: **14**<br/>• Multiplier: **`0.5`** | Không nên trade khung nhỏ | • Kích hoạt **ATR Floor $\ge 0.6$**<br/>• Chặn mở vị thế nếu Spread chiếm $> 30\%$ ATR. |

---

## 7. HƯỚNG DẪN CẤU HÌNH THÔNG BÁO TELEGRAM

### 7.1. Cơ chế hoạt động
* Hệ thống tự động gửi thông báo trực tiếp vào Telegram khi có bất kỳ vị thế nào được **Mở** hoặc **Đóng** (cả Auto Trading lẫn Giao dịch thủ công trên Web UI).
* **Hiệu năng:** Gửi tin nhắn qua `dispatch_telegram_notify` chạy trên luồng phụ (`daemon thread`), hoàn toàn không làm gián đoạn hay trễ mili-giây nào của luồng xử lý tick MT5.
* **Mẫu thông báo:**
  * **Mở vị thế:** Cặp tiền, Hướng lệnh (BUY/SELL), Lot, Entry, SL, TP, R:R, Thời gian, Nguồn (SMC Auto / Thủ công).
  * **Đóng vị thế:** Lý do đóng (🎯 Chốt lời TP / 🛑 Cắt lỗ SL / ✋ Đóng thủ công), Giá đóng, Lợi nhuận P&L (USD).

### 7.2. Cách cấu hình
1. **Lấy Token:** Chat với `@BotFather` trên Telegram, gõ `/mybots` $\rightarrow$ Chọn bot $\rightarrow$ Chọn `API Token`.
2. **Khai báo trong `.env`:**
   ```env
   TELEGRAM_BOT_TOKEN="123456789:ABCdefGhIJKlmNoPQRsTUVwxyZ"
   TELEGRAM_CHAT_ID=934489265
   ```
   *(Chat ID mặc định đã được cấu hình sẵn là `934489265` trong `app/config.py`)*.


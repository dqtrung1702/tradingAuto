# CẨM NANG TINH CHỈNH CHIẾN LƯỢC SMC & BỘ LỌC THEO TỪNG GIAI ĐOẠN THỊ TRƯỜNG

Tài liệu này tổng hợp toàn bộ các phân tích chuyên sâu, kinh nghiệm thực chiến, ma trận trọng số các tham số và các mẹo (tips) tinh chỉnh bộ lọc **Displacement, ATR, Timeframes, Buffer SL, Take Profit, Phân kỳ** và **Cấu trúc SMC** để hệ thống Auto Trading thích ứng tối ưu với mọi kịch bản của thị trường (đặc biệt là Vàng - XAUUSDc và Bitcoin - BTCUSDc).

---

## MỤC LỤC
1. [Bảng Xếp Hạng Trọng Số Các Tham Số Ảnh Hưởng Lớn Nhất](#1-bảng-xếp-hạng-trọng-số-các-tham-số-ảnh-hưởng-lớn-nhất)
2. [Bộ Tham Số Tối Ưu Thực Chiến Cho XAUUSDc & BTCUSDc](#2-bộ-tham-số-tối-ưu-thực-chiến-cho-xauusdc--btcusdc)
3. [Bản chất & Tinh chỉnh Bộ lọc Displacement (Nến xung lực)](#3-bản-chất--tinh-chỉnh-bộ-lọc-displacement-nến-xung-lực)
4. [Hệ Số Đệm Cắt Lỗ theo ATR (Buffer SL)](#4-hệ-số-đệm-cắt-lỗ-theo-atr-buffer-sl)
5. [Cơ Chế Chọn Mục Tiêu Chốt Lời (Take Profit & R:R)](#5-cơ-chế-chọn-mục-tiêu-chốt-lời-take-profit--rr)
6. [Số Nến Xác Nhận Cấu Trúc Đỉnh/Đáy Swing](#6-số-nến-xác-nhận-cấu-trúc-đỉnhđáy-swing)
7. [Quản Trị Rủi Ro & Chặn Ngưỡng Thua Lỗ Ngày (Daily Loss)](#7-quản-trị-rủi-ro--chặn-ngưỡng-thua-lỗ-ngày-daily-loss)
8. [Có nên kết hợp Phân kỳ (Divergence) vào SMC không?](#8-có-nên-kết-hợp-phân-kỳ-divergence-vào-smc-không)
9. [Ma Trận Tinh Chỉnh theo 4 Chế Độ Thị Trường](#9-ma-trận-tinh-chỉnh-theo-4-chế-độ-thị-trường)
10. [Quy Trình Chuẩn Tinh Chỉnh Định Kỳ Hàng Tuần (Weekly Tuning SOP)](#10-quy-trình-chuẩn-tinh-chỉnh-định-kỳ-hàng-tuần-weekly-tuning-sop)
11. [Lưu Ý Đặc Thù Thị Trường & Cơ Chế Khớp Lệnh](#11-lưu-ý-đặc-thù-thị-trường--cơ-chế-khớp-lệnh)
12. [Cấu Hình Thông Báo Telegram Độc Lập Cho BTC & XAU](#12-cấu-hình-thông-báo-telegram-độc-lập-cho-btc--xau)

---

## 1. BẢNG XẾP HẠNG TRỌNG SỐ CÁC THAM SỐ ẢNH HƯỞNG LỚN NHẤT

Hệ thống có nhiều biến số, tuy nhiên mức độ ảnh hưởng tới kết quả P&L thực tế được phân cấp rõ ràng theo trọng số sau:

| Thứ hạng | Tham số trong Code | Vị trí định nghĩa | Giá trị Mặc định | Trọng số Tác động | Tác động cốt lõi tới hệ thống |
| :---: | :--- | :--- | :---: | :---: | :--- |
| **#1** | **`_displacement_mult`** (Hệ số xung lực phá vỡ) | `app/smc_auto.py`<br>`has_mss_displacement` | `0.5x` - `0.6x` ATR | 🔴 **Cực đại** | Quyết định nến kích hoạt L4 có đủ uy lực hay là nến doji/rút râu giả mạo. |
| **#2** | **Bộ 3 Timeframes** (Trigger / Setup / Macro) | `app/smc_auto.py`<br>`set_custom_timeframes` | BTC: `3m/15m/4h`<br>XAU: `2m/6m/1h` | 🔴 **Cực đại** | Định hướng Bias (Buy/Sell), tần suất lệnh và độ nhạy bắt nhịp sóng. |
| **#3** | **`buffer_atr_multiplier`** (Đệm SL) | `app/smc_auto.py`<br>`_stop_price()` | **`0.8x ATR`** | 🟠 **Rất cao** | Chống quét râu (liquidity sweep) qua mép OB vs Giãn khoảng cách SL. |
| **#4** | **Cơ chế chọn TP / Tỷ lệ R:R** | `app/smc_auto.py`<br>`_select_target()` | Pool thanh khoản<br>(Ưu tiên **1:1.5 – 1:2.0**) | 🟠 **Rất cao** | Tỷ số Lời/Lỗ (Profit Factor), quyết định lãi ròng dài hạn (Expectancy). |
| **#5** | **`left` (Nến xác nhận Swing)** | `app/smc_strategy.py`<br>`confirmed_swings()` | **`2`** nến | 🟡 **Cao** | Độ nhạy phát hiện đỉnh/đáy. Quyết định bắt Major Swing hay Minor Swing. |
| **#6** | **`DAILY_LOSS_FRACTION` & `RISK_FRACTION`** | `app/paper_api.py`<br>`app/smc_risk.py` | Daily: **2%** vốn<br>Per-trade: **1%** vốn | 🟢 **Sống còn** | Chốt chặn an toàn tài khoản, bảo vệ vốn khi gặp chuỗi thua liên tiếp. |

---

## 2. BỘ THAM SỐ TỐI ƯU THỰC CHIẾN CHO XAUUSDC & BTCUSDC

Dựa trên kết quả chạy rà soát 33 cặp khung thời gian, quét dải Displacement 0.4x – 1.2x và mô phỏng giao dịch 72 giờ thực tế của sàn:

```
┌──────────────────────────┬──────────────────────────┬──────────────────────────┐
│ THAM SỐ KHUYẾN NGHỊ      │ VÀNG (XAUUSDc)           │ BITCOIN (BTCUSDc)        │
├──────────────────────────┼──────────────────────────┼──────────────────────────┤
│ Khung nến Trigger (L4)   │ 2min (hoặc 3min)         │ 3min                     │
│ Khung nến Setup (L2-L3)  │ 6min (hoặc 15min)        │ 15min                    │
│ Khung nến Macro (Bias)   │ 1h                       │ 4h                       │
│ Hệ số Displacement       │ 0.60x ATR(14)            │ 0.50x ATR(14)            │
│ Tỷ lệ R:R Mục tiêu       │ 1:2.0 (hoặc 1:1.0 phòng) │ 1:2.0                    │
│ Đệm Stop Loss (Buffer)   │ 0.80x ATR(14)            │ 0.80x ATR(14)            │
│ Thân nến Trigger TB      │ 0.92x ATR                │ 1.41x ATR                │
│ Tỷ lệ chuyển đổi L4/L3   │ ~18.1% - 21.9%           │ ~19.7%                   │
│ Hiệu suất mô phỏng 72h   │ PF 1.50 | Net +1.8R      │ PF 1.60 | Net +2.6R      │
└──────────────────────────┴──────────────────────────┴──────────────────────────┘
```

> **Ghi chú đặc thù:**
> - **XAUUSDc:** Nên dùng Macro **`1h`** thay vì `4h` vì vàng có các nhịp đảo chiều biên độ lớn trong ngày (như nhịp hồi từ 3832 lên 3865). Khung `1h` đồng pha chuẩn xác hơn và không bị trễ xu hướng so với `4h`.
> - **BTCUSDc:** Dùng Macro **`4h`** để lọc các đợt đi ngang sideway bẫy thanh khoản ($64k – $65k). Khung Trigger `3min` giúp vượt qua độ trễ và spread crypto tốt hơn khung `1min`.

---

## 3. BẢN CHẤT & TINH CHỈNH BỘ LỌC DISPLACEMENT (NẾN XUNG LỰC)

### 3.1. Bản chất trong SMC
* **Định nghĩa:** Displacement là sự dịch chuyển giá đột ngột, dứt khoát do dòng tiền lớn (Smart Money / Market Maker) tung ra các lệnh Market khối lượng lớn (Aggressive Orders).
* **Mục đích:** Phân biệt một cú **đảo chiều cấu trúc thật (MSS)** với một cái **bẫy quét râu thanh khoản (Liquidity Sweep / SFP)** của nhỏ lẻ.

### 3.2. Thuật toán trong Code (`app/smc_strategy.py:has_mss_displacement`)
1. **Phá Swing (BOS/MSS):** Nến Trigger đóng cửa (`close`) vượt qua đỉnh Swing High gần nhất (với lệnh Buy) hoặc đáy Swing Low gần nhất (với lệnh Sell).
2. **Cùng chiều xu hướng:** Nến Buy phải là nến xanh (`close > open`), nến Sell phải là nến đỏ (`close < open`).
3. **Độ lớn thân nến:** 
   $$\text{Body} = |\text{Close} - \text{Open}| \ge \text{displacement\_mult} \times \text{ATR}(14)_{\text{Trigger}}$$

### 3.3. Tác động của việc tăng/giảm Displacement Multiplier
* **Nếu đặt quá thấp ($\le 0.4\text{x}$):** Bot bắt cả những cây nến doji, nến rút râu 2 đầu $\rightarrow$ Rất dễ dính bẫy quét thanh khoản giả.
* **Nếu đặt quá cao ($\ge 0.8\text{x}$):** 
  - Tỷ lệ pass L4 bị bóp nghẽn xuống dưới 10%.
  - Khi nến quá to mới được vào lệnh thì giá đã đi được một đoạn rất xa $\rightarrow$ Điểm vào lệnh (Entry) bị trễ, Stop Loss bị giãn rộng, tỷ lệ R:R xấu.
* **Ngưỡng cân bằng vàng:** **`0.50x`** đối với Crypto và **`0.60x`** đối với Forex/Vàng.

---

## 4. HỆ SỐ ĐỆM CẮT LỖ THEO ATR (BUFFER SL)

### 4.1. Vị trí trong Code
Hàm `_stop_price(zone, frame)` tại [app/smc_auto.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_auto.py#L2321):
```python
zone_edge = Decimal(str(zone.lower if zone.side == "buy" else zone.upper))
current_atr = float(atr(frame, period=14).iloc[-1])
buffer = Decimal(str(current_atr)) * Decimal("0.8")
sl = zone_edge - buffer if zone.side == "buy" else zone_edge + buffer
```

### 4.2. Tại sao phải có Buffer $0.8\times\text{ATR}$?
1. **Mép Order Block là nam châm hút râu:** Thị trường thường có xu hướng "thò râu" liếm qua mép ngoài của OB/FVG để quét sạch các lệnh Stop Loss của các trader đặt sát mép rồi mới giật ngược lại.
2. **Hệ số `0.8x ATR`:** Cung cấp khoảng đệm vừa đủ vượt qua độ nhiễu râu nến và độ giãn spread của sàn.
3. **Lưu ý điều chỉnh:**
   - **Thị trường bình thường:** Giữ nguyên **`0.8x ATR`**.
   - **Sắp có tin mạnh (CPI, FOMC, Non-Farm):** Nên nới lên **`1.0x – 1.2x ATR`** hoặc tạm dừng bot.
   - **Không bao giờ hạ dưới `0.4x ATR`** vì sẽ liên tục bị quét SL oan uổng.

---

## 5. CƠ CHẾ CHỌN MỤC TIÊU CHỐT LỜI (TAKE PROFIT & R:R)

### 5.1. Cơ chế trong Code (`app/smc_auto.py:_select_target`)
Bot không chốt lời theo số pip cố định mà quét tìm **Vùng thanh khoản đối diện (Liquidity Pool - BSL/SSL)** trên khung Setup và Macro:
- Nếu đang Buy: Mục tiêu là vùng BSL (đỉnh cũ, buy-stop liquidity) gần nhất.
- Nếu đang Sell: Mục tiêu là vùng SSL (đáy cũ, sell-stop liquidity) gần nhất.
- **Ràng buộc tối thiểu:** Khoảng cách TP phải $\ge \text{Risk}$ (`min_reward = risk`, tương đương R:R 1:1). Nếu không tìm thấy pool phù hợp hoặc khoảng cách quá ngắn, bot tự động lấy mốc đối xứng $1:1$ hoặc $1:2$.

### 5.2. Kỳ vọng toán học (EV) giữa các tỷ lệ R:R
Dữ liệu kiểm nghiệm thực tế từ `scripts/evaluate_trade_outcomes.py`:
- **R:R 1:1.0:** Tỷ lệ thắng cao (50% – 57%), nhưng lãi ròng thấp (Net $\approx +0.8\text{R}$), dễ bị spread và phí com bào mòn.
- **R:R 1:2.0:** Tỷ lệ thắng 42.9% – 44.4%, nhưng **Profit Factor đạt 1.50 – 1.60**, lãi ròng vượt trội (**+1.8R đến +2.6R**).
- **R:R 1:3.0:** Tỷ lệ thắng tụt xuống dưới 25%, nhiều lệnh đã ăn được 2R nhưng quay đầu cắn SL hòa vốn.
- 👉 **Kết luận:** **`1:1.5` đến `1:2.0`** là "vùng ngọt ngào" (sweet spot) tối ưu nhất cho phương pháp SMC.

---

## 6. SỐ NẾN XÁC NHẬN CẤU TRÚC ĐỈNH/ĐÁY SWING

### 6.1. Tham số trong Code
Hàm `confirmed_swings(frame, left=2)` tại [app/smc_strategy.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_strategy.py#L34):
- Một đỉnh nến được coi là Swing High nếu giá cao nhất của nó cao hơn `left` cây nến liền trước bên trái.
- Một đáy nến được coi là Swing Low nếu giá thấp nhất của nó thấp hơn `left` cây nến liền trước bên trái.

### 6.2. Hướng dẫn tinh chỉnh
- **Mặc định `left = 2`:** Nhạy bén, nhận diện nhanh các cấu trúc phụ (Minor Swings). Phù hợp khi đánh Scalping khung nhỏ (`2m/6m` hoặc `3m/9m`).
- **Nâng lên `left = 3` hoặc `5`:** Khi thị trường biến động giật cục hoặc khi giao dịch khung lớn hơn (`5m/15m/1h`), nâng `left` sẽ giúp loại bỏ các đỉnh/đáy giả, chỉ bắt các bước sóng cấu trúc chính (Major Swings).

---

## 7. QUẢN TRỊ RỦI RO & CHẶN NGƯỠNG THUA LỖ NGÀY (DAILY LOSS)

### 7.1. Chốt chặn an toàn (`DAILY_LOSS_FRACTION = 2%`)
- **Vị trí:** [app/paper_api.py](file:///c:/Users/trung/Desktop/tradingAuto/app/paper_api.py#L43) và [app/smc_risk.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_risk.py).
- **Cơ chế:**
  - Hệ thống lấy mốc Equity lúc **00:00:00 giờ Việt Nam (HCM timezone)** làm mốc chuẩn ngày (`baseline_equity`).
  - Nếu trong ngày tổng lỗ đã chạm hoặc vượt quá **`2%`** vốn gốc $\rightarrow$ Bot tự động chuyển sang trạng thái `blocked`, từ chối mở thêm bất kỳ vị thế nào cho đến ngày hôm sau.
- **Mục đích:** Ngăn ngừa hiện tượng trả thù thị trường (revenge trading) và bảo vệ tài khoản khỏi những ngày thị trường đi ngang quét râu 2 đầu.

### 7.2. Định cỡ khối lượng lệnh (Position Sizing)
Hàm `size_volume_for_risk` tự động tính số Lot vào lệnh dựa trên:
$$\text{Lot} = \frac{\text{Vốn} \times 1\%}{\text{Khoảng cách SL (Points)} \times \text{Tick Value}}$$
Đảm bảo mỗi lệnh dù SL xa hay gần thì số tiền mất khi chạm SL luôn cố định đúng **1% tài khoản**.

---

## 8. CÓ NÊN KẾT HỢP PHÂN KỲ (DIVERGENCE) VÀO SMC KHÔNG?

### 8.1. Đánh giá: CÓ NÊN, nhưng KHÔNG NÊN làm Hard Filter (Bộ lọc bắt buộc)
* **Vì sao không làm Hard Filter?**
  * Hệ thống hiện tại đã có nhiều tầng lọc rất khắt khe. Nếu bắt buộc phải có phân kỳ mới vào lệnh, bot sẽ **rất hiếm khi ra lệnh (tê liệt giao dịch)**.
  * Nhiều setup SMC chuẩn sách giáo khoa dạng **chữ V (V-shape reversal / Sweep & Run)** chỉ bật mạnh trong 1–2 nến, thị trường không kịp tạo 2 nhịp swing để sinh ra phân kỳ RSI/MACD $\rightarrow$ Bị bỏ lỡ lệnh đẹp.
* **Giá trị thực tế của Phân kỳ:**
  * Giúp **chống bắt dao rơi** khi giá lao vào vùng Order Block (OB).
  * Xác nhận động lượng phe đối diện đã suy kiệt (Momentum Exhaustion).

### 8.2. Ba kiểu Phân kỳ phù hợp nhất với SMC
1. **RSI Divergence (Khung Trigger):** Giá tạo Lower Low khi đâm vào OB nhưng RSI tạo Higher Low $\rightarrow$ Dễ nhận biết, xác nhận cạn kiệt lực bán.
2. **SMT Divergence (Smart Money Tool - Phân kỳ liên thị trường XAU vs DXY):** Chuẩn mực SMC cao cấp nhất. Ví dụ DXY lập đỉnh mới nhưng Vàng không lập đáy mới $\rightarrow$ Smart Money đang âm thầm đỡ giá Vàng.
3. **Volume / CVD Divergence:** Giá tạo đáy mới nhưng Volume bán cạn kiệt $\rightarrow$ Báo hiệu phe bán đã hết đạn.

---

## 9. MA TRẬN TINH CHỈNH THEO 4 CHẾ ĐỘ THỊ TRƯỜNG

| Chế độ Thị trường | Hành vi Giá | Khuyến nghị ATR (Period / Mult) | Bộ Timeframe phù hợp | Hành động Chiến lược SMC |
| :--- | :--- | :---: | :---: | :--- |
| **1. Sóng xu hướng êm (Standard SMC)** | Sóng có nhịp đẩy và nhịp hồi rõ ràng (HH-HL / LH-LL) | • Period: **14**<br/>• Multiplier: **`0.5 – 0.6`** | XAU: `2m - 6m - 1h`<br/>BTC: `3m - 15m - 4h` | Áp dụng đúng phễu lọc SMC tiêu chuẩn (OB $\rightarrow$ Retest L3 $\rightarrow$ MSS/Displacement L4). |
| **2. Tăng/Sập mạnh một chiều (Trend Day)** | Rơi/tăng thẳng đứng, nến cùng màu liên tục, không hồi sâu | • Period: **14**<br/>• Multiplier: **`0.4 – 0.5`** | **`1m - 3m - 15m`** *(Scalp nhanh)* | • Khóa 1 chiều theo Macro<br/>• Bỏ qua OB, dùng FVG Continuation<br/>• Bật ATR Trailing Stop gồng lãi. |
| **3. Quét 2 đầu (Whipsaw / Choppy)** | Nến giật 2 chiều, râu dài, liên tục quét đỉnh rồi quét đáy | • Period: **14** *(Cấm giảm <10)*<br/>• Multiplier: **`0.7 – 0.8`** | `5m - 15m - 1h` *(Nâng TF để lọc nhiễu)* | • Thêm điều kiện Thân nến $\ge 60\%$ Range<br/>• Yêu cầu có Phân kỳ RSI tại OB để tránh bắt dao rơi. |
| **4. Sideway hẹp (Low Volatility / Phiên Á)** | Nến li ti, giá đi ngang, thanh khoản cạn kiệt | • Period: **14**<br/>• Multiplier: **`0.5`** | Không nên trade khung nhỏ | • Kích hoạt **ATR Floor $\ge 0.6$**<br/>• Chặn mở vị thế nếu Spread chiếm $> 30\%$ ATR. |

---

## 10. QUY TRÌNH CHUẨN TINH CHỈNH ĐỊNH KỲ HÀNG TUẦN (WEEKLY TUNING SOP)

Để duy trì hiệu suất bot luôn ở trạng thái đỉnh cao, thực hiện 4 bước sau vào mỗi **sáng thứ Hai**:

### Bước 1: Quét tìm Cặp Khung Thời Gian dẫn đầu
Chạy script rà soát 33 cặp khung trên dữ liệu 72 giờ gần nhất:
```powershell
# Cho Vàng:
.venv\Scripts\python.exe scripts\evaluate_tf_pairs.py xauusdc -H 72 -o reports\eval_tf_pairs_xau.md

# Cho Bitcoin:
.venv\Scripts\python.exe scripts\evaluate_tf_pairs.py btcusdc -H 72 -o reports\eval_tf_pairs_btc.md
```
👉 *Quan sát:* Chọn cặp có số lần Pass L4 cao nhất kết hợp tỷ lệ chuyển đổi L4/L3 $\ge 18\%$.

### Bước 2: Tinh chỉnh Hệ số Displacement (`disp`)
Chạy script quét dải Displacement từ 0.4x đến 1.2x ATR:
```powershell
.venv\Scripts\python.exe scripts\evaluate_l4_pass_rate.py xauusdc --trigger 2min --setup 6min --macro 1h -H 48
.venv\Scripts\python.exe scripts\evaluate_l4_pass_rate.py btcusdc --trigger 3min --setup 15min --macro 4h -H 48
```
👉 *Quan sát:* Chọn mức `disp` có thân nến trung bình $\approx 0.9\text{x} - 1.4\text{x}$ ATR và tỷ lệ pass giữ được từ $15\% - 20\%$.

### Bước 3: Mô phỏng Kết quả Giao dịch & Tối ưu R:R
Chạy mô phỏng lệnh thực tế với các dải R:R (1:1, 1:1.5, 1:2.0):
```powershell
.venv\Scripts\python.exe scripts\evaluate_trade_outcomes.py xauusdc --trigger 2min --setup 6min --macro 1h --disp 0.6 -H 72
.venv\Scripts\python.exe scripts\evaluate_trade_outcomes.py btcusdc --trigger 3min --setup 15min --macro 4h --disp 0.5 -H 72
```
👉 *Quan sát:* Chọn mức R:R có **Profit Factor (PF) $> 1.3$** và **Net R dương cao nhất**.

### Bước 4: Cập nhật lên Giao diện Web / API
Truy cập giao diện Web hoặc gửi request POST tới `/api/paper/auto/timeframes`:
- **XAUUSDc:** Trigger `2min` | Setup `6min` | Macro `1h` | Disp `0.6`
- **BTCUSDc:** Trigger `3min` | Setup `15min` | Macro `4h` | Disp `0.5`

---

## 11. LƯU Ý ĐẶC THÙ THỊ TRƯỜNG & CƠ CHẾ KHỚP LỆNH

### 11.1. Khung giờ nghỉ phiên hàng ngày của Vàng (Daily Rollover Break)
- **Thời gian:** Từ **05:00 đến 06:00 sáng (giờ Việt Nam)** mỗi ngày làm việc.
- **Hiện tượng:** MT5 ngừng cung cấp tick giá cho `XAUUSDc`.
- **Cơ chế an toàn của Bot:** 
  - Hàm `_fresh_quote` kiểm tra độ trễ báo giá với giới hạn `MAX_QUOTE_AGE_SECONDS = 5.0s`.
  - Khi tuổi báo giá vượt quá 5 giây, hệ thống tự động khóa thao tác mở/đóng lệnh (`TradingUnavailableError: Báo giá XAUUSDc đã cũ; không thể giao dịch`) nhằm bảo vệ tài khoản khỏi trượt giá ảo hoặc giãn spread lúc giao phiên.
  - Sau **06:00 sáng**, khi phiên mở cửa trở lại và MT5 có tick mới, các thao tác đóng lệnh sẽ khớp bình thường.
- **Đối với BTCUSDc:** Là thị trường Crypto nên giao dịch liên tục **24/7/365**, không bị ngắt quãng bởi daily rollover break.

---

## 12. CẤU HÌNH THÔNG BÁO TELEGRAM ĐỘC LẬP CHO BTC & XAU

Hệ thống hỗ trợ gửi thông báo riêng biệt vào từng kênh bot Telegram riêng cho từng mã:

```env
# Bot 1: Kênh riêng cho BTCUSDc
TELEGRAM_BOT_TOKEN_BTC="token_bot_btc"
TELEGRAM_CHAT_ID_BTC=934489265

# Bot 2: Kênh riêng cho XAUUSDc (Vàng)
TELEGRAM_BOT_TOKEN_XAU="token_bot_xau"
TELEGRAM_CHAT_ID_XAU=934489265

# Cấu hình dự phòng (Fallback)
TELEGRAM_BOT_TOKEN="token_bot_du_phong"
TELEGRAM_CHAT_ID=934489265
```

- **Sự kiện gửi thông báo:**
  1. **Pass L3 (Retest) $\rightarrow$ Chờ L4:** Bắn tín hiệu kế hoạch giá kèm trích dẫn chi tiết vùng kế hoạch tuần (không bị cắt chữ, chuẩn HTML).
  2. **Mở vị thế:** Báo chi tiết Entry, SL, TP, Volume, R:R.
  3. **Đóng vị thế:** Báo lý do chốt lời (TP), cắt lỗ (SL), hoặc đóng tay, kèm lợi nhuận P&L thực tế.

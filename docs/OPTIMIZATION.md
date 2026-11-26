# OPTIMIZATION - HƯỚNG DẪN TỐI ƯU HÓA THAM SỐ & CHIẾN LƯỢC THỰC CHIẾN

> **Dự án:** RadarTrading - Hệ thống SMC 2 Luồng.  
> **Mục tiêu:** Cung cấp bộ quy tắc tinh chỉnh tham số chuyên sâu theo từng nhóm tài sản, xử lý trượt giá/spread, và đúc kết các bài học kinh nghiệm từ backtest thực tế.  
> **Tài liệu tham chiếu:** [BA.md](BA.md) | [SMC_CONCEPT.md](SMC_CONCEPT.md) | [ARCHITECTURE.md](ARCHITECTURE.md) | [OPERATION.md](OPERATION.md)

---

## 1. PHƯƠNG PHÁP LUẬN TỐI ƯU THEO TỪNG NHÓM TÀI SẢN

Mỗi nhóm tài sản có đặc tính thanh khoản, độ co giãn biến động (volatility) và cấu trúc râu nến hoàn toàn khác nhau. Áp dụng chung một bộ tham số cho toàn bộ các cặp tiền là nguyên nhân hàng đầu dẫn đến thua lỗ.

### 1.1 Nhóm Forex Majors & Crosses (`EURUSDc`, `EURJPYc`, `USDJPYc`)

#### Đặc thù thị trường:
- Biên độ dao động tính bằng Pip/Point rất nhỏ (ví dụ 1 pip EURUSD = `0.00010`).
- Biến động mượt mà, cấu trúc SMC rõ nét, ít bị giật râu quét vô lý như Crypto hay Vàng.
- Rất dễ gặp lỗi: **Đặt khoảng cách SL quá xa $\rightarrow$ Volume bị co lại mức tối thiểu (0.01 - 0.03 lot) $\rightarrow$ TP quá xa $\rightarrow$ Lệnh bị ngâm nhiều ngày không đóng được**.

#### Bộ tham số tối ưu chuẩn hóa:

| Cặp tiền | Khung thời gian (Trig/Setup/Macro) | Khoảng cách SL cho phép (Pip Clamp) | Khoảng cách TP mục tiêu (Pip Clamp) | Displacement Mult | SL Buffer Mult |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`EURUSDc`** | **3m / 15m / 1h** | **6 – 25 pips** (`0.00060 – 0.00250`) | **9 – 35 pips** (`0.00090 – 0.00350`) | 0.60 | 0.55 |
| **`EURJPYc`** | **3m / 15m / 1h** | **7 – 30 pips** (`0.070 – 0.300`) | **10 – 45 pips** (`0.100 – 0.450`) | 0.68 | 0.70 |
| **`USDJPYc`** | **3m / 15m / 1h** | **7 – 30 pips** (`0.070 – 0.300`) | **10 – 45 pips** (`0.100 – 0.450`) | 0.65 | 0.65 |

> **🌟 Bài học thực chiến:**
> - Trước khi áp dụng cơ chế Clamp: Bot trên `EURUSDc` bị gán nhầm mức khoảng cách tối thiểu `0.01` (tương đương 100 pips!), khiến vị thế chỉ vào được 0.03 lot và TP nằm tít 130 pips, ngâm lệnh cả ngày ăn được vài cent.
> - Sau khi Clamp SL 6–25 pips: Lệnh khớp volume lớn chuẩn tỷ lệ rủi ro (0.25 – 0.60 lot cho 10$ risk), TP nằm trong tầm 12–20 pips, cắn TP chốt lời trong 30–60 phút đạt **Winrate 100%**.

---

### 1.2 Nhóm Vàng (`XAUUSDc` / `XAUUSDm`)

#### Đặc thù thị trường:
- Vàng là "vua biến động" (Volatile Beast): Quán tính xu hướng (momentum) cực kỳ mạnh, hay có các pha quét 2 đầu trước tin tức Mỹ (CPI, NFP, FOMC).
- Hiện tượng **Cascading Sweeps (Quét tầng liên hoàn)**: Trong một con sóng xả mạnh, nến 1m liên tục tạo râu rút nhẹ nhưng sau đó lại cắm sâu tiếp.

#### Bộ tham số tối ưu chuẩn hóa:

| Tham số | Giá trị tối ưu | Giải thích kỹ thuật |
| :--- | :---: | :--- |
| **Khung thời gian** | **`3m_9m_1h`** hoặc **`5m_15m_1h`** | **Tuyệt đối không dùng khung 1m** làm Trigger vì tỷ lệ nhiễu râu nến lên tới 90%. |
| **Stop Loss Clamp** | **1.8 – 5.0 USD** (`18 – 50 pips`) | Không để SL dưới 1.8$ để tránh bị spread cắn, không để quá 5.0$ để tránh lệnh swing. |
| **Take Profit Clamp**| **2.4 – 8.0 USD** (`24 – 80 pips`) | Đảm bảo R:R tối thiểu 1.3R – 1.6R, chốt lời gọn gàng trong phiên. |
| **Swing Left/Right** | **2 – 3 nến** | Xác định đỉnh đáy swing rõ ràng. |
| **Displacement Mult** | **0.55 – 0.70** | Nến phá vỡ phải có thân nến tối thiểu $0.55 \times \text{ATR}(14)$ khung Trigger. |
| **SL Buffer Mult** | **0.80** | Đệm thêm râu nến an toàn tránh bị săn SL cục bộ. |

> **⚠️ Quy tắc sống còn trên Vàng:**
> - Luồng 2 (Standalone SFP) **chỉ được quét các đỉnh/đáy của khung Setup (9m/15m) hoặc Macro (1h)**.
> - Cây nến quét râu phải có **xác nhận đóng nến thuận chiều** (Nến Xanh cho Buy, Nến Đỏ cho Sell).

---

### 1.3 Nhóm Crypto (`BTCUSDc`, `ETHUSDc`)

#### Đặc thù thị trường:
- Giao dịch liên tục 24/7 không có ngày nghỉ. Thường xuyên sideway biên độ hẹp vào cuối tuần và bùng nổ biến động vào phiên Mỹ.
- Độ trượt giá (Slippage) cao khi có tin tức lớn liên quan đến thanh lý phái sinh (Liquidation cascade).

#### Bộ tham số tối ưu chuẩn hóa:

| Tham số | BTCUSDc | ETHUSDc | Ý nghĩa |
| :--- | :---: | :---: | :--- |
| **Khung thời gian** | **5m / 15m / 1h** | **3m / 15m / 1h** | Khung 5m lọc nhiễu sideway của BTC cực tốt |
| **SL Clamp** | **120 – 400 USD** | **8 – 25 USD** | Khống chế biên độ cắt lỗ an toàn trong ngày |
| **TP Clamp** | **160 – 600 USD** | **12 – 40 USD** | Đạt R:R 1.5R chuẩn |
| **Displacement Mult** | **0.50 – 0.65** | **0.60** | Đòi hỏi xung lực nến dứt khoát |
| **SL Buffer Mult** | **0.80** | **0.75** | Dự phòng râu nến quét của các sàn Crypto |

---

## 2. TỐI ƯU HÓA BỘ LỌC 2 LUỒNG (DUAL-MODEL TUNING)

```
┌────────────────────────────────────────────────────────┐
│             SO SÁNH ĐẶC TÍNH 2 LUỒNG SETUP             │
├──────────────────────────┬─────────────────────────────┤
│   LUỒNG 1: POI RETEST    │  LUỒNG 2: STANDALONE SFP    │
├──────────────────────────┼─────────────────────────────┤
│ • Tần suất: Vừa phải     │ • Tần suất: Cao             │
│ • Độ tin cậy: Rất cao    │ • Độ nhạy: Rất cao          │
│ • Vị trí: Đáy sâu nhịp   │ • Vị trí: Săn thanh khoản   │
│   hồi (Discount/Premium) │   tiếp diễn xu hướng        │
│ • Rủi ro: Bỏ lỡ nếu giá  │ • Rủi ro: Dễ dính dao rơi   │
│   không chạm OB/FVG      │   nếu quét ở khung quá nhỏ  │
└──────────────────────────┴─────────────────────────────┘
```

### 2.1 Chiến lược phối hợp hoàn hảo:
1. **Luồng 1 (Ưu tiên số 1):** Luôn kiểm tra trước. Nếu giá đang retest Order Block hoặc FVG hợp lệ và xuất hiện MSS $\rightarrow$ Vào lệnh Luồng 1.
2. **Luồng 2 (Cơ chế lấp chỗ trống):** Chỉ kích hoạt khi giá **không nằm trong bất kỳ POI nào** nhưng thực hiện một cú quét thanh khoản sạch sẽ qua đỉnh/đáy của khung Setup/Macro $\rightarrow$ Vào lệnh Luồng 2.

### 2.2 Các tham số tinh chỉnh SFP:
- `max_penetration_atr = 1.0`: Độ sâu thọc râu qua đỉnh/đáy không được vượt quá 1.0 ATR (tránh nhầm lẫn với một cú phá vỡ cấu trúc thật - Real Breakout).
- `min_wick_body_ratio = 1.5`: Độ dài râu nến rút lại phải gấp ít nhất 1.5 lần độ dày thân nến (chứng minh có lực từ chối giá quyết liệt).

---

## 3. XỬ LÝ TRƯỢT GIÁ (SLIPPAGE), SPREAD & PHÍ GIAO DỊCH

1. **Bù trừ Spread khi đặt lệnh:**
   - Khi vào lệnh **BUY**: Giá khớp tại **Ask** (cao hơn Bid). Stop Loss kích hoạt khi giá **Bid** chạm SL.
   - Khi vào lệnh **SELL**: Giá khớp tại **Bid** (thấp hơn Ask). Stop Loss kích hoạt khi giá **Ask** chạm SL $\rightarrow$ Hệ thống tự động cộng thêm khoảng Spread thả nổi vào mức giá SL để tránh bị giãn spread đêm quét oan.
2. **Break-Even Offset (+1 tick / +1 pip):**
   - Khi giá chạy đạt +1.0R, hệ thống không dời SL về đúng mức giá Entry chính xác mà dời về:
     $$\text{SL}_{\text{BE}} = \text{Entry} \pm \text{Offset (1–2 pips)}$$
   - Điều này đảm bảo khi lệnh đóng hòa vốn, tài khoản không bị âm do phí hoa hồng (commission) hoặc spread cắn nhẹ.
3. **Bộ lọc thời gian tin tức mạnh (News Event Risk Windows):**
   - Trước và sau các thời điểm ra tin đỏ (CPI, FOMC, NFP) **15 phút**: Spread có thể giãn gấp 5–10 lần bình thường. Khuyến nghị Pause bot hoặc chỉ cho phép theo dõi các vị thế đã dời BE.

---

## 4. QUY TRÌNH TINH CHỈNH THAM SỐ TỰ ĐỘNG HÀNG NGÀY

Vào lúc **22:00 mỗi ngày**, quy trình tối ưu hóa tự động được kích hoạt:

```bash
# 1. Trích xuất dữ liệu giao dịch trong ngày
.venv\Scripts\python.exe scripts/run_daily_report.py

# 2. Cập nhật bộ tham số tối ưu cho ngày tiếp theo vào SQLite DB
.venv\Scripts\python.exe scripts/update_smc_params.py --symbol BTCUSDc --macro-tf 1h --displacement 0.65 --sl-buffer 0.85
.venv\Scripts\python.exe scripts/update_smc_params.py --symbol XAUUSDc --macro-tf 1h --displacement 0.55 --sl-buffer 0.80
```

Bộ tham số mới sẽ có hiệu lực ngay lập tức trong phiên giao dịch của ngày kế tiếp mà không cần khởi động lại toàn bộ server.

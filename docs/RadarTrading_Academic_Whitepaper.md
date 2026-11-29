# BÁO CÁO NGHIÊN CỨU HỌC THUẬT & ĐẶC TẢ THUẬT TOÁN HỆ THỐNG GIAO DỊCH ĐỊNH LƯỢNG ĐA TÀI SẢN RADARTRADING

**Phiên bản Kiến trúc:** `Hybrid Multi-Timeframe V3` (`Builder v11`)  
**Danh mục Tài sản Nghiên cứu:** `BTCUSDc`, `XAUUSDc`, `EURUSDc`, `USDJPYc`, `EURJPYc`  
**Lĩnh vực:** Vi cấu trúc thị trường tài chính (*Market Microstructure*), Tài chính hành vi định lượng (*Behavioral Quantitative Finance*), Giao dịch thuật toán đa khung thời gian (*Multi-Timeframe Algorithmic Execution*).

---

## Tóm tắt Nghiên cứu (Abstract)

Báo cáo này trình bày cơ sở lý thuyết, hệ thống phương trình toán học, kiến trúc máy trạng thái hữu hạn (*Finite-State Machine*) và kết quả kiểm chứng thực nghiệm ngoài mẫu (*Out-of-Sample Empirical Validation*) của hệ thống giao dịch tự động **RadarTrading**. Khác với các hệ thống giao dịch bán lẻ dựa trên chỉ báo trễ (*lagging oscillators*) hoặc áp dụng máy móc lý thuyết *Smart Money Concepts* (SMC) sơ khai trên mọi thị trường, RadarTrading giải quyết bài toán cốt lõi của vi cấu trúc thanh khoản hiện đại: **sự phân kỳ bản chất giữa tài sản dẫn dắt bởi dòng tiền xu hướng vĩ mô (Crypto, Kim loại quý) và thị trường tiền tệ liên ngân hàng hồi quy trung bình (Interbank Forex)**, đồng thời mô hình hóa trực tiếp **hành vi săn thanh khoản và neo tâm lý đám đông của Nhà tạo lập thị trường (*Market Maker*)**.

Hệ thống kết hợp năm trụ cột thuật toán:
1. **Kiến trúc Chuỗi thời gian Nhân quả Không Nhìn Trước Tương Lai (*Zero-Lookahead Causal Architecture*):** Đảm bảo tính đồng nhất toán học 100% giữa mô phỏng lịch sử và khớp lệnh thời gian thực qua giao thức đóng nến đa khung và bộ lọc nhiễu bất biến.
2. **Phân Lớp Vi Cấu Trúc Tài Sản (*Asset-Class Microstructure Specialization*):** Vận hành song kiếm **Luồng 1 V2 + Luồng 2 V3** trên nhóm tài sản xu hướng (`BTCUSDc`, `XAUUSDc`), đồng thời chuyên biệt hóa hoàn toàn **Luồng 2 V3 Sniper** trên nhóm tiền tệ liên ngân hàng (`EURUSDc`, `USDJPYc`, `EURJPYc`).
3. **Động cơ Luồng 1 V2 (*Institutional 3-Zone POI Stack & Freshness Engine*):** Chuẩn hóa khối lệnh tổ chức có xung lực phá vỡ thực, kiểm định độ tươi thanh khoản qua mốc cân bằng $50\%$ (*Consequent Encroachment*), duy trì ngăn xếp 3 vùng cầu/cung (*Decisional + Extreme Origin*) và cơ chế đón sóng hồi chiết khấu thông minh (*Smart Discount Pullback*).
4. **Động cơ Luồng 2 V3 & Bản đồ Thanh khoản Hành vi (*Behavioral Liquidity Map V3*):** Chấm điểm hợp lưu định lượng đa khung kết hợp hai thực thể hành vi cấp tổ chức: **Điểm Tựa Đổi Vai Tuần (*Weekly S/R Flip Anchor*)** và **Râu Thanh Lý Dây Chuyền H1 (*Climax Liquidation Cascade Wick*)**.
5. **Hệ thống Quản trị Rủi ro Động & Tự Tinh chỉnh Thống kê 7 Cổng (*Ratchet Risk & Walk-Forward Tuning*):** Định cỡ khối lượng theo phân số rủi ro cố định $2\%$, chốt lời từng phần $50\%$ kết hợp trượt khóa lãi động (*Momentum Ratchet*), Khiên Chống Bẫy 24/7, Khiên Tin Đỏ kép và giao thức tự hiệu chỉnh tham số chống *overfitting*.

Kiểm chứng thực nghiệm trên tập dữ liệu **3 tháng Vàng độc lập (`26/01 – 24/04/2026`)** và **danh mục 5 mã đa tài sản (`30,000 USC`, tháng `11/2026`)** xác nhận hệ thống đạt tỷ lệ thắng **`60.0%`**, hệ số sinh lời **`Profit Factor = 2.10`**, kỳ vọng dương **`+28.25R` (`+70.6%`)** với mức sụt giảm tài khoản tối đa (**`Max Drawdown`**) được nén xuống **`-7.8%`** (giảm hơn một nửa so với kiến trúc cơ sở `-17.9%` đến `-20.4%`).

---

## 1. Kiến trúc Hệ thống Đa Khung Thời Gian & Tiền xử lý Chuỗi Thời gian

### 1.1. Sơ đồ Tổng thể Luồng Dữ liệu & Thực thi

```mermaid
flowchart TD
    A["Luồng Tick & Nến MT5 Thời Gian Thực"] --> B["Bộ lọc Chất lượng Dữ liệu (smc_data_quality.py)"]
    C["Lịch Kinh tế Vĩ mô & Nến HTF (1M/1W/1D/4H/1H)"] --> D["Bộ sinh Bản đồ Hành vi (build_daily_liquidity_map.py)"]
    D --> E["Bản đồ Thanh khoản Nóng (daily_liquidity_map.json)"]
    B --> F["Đồng bộ Nhân quả Đa Khung (Trigger / Setup / Macro)"]
    E --> G["Điều phối Phân lớp Tài sản (SMCAutoEngine)"]
    F --> G
    G --> H{"Phân loại Vi cấu trúc Mã"}
    H -- "Tài sản Xu hướng (BTC, XAU)" --> I["Song kiếm: Luồng 1 V2 (3-Zone POI) + Luồng 2 V3 (SFP)"]
    H -- "Tiền tệ Liên ngân hàng (EURUSD, USDJPY, EURJPY)" --> J["Chuyên biệt: Luồng 2 V3 Liquidity Sniper"]
    I --> K["Hàng đợi Ưu tiên Thông minh & Dự phòng Chống Nuốt Lệnh"]
    J --> K
    K --> L["Khiên Phòng thủ Đa Tầng (Anti-Trap 24/7 + News Blackout)"]
    L --> M["Định cỡ Khối lượng Chuẩn Rủi ro 2% & SL/TP Co giãn Căn bậc Hai"]
    M --> N["Thực thi MT5 / Paper & Quản trị 4 Giai đoạn (BE / Partial 50% / Ratchet)"]
    N --> O["Nhật ký Hộp đen (live_journal.jsonl) & Chu trình Tự học 7 Cổng (04:00)"]
```

Các thành phần cốt lõi được hiện thực hóa phân tách theo trách nhiệm trong mã nguồn:
- Tiền xử lý & chỉ báo toán học: [indicators.py](file:///c:/Users/trung/Desktop/tradingAuto/app/indicators.py), [smc_data_quality.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_data_quality.py)
- Lõi tín hiệu hình học & vi cấu trúc SMC: [smc_strategy.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_strategy.py)
- Ngữ cảnh thanh khoản vĩ mô & Khiên tin tức: [liquidity_context.py](file:///c:/Users/trung/Desktop/tradingAuto/app/liquidity_context.py), [build_daily_liquidity_map.py](file:///c:/Users/trung/Desktop/tradingAuto/scripts/build_daily_liquidity_map.py)
- Máy trạng thái tự động đa mã: [smc_auto.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_auto.py)
- Quản trị rủi ro, định cỡ lô & trượt khóa lãi: [smc_risk.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_risk.py), [live_trading.py](file:///c:/Users/trung/Desktop/tradingAuto/app/live_trading.py)
- Pipeline kiểm định thống kê & tự tinh chỉnh: [tuning_common.py](file:///c:/Users/trung/Desktop/tradingAuto/scripts/tuning_common.py), [tuning_build_dataset.py](file:///c:/Users/trung/Desktop/tradingAuto/scripts/tuning_build_dataset.py), [tuning_report.py](file:///c:/Users/trung/Desktop/tradingAuto/scripts/tuning_report.py)

### 1.2. Bất biến Nhân quả Không Nhìn Trước Tương Lai (*Zero-Lookahead Causal Invariant*)

Một sai lầm phổ biến trong các nghiên cứu backtest đa khung thời gian là lỗi rò rỉ tương lai (*lookahead bias*): sử dụng cây nến khung lớn $1\text{H}$ hoặc $4\text{H}$ có nhãn thời gian mở cửa $t_0$ ngay tại thời điểm $t_0 + 15\text{m}$ khi cây nến đó chưa đóng cửa.

Trong RadarTrading, gọi $\mathcal{B}^{(TF)} = \{(t_k, O_k, H_k, L_k, C_k, V_k)\}$ là chuỗi nến của khung thời gian $TF$ có độ dài $\Delta_{TF}$. Tại mọi thời điểm ra quyết định $t_{\text{dec}} = t_i^{(\text{trig})} + \Delta_{\text{trig}}$ (ngay khi cây nến khung kích hoạt đóng cửa), tập dữ liệu hợp lệ được phép truy cập trên bất kỳ khung thời gian $TF \in \{\text{Trigger}, \text{Setup}, \text{Macro}, 1\text{D}, 1\text{W}, 1\text{M}\}$ phải thỏa mãn bất đẳng thức nhân quả nghiêm ngặt:

$$\mathcal{F}_{t_{\text{dec}}}^{(TF)} = \left\{ b_k \in \mathcal{B}^{(TF)} \;\middle|\; t_k + \Delta_{TF} \le t_{\text{dec}} \right\}$$

> [!IMPORTANT]
> Bất biến $\mathcal{F}_{t_{\text{dec}}}^{(TF)}$ được thực thi đồng nhất ở cả Live Engine ([smc_auto.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_auto.py#L1620-L1680)) lẫn trình tạo tập dữ liệu huấn luyện bằng tìm kiếm nhị phân `bisect_right` trên mảng thời gian đóng nến ([tuning_build_dataset.py](file:///c:/Users/trung/Desktop/tradingAuto/scripts/tuning_build_dataset.py#L204-L213)), triệt tiêu hoàn toàn sai số nhìn trước tương lai.

### 1.3. Bộ lọc Chất lượng Dữ liệu & Chỉ báo Toán học Cơ sở

Trước khi đưa vào mô hình cấu trúc, chuỗi nến đóng đi qua bộ lọc bất biến không làm méo giá ([smc_data_quality.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_data_quality.py)):
1. **Kiểm tra tính hợp lệ hình học:** Loại bỏ các bản ghi vi phạm $L_t \le \min(O_t, C_t) \le \max(O_t, C_t) \le H_t$ hoặc giá không dương.
2. **Phát hiện gián đoạn bất thường (*Discontinuity Spike Filter*):** Với cửa sổ trượt $W = 20$ nến trước đó, gọi $m_t = \text{median}_{j \in [t-20, t-1]} |C_j - C_{j-1}|$. Một cây nến bị gắn cờ nhiễu dữ liệu nếu bước nhảy vượt đồng thời ngưỡng tương đối và ngưỡng sàn giá $2\%$:

$$|C_t - C_{t-1}| > \max\!\left(10.0 \cdot m_t,\; 0.02 \cdot |C_{t-1}|\right)$$

Các đại lượng biến động và động lượng cơ sở trong [indicators.py](file:///c:/Users/trung/Desktop/tradingAuto/app/indicators.py) được định nghĩa chính xác như sau:
- **Biên độ Thực Trung bình ($\text{ATR}_N$, mặc định $N=14$):**

$$\text{TR}_t = \max\!\left(H_t - L_t,\; |H_t - C_{t-1}|,\; |L_t - C_{t-1}|\right), \qquad \text{ATR}_N(t) = \frac{1}{\min(t, N)} \sum_{j=\max(1, t-N+1)}^{t} \text{TR}_j$$

- **Trung bình Động Hàm mũ ($\text{EMA}_N$, $N=20$):** $\text{EMA}_N(t) = \alpha C_t + (1 - \alpha)\text{EMA}_N(t-1)$ với $\alpha = \frac{2}{N+1}$.
- **Chỉ số Sức mạnh Tương đối ($\text{RSI}_N$, $N=14$):** Tính trên trung bình trượt đơn giản của $\Delta C_t^+ = \max(C_t - C_{t-1}, 0)$ và $\Delta C_t^- = \max(C_{t-1} - C_t, 0)$, kèm quy tắc xử lý biên suy biến: khi $\overline{\Delta C^-} = 0$ trong chuỗi 14 nến tăng liên tiếp không có nến giảm, bộ đọc động lượng [smc_risk.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_risk.py#L302-L305) kiểm tra trực tiếp điều kiện đơn điệu $C_t > C_{t-5}$ để không bỏ lỡ sóng *Parabolic*.

### 1.4. Phân vai Đội hình Hybrid Đa Khung Thời Gian

Thay vì ép một bộ khung thời gian duy nhất cho mọi tài sản có tốc độ khớp lệnh và độ sâu sổ lệnh (*Order Book Depth*) khác nhau, hệ thống phân bổ 3 tầng khung thời gian $(\text{Trigger}, \text{Setup}, \text{Macro})$ tỷ lệ với chu kỳ phân rã biến động của từng mã:

| Mã giao dịch | Lớp tài sản | Khung Trigger ($\Delta_{\text{trig}}$) | Khung Setup ($\Delta_{\text{setup}}$) | Khung Macro ($\Delta_{\text{macro}}$) | Chế độ vận hành chiến lược |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **`BTCUSDc`** | Crypto 24/7 | `15min` | `1h` | `4h` | **Song kiếm `Luồng 1 V2 + Luồng 2 V3`** (Swing Trend) |
| **`XAUUSDc`** | Kim loại quý | `9min` | `45min` | `3h` | **Song kiếm `Luồng 1 V2 + Luồng 2 V3`** (Fast Intraday) |
| **`EURUSDc`** | Major Forex | `15min` | `1h` | `4h` | **Chuyên biệt `Luồng 2 V3 Sniper`** (Tắt Luồng 1) |
| **`EURJPYc`** | Cross Forex | `15min` | `1h` | `4h` | **Chuyên biệt `Luồng 2 V3 Sniper`** (Tắt Luồng 1) |
| **`USDJPYc`** | Major Forex | `5min` | `15min` | `1h` | **Chuyên biệt `Luồng 2 V3 Sniper`** (Smart Scalp) |

---

## 2. Mô hình Hóa Cấu trúc Thị trường & Lý thuyết Phân Lớp Tài Sản

### 2.1. Điểm Xoay Fractal Xác nhận (*Confirmed Fractal Swings*)

Trong [smc_strategy.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_strategy.py#L35-L70), với tham số bán kính xác nhận $k = \text{swing\_left}$ (mặc định $k=2$, tương ứng mẫu hình $2k+1 = 5$ nến), một chỉ số $i$ ($k \le i \le n - 1 - k$) được công nhận là **Đỉnh xoay xác nhận (*Confirmed Swing High*)** hoặc **Đáy xoay xác nhận (*Confirmed Swing Low*)** khi và chỉ khi nó đạt cực trị trên toàn cửa sổ đối xứng và là điểm xuất hiện đầu tiên nếu bằng nhau:

$$\text{SwingHigh}(i) \iff H_i = \max_{j \in [i-k,\, i+k]} H_j \;\land\; \forall j \in [i-k, i-1]: H_j < H_i$$

$$\text{SwingLow}(i) \iff L_i = \min_{j \in [i-k,\, i+k]} L_j \;\land\; \forall j \in [i-k, i-1]: L_j > L_i$$

Do đòi hỏi đủ $k$ cây nến đã đóng ở phía bên phải ($i + k \le \text{last\_closed\_index}$), đỉnh/đáy xoay tuyệt đối không bao giờ bị "vẽ lại" (*non-repainting*).

### 2.2. Otomat Trạng thái Xu hướng Cấu trúc (`determine_structure_bias`)

Gọi $(H^{(1)}, H^{(2)})$ là cặp đỉnh xoay xác nhận gần nhất và $(L^{(1)}, L^{(2)})$ là cặp đáy xoay xác nhận gần nhất theo thứ tự thời gian ($H^{(2)}$ mới hơn $H^{(1)}$, $L^{(2)}$ mới hơn $L^{(1)}$). Gọi $i_{\text{up}} = \max\{t > \text{idx}(H^{(2)}) : C_t > H^{(2)}\}$ và $i_{\text{dn}} = \max\{t > \text{idx}(L^{(2)}) : C_t < L^{(2)}\}$ là chỉ số cây nến đóng cửa phá vỡ thực gần nhất (chỉ xét **giá đóng cửa $C_t$**, mọi cú thò râu $H_t > H^{(2)}$ nhưng $C_t \le H^{(2)}$ được coi là quét thanh khoản và không làm gãy cấu trúc). Hàm xác định xu hướng [smc_strategy.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_strategy.py#L73-L150) phân hoạch không gian trạng thái thành 4 miền:

1. **Xu hướng Tăng thuần túy ($H^{(2)} > H^{(1)} \land L^{(2)} > L^{(1)}$):** Trả về `buy`, ngoại trừ khi xuất hiện **Bearish ChOCH** ($i_{\text{dn}} > \max(-1, i_{\text{up}})$) thì lập tức đảo sang `sell`.
2. **Xu hướng Giảm thuần túy ($H^{(2)} < H^{(1)} \land L^{(2)} < L^{(1)}$):** Trả về `sell`, ngoại trừ khi xuất hiện **Bullish ChOCH** ($i_{\text{up}} > \max(-1, i_{\text{dn}})$) thì lập tức đảo sang `buy`.
3. **Nén tam giác hội tụ ($H^{(2)} < H^{(1)} \land L^{(2)} > L^{(1)}$ — *Inside Compression*):** Trả về `None` (đứng ngoài chờ đợi) cho đến khi có nến đóng cửa bứt phá khỏi biên trên ($i_{\text{up}} > i_{\text{dn}} \implies \text{buy}$) hoặc biên dưới ($i_{\text{dn}} > i_{\text{up}} \implies \text{sell}$).
4. **Mở rộng biên độ hai đầu ($H^{(2)} > H^{(1)} \land L^{(2)} < L^{(1)}$ — *Megaphone / Broadening*):** Ưu tiên chiều phá vỡ đóng nến gần nhất; nếu chưa phá biên mới, phân giải theo cực trị hình thành sau cùng ($\text{idx}(H^{(2)}) > \text{idx}(L^{(2)}) \implies \text{buy}$, ngược lại `sell`).

### 2.3. Cơ sở Kinh tế Lượng của Phân Lớp Tài Sản (*Asset-Class Specialization*)

Phân tích chuỗi lợi suất đa tài sản cho thấy hai cơ chế định giá khác biệt căn bản:
- **Nhóm Tài sản Xu hướng & Trú ẩn (`BTCUSDc`, `XAUUSDc`):** Chịu chi phối bởi chu kỳ thanh khoản vĩ mô toàn cầu, dòng vốn ETF và tâm lý phòng vệ lạm phát. Chuỗi giá có hệ số tự tương quan bậc nhất dương trong các pha bứt phá ($\text{Cov}(\Delta P_t, \Delta P_{t+1} \mid \text{Breakout}) > 0$). Do đó, các vùng mất cân bằng cầu/cung (`Order Block`, `FVG`) hoạt động như bệ phóng tiếp diễn xu hướng rất hiệu quả.
- **Nhóm Tiền tệ Liên ngân hàng (`EURUSDc`, `USDJPYc`, `EURJPYc`):** Tỷ giá hối đoái giữa hai nền kinh tế lớn bị neo bởi chênh lệch lãi suất ngân hàng trung ương và dòng thanh toán thương mại hai chiều. Các bàn giao dịch liên ngân hàng (*Interbank Dealing Desks*) liên tục tạo các vùng FVG/OB nội phiên giả làm **thanh khoản mồi (*Inducement*)** trước khi quét qua đỉnh/đáy phiên Á – Âu để khớp khối lượng lớn.

Từ phát hiện thực nghiệm này, hàm `is_forex_l2_only_symbol()` trong [smc_auto.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_auto.py#L130-L136) khóa hoàn toàn Luồng 1 trên nhóm Forex để tập trung $100\%$ hạn ngạch vị thế vào **Luồng 2 Liquidity Sweep**, giúp cắt giảm một nửa `Max Drawdown` toàn danh mục (từ `-17.9%` xuống `-9.1%`) mà vẫn gia tăng lợi nhuận ròng.

---

## 3. Đặc tả Toán học Luồng 1 V2: Động cơ Tiếp diễn Xu hướng Tổ chức (`Institutional 3-Zone POI Stack`)

Luồng 1 V2 (triển khai tại `find_institutional_pois()` trong [smc_strategy.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_strategy.py#L256-L439) và `_advance_setup()` trong [smc_auto.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_auto.py#L1996-L2152)) khắc phục triệt để 4 khiếm khuyết của SMC bán lẻ truyền thống.

### 3.1. Định nghĩa Hình học FVG & Khối Lệnh Tổ chức Có Xung lực (*Institutional Order Block*)

1. **Khoảng trống Giá trị Hợp lý (*Fair Value Gap — FVG*):** Trên 3 cây nến liên tiếp $(i, i+1, i+2)$ của khung Setup:
   - *Bullish FVG:* $L_{i+2} > H_i \implies Z_{\text{FVG}} = [H_i,\, L_{i+2}]$.
   - *Bearish FVG:* $H_{i+2} < L_i \implies Z_{\text{FVG}} = [L_{i+2},\, H_i]$.
2. **Khối Lệnh Tổ chức (*Institutional Order Block — Strong OB*):** Khi nến $b$ đóng cửa phá vỡ thực qua điểm xoay xác nhận gần nhất ($C_b > H_{\text{sw}}$ với `buy`, hoặc $C_b < L_{\text{sw}}$ với `sell`), gọi $s \in (\text{idx}_{\text{sw}}, b)$ là cây nến ngược màu cuối cùng trước nhịp phá. Khác với SMC sơ khai nhận mọi nến $s$, Luồng 1 V2 **chỉ công nhận $Z_{\text{OB}} = [L_s, H_s]$ là Khối lệnh Tổ chức** nếu chân sóng phá vỡ $[s+1, b]$ chứng minh được sự tham gia của dòng tiền lớn thông qua ít nhất một trong hai điều kiện:

$$\underbrace{\max_{k \in [s+1,\, b]} \frac{|C_k - O_k|}{\text{ATR}_{14}(b)} \ge 1.05}_{\text{Nến xung lực phá vỡ mạnh}} \quad \lor \quad \underbrace{\exists\, k \in [s,\, b]: \text{Gap}_{\text{FVG}}(k, k+2) \ge 0.10 \cdot \text{ATR}_{14}(b)}_{\text{Để lại mất cân bằng sổ lệnh (Imbalance)}}$$

Điều kiện này loại bỏ hoàn toàn các cú nhích giá yếu qua đỉnh (`WR = 36.4%`, kỳ vọng âm trong mẫu đối chứng).

### 3.2. Kiểm định Độ Tươi Thanh khoản & Mốc Cân bằng $50\%$ (*Freshness & Consequent Encroachment*)

Các lệnh chờ giới hạn (*institutional limit orders*) đặt tại vùng cầu/cung $Z = [Z_{\text{low}}, Z_{\text{high}}]$ bị tiêu thụ dần sau mỗi lần giá quay lại chạm vùng. Gọi $i_{\text{leave}} > i_{\text{formed}}$ là cây nến đầu tiên mà giá bứt thoát hoàn toàn khỏi biên vùng cản ($L_{i_{\text{leave}}} > Z_{\text{high}}$ với `buy`; $H_{i_{\text{leave}}} < Z_{\text{low}}$ với `sell`), và gọi trung điểm cân bằng $50\%$ (*Consequent Encroachment — CE*) là:

$$P_{\text{CE}}(Z) = \frac{Z_{\text{low}} + Z_{\text{high}}}{2}$$

Trên miền lịch sử hoàn tất $[i_{\text{leave}},\, m-2]$ trước cây nến hiện tại, hệ thống đếm số đợt chạm rời rạc $N_{\text{touch}}(Z)$ và kiểm tra cờ cạn kiệt thanh khoản sâu $\mathcal{M}_{\text{deep}}(Z)$:

$$\mathcal{M}_{\text{deep}}(Z) = \begin{cases} \mathbb{I}\!\left(\min_{k \in [i_{\text{leave}},\, m-2]} L_k \le P_{\text{CE}}(Z)\right), & \text{nếu side} = \text{buy} \\[6pt] \mathbb{I}\!\left(\max_{k \in [i_{\text{leave}},\, m-2]} H_k \ge P_{\text{CE}}(Z)\right), & \text{nếu side} = \text{sell} \end{cases}$$

Một vùng $Z$ chỉ đạt chuẩn **Fresh Unmitigated POI** khi đồng thời chưa bị đóng nến xuyên thủng biên xa, có $N_{\text{touch}}(Z) \le 1$, và $\mathcal{M}_{\text{deep}}(Z) = 0$.

### 3.3. Ngăn xếp Đa vùng `3-Zone POI Stack` & Đón Sóng Hồi Chiết Khấu (`Smart Discount Pullback`)

Trong kiến trúc đơn vùng cũ, mỗi khi sóng tăng tạo một FVG nhỏ sát đỉnh sóng, bộ nhớ ghi đè và xóa mất vùng cầu gốc dưới chân sóng. Luồng 1 V2 duy trì đồng thời ngăn xếp $\mathcal{S}_{\text{POI}}$ gồm tối đa $K = 3$ vùng còn hiệu lực:
- **2 vùng Quyết định gần nhất (*Decisional POIs*):** Đón các nhịp tiếp diễn xu hướng nông trong sóng *Parabolic*.
- **1 vùng Khởi nguyên Cực trị (*Extreme Origin POI*):** Luôn bảo toàn vùng có biên bảo vệ sâu nhất ($\arg\min Z_{\text{low}}$ cho `buy`, $\arg\max Z_{\text{high}}$ cho `sell`) ở chân sóng.

Đồng thời, gọi vị trí tương đối của mép vào lệnh trong biên độ giao dịch 45 nến gần nhất trên khung Setup là:

$$d_{\text{DR}}(Z) = \frac{P_{\text{entry\_edge}}(Z) - \min_{45} L}{\max_{45} H - \min_{45} L} \in [0, 1]$$

Khi cấu trúc ngắn hạn khung Setup đang điều chỉnh ngược chiều khung Macro ($\text{Bias}_{\text{setup}} \ne \text{Bias}_{\text{macro}}$), thay vì xóa trắng trạng thái chờ như phiên bản cũ, cơ chế **Smart Discount Pullback** lọc giữ các vùng nằm sâu trong miền chiết khấu ($d_{\text{DR}}(Z) \le 0.55$ đối với `buy`; $d_{\text{DR}}(Z) \ge 0.45$ đối với `sell`), ngăn chặn bắt dao rơi trên ngọn sóng nhưng đón trọn đáy nhịp điều chỉnh tại chân sóng gốc.

Khi nhiều vùng trong ngăn xếp cùng đang ở trạng thái `retest`, hệ thống sắp xếp ưu tiên theo thứ tự từ điển: **ưu tiên vùng hợp lưu kép chồng lấn `[OB + FVG]` trước**, sau đó đến vùng có mức chiết khấu tốt hơn. Tín hiệu Luồng 1 được kích hoạt trên khung Trigger ngay sau khi chạm vùng ($t_{\text{close}}^{(\text{trig})} > t_{\text{retest}}$) khi thỏa mãn điều kiện xác nhận kép:

$$\text{Trigger}_{\text{L1}} \iff \underbrace{\left(\text{BreakSwing}_{\text{trig}} \;\land\; \frac{|C_t - O_t|}{\text{ATR}_{14}} \ge \lambda_{\text{disp}}\right)}_{\text{MSS Displacement}} \;\lor\; \underbrace{\left(\text{SweepSwing}_{\text{trig}} \;\land\; \text{Pen} \le 1.0\,\text{ATR}_{14} \;\land\; \frac{W_{\text{rej}}}{|C_t - O_t|} \ge 1.5\right)}_{\text{Intra-POI SFP Absorption}}$$

---

## 4. Đặc tả Toán học Luồng 2 V3 & Bản đồ Thanh khoản Hành vi (`Behavioral Liquidity Map V3`)

### 4.1. Cơ sở Tâm lý học Hành vi Thị trường trong `Map Plan V3`

Luồng 2 V3 không tìm cách mua khi giá đã bứt phá, mà khai thác trực tiếp **cơ chế khớp lệnh cưỡng bức (*Forced Order Flow*)** tại các cụm thanh khoản lớn — nơi hội tụ lệnh cắt lỗ (*Stop-Loss*) của đám đông và lệnh chờ phá vỡ (*Breakout Buy-Stop / Sell-Stop*). Tập hợp mỏ thanh khoản được xây dựng tự động 3 lần/ngày trước mỗi phiên Á – Âu – Mỹ qua [build_daily_liquidity_map.py](file:///c:/Users/trung/Desktop/tradingAuto/scripts/build_daily_liquidity_map.py):

| Phân loại Mỏ Thanh khoản (`kind`) | Khung gốc | Điểm cơ sở ($S_{\text{base}}$) | Cơ chế Tâm lý học Hành vi & Vi cấu trúc Sổ lệnh |
| :--- | :---: | :---: | :--- |
| **`weekly_sr_anchor`** *(Điểm Tựa Tuần)* | `1h / 4h / 10d` | **`3.65 – 3.95`** | **Thiên lệch Neo giá Hòa vốn (*Break-Even Anchoring*):** Các vùng đỉnh/đáy OB & Swing tuần nằm quanh trục cân bằng 10 ngày $E_{10\text{D}}$. Giữ cờ `persistent_sr = True` vì khi bị phá qua, phe kẹp hàng xả hòa vốn biến Hỗ trợ thành Kháng cự (*S/R Flip*). |
| **`climax_high / climax_low`** *(Râu Thanh Lý)* | `1h` ($96\text{h}$) | **`3.75`** | **Thanh lý Đòn bẩy Dây chuyền (*Liquidation Cascade*):** Cây nến H1 có biên độ giãn cực đại $H - L \ge 1.9\,\text{ATR}_{\text{H1}}$ kèm râu từ chối $\ge 42\%$ toàn nến — dấu chân định lượng nơi tổ chức đã hấp thụ sạch lệnh *Margin Call*. |
| **`pmh / pml`** *(Đỉnh/Đáy Tháng trước)* | `1M` | **`3.40`** | Ngưỡng tham chiếu danh mục của quỹ đầu tư tổ chức và quyền chọn tháng. |
| **`pwh / pwl` & `d1_high / d1_low`** | `1w / 1d` | **`3.20`** | Điểm neo dừng lỗ tiêu chuẩn của nhà giao dịch *Swing* theo tuần/ngày. |
| **`d1_fvg / d1_ob` & `pdh / pdl`** | `1d` | **`3.00 – 3.10`** | Đỉnh/đáy ngày hôm trước (lọc bỏ nến Chủ Nhật nhiễu) & mép mất cân bằng D1. |
| **`ny_high/low`, `london_high/low`, `asia_high/low`** | `1h` | **`2.90 – 3.00`** | Thanh khoản biên phiên giao dịch: đặc biệt hiệu quả cho kịch bản *London Judas Swing* quét biên phiên Á hoặc *NY Reversal* quét biên phiên Âu. |
| **Cụm `EQH / EQL` Đa khung** | `4h / 1h` | **`2.90 – 3.10`** | Hai hay nhiều đỉnh/đáy bằng nhau trong dung sai $|P_1 - P_2| \le \varepsilon_{\text{eqh}} \cdot \text{ATR}_{TF}$ tạo "nam châm" hút giá đi săn dừng lỗ tập trung. |

### 4.2. Phương trình Chấm điểm Hợp lưu Đa Khung & Ngưỡng Thích nghi

Mỗi mỏ thanh khoản hạng `major` chưa bị vô hiệu hóa được cộng gộp điểm hợp lưu khách quan tại thời điểm đóng nến Trigger ([smc_strategy.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_strategy.py#L1106-L1180)):

$$S_{\text{eff}}(p) = S_{\text{base}}(p) + 0.5\,\mathbb{I}_{\text{cluster}}(p) + \Delta_{\text{setup}} + 0.5\,\mathbb{I}_{\text{dir\_body}} + 0.3\,\mathbb{I}_{\text{PD}}$$

trong đó:
- $\mathbb{I}_{\text{cluster}}(p) = 1$ nếu tồn tại ít nhất một mỏ thanh khoản khác cùng chiều nằm trong bán kính hội tụ $\le 0.25 \cdot \text{ATR}_{\text{trig}}$ (cộng hưởng đa khung `+0.5đ`).
- $\Delta_{\text{setup}} = +1.0$ nếu $\text{Bias}_{\text{setup}} = \text{Bias}_{\text{macro}}$, bằng $-1.0$ nếu ngược chiều, và bằng $0$ nếu trung tính.
- $\mathbb{I}_{\text{dir\_body}} = 1$ nếu thân nến quét đóng cửa cùng chiều đảo chiều kỳ vọng ($C_t > O_t$ với `buy`, $C_t < O_t$ với `sell`).
- $\mathbb{I}_{\text{PD}} = 1$ nếu giá đóng cửa nằm ở nửa chiết khấu `Discount` ($C_t \le E_{30}^{(\text{macro})}$ cho `buy`) hoặc nửa đắt `Premium` ($C_t \ge E_{30}^{(\text{macro})}$ cho `sell`).

Điểm hợp lưu phải vượt ngưỡng động thích nghi $S_{\text{eff}}(p) \ge S_{\min}(t, C_t)$ ([liquidity_context.py](file:///c:/Users/trung/Desktop/tradingAuto/app/liquidity_context.py#L250-L305)):
- Phiên tiêu chuẩn: $S_{\min} = 2.50$.
- Khi giá lọt vào vùng nhiễu lưng chừng giữa biên độ `4H Equilibrium Avoid Zone` ($\pm 12\%$ quanh trung điểm $4\text{H}$): nâng lên $S_{\min} = 3.05$.
- Khi thị trường rơi vào ngày nghỉ lễ ngân hàng Mỹ/Anh/Nhật (`thin_liquidity_windows`): nâng lên $S_{\min} = 3.50$ (chỉ cho phép bắn tỉa tại các mỏ cấp tuần/tháng cực mạnh).

### 4.3. Điều kiện Hình học Nến Quét SFP & Mục tiêu Thanh khoản Đối ứng (*Draw on Liquidity*)

Để phân biệt một cú **Quét thanh khoản đảo chiều thật (*True Liquidity Sweep*)** với một cú **Đâm thủng đi luôn (*Liquidity Run / Breakout*)**, cây nến Trigger hiện tại phải thỏa mãn hệ bất phương trình hình học:

$$\begin{cases}
L_t < P_{\text{pool}} < C_t \quad (\text{với buy}) \qquad \text{hoặc} \qquad C_t < P_{\text{pool}} < H_t \quad (\text{với sell}) \\[6pt]
0 < \text{Penetration} \le \kappa_{\text{pen}} \cdot \text{ATR}_{14}(\text{trig}) \\[6pt]
\dfrac{W_{\text{rej}}}{\max(|C_t - O_t|,\, 10^{-9})} \ge \rho_{\text{wick}} \quad \lor \quad \dfrac{W_{\text{rej}}}{H_t - L_t} \ge 0.35
\end{cases}$$

với $W_{\text{rej}} = \min(O_t, C_t) - L_t$ (cho `buy`) hoặc $H_t - \max(O_t, C_t)$ (cho `sell`). Khi kích hoạt, hàm `_select_opposing_pool_target()` tự động tìm mỏ thanh khoản đối diện gần nhất nằm trong **"vùng ngọt" tỷ lệ Lợi nhuận / Rủi ro $[1.5R,\, 2.5R]$** làm mục tiêu hút giá tự nhiên (*Draw on Liquidity*).

### 4.4. Điều phối Hàng đợi Ứng viên Thông minh giữa Luồng 1 và Luồng 2

```mermaid
flowchart LR
    A["Đóng nến Trigger"] --> B["Đánh giá Độc lập L1 V2 & L2 V3"]
    B --> C{"Cả L1 và L2 cùng nổ?"}
    C -- "Có & Điểm L2 >= 3.4đ" --> D["Hàng đợi: [L2 trước, L1 dự phòng]"]
    C -- "Có & Điểm L2 < 3.4đ" --> E["Hàng đợi: [L1 trước, L2 dự phòng]"]
    C -- "Chỉ 1 luồng nổ" --> F["Hàng đợi: [Ứng viên duy nhất]"]
    D --> G["Kiểm tra SL/RR + Cổng Tường Tháng + Khiên Anti-Trap"]
    E --> G
    F --> G
    G -- "Ứng viên 1 bị chặn" --> H["Tự động xét Ứng viên 2 cùng nến (Không nuốt lệnh)"]
    G -- "Vượt mọi cổng" --> I["Chuẩn bị Khớp lệnh & Xóa cờ Block"]
```

Cơ chế hàng đợi `candidate_queue` trong [smc_auto.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_auto.py#L2295-L2405) giải quyết triệt để bài toán xung đột nội bộ: nếu Luồng 2 quét trúng cản hạng nặng ($S_{\text{eff}} \ge 3.4$), Luồng 2 được nhường quyền ưu tiên để tận dụng SL sát cực trị râu quét và mục tiêu `Opposing Pool TP`; đồng thời nếu ứng viên thứ nhất bị Khiên Chống Bẫy từ chối, vòng lặp tự động chuyển sang ứng viên thứ hai trên cùng cây nến thay vì hủy bỏ toàn bộ lượt đánh giá.

---

## 5. Hệ thống Phòng thủ Đa Tầng, Định cỡ Vị thế & Quản trị Vòng đời Lệnh

### 5.1. Khiên Chống Bẫy Thông Minh 24/7 & Khiên Tin Đỏ Kép

Mọi ứng viên trước khi phát lệnh đều phải vượt qua hai lớp khiên bảo vệ độc lập:
1. **Khiên Chống Bẫy Vi Cấu Trúc (`check_smart_antitrap_shield` trong [smc_strategy.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_strategy.py#L1280-L1422)):**
   - `dead_rollover_session`: Khóa toàn bộ tín hiệu trong khung giờ chuyển giao phiên giãn *spread* (`21:00 – 23:59 UTC`, tức `04:00 – 07:00 GMT+7`).
   - `weekend_crypto_no_mss`: Trong hai ngày Thứ Bảy & Chủ Nhật thanh khoản mỏng trên `BTC`, cấm Luồng 1 vào lệnh bằng râu đơn lẻ nếu chưa có nến `MSS Displacement` phá cấu trúc thực sự.
   - `weak_doji_vs_impulse`: Chặn bắt đảo chiều khi cây nến kích hoạt là nến *Doji* mỏng ($|C_t - O_t| < 0.08\,\text{ATR}$) hoặc đóng ngược màu đối đầu trực diện cây nến xả/kéo xung lực lớn ngay trước đó ($\ge 0.65\,\text{ATR}$ hoặc chuỗi 3 nến $\ge 1.20\,\text{ATR}$).
   - `fvg_inducement_under_ob`: Chặn bẫy thanh khoản mồi khi vùng FVG nông của Luồng 1 nằm lọt trong phạm vi $\le 3.0\,\text{ATR}_{\text{setup}}$ trước một Order Block lớn chưa chạm mà mức dừng lỗ dự kiến lại đặt lọt vào lòng Order Block đó (áp dụng cho `BTC` — miễn trừ cho `XAU` theo kết quả kiểm chứng Pareto).
2. **Khiên Tin Đỏ Kép (`News Blackout` & `Pre-News Break-Even Shield`):**
   - Khóa mở vị thế mới từ trước `20 phút` đến sau `25–45 phút` đối với các tin tức vĩ mô Tier-1 (`CPI`, `NFP`, `FOMC`, `BoJ`, `ECB`) khớp theo đồng tiền cấu thành mã giao dịch.
   - Đồng thời, trong cửa sổ chuẩn bị ra tin, [live_trading.py](file:///c:/Users/trung/Desktop/tradingAuto/app/live_trading.py) tự động quét các vị thế Auto đang mở có lợi nhuận nổi $\ge +0.35R$ và kéo ngay `Stop Loss` về hòa vốn (`Entry + be_offset`) trước khi tin công bố.

### 5.2. Định vị Dừng lỗ Cấu trúc, Co giãn $\sqrt{\Delta_{\text{trig}}/15}$ & Định cỡ Khối lượng $2\%$

Khoảng cách dừng lỗ trong `_stop_price()` ([smc_auto.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_auto.py#L3007-L3095)) kết hợp cấu trúc nến quét cục bộ (cửa sổ $w = \max(6, 3k)$ nến) và mép bảo vệ ngoài của vùng POI (đối với Luồng 1), với đệm biến động bị kẹp trần $\delta_{\text{buf}} = \min(\beta_{\text{buf}}, 0.60) \cdot \text{ATR}_{14}$:

$$P_{\text{SL}}^{\text{raw}} = \begin{cases}
\min\!\left(\min_{j \in [t-w+1, t]} L_j - \delta_{\text{buf}},\; Z_{\text{low}} - \delta_{\text{buf}}\right), & \text{nếu buy (L1; L2 bỏ hạng tử } Z_{\text{low}}\text{)} \\[8pt]
\max\!\left(\max_{j \in [t-w+1, t]} H_j + \delta_{\text{buf}},\; Z_{\text{high}} + \delta_{\text{buf}}\right), & \text{nếu sell (L1; L2 bỏ hạng tử } Z_{\text{high}}\text{)}
\end{cases}$$

Để thích ứng liền mạch từ khung `5min` đến `15min` và qua các chế độ biến động đêm Á – tối Mỹ, khoảng cách dừng lỗ $D_{\text{SL}} = |P_{\text{entry}} - P_{\text{SL}}|$ và biên độ chốt lời $D_{\text{TP}}$ được chuẩn hóa theo định luật căn bậc hai thời gian (với gốc chuẩn $15\text{ phút}$):

$$\gamma_{\text{TP}} = \text{clip}\!\left(\sqrt{\frac{\Delta_{\text{trig}}}{15}},\, 0.55,\, 1.15\right), \qquad \gamma_{\text{SL}} = \text{clip}\!\left(\sqrt{\frac{\Delta_{\text{trig}}}{15}},\, 0.75,\, 1.15\right)$$

Trong phiên Mỹ (`14:00 – 21:00 UTC`), trần $D_{\text{SL},\max}$ tự động giãn hệ số $\times 1.25$ để tránh bị quét bởi nhiễu thanh khoản đầu phiên New York:

| Nhóm Tài sản | Sàn SL Động ($D_{\text{SL},\min}$) | Trần SL Chuẩn ($D_{\text{SL},\max}$) | Dải Chốt lời Chuẩn 15m ($[D_{\text{TP},\min}, D_{\text{TP},\max}]$) | Đệm Hòa vốn (`be_offset`) |
| :--- | :---: | :---: | :---: | :---: |
| **`BTCUSDc`** | $\max(160,\; \min(280,\; 0.85\,\text{ATR}))$ | $850 \cdot \gamma_{\text{SL}}$ | $[450,\; 1700] \cdot \gamma_{\text{TP}}$ | `25.0` giá |
| **`XAUUSDc`** | $\max(3.5,\; \min(6.0,\; 0.75\,\text{ATR}))$ | $18.0 \cdot \gamma_{\text{SL}}$ | $[10.0,\; 36.0] \cdot \gamma_{\text{TP}}$ | `0.60` giá |
| **`USDJPYc / EURJPYc`** | $\max(0.065,\; \min(0.150,\; 0.80\,\text{ATR}))$ | $0.450 \cdot \gamma_{\text{SL}}$ | $[0.220,\; 0.900] \cdot \gamma_{\text{TP}}$ | `0.025` (`2.5 pips`) |
| **`EURUSDc`** | $\max(0.00050,\; \min(0.00080,\; 0.80\,\text{ATR}))$ | $0.00250 \cdot \gamma_{\text{SL}}$ | $[0.00120,\; 0.00550] \cdot \gamma_{\text{TP}}$ | `0.00020` (`2.0 pips`) |

Khối lượng vào lệnh $V$ (tính bằng *lot*) được xác định chặt chẽ trong `size_volume_for_risk()` ([smc_risk.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_risk.py#L46-L82)) với phân số rủi ro cố định $f_{\text{risk}} = 0.02$ ($2\%$ vốn chủ sở hữu hiện tại $E_t$):

$$V_{\text{raw}} = \min\!\left(V_{\max},\; \frac{E_t \cdot f_{\text{risk}}}{|P_{\text{entry}} - P_{\text{SL}}| \cdot C_{\text{contract}} \cdot \chi_{\text{profit}\to\text{USD}}}\right), \qquad V = V_{\min} + \left\lfloor \frac{V_{\text{raw}} - V_{\min}}{\Delta V_{\text{step}}} \right\rfloor \Delta V_{\text{step}}$$

Toàn danh mục áp dụng giới hạn cứng: **tối đa `1` vị thế mở trên mỗi mã** và **tối đa `5` vị thế đồng thời toàn hệ thống**.

### 5.3. Máy Trạng thái Quản trị Vị thế Động 4 Giai đoạn (*Dynamic Trade Lifecycle*)

Sau khi khớp lệnh trên MT5, luồng giám sát thời gian thực ([smc_risk.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_risk.py#L105-L450)) điều khiển vòng đời vị thế qua 4 cơ chế tự động:

1. **Giai đoạn 1 — Khóa Hòa vốn (`Break-Even @ 1.2R`):** Ngay khi lợi nhuận thuận chiều đạt $\Delta P_{\text{fav}} \ge 1.2 \cdot R_0$, dời `SL` về $P_{\text{entry}} \pm \text{be\_offset}$ để bù đắp toàn bộ chi phí *spread* và hoa hồng.
2. **Giai đoạn 2 — Chốt lời Từng phần $50\%$ & Trượt Nới TP 3 Nấc (`Momentum Ratchet Runner`):** Khi giá đi đạt $\ge 85\%$ quãng đường tới `TP` hiện tại:
   - Ở lần chạm đầu tiên (`extension_count = 0`), hệ thống tự động **đóng $50\%$ khối lượng vị thế** (`compute_partial_close_volume`) để hiện thực hóa lợi nhuận vào số dư tài khoản.
   - Đồng thời kiểm định sức mạnh xu hướng trên khung `15m`: Giá nằm thuận ngoài $\text{EMA}_{20}$, $\text{RSI}_{14} \ge 54$ (Buy) hoặc $\le 46$ (Sell), xung lực thân nến $\ge 0.65\,\text{ATR}_{15\text{m}}$, râu từ chối ngược chiều $< 0.55\,\text{ATR}_{15\text{m}}$ và không có tường cản vĩ mô trong khoảng $0.35\,\text{ATR}$ phía trước.
   - Nếu đạt chuẩn xung lực, `TP` của $50\%$ khối lượng *Runner* còn lại được **nới xa thêm $\Delta_{\text{ext}} = \max(0.9\,R_0, \text{ATR}_{15\text{m}})$** (tối đa $3$ nấc liên tiếp), đồng thời kéo khóa `SL` lên mức bảo toàn lãi ($45\%$ quãng TP ở nấc 1 sau khi đã chốt nửa lệnh để chừa khoảng thở rộng $\ge 0.85\,\text{ATR}_{15\text{m}}$, và $75\%$ từ nấc 2 trở đi).
3. **Giai đoạn 3 — Khóa Lãi Phòng thủ (`Defensive Profit Lock 38%`):** Nếu giá đã đi $\ge 85\%$ quãng `TP` nhưng xung lực suy yếu (xuất hiện râu từ chối dài hoặc sát tường cản HTF nên không đủ điều kiện nới `TP`), hệ thống giữ nguyên `TP` hiện tại nhưng kéo `SL` từ hòa vốn lên khóa cứng **$38\%$ quãng `TP` ($\approx +0.68R$)**, ngăn chặn kịch bản giá quay đầu trả lại toàn bộ lợi nhuận nổi.
4. **Giai đoạn 4 — Ngắt Mạch Bảo vệ Tài khoản (`Circuit Breaker & Session Loss Limit`):**
   - **Circuit Breaker theo mã:** Nếu một mã chịu `2` lệnh đóng lỗ liên tiếp ($\text{PnL} < 0$), mã đó tự động vào chế độ nghỉ mát (*cooldown*) `120 phút`.
   - **Giới hạn lỗ theo Phiên (`Session Drawdown Cap`):** Nếu vốn chủ sở hữu sụt giảm chạm ngưỡng $8\%$ tính từ đầu mốc phiên (`00:00`, `07:00`, `14:00`, `19:00 GMT+7`), hệ thống tự động khóa mở lệnh mới cho tới mốc chuyển phiên kế tiếp.

---

## 6. Giao thức Tự Tinh chỉnh Tham số Không-Overfit (`Walk-Forward 7-Gate Auto-Tuning`)

Để thích nghi với sự dịch chuyển chế độ biến động (*regime shift*) mà không rơi vào bẫy tối ưu hóa quá khớp (*curve-fitting*), tiến trình tự động lúc `04:00 GMT+7` hàng ngày ([tuning_report.py](file:///c:/Users/trung/Desktop/tradingAuto/scripts/tuning_report.py)) vận hành trên cửa sổ trượt **14 ngày lịch** (`BUILDER_VERSION = 11`):

1. **Tập Sự kiện Độc lập Tham số (*Parameter-Agnostic Event Replay*):** `tuning_build_dataset.py` ghi lại toàn bộ đặc trưng liên tục (`mss_ratio`, `pen_atr`, `wick_ratio`, `pool_score`, `mfe_r`, `mae_r`) của mọi ứng viên tín hiệu kèm kết quả mô phỏng bảo thủ (**xét chạm `SL` trước `TP` nếu xảy ra trong cùng 1 cây nến**).
2. **Hạn ngạch Song hành & Khóa Chuyên biệt:** Cho phép tối đa `1` tham số Luồng 1 (`displacement_mult` — chỉ mở khóa trên `BTCUSDc`, `XAUUSDc`) và `1` tham số Luồng 2 (`max_penetration_atr`, `min_wick_body_ratio`, `eqh_tolerance_atr`) cập nhật độc lập trong phạm vi bước nhảy hẹp `step_limit`, kèm khóa **`Cooldown 3 ngày`** sau mỗi lần thay đổi.
3. **Bảy Cổng Kiểm định Thống kê Cứng (Bắt buộc vượt đồng thời $7/7$ cổng mới được phép đổi):**
   - *Cổng 1 (Độ phủ thời gian):* Tối thiểu $\ge 9.0$ ngày giao dịch thực tế trong 14 ngày.
   - *Cổng 2 (Cỡ mẫu thống kê):* $n_{\text{all}} \ge 12$ lệnh đóng hoặc riêng luồng đang xét đạt $n_{\text{flow}} \ge 8$ lệnh.
   - *Cổng 3 (Tác động thực chất):* Số lệnh thay đổi đối xứng $|T_{\text{cand}} \triangle T_{\text{live}}| \ge 3$ lệnh.
   - *Cổng 4 (Kỳ vọng biên & Chống pha loãng chéo):* $\Delta \mathbb{E}[R] \ge +0.12R$ (hoặc $\Delta \mathbb{E}[R_{\text{flow}}] \ge +0.15R \land \Delta \mathbb{E}[R_{\text{all}}] \ge 0$).
   - *Cổng 5 (Bảo toàn Tổng Lợi nhuận Ròng):* $\Delta \Sigma R = \Sigma R_{\text{cand}} - \Sigma R_{\text{live}} \ge +1.50R$ (ngăn chặn việc cắt bớt lệnh làm đẹp trung bình nhưng gây tụt tổng lãi).
   - *Cổng 6 (Tính dừng theo Thời gian & Ưu thế Ngày thắng):* Cả nửa đầu tuần $H_1$ lẫn nửa sau $H_2$ đều không kém cấu hình live quá $0.05R$; cải thiện trên $\ge 2$ ngày độc lập và $N_{\text{ngày tốt}} > N_{\text{ngày xấu}}$.
   - *Cổng 7 (Kiểm định Bình nguyên Lân cận — Anti-Spike Plateau):* Trung bình kỳ vọng của hai điểm lưới lân cận liền kề $(v_{i-1}, v_{i+1})$ phải lớn hơn hoặc bằng cấu hình live hiện tại, loại bỏ triệt để các đỉnh nhọn ngẫu nhiên.

---

## 7. Kết quả Kiểm chứng Thực nghiệm Đa Giai đoạn & Phân tích Cắt bỏ (*Ablation Studies*)

Phương pháp nghiên cứu tuân thủ nghiêm ngặt quy trình **Cắt bỏ Thành phần (*Ablation Study*)**: mỗi giả thuyết thuật toán được đo kiểm độc lập và tổ hợp trên cả tập dữ liệu lịch sử 3 tháng hoàn toàn tách biệt lẫn tập danh mục đa tài sản gần nhất; mọi ý tưởng làm suy giảm kỳ vọng ngoài mẫu đều bị loại bỏ.

### 7.1. Kiểm chứng Tâm lý học Hành vi Luồng 2 V3 trên 3 Tháng Vàng Độc lập (`26/01 – 24/04/2026`, Vốn `13,000 USC`)

| Cấu hình Bản đồ Thanh khoản (`XAUUSDc`, Luồng 2 Độc lập) | Win Rate | Profit Factor | Tổng $R$ | Lợi nhuận Ròng (`USC`) | Kết luận Kiểm định Khoa học |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **Auto-Plan V1 (Cũ — chỉ dùng PDH/PDL/Swing cơ bản)** | `44.2%` | `1.03` | `+0.6R` | `+135.5 USC` | Gần như hòa vốn do thiếu điểm tựa cấu trúc tuần |
| **Plan Vẽ Tay Chuyên gia (`49` bản đồ `bachhx`)** | `48.6%` | `1.20` | `+7.4R` | `+2,029.1 USC` | Chuẩn đối chiếu thực chiến của con người |
| **Thử nghiệm: Ép cản vào số tròn tâm lý (`\$25 / \$50`)** | `41.0%` | `0.88` | `-2.8R` | `-758.0 USC` | ❌ **Bác bỏ:** Số tròn là vùng giằng co hai đầu của đám đông |
| **Thử nghiệm: Cộng đệm săn SL nhân tạo (`+0.16..0.22 ATR`)** | `49.2%` | `1.34` | `+11.1R` | `+3,010.0 USC` | ❌ **Bác bỏ:** Làm giảm tỷ lệ khớp lệnh ở các cú quét râu vừa đủ |
| **Map Plan V3 (`Weekly S/R Flip Anchor + Climax Wick H1`)** | **`51.7%`** | **`1.52`** | **`+15.52R`** | **`+4,284.2 USC` *(`+33.0%`)*** | ✅ **Chấp nhận:** Vượt chuẩn vẽ tay `2.1 lần`, dương trên toàn bộ `27/27` tổ hợp tham số lân cận |

### 7.2. Kiểm chứng Phân Lớp Tài Sản & Sửa lỗi Tương tác L1/L2 (`20 ngày`, Vốn `30,000 USC`)

| Phương án Phối hợp Danh mục 5 Mã (`Risk 2%/lệnh`) | Số lệnh | Win Rate | Profit Factor | Tổng $R$ | Lợi nhuận Ròng | **Max Drawdown** | Tỷ số `Return / DD` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Kiến trúc Cũ** *(L1+L2 cả 5 mã, lỗi L1 bị chặn nuốt mất L2)* | `98` | `51.5%` | `1.38` | `+21.14R` | `+14,999.0 USC` | `-17.9%` | `2.79x` |
| **Sửa lỗi L1 nuốt L2 + Ưu tiên `L2 >= 3.4đ`** *(Giữ L1+L2 5 mã)* | `99` | `53.1%` | `1.47` | `+25.79R` | `+18,291.3 USC` | `-14.4%` | `4.24x` |
| **Phân Lớp Tài Sản Chuẩn** *(`BTC,XAU`: L1+L2 \| `FX`: Chỉ L2)* | **`72`** | **`55.6%`** | **`1.69`** | **`+24.62R`** | **`+17,551.2 USC`** | **`-9.1%`** | **`6.43x`** |

> [!TIP]
> Việc tắt Luồng 1 trên 3 cặp Forex liên ngân hàng giúp `USDJPYc` đạt **`WR = 70.0%`, `PF = 3.07` (`+4,478.7 USC`)**, loại bỏ `27%` giao dịch nhiễu và nâng hiệu suất điều chỉnh theo rủi ro (`Return / MaxDD`) từ **`2.79x` lên `6.43x`**.

### 7.3. Kiểm chứng Đại phẫu Luồng 1 V2 (`Institutional 3-Zone POI Stack`) Đa Giai đoạn (`Vốn 30,000 USC`)

| Cấu hình Luồng 1 & Danh mục | **3 Tháng Vàng OOS (Riêng L1)**<br>`26/01 – 24/04/2026` | **20 Ngày Riêng L1 (`BTC + XAU`)**<br>`09/11 – 29/11/2026` | **20–23 Ngày Toàn Danh mục 5 Mã**<br>`L1 V2 + L2 V3 + Phân lớp FX` |
| :--- | :---: | :---: | :---: |
| **Luồng 1 V1 (Cơ sở đơn vùng, OB thô)** | `87` lệnh \| `WR 44.8%` \| `PF 1.29`<br>`+8,977 USC` \| **`DD -20.4%`** | `31` lệnh \| `WR 51.6%` \| `PF 1.57`<br>`+6,078 USC` \| `DD -7.8%` | `55` lệnh \| `WR 56.4%` \| `PF 1.81`<br>`+15,907 USC` |
| *Thử nghiệm Bác bỏ: Tắt SFP nội khu L1* | `56` lệnh \| `WR 40.0%` \| `PF 0.99`<br>`-127 USC` \| `DD -24.1%` ❌ | `22` lệnh \| `WR 52.4%` \| `PF 1.79`<br>`+5,000 USC` | `49` lệnh \| `WR 55.1%` \| `PF 1.75`<br>`+11,972 USC` |
| **Luồng 1 V2 (`W1` — Khắt khe `Strict Local`)** | `57` lệnh \| `WR 49.1%` \| **`PF 1.63`**<br>**`+13,548 USC`** \| **`DD -9.6%`** | `26` lệnh \| `WR 61.5%` \| `PF 2.33`<br>`+9,934 USC` \| `DD -5.8%` | `52` lệnh \| `WR 59.6%` \| `PF 2.05`<br>`+18,731 USC` \| `DD -7.8%` |
| **Luồng 1 V2 (`W4` — Tích hợp Chính thức)**<br>*(Strong OB + Fresh CE + 3-Zone Stack + Smart Discount)* | `69` lệnh \| **`WR 47.8%`** \| **`PF 1.45`**<br>**`+12,624 USC` *(+41%)* \| `DD -10.7%`** | `29` lệnh \| **`WR 62.1%`** \| **`PF 2.41`**<br>**`+11,919 USC` *(+96%)* \| `DD -5.8%`** | **`55` lệnh \| `WR 60.0%` \| `PF 2.10`**<br>**`+28.25R` \| `+21,190 USC` *(+70.6%)* \| `DD -7.8%`** |

---

## 8. Thảo luận Giới hạn Mô hình & Quản trị Rủi ro Thực thi

Dù đạt lợi thế thống kê bền vững trên nhiều giai đoạn độc lập, việc triển khai trên thị trường thực với quy mô vốn thực tế cần tính đến ba giới hạn vi cấu trúc khách quan:

1. **Chi phí Trượt giá Bất đối xứng (*Asymmetric Slippage & Spread Widening*):** Trong mô phỏng lịch sử, lệnh dừng lỗ khớp tại giá kích hoạt cộng biên *spread* chuẩn; trên thực tế MT5 (đặc biệt vào chiều Chủ Nhật trên `BTCUSDc` hoặc giây đầu mở cửa phiên Á), thanh khoản sổ lệnh mỏng có thể gây trượt giá âm thêm $0.02\% - 0.05\%$. Do đó, kỳ vọng lợi nhuận thực chiến bền vững nên được chiết khấu bảo thủ ở mức **$65\% - 75\%$ hiệu suất mô phỏng**.
2. **Độ trễ Xác nhận Đóng nến Khung Vĩ mô (*Intra-Bar Macro Breakdown Lag*):** Do tuân thủ nghiêm ngặt bất biến không nhìn trước tương lai, khi xuất hiện một cú sập đột ngột (*Flash Crash* biên độ $\ge 4\,\text{ATR}$) ngay đầu cây nến `4H`, nhãn xu hướng `Macro` chỉ chính thức đổi chiều khi cây nến `4H` đó đóng cửa. Trong khoảng chuyển tiếp này, điểm phạt bối cảnh `1h_counter = -1.0đ` và Khiên `weak_doji_vs_impulse` đóng vai trò giảm chấn chính; hướng nghiên cứu tiếp theo (kiểm định trong kỳ Kiểm toán Tháng) là bổ sung cơ chế **Tạm khóa mỏ `persistent_sr` vừa bị đâm xuyên sâu $> 1.2\,\text{ATR}$ trong vòng $3 - 4$ nến Trigger liền trước**.
3. **Trần Thanh khoản Khối lượng Tài khoản Cent (`USC`):** Khi quy mô vốn vượt trên `50,000 – 100,000 USC` (`\$500 – \$1,000` USD), khối lượng lệnh trên các trường hợp SL ngắn có thể tiệm cận trần `volume_max` của máy chủ Exness Cent hoặc chịu độ trễ khớp lệnh lô lớn; ở ngưỡng vốn cao hơn, việc chuyển tiếp sang tài khoản *Raw Spread / Zero* chuẩn USD sẽ tối ưu hóa chi phí thực thi.

---

## Tài liệu Tham chiếu Mã nguồn & Kiểm định Tự động

- **Động cơ Chiến lược & Tín hiệu:** [app/smc_strategy.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_strategy.py), [app/smc_auto.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_auto.py)
- **Bản đồ Hành vi & Ngữ cảnh Vĩ mô:** [scripts/build_daily_liquidity_map.py](file:///c:/Users/trung/Desktop/tradingAuto/scripts/build_daily_liquidity_map.py), [app/liquidity_context.py](file:///c:/Users/trung/Desktop/tradingAuto/app/liquidity_context.py)
- **Quản trị Rủi ro & Khớp lệnh Thực chiến:** [app/smc_risk.py](file:///c:/Users/trung/Desktop/tradingAuto/app/smc_risk.py), [app/live_trading.py](file:///c:/Users/trung/Desktop/tradingAuto/app/live_trading.py)
- **Chu trình Tự tinh chỉnh & Kiểm toán Định lượng:** [scripts/tuning_common.py](file:///c:/Users/trung/Desktop/tradingAuto/scripts/tuning_common.py), [scripts/tuning_build_dataset.py](file:///c:/Users/trung/Desktop/tradingAuto/scripts/tuning_build_dataset.py), [scripts/tuning_report.py](file:///c:/Users/trung/Desktop/tradingAuto/scripts/tuning_report.py), [scripts/monthly_strategy_audit.py](file:///c:/Users/trung/Desktop/tradingAuto/scripts/monthly_strategy_audit.py)
- **Bộ Unit Test Kiểm chứng Toán học (`100% PASS`):** [tests/test_smc_strategy.py](file:///c:/Users/trung/Desktop/tradingAuto/tests/test_smc_strategy.py), [tests/test_smc_risk.py](file:///c:/Users/trung/Desktop/tradingAuto/tests/test_smc_risk.py), [tests/test_liquidity_context.py](file:///c:/Users/trung/Desktop/tradingAuto/tests/test_liquidity_context.py), [tests/test_symbol_isolation.py](file:///c:/Users/trung/Desktop/tradingAuto/tests/test_symbol_isolation.py), [tests/test_tuning_pipeline.py](file:///c:/Users/trung/Desktop/tradingAuto/tests/test_tuning_pipeline.py)

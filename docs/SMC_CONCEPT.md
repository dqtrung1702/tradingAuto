# SMC CONCEPT - CƠ SỞ LÝ THUYẾT & MÔ HÌNH TOÁN HỌC SMC ĐA LUỒNG

> **Dự án:** RadarTrading — Hệ thống SMC Định lượng (`Luồng 1 V2 + Luồng 2 V3`).  
> **Mục tiêu:** Trình bày trực quan nguyên lý vi cấu trúc dòng tiền tổ chức, động cơ cấu trúc 4 trạng thái, ngăn xếp `3-Zone Institutional POI Stack` của Luồng 1 V2 và bản đồ thanh khoản hành vi `Map Plan V3` của Luồng 2 V3.  
> **Tài liệu tham chiếu:** [BA.md](BA.md) | [ARCHITECTURE.md](ARCHITECTURE.md) | [OPTIMIZATION.md](OPTIMIZATION.md) | [OPERATION.md](OPERATION.md) | [RadarTrading_Academic_Whitepaper.md](RadarTrading_Academic_Whitepaper.md)

---

## 1. TRIẾT LÝ VI CẤU TRÚC SỔ LỆNH (INSTITUTIONAL ORDER FLOW)

Các tổ chức lớn không thể khớp khối lượng hàng trăm triệu USD bằng lệnh thị trường đơn thuần mà không tự làm trượt giá bất lợi. Dòng tiền lớn luôn để lại **hai dấu chân định lượng cốt lõi** mà RadarTrading khai thác chuyên biệt:

1. **Dấu chân Tiếp diễn Xu hướng (`Luồng 1 V2 — Institutional Imbalance & Order Block`):** Khi tổ chức đẩy giá phá vỡ cấu trúc bằng xung lực lớn, một phần lệnh chờ giới hạn (*Unfilled Limit Orders*) còn sót lại tại vùng khởi phát. Khi giá điều chỉnh quay về vùng chiết khấu này và xuất hiện phản ứng hấp thụ mới, sóng chính tiếp diễn.
2. **Dấu chân Săn Thanh khoản Đảo chiều / Tiếp diễn (`Luồng 2 V3 — Behavioral Liquidity Sweep`):** Tổ chức đẩy giá chọc xuyên qua các mốc đỉnh/đáy phiên, ngày, tuần hoặc điểm tựa tâm lý để kích hoạt hàng loạt lệnh cắt lỗ (*Stop-Loss*) và lệnh chờ phá vỡ (*Breakout Stops*) của đám đông, hấp thụ toàn bộ thanh khoản đối ứng rồi đóng nến rút râu ngược lại (`Swing Failure Pattern — SFP`).

---

## 2. ĐỘNG CƠ XÁC ĐỊNH XU HƯỚNG VĨ MÔ 4 TRƯỜNG HỢP (`4-CASE MACRO ENGINE`)

Trên khung `Macro_TF` (`4h` cho `BTC B1..B6 / XAU X1,X3..X5,X7,X8 / GBP G1..G2 / EUR E1..E3 / JPY J1`, `45min` cho `XAU X6`, `1h` cho `XAU X2 / BTC B7 / USTEC T1 / USOIL O1..O2`), hàm `determine_structure_bias()` phân tích 2 đỉnh xoay ($H_1, H_2$) và 2 đáy xoay ($L_1, L_2$) đã xác nhận gần nhất (`confirmed_swings`, `0%` nhìn trước tương lai):

| Trường hợp Hình học | Điều kiện Đỉnh / Đáy | Quy tắc Xử lý & Chuyển pha `ChoCH` |
| :--- | :---: | :--- |
| **1. Xu hướng Tăng (`Uptrend`)** | $H_2 > H_1 \;\land\; L_2 > L_1$ | Bias = **`BUY`**. Nếu nến hiện tại đóng xuyên xuống dưới $L_2$ ($C_t < L_2$) ➔ Đảo chiều tức thì sang **`SELL`** (`Bearish ChoCH`). |
| **2. Xu hướng Giảm (`Downtrend`)** | $H_2 < H_1 \;\land\; L_2 < L_1$ | Bias = **`SELL`**. Nếu nến hiện tại đóng vượt lên trên $H_2$ ($C_t > H_2$) ➔ Đảo chiều tức thì sang **`BUY`** (`Bullish ChoCH`). |
| **3. Tam giác Nén (`Compression`)** | $H_2 < H_1 \;\land\; L_2 > L_1$ | Giá bị ép hẹp biên độ ➔ Trả về **`None` (Đứng ngoài chống Whipsaw)** cho đến khi có nến đóng bứt phá hẳn qua $H_2$ hoặc $L_2$. |
| **4. Loa kèn Mở rộng (`Broadening`)** | $H_2 > H_1 \;\land\; L_2 < L_1$ | Nếu nến đóng vượt biên thì theo chiều phá vỡ; nếu nằm trong biên thì bám theo cực trị vừa hình thành gần nhất. |

---

## 3. LUỒNG 1 V2: NGĂN XẾP ĐA VÙNG TỔ CHỨC (`3-ZONE INSTITUTIONAL POI STACK`)

Kích hoạt trên nhóm tài sản sử dụng Luồng 1 (`BTCUSDc B1`, `XAUUSDc X1`, `GBPUSDc G1`, `USDJPYc J1`), triển khai tại `find_institutional_pois()` và `_advance_setup()`:

```mermaid
flowchart LR
    A["Khung Setup (1h)"] --> B["Lọc Strong OB (>=1.05 ATR hoặc có FVG) & Fresh FVG"]
    B --> C["Kiểm tra Độ tươi (Chạm <= 2 lần, chưa đóng thủng biên xa)"]
    C --> D["Ngăn xếp 3-Zone Stack (2 Decisional + 1 Extreme Origin)"]
    D --> E["Retest (Dung sai thở 0.35 ATR) & Chống đuổi giá (Chase <= 3.5 ATR; X1 <= 2.5 ATR)"]
    E --> F["Trigger (5m / 15m / 30m): MSS Displacement (<= 1.65 ATR)"]
```

### Các Quy Tắc Lọc Chống Nhiễu & Chống Overfit Của Luồng 1 V2:
1. **Khối lệnh Tổ chức Có Xung lực (`Strong Institutional OB`):** Cây nến ngược màu cuối cùng trước nhịp phá đỉnh/đáy chỉ được công nhận nếu sóng phá vỡ có thân nến $\ge 1.05 \times \text{ATR}_{14}$ **hoặc** để lại khoảng trống mất cân bằng `FVG` $\ge 0.10 \times \text{ATR}_{14}$.
2. **Độ Tươi Cân Bằng (`De-Overfit Freshness`):** Giữ các vùng chưa bị đóng nến xuyên thủng biên bảo vệ và có số lần chạm rời rạc trước đó $\le 2$ (`L1_MAX_PRIOR_TOUCHES = 2`), không xóa oan các vùng cầu/cung mạnh vừa chạm nhẹ trung điểm `50% CE`.
3. **Đón Sóng Hồi Chiết Khấu (`Smart Discount Pullback`):** Khi khung Setup đang điều chỉnh ngược chiều khung Macro, hệ thống không xóa trắng trạng thái chờ mà lọc giữ các vùng nằm sâu ở nửa chiết khấu ($\le 55\%$ biên độ `45` nến cho `BUY`, $\ge 45\%$ cho `SELL`).
4. **Dung sai Thở Khi Retest (`0.35 × ATR_trig`):** Khi giá đang thử thách vùng cản khung lớn (`45m / 1h`), nến khung nhỏ chỉ làm hủy vùng nếu đóng xuyên qua biên xa quá `0.35 × ATR_trig`, tránh tự xóa mất kèo đẹp ngay nhịp quét râu biên vùng.
5. **Chốt chặn Chống Mua/Bán Đuổi (`Max Chase Guard`):** Tự hủy vùng `retest` nếu giá đã chạy xa `> 4.5 × ATR_trig` mà không cho điểm vào; chỉ cho phép khớp lệnh khi giá đóng nến xác nhận cách mép vùng $\le 3.5 \times \text{ATR}_{\text{trig}}$.
6. **Xác nhận Chuẩn Hóa trên Khung Trigger (`L1_ALLOW_SFP_WITHOUT_MSS = False`):**
   - Bắt buộc xác nhận bằng **`MSS Displacement`** (nến đóng phá qua đỉnh/đáy swing cục bộ cùng chiều kèm thân nến $\ge \text{displacement\_mult} \times \text{ATR}_{14}$ và $\le 1.65 \times \text{ATR}_{14}$); đã khóa nhánh `Intra-POI SFP` không có MSS để chống bắt râu mỏng ngược lực.
   - Trên **`XAUUSDc`, `GBPUSDc` & `USDJPYc`**, Luồng 1 chỉ lấy `Strong OB` (`l1_ob_only = True`); trên **`BTCUSDc` & `USDJPYc`**, Luồng 1 bắt buộc khung Setup đồng thuận khung Macro (`l1_align_setup = True`).
   - Khi vùng POI dày $> 1.5 \times \text{ATR}_{\text{trig}}$, điểm neo bảo vệ SL tự động co về trung điểm **`50% Consequent Encroachment (CE)`** để không đội SL ra ngoài biên xa.

---

## 4. LUỒNG 2 V3: BẢN ĐỒ THANH KHOẢN HÀNH VI (`BEHAVIORAL LIQUIDITY MAP V3`)

Chạy trên nhóm luồng SFP (`XAU X5`, `XAU X6`, `EUR E1`), nhóm Phá mỏ / Đổi vai (`X2, X3, B6, B7, O2, E2, E3, G2`) và cấp cản/khiên cho toàn bộ 7 mã theo hồ sơ chuyên biệt [`app/configs/plan_profiles.py`](../app/configs/plan_profiles.py):

### 4.1 Hệ thống Mỏ Thanh khoản Đa Tầng & Sự Khác Biệt Giữa Điểm Tựa Tuần vs Điểm Tựa Ngày

| Nhóm Mỏ Thanh Khoản | Điểm Cơ Sở ($S_{\text{base}}$) | Cơ Chế Vòng Đời & Ý Nghĩa Tâm Lý Học Hành Vi |
| :--- | :---: | :--- |
| **`🎯 Điểm Tựa Tuần` (`weekly_sr_anchor`)** | **`3.65 – 3.95đ`** | Neo trước `00:00 UTC` Thứ Hai quanh trục cân bằng `10 ngày D1`. **`persistent_sr = True`**: khối lượng tổ chức dày nên khi bị phá qua sẽ **đổi vai Hỗ trợ ↔ Kháng cự (`S/R Flip`)** suốt cả tuần. |
| **`💥 Râu Thanh Lý H1` (`climax_high/low`)** | **`3.75đ`** | Nến H1 giãn biên cực đại ($\ge 1.9\,\text{ATR}_{\text{H1}}$) kèm râu từ chối $\ge 42\%$ toàn nến — dấu chân hấp thụ thanh lý *Margin Call*. |
| **`🎯 Điểm Tựa Ngày` (`daily_sr_anchor`)** | **`3.25 – 3.45đ`** | Thu phóng tỷ lệ `1:5` từ Điểm Tựa Tuần quanh trục `48h H1`, chỉ bật trên **`XAUUSDc` (`45min`)** & **`BTCUSDc` (`1h`)**. **`persistent_sr = False`**: mỏng hơn cấp tuần nên **tự hủy tức thì (`Intact`)** ngay khi bị nến đóng xuyên thủng! |
| **`PMH/PML`, `PWH/PWL`, `D1 Swing/OB/FVG`, `PDH/PDL`** | **`3.00 – 3.40đ`** | Các mốc tham chiếu tổ chức tháng/tuần/ngày trước; tự động vô hiệu hóa ngay khi bị đóng nến xuyên thủng. |
| **Phiên Tổ chức (`Tokyo / London / NY / US ETF`)** | **`2.90 – 3.20đ`** | Trọng số cá nhân hóa theo từng mã: `Tokyo 3.15đ` cho `USDJPYc`, `London 3.10đ` cho `GBPUSDc/EURUSDc`, `US ETF 3.20đ` cho `BTCUSDc`, `COMEX NY 3.10đ` cho `XAUUSDc`. |
| **Cụm Đỉnh/Đáy Bằng Nhau (`Macro/Setup EQH-EQL`)** | **`3.20đ`** | Hai hay nhiều đỉnh/đáy bằng nhau trong dung sai `eqh_tolerance_atr × ATR_TF` tạo "nam châm" hút giá đi săn dừng lỗ. |

### 4.2 Công thức Chấm Điểm Hợp Lưu Động & Điều Kiện Nến Quét SFP
Điểm hiệu dụng của mỗi mỏ `major` được tính khách quan tại thời điểm đóng nến Trigger:
$$S_{\text{eff}} = S_{\text{base}} + 0.5\,\mathbb{I}_{\text{cluster}} + \begin{cases}+1.0 & \text{Setup đồng pha Macro} \\ -1.0 & \text{Setup ngược pha Macro} \\ 0 & \text{trung tính}\end{cases} + 0.5\,\mathbb{I}_{\text{thân thuận chiều}} + 0.3\,\mathbb{I}_{\text{Discount/Premium}}$$

Tín hiệu **Luồng 2** kích hoạt khi đồng thời thỏa mãn:
1. $S_{\text{eff}} \ge S_{\min}(\text{symbol}, t, P_t)$ — với $S_{\min} = 2.5\text{đ}$ trên `EUR L2` ngày thường, **`3.0đ` trên `XAU L2 / XAU L8` (kèm bỏ `HTF Swing`) và `BTCUSDc` cuối tuần**, `3.05–3.25đ` trong `Avoid Zone`, `3.50đ` vào ngày nghỉ lễ ngân hàng.
2. Râu nến đâm qua mức giá mỏ thanh khoản rồi **đóng cửa rút ngược vào trong** với độ xuyên $0 < \text{Penetration} \le \text{max\_penetration\_atr} \times \text{ATR}_{14}$.
3. Tỷ lệ râu từ chối đạt $\text{Wick}/\text{Body} \ge \text{min\_wick\_body\_ratio}$ **hoặc** chiếm $\ge 35\%$ tổng chiều dài cây nến.

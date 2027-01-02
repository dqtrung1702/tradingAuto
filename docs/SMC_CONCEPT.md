# SMC CONCEPT - CƠ SỞ LÝ THUYẾT & MÔ HÌNH TOÁN HỌC SMC ĐA LUỒNG

> **Dự án:** RadarTrading — Hệ thống SMC & ICT Định lượng Đa Luồng (`34 Luồng / 7 Mã`).  
> **Mục tiêu:** Trình bày trực quan nguyên lý vi cấu trúc dòng tiền tổ chức, động cơ cấu trúc 4 trạng thái, ngăn xếp `3-Zone Institutional POI Stack`, bản đồ thanh khoản hành vi `Map Plan V3`, ngữ cảnh `MarketContext` 7 yếu tố, `Tiered Clear-Path DOL TP` và bộ mô hình chuyên biệt (`ICT Unicorn`, `2022 ICT Model`, `ICT Silver Bullet`, `ICT OTE + POI Confluence`, `Breaker`, `Liq Breakout / S-R Flip`, `V-Reversal`, `Swing-Sweep RSI Div`, `EMA21 Pullback`, `Range Breakout & Mean Reversion`).  
> **Tài liệu tham chiếu:** [BA.md](BA.md) | [ARCHITECTURE.md](ARCHITECTURE.md) | [OPTIMIZATION.md](OPTIMIZATION.md) | [OPERATION.md](OPERATION.md)

---

## 1. TRIẾT LÝ VI CẤU TRÚC SỔ LỆNH (INSTITUTIONAL ORDER FLOW)

Các tổ chức lớn không thể khớp khối lượng hàng trăm triệu USD bằng lệnh thị trường đơn thuần mà không tự làm trượt giá bất lợi. Dòng tiền lớn luôn để lại **hai dấu chân định lượng cốt lõi** mà RadarTrading khai thác chuyên biệt:

1. **Dấu chân Tiếp diễn Xu hướng (`Luồng 1 V2 — Institutional Imbalance & Order Block`):** Khi tổ chức đẩy giá phá vỡ cấu trúc bằng xung lực lớn, một phần lệnh chờ giới hạn (*Unfilled Limit Orders*) còn sót lại tại vùng khởi phát. Khi giá điều chỉnh quay về vùng chiết khấu này và xuất hiện phản ứng hấp thụ mới, sóng chính tiếp diễn.
2. **Dấu chân Săn Thanh khoản Đảo chiều / Tiếp diễn (`Luồng 2 V3 — Behavioral Liquidity Sweep`):** Tổ chức đẩy giá chọc xuyên qua các mốc đỉnh/đáy phiên, ngày, tuần hoặc điểm tựa tâm lý để kích hoạt hàng loạt lệnh cắt lỗ (*Stop-Loss*) và lệnh chờ phá vỡ (*Breakout Stops*) của đám đông, hấp thụ toàn bộ thanh khoản đối ứng rồi đóng nến rút râu ngược lại (`Swing Failure Pattern — SFP`).

---

## 2. ĐỘNG CƠ XÁC ĐỊNH XU HƯỚNG VĨ MÔ 4 TRƯỜNG HỢP (`4-CASE MACRO ENGINE`)

Trên khung `Macro_TF` (`4h` cho `BTC B1, B2, B4..B6, B9, B10 / XAU X1, X3..X5, X7..X9, X11 / GBP G1, G4 / EUR E1..E3 / JPY J1`, `2h` cho `GBP G2`, `45min` cho `XAU X6, X10`, `1h` cho `XAU X2 / BTC B3, B7, B8, B11, B12 / USTEC T1 / USOIL O1..O3`), hàm `determine_structure_bias()` phân tích 2 đỉnh xoay ($H_1, H_2$) và 2 đáy xoay ($L_1, L_2$) đã xác nhận gần nhất (`confirmed_swings`, `0%` nhìn trước tương lai, từ chối mọi cửa sổ chứa `NaN / ±Inf`):

| Trường hợp Hình học | Điều kiện Đỉnh / Đáy | Quy tắc Xử lý & Chuyển pha `ChoCH` |
| :--- | :---: | :--- |
| **1. Xu hướng Tăng (`Uptrend`)** | $H_2 > H_1 \;\land\; L_2 > L_1$ | Bias = **`BUY`**. Nếu nến hiện tại đóng xuyên xuống dưới $L_2$ ($C_t < L_2$) ➔ Đảo chiều tức thì sang **`SELL`** (`Bearish ChoCH`). |
| **2. Xu hướng Giảm (`Downtrend`)** | $H_2 < H_1 \;\land\; L_2 < L_1$ | Bias = **`SELL`**. Nếu nến hiện tại đóng vượt lên trên $H_2$ ($C_t > H_2$) ➔ Đảo chiều tức thì sang **`BUY`** (`Bullish ChoCH`). |
| **3. Tam giác Nén (`Compression`)** | $H_2 < H_1 \;\land\; L_2 > L_1$ | Giá bị ép hẹp biên độ ➔ Trả về **`None` (Đứng ngoài chống Whipsaw)** cho đến khi có nến đóng bứt phá hẳn qua $H_2$ hoặc $L_2$. |
| **4. Loa kèn Mở rộng (`Broadening`)** | $H_2 > H_1 \;\land\; L_2 < L_1$ | Nếu nến đóng vượt biên thì theo chiều phá vỡ; nếu nằm trong biên thì bám theo cực trị vừa hình thành gần nhất. |

---

## 3. LUỒNG 1 V2: NGĂN XẾP ĐA VÙNG TỔ CHỨC (`3-ZONE INSTITUTIONAL POI STACK`)

Kích hoạt trên nhóm tài sản sử dụng Luồng 1 (`BTCUSDc B1`, `XAUUSDc X1`, `GBPUSDc G1`), triển khai tại `find_institutional_pois()` và `_advance_setup()`:

```mermaid
flowchart LR
    A["Khung Setup (1h)"] --> B["Lọc Strong OB (>=1.05 ATR hoặc có FVG) & Fresh FVG"]
    B --> C["Kiểm tra Độ tươi (Chạm <= 2 lần, chưa đóng thủng biên xa)"]
    C --> D["Ngăn xếp 3-Zone Stack (2 Decisional + 1 Extreme Origin)"]
    D --> E["Retest (Dung sai thở 0.35 ATR) & Chống đuổi giá (Chase <= 3.5 ATR; X1 <= 2.0 ATR; G1 <= 1.75 ATR)"]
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
   - Trên **`XAUUSDc` & `GBPUSDc`**, Luồng 1 chỉ lấy `Strong OB` (`l1_ob_only = True`); trên **`BTCUSDc` & `XAUUSDc`**, Luồng 1 bắt buộc khung Setup đồng thuận khung Macro (`l1_align_setup = True`). Trên **`BTCUSDc` & `GBPUSDc`**, bật `l1_trigger_invalidation = True`.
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
1. $S_{\text{eff}} \ge S_{\min}(\text{symbol}, t, P_t)$ — với $S_{\min} = 2.5\text{đ}$ trên `EUR E1` ngày thường, **`3.0đ` trên `XAU X5 / XAU X6` (kèm bỏ `HTF Swing`) và `BTCUSDc` cuối tuần**, `3.05–3.25đ` trong `Avoid Zone`, `3.50đ` vào ngày nghỉ lễ ngân hàng.
2. Râu nến đâm qua mức giá mỏ thanh khoản rồi **đóng cửa rút ngược vào trong** với độ xuyên $0 < \text{Penetration} \le \text{max\_penetration\_atr} \times \text{ATR}_{14}$.
3. Tỷ lệ râu từ chối đạt $\text{Wick}/\text{Body} \ge \text{min\_wick\_body\_ratio}$ **hoặc** chiếm $\ge 35\%$ tổng chiều dài cây nến.

---

## 5. MÔ HÌNH NGỮ CẢNH 7 YẾU TỐ (`MARKET CONTEXT`) & CỔNG LỌC `evaluate_flow_context_gate`

Triển khai dùng chung tại `app/smc_strategy.py` (`analyze_market_context`, `evaluate_flow_context_gate`) và đồng bộ 1:1 giữa `app/smc_auto.py` (Luồng 2), `app/experimental_flows.py` (`_execute_entry`) và `scripts/backtest_live_parity.py` (`_passes_market_context_gate`):

1. **Điểm khởi đầu xu hướng (`TrendOrigin`):** Truy vết tối đa `320` nến `Macro_TF` (`swing_left >= 3`) để tìm cú **Body Close ChOCH/BOS** khởi phát `macro_bias`, neo `origin_price` tại cực trị khởi đầu, đếm số nhịp sóng (`leg_count`), đo khoảng cách `dist_from_origin_atr` và phân biệt râu quét (`origin_swept`) với phá thân nến vô hiệu hóa.
2. **Giai đoạn xu hướng (`TrendPhase`):** Phân loại thành 4 pha dựa trên `leg_count`, `ema21_stretch_atr` và phân kỳ RSI(14) `Macro_TF`:
   - `ACCUMULATION_COMPRESSION` (`macro_bias is None` hoặc nằm trong hộp tích lũy với `leg_count == 0`)
   - `INITIATION` (`leg_count <= 2` và `|stretch| <= 1.5 ATR`)
   - `EXPANSION` (xu hướng mở rộng bình thường)
   - `EXHAUSTION_DISTRIBUTION` (`leg_count >= 3` kèm `>= 2` dấu hiệu cạn lực)
3. **Cấp độ vùng tích lũy lớn nhất & Khớp thời gian (`LargestAccumulationContext`):** Quét hộp tích lũy chặt (`min_bars = 14`, `max_box_atr = 2.2`, `std(close) > 0`) trên `macro_tf` và `setup_tf`, xếp hạng theo thời lượng thực tế (`duration_minutes`), theo dõi trạng thái `ACTIVE` / `BROKEN_UP` / `BROKEN_DOWN` và cửa sổ hiệu lực Wyckoff `effect_window_mins = clamp(0.5 × duration, 4 × tf, 2.0 × duration)`.

### 4 Quy Tắc Lọc Pareto Trong `evaluate_flow_context_gate`:
- **`range_mean_reversion`:** Chặn khi đã có `>= 1` nhịp BOS xu hướng (`leg_count >= 1`).
- **`range_breakout` & `liq_breakout`:** Chỉ cho phép khi `0 <= ema21_stretch_atr < 2.5 ATR` (tránh đánh đuổi cuối pha hoặc ngược EMA21 Macro).
- **`sfp_sweep`, `v_reversal_breakout`, `swing_sweep_div`:** Chặn khi giá đang nằm trong hộp tích lũy chặt `ACTIVE` hoặc đánh **cùng chiều** hộp vừa phá vỡ trong `effect_window_mins`.
- **`ema_pullback`, `range_breakout`, `liq_breakout`:** Chặn khi đánh **ngược chiều** hộp tích lũy chặt vừa phá vỡ trong `effect_window_mins`.

---

## 6. MÔ HÌNH ICT CHUYÊN BIỆT (`ICT UNICORN`, `2022 ICT MODEL`, `SILVER BULLET` & `OTE CONFLUENCE`)

Triển khai tại `app/smc_strategy.py` (`find_unicorn_zones`, `find_ict_2022_zones`, `find_silver_bullet_zones`, `find_ote_confluence_zones`) cho các luồng `X9` (`XAU Unicorn`), `X10` (`XAU 2022 ICT Model`), `X11` (`XAU ICT Silver Bullet`), `B11` (`BTC Unicorn`) và `B12` (`BTC ICT OTE + POI Confluence`):

1. **`ICT Unicorn` (`find_unicorn_zones` — `X9` trên `5m/1h/4h`, `B11` trên `3m/9m/1h`):** Hợp lưu kép giữa **Breaker Block** (`find_breaker_blocks`, tức Order Block ngược chiều đã bị nến đóng cửa phá vỡ đảo vai) và **Fair Value Gap** (`find_fvgs`) giao thoa cùng chiều. Khi độ rộng phần giao thoa $\ge \text{min\_overlap\_atr} \times \text{ATR}_{14}$ (`0.15 ATR`), vùng POI được thu hẹp về chính phần giao thoa; ngược lại giữ biên Breaker gốc. Mốc `formed_at = max(br.formed_at, fvg.formed_at)` đảm bảo `0%` look-ahead.
2. **`2022 ICT Model` (`find_ict_2022_zones` — `X10`):** Kết hợp **Quét thanh khoản khung Setup `9min` (đồng thuận cấu trúc Macro `45min`, `align_setup_bias=True`)** (đỉnh/đáy `confirmed_swings` với `swing_left=3`) với **xác nhận đóng nến reclaim** trên khung Trigger `3min` (Acceptance: `close > target_lvl` cho `BUY` và `close < target_lvl` cho `SELL` sau khi râu đã quét qua `target_lvl` trong `lookback_bars=10`), đi kèm **FVG mới hình thành** trong cửa sổ `max_fvg_age_bars=6` nến gần nhất.
3. **`ICT Silver Bullet` (`find_silver_bullet_zones` — `X11` trên `5m/1h/4h`):** Giới hạn trong 2 cửa sổ mở cửa thanh khoản tổ chức 90 phút theo giờ `America/New_York` (tự động xử lý DST: London Open `03:00–04:30 NY` và NY AM/COMEX Open `09:30–11:00 NY`, tối đa 1 lệnh/cửa sổ). Yêu cầu râu nến quét biên phiên trước (Asia/London) hoặc `1h` Swing rồi đóng nến thu hồi kèm `MSS Displacement FVG` (`disp_mult=0.45`, `RR=1.6`).
4. **`ICT OTE + POI Confluence` (`find_ote_confluence_zones` — `B12` trên `5m/15m/1h`):** Xác nhận sóng đẩy BOS có thân nến đóng phá đỉnh/đáy với biên độ $\ge 1.8 \times \text{ATR}_{14}$ (chưa bị đóng nến phá gốc sóng) đồng thuận `15m == 1h`, lọc dải chiết khấu sâu `OTE [0.618–0.79]` giao cắt với `Order Block / FVG / iFVG` nguyên vẹn, kích hoạt khi `5m` xuất hiện `MSS Displacement` (`disp_mult=0.42`, `RR=1.6`).

---

## 7. HỆ PHÂN LOẠI CÁC MÔ HÌNH CHUYÊN BIỆT CÒN LẠI TRONG 34 LUỒNG

- **`breaker_ob` (`X4, B3, G4, O3`):** Order Block thất bại đã bị thân nến đóng xuyên phá dứt khoát và đổi vai thành vùng cản/hỗ trợ đảo chiều tiếp diễn khi giá retest.
- **`liq_breakout` (`X2, B6, G2, E2, O2`) & `liq_flip_retest` (`X3, B7, E3`):** Khai thác *Acceptance* khi thân nến xung lực đóng vượt qua mỏ thanh khoản lớn (kèm khiên `htf_bias_tf` chống *Liquidity Run* ngược khung lớn) hoặc đón nhịp hồi *S/R Flip* sau khi phá mỏ.
- **`ema_pullback` (`X7, B2`) & `range_breakout` (`X8, B9`):** Bắt nhịp hồi chạm `EMA21 > EMA50` đồng thuận `Setup == Macro`, hoặc bứt phá hộp tích lũy `20` nến có `MarketContext` kiểm soát độ giãn `EMA21 < 2.5 ATR`.
- **`v_reversal_breakout` (`B4, O1`) & `swing_sweep_div` (`B5, T1`):** Đón đảo chiều chữ V khi `Setup` đã bẻ cấu trúc ngược `Macro` đang giãn quá đà (`>= 1.0 ATR`), hoặc quét râu cực trị Swing kèm phân kỳ Wilder RSI(14) có nhịp hạ nhiệt `mid_cool >= 6.0`.
- **`range_mean_reversion` (`B10, J1`):** Giao dịch hồi quy về trung bình biên Bollinger/EMA trong thị trường đi ngang (`max_macro_adx <= 25`, `max_setup_adx <= 32`, chặn tự động khi `TrendOrigin.leg_count >= 1`, kèm lọc đồng thuận `D1 ADX`).

---

## 8. ĐỊNH GIÁ ĐỘC LẬP `SL ⊥ TP ➔ R:R GATE` & `TIERED CLEAR-PATH DOL TP` (`select_tiered_clear_path_dol_target`)

Triển khai dùng chung 1:1 tại `app/liquidity_context.py`, `app/experimental_flows.py`, `scripts/backtest_live_parity.py` và `scripts/tuning_build_dataset.py` khi luồng bật `tp_mode = "tiered_clear_path_dol"` (đang áp dụng trên 7 luồng vượt kiểm chứng kép `45d & 90d` + Plateau 5 điểm: `X2, X7, X10, X11, B2, B4, B6`):

1. **Tách rời biến nhân quả `SL ⊥ TP`:** SL vẫn được xác định độc lập từ cấu trúc vô hiệu hóa (`legacy_clamped` Pareto-optimal envelope, không co ép hay nới phình SL để làm đẹp R:R), từ đó cố định mẫu số rủi ro $\text{Risk} = |\text{Entry} - \text{SL}|$.
2. **Quét Đường Thông Thoáng Đa Tầng (`Clear-Path Multi-TF Draw on Liquidity`):** Thu thập nhân quả (`0%` look-ahead, loại bỏ mỏ đã bị râu nến kích hoạt quét qua) các mỏ thanh khoản đối ứng từ `find_liquidity_pools`, `50% CE` của `Setup FVG` chưa lấp, `Setup EMA21` (cho `range_mean_reversion`), và biên gần của `1H / 4H Unbroken Opposing Order Block` (`find_unbroken_order_blocks`), gom cụm hợp lưu trong `0.15 × ATR_trig`.
3. **Khiên Tường Cứng & Bắt Nhịp Hai Chiều (`Inward Front-Run` / `Outward Magnet Snap`):**
   - **Fail-Closed Hard Wall Gate:** Từ chối mở lệnh nếu tường vĩ mô `PMH/PML` hoặc `4H Unbroken Opposing OB` (miễn trừ họ phá vỡ/OTE `liq_breakout, range_breakout, v_reversal_breakout, ote_confluence`) nằm sát hơn `hard_wall_min_rr = 0.85R` sau khi trừ đệm `spread + slippage + 0.15 × ATR_trig`.
   - **Inward Front-Run:** Chỉ kéo TP vào gần hơn `ref_rew` khi gặp cản lớn hoặc mỏ hợp lưu cao (`score >= 2.50`), bỏ qua gợn sóng nhỏ `< 2.50đ` trên khung Trigger để không bóp nghẹt lợi nhuận.
   - **Outward Magnet Snap:** Cho phép vươn TP đón trước nam châm thanh khoản (`score >= 2.00`, trừ đệm `spread + slippage + 0.11 × ATR_trig`) trong dải `[ref_rew .. min(1.90R, primary_rr + 0.28R)]` (tối đa `1.25 × tp_ceiling` và luôn dừng trước cản lớn gần nhất), khắc phục triệt để lỗi TP lơ lửng giữa không trung mà không làm trễ ngưỡng chốt `50%` tại `85% TP`.
4. **Cổng R:R Độc Lập Sau Làm Tròn Tick (`Independent R:R Gate`):** Sau khi chuẩn hóa `trade_tick_size`, chỉ duyệt lệnh đạt $\text{RR}_{\text{eff}} = |\text{TP} - \text{Entry}| / |\text{Entry} - \text{SL}| \ge \text{min\_effective\_rr}$ (`1.22R`).

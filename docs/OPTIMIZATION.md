# OPTIMIZATION - HƯỚNG DẪN TỐI ƯU HÓA HỒ SƠ TỪNG MÃ & PIPELINE 7 CỔNG CHỐNG OVERFIT

> **Dự án:** RadarTrading — Hệ thống Đa Luồng SMC Hybrid (`v3.6` — 13 Luồng Live).  
> **Mục tiêu:** Đặc tả bộ hồ sơ tham số chuyên biệt từng mã (`app/configs/`, `configs/experimental_flows_config.json` cho XAU & `configs/btc_flows_config.json` cho BTC), định luật co giãn SL/TP theo ATR động & vi cấu trúc khung nhỏ, bộ lọc chống nhiễu thực chiến và quy trình tự tinh chỉnh cuốn chiếu 14 ngày không-overfit (`Builder v18`).  
> **Tài liệu tham chiếu:** [BA.md](BA.md) | [ARCHITECTURE.md](ARCHITECTURE.md) | [SMC_CONCEPT.md](SMC_CONCEPT.md) | [OPERATION.md](OPERATION.md) | [RadarTrading_Academic_Whitepaper.md](RadarTrading_Academic_Whitepaper.md)

---

## 1. HỒ SƠ CHUYÊN BIỆT HÓA CHO TỪNG MÃ TRONG ĐỘI HÌNH 5 MÃ (`app/configs/`)

Mỗi mã giao dịch có vi cấu trúc sổ lệnh, phiên thanh khoản chính và độ nhiễu râu nến hoàn toàn khác nhau. Toàn bộ thông số dưới đây được tách bạch tại [`symbol_profiles.py`](../app/configs/symbol_profiles.py), [`plan_profiles.py`](../app/configs/plan_profiles.py) và [`risk_profiles.py`](../app/configs/risk_profiles.py):

### 1.1 Bảng Hồ Sơ Chiến Lược & Bản Đồ Thanh Khoản Từng Mã

| Mã | Bộ Khung Chuẩn | Luồng Chạy | Khung Swings & Dealing Range | Điểm Tựa Ngày | Trọng Số Phiên Á / Âu / Mỹ | Ngưỡng Lọc `L2` | Ghi Chú Kiểm Chứng Định Lượng |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **`BTCUSDc`** | **`B1: 5m/1h/4h`<br>`B2: 5m/15m/4h`** | **`5 Luồng Live`**<br>(`B1, B2, B3, B4, B5`) | `4h` Swings • DR `4h / 1h` | **Bật (`1h`)** | `2.90 / 3.00 / 3.20 (US ETF)` | **`2.50đ`** *(T7–CN: `3.00đ`)* | `B1` (`SL [420..1000], +23.46R`) & `B2` (`SL [320..800], +21.47R`) đồng pha Setup/Macro; 3 luồng BTC riêng `B3 EMA21 (+20.60R)`, `B4 Breaker (+11.28R)`, `B5 Disp FVG (+11.53R)`. |
| **`XAUUSDc`** | **`L1: 9m/45m/3h`<br>`L2: 15m/1h/4h`** | **`8 Luồng Live`**<br>(`L1, L2, L4, L5, L7, L8, L9, L10`) | **`3h` Swings • DR `3h / 45min`** | **Bật (`45min`)** | `2.95 / 3.05 / 3.10 (COMEX)` | **`3.00đ`** *(Bỏ HTF Swing)* | `L1` chỉ lấy Strong OB; `L8 (3m/9m/45m)` tách riêng dải `SL [12..25], TP [20..40], RR=1.8` chống quét râu phụ (`+20.94R`). |
| **`GBPUSDc`** | **`15m / 1h / 4h`** | `L1 + L2` | `4h` Swings • DR `4h / 1h` | Tắt | `2.95 / 3.10 (London) / 3.05` | **`2.50đ`** | `L1` chỉ lấy Strong OB (`l1_ob_only=True`). |
| **`EURUSDc`** | **`15m / 1h / 4h`** | **Chỉ `L2`** | `4h` Swings • DR `4h / 1h` | Tắt | `2.95 / 3.10 (London) / 3.05` | **`2.50đ`** | Tắt L1 chủ đích loại bỏ bẫy cấu trúc liên ngân hàng. |
| **`USDJPYc`** | **`5m / 15m / 1h`** | **Chỉ `L2`** | **`1h` Swings • DR `1h / 15min`** | Tắt | **`3.15 (Tokyo)`** `/ 3.00 / 3.10` | **`2.50đ`** | Đồng bộ Plan `1h/15m` + Tokyo `3.15đ` trên khung Scalp `5m`. |

---

### 1.2 Bảng Sàn / Trần Dừng Lỗ (SL), Chốt Lời (TP) & Hòa Vốn (`SymbolRiskProfile` + Trần ATR Động)

Hệ thống kết hợp quy đổi khung Trigger ($\gamma_{\text{SL}}, \gamma_{\text{TP}}$), **Trần SL Động theo ATR (`MAX_SL_ATR_L1 = 2.2`, `MAX_SL_ATR_L2 = 1.8`)** và **Neo `50% CE` cho vùng dày (`> 1.5 × ATR_trig`)**:

| Mã Giao Dịch | Sàn SL Tuyệt Đối (`abs_min_dist`) | Sàn SL Động Chuẩn (`min_dist` / `ATR mult`) | Trần SL Chuẩn (`max_dist × γ_SL`) | Dải Chốt Lời Chuẩn (`[tp_floor, tp_ceiling] × γ_TP`) | Đệm Hòa Vốn (`be_offset`) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`BTCUSDc` *(Cơ sở 15m)*** | `160.0` giá | `min(280.0, 0.85 × ATR)` | `800.0 × γ_SL` | `[450.0, 1250.0] × γ_TP` | `25.0` giá |
| **`BTCUSDc [L1 5m / L2 5m]`** | **`420 / 320` giá** | `max(420/320, 0.85 × ATR)` | **`1000 / 800` (`4.2×/3.5× ATR`)** | **`[672..1750] / [512..1360]`** | `25.0` giá |
| **`XAUUSDc` *(Chung)*** | `3.50` giá | `min(7.55, 1.10 × ATR)` | `20.00 × γ_SL` | `[10.95, 28.00] × γ_TP` | `0.60` giá |
| **`XAUUSDc [L8 3min]`** | **`12.00` giá** | `max(12.0, 1.10 × ATR)` | **`25.00` (`<= 4.5 × ATR`)** | **`[20.00, 40.00]` (`RR = 1.8`)** | `0.60` giá |
| **`GBPUSDc`** | `0.00075` (`7.5 pips`) | `min(0.00090, 0.80 × ATR)` | `0.00185 × γ_SL` (`18.5p`) | `[0.00125, 0.00300] × γ_TP` | `0.00020` (`2.0p`) |
| **`EURUSDc`** | `0.00075` (`7.5 pips`) | `min(0.00075, 0.80 × ATR)` | `0.00150 × γ_SL` (`15.0p`) | `[0.00109, 0.00260] × γ_TP` | `0.00020` (`2.0p`) |
| **`USDJPYc`** | `0.065` (`6.5 pips`) | `min(0.068, 0.80 × ATR)` | `0.200 × γ_SL` (`20.0p`) | `[0.099, 0.340] × γ_TP` | `0.025` (`2.5p`) |

> **Quy luật sống còn cho Khung Nhỏ (`1m / 3m / 5m`):** Khi hạ khung Trigger xuống `3min` (như `L8`), `ATR_trigger` giảm mạnh theo $\sqrt{\Delta t}$ nhưng biên độ râu quét phụ tại mỏ HTF không co nhỏ theo nến. Bắt buộc cấp trần ATR và sàn SL/TP tuyệt đối rộng hơn tương ứng với mỏ Setup/Macro để không bị quét râu oan trong vùng nhiễu trắng.

---

## 2. CÁC BÀI HỌC ĐỊNH LƯỢNG CHỐNG OVERFIT (`BUILDER v18`)

Từ kiểm toán pháp y dữ liệu tick thực tế và kiểm chứng ngoài mẫu 90 ngày, 4 nguyên tắc chống overfit đã được khóa cứng trong [`strategy_constants.py`](../app/configs/strategy_constants.py):

1. **Không Siết Quá Chặt Độ Tươi Vùng POI (`L1_MAX_PRIOR_TOUCHES = 2`, `L1_REJECT_DEEP_MITIGATED = False`):** Việc cấm chạm lần 2 và xóa vùng ngay khi chạm `50% CE` từng làm bay mất `90–96%` vùng cầu/cung hợp lệ, khiến bot tê liệt sau nhịp giật đầu phiên. Cho phép tối đa `2` lần chạm trước khôi phục dòng tín hiệu chất lượng mà vẫn giữ nguyên chất lượng `Strong OB`.
2. **Không Mở Rộng Khung Chặn Bừa Bài Sang Phiên Âu/Mỹ:** Chỉ khóa cứng khung giao phiên dãn spread thực sự **`21:00 – 00:29 UTC` (`04:00 – 07:30 GMT+7`)** (`dead_rollover_session`), tuyệt đối không cắt mù các khung giờ thanh khoản cao.
3. **Sàn SL Forex Tối Thiểu `7.5 Pips` (`0.00075`):** Ngăn chặn triệt để hiện tượng SL quá mỏng (`5.0 pips`) bị cắn ngay bởi nhịp thở spread `1.5–2.0 pips` đầu phiên Á/Âu.
4. **SFP Nội Khu Luồng 1 Phải Đóng Nến Thuận Chiều & Sát POI (`<= 0.6 ATR`):** Ngăn chặn lỗi bán trên cây nến đóng xanh (hoặc mua trên cây nến đóng đỏ) khi giá đã bật xa khỏi vùng cản.

---

## 3. GIAO THỨC TỰ TINH CHỈNH THAM SỐ 14 NGÀY — 7 CỔNG THỐNG KÊ CỨNG

Vào lúc **`04:00 GMT+7` hàng ngày**, `scripts/tuning_run.py` quét cửa sổ cuốn chiếu **14 ngày** (`BUILDER_VERSION = 18`) cho 5 tham số (`displacement_mult` cho L1; `max_penetration_atr`, `min_wick_body_ratio`, `eqh_tolerance_atr` cho L2; `swing_left` chung). Một đề xuất chỉ được phép áp dụng khi **vượt đồng thời cả 7 cổng cứng** trong [`TUNING_RULES`](../app/configs/strategy_constants.py):

1. **Độ phủ dữ liệu:** $\ge 9.0$ ngày giao dịch thực tế trong 14 ngày.
2. **Cỡ mẫu tối thiểu:** $n_{\text{tổng}} \ge 12$ lệnh đóng (hoặc riêng luồng đang xét $n_{\text{flow}} \ge 8$ lệnh).
3. **Tác động thực chất:** Làm thay đổi kết quả của $\ge 3$ lệnh thực tế so với cấu hình đang chạy.
4. **Kỳ vọng biên dương:** $\Delta \text{Exp}[R] \ge +0.12R/\text{lệnh}$ (hoặc riêng luồng xét $\Delta \text{Exp}[R_{\text{flow}}] \ge +0.15R$ mà không làm âm kỳ vọng gộp).
5. **Tăng tổng lợi nhuận ròng:** $\Delta \Sigma R \ge +1.50R$ (nghiêm cấm cắt lệnh làm đẹp trung bình nhưng gây giảm tổng lãi).
6. **Ổn định hai nửa thời gian & ưu thế ngày thắng:** Cả nửa đầu lẫn nửa sau cửa sổ không kém live quá `0.05R`; cải thiện trên $\ge 2$ ngày và số ngày tốt $>$ số ngày xấu.
7. **Bình nguyên lân cận (`Anti-Spike Plateau`):** Trung bình kỳ vọng của 2 điểm lưới liền kề không thấp hơn cấu hình live + không vi phạm khóa **`Cooldown 3 ngày`** và hạn ngạch tối đa `1 tham số L1 + 1 tham số L2 / mã / lần chạy`.

---

## 4. HẠNG MỤC GHI NHẬN CHỜ ĐÁNH GIÁ NÂNG CẤP (REVIEW BACKLOG)

### 4.1 Đợt Đánh Giá Định Kỳ Ngày `2026-12-08` *(Ghi nhận ngày `2026-12-01` — Sau 1 tuần thu thập mẫu Live FX)*

- **Bối cảnh thực chiến gốc (`2026-12-01 08:00:01 – 08:00:03 GMT+7`):**
  - Hai lệnh khớp đồng thời ngay giây mở cửa nến `H1` mới (`08:00` phiên Tokyo):
    1. `SELL EURUSDc` (`#85850206`, Luồng 2 SFP quét `HTF Swing High 1.08903`, `score = 3.5đ`, `wick/body = 1.43x`, khớp `1.08864`, SL `1.08941`, TP `1.08678`).
    2. `SELL GBPUSDc` (`#85850615`, Luồng 1 retest `FVG 1H [1.30384–1.30554]`, xung lực `body = 1.79x ATR`, khớp `1.30387`, SL `1.30567`, TP `1.30103`).
  - **Hiện tượng vi mô:** Cú xả dồn ở 3 phút cuối giờ (`07:57–07:59`) khiến nến `15m` đóng sát đáy không râu; việc khớp `Market` ngay giây `08:00:01` dính đúng nhịp giật tạo râu trên của cây nến `H1` mới (`~3.5–4.3 pips` trong 60 giây đầu) kèm rủi ro kép cùng chiều đồng `USD`.

- **2 Giải pháp đề xuất đưa vào kiểm chứng định lượng ngày `2026-12-08`:**
  1. **`Exhaustion Candle Pullback Entry` (Chống khớp Market ở cực trị nến dãn biên):**
     - *Cơ chế:* Khi nến Trigger xác nhận có thân quá dài (`body >= 1.20 × ATR`, đặc biệt nến đóng trùng mốc chuyển giao `H1`) và đóng trọc sát cực trị (`close_wick / range < 0.10`), chuyển từ `Market Order` sang chờ nhịp hồi `30%–40%` thân nến xác nhận (hết hạn sau `1–2` nến Trigger nếu không khớp).
     - *Tiêu chí thông qua (Chống Overfit):* Đối chiếu trên tập mẫu Live + Dataset 14 ngày của nhóm FX (`EURUSDc`, `GBPUSDc`, `USDJPYc`); chỉ áp dụng nếu mức giảm `MAE` đầu lệnh và tăng `Exp[R]` bù đắp dương hoàn toàn cho tỷ lệ lỡ sóng (`missed winners`), đạt $\Delta \Sigma R > 0$.
  2. **`USD Correlation Exposure Cap` (Kiểm soát trùng phơi nhiễm đồng USD cùng thời điểm):**
     - *Cơ chế:* Khi $\ge 2$ cặp tiền chung chân `USD` (`EURUSDc`, `GBPUSDc`, `USDJPYc`, `XAUUSDc`) phát tín hiệu cùng chiều đồng `USD` trong cùng một mốc đóng nến (`< 60s`), chỉ ưu tiên thực thi `1` mã có điểm hợp lưu / kỳ vọng cao nhất hoặc tự động chia hệ số rủi ro (`0.5x – 0.65x` mỗi mã).
     - *Tiêu chí thông qua:* Thống kê toàn bộ các cụm lệnh mở đồng thời trong `data/tuning/live_journal.jsonl` & `closed_trades` sau 1 tuần; đánh giá hệ số tương quan thắng/thua thực tế và mức cải thiện `Max Intraday Drawdown` trước khi bật cứng.

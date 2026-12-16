# OPTIMIZATION - HƯỚNG DẪN TỐI ƯU HÓA HỒ SƠ TỪNG MÃ & PIPELINE 7 CỔNG CHỐNG OVERFIT

> **Dự án:** RadarTrading — Hệ thống Đa Luồng SMC Hybrid (`v4.2` — 24 Luồng trên 7 Mã, mỗi luồng tự chọn `LIVE` hoặc `PAPER Cô Lập` qua SQLite SSOT).  
> **Mục tiêu:** Đặc tả bộ hồ sơ tham số chuyên biệt từng mã (`app/configs/`, SQLite `experimental_flow_configs` & JSON seed), định luật co giãn SL/TP động theo `Rolling Median ATR_15m` 25 ngày & vi cấu trúc khung nhỏ, **sổ tay thủ thuật chẩn đoán & tối ưu tham số thực chiến**, và quy trình tự tinh chỉnh cuốn chiếu 14/28 ngày không-overfit cho toàn bộ 24 luồng (`Builder v28`).  
> **Tài liệu tham chiếu:** [BA.md](BA.md) | [ARCHITECTURE.md](ARCHITECTURE.md) | [SMC_CONCEPT.md](SMC_CONCEPT.md) | [OPERATION.md](OPERATION.md) | [RadarTrading_Academic_Whitepaper.md](RadarTrading_Academic_Whitepaper.md)

---

## 1. HỒ SƠ CHUYÊN BIỆT HÓA CHO TỪNG MÃ TRONG ĐỘI HÌNH 7 MÃ (`app/configs/`)

Mỗi mã giao dịch có vi cấu trúc sổ lệnh, phiên thanh khoản chính và độ nhiễu râu nến hoàn toàn khác nhau. Toàn bộ thông số dưới đây được tách bạch tại [`symbol_profiles.py`](../app/configs/symbol_profiles.py), [`plan_profiles.py`](../app/configs/plan_profiles.py) và [`risk_profiles.py`](../app/configs/risk_profiles.py):

### 1.1 Bảng Hồ Sơ Chiến Lược & Bản Đồ Thanh Khoản Từng Mã

| Mã | Bộ Khung Chuẩn | Luồng Chạy | Khung Swings & Dealing Range | Điểm Tựa Ngày | Trọng Số Phiên Á / Âu / Mỹ | Ngưỡng Lọc `L2` | Ghi Chú Kiểm Chứng Định Lượng |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **`BTCUSDc`** | **`B1: 5m/1h/4h`<br>`B2,B4..B6: 15m/1h/4h`<br>`B3: 9m/20m/4h` • `B7: 5m/15m/1h`** | **`7 Luồng`**<br>(`B1..B7`) | `4h` Swings • DR `4h / 1h` | **Bật (`1h`)** | `2.90 / 3.00 / 3.20 (US ETF)` | **`2.50đ`** *(T7–CN: `3.00đ`)* | `B1` (`SL [420..1000]`, `1h==4h`, khiên `EMA21_4H 0.25x ATR`); `B2 EMA21`, `B3 Breaker`, `B4 V-Reversal`, `B5 Swing RSI Div`, `B6 Liq Breakout 15m`, `B7 Liq S/R Flip 5m`. |
| **`XAUUSDc`** | **`X1,X4: 5m/1h/4h`<br>`X3,X5,X7,X8: 15m/1h/4h`<br>`X6: 3m/9m/45m` • `X2: 5m/15m/1h`** | **`8 Luồng`**<br>(`X1..X8`) | **`3h` Swings • DR `3h / 45min`** | **Bật (`45min`)** | `2.95 / 3.05 / 3.10 (COMEX)` | **`3.00đ`** *(Bỏ HTF Swing)* | **`X1`** Strong OB thuần (`SL [10..22] / TP [15..34]`, `max_chase=2.5`) tách đôi với **`X4`** Breaker OB (`5m/1h/4h`); `X2 Liq Breakout 5m`; `X3 Liq S/R Flip 15m`; `X5` SFP `15m`; `X6` SFP `3m`; `X7` EMA21; `X8` Breakout-20. |
| **`GBPUSDc`** | **`15m / 1h / 4h`** | **`2 Luồng`: `G1 + G2`** | `4h` Swings • DR `4h / 1h` | Tắt | `2.95 / 3.10 (London) / 3.05` | **`2.50đ`** | `G1` chỉ lấy Strong OB (`l1_ob_only=True`); `G2` Liquidity Breakout Âu–Mỹ. |
| **`EURUSDc`** | **`E1: 30m/1h/4h`<br>`E2,E3: 15m/1h/4h`** | **`3 Luồng`: `E1 + E2 + E3`** | `4h` Swings • DR `4h / 1h` | Tắt | `2.95 / 3.10 (London) / 3.05` | **`2.50đ`** | Tắt slot 1 chủ đích; `E1` Âu–Mỹ `30m/1h/4h` + `E2` Liq Breakout & `E3` S/R Flip `15m/1h/4h`. |
| **`USDJPYc`** | **`30m / 1h / 4h`** | **Chỉ `J1`** *(Strong OB)* | **`1h` Swings • DR `1h / 15min`** | Tắt | **`3.15 (Tokyo)`** `/ 3.00 / 3.10` | `—` | `J1 Strong OB Aligned` (`30m/1h/4h`, Âu–Mỹ `06–20 UTC`, `sw=2, d=0.50, buf=0.90, RR=1.5`), `SL [14..28p], TP [20..45p]`. |
| **`USTECc`** | **`5m / 15m / 1h`** | **Chỉ `T1`** *(Swing-Sweep RSI Div)* | **`1h` Swings • DR `1h / 15min`** | Tắt | `2.85 / 3.00 / 3.20 (NYSE)` | `—` | Khóa phiên `06–13 UTC`, `SL [38..130], TP [50..220], RR=1.35`. |
| **`USOILc`** | **`5m / 15m / 1h`** | **`2 Luồng`: `O1 + O2`** | **`1h` Swings • DR `1h / 15min`** | Tắt | `2.85 / 3.00 / 3.20 (NYMEX)` | `—` | `O1` khóa phiên NYMEX `13–20 UTC` (`SL [0.26..0.85], TP [0.33..1.38], RR=1.3`) + `O2` Liq Breakout Âu–Mỹ (`TP [0.38..1.65], RR=1.4`). |

---

### 1.2 Bảng Sàn / Trần Dừng Lỗ (SL), Chốt Lời (TP) & Hòa Vốn (`SymbolRiskProfile` + Trần ATR Động)

Hệ thống kết hợp quy đổi khung Trigger ($\gamma_{\text{SL}}, \gamma_{\text{TP}}$), **Trần SL Động theo ATR (`MAX_SL_ATR_L1 = 2.2`, `MAX_SL_ATR_L2 = 1.8`)** và **Neo `50% CE` cho vùng dày (`> 1.5 × ATR_trig`)**:

| Mã Giao Dịch | Sàn SL Tuyệt Đối (`abs_min_dist`) | Sàn SL Động Chuẩn (`min_dist` / `ATR mult`) | Trần SL Chuẩn (`max_dist × γ_SL`) | Dải Chốt Lời Chuẩn (`[tp_floor, tp_ceiling] × γ_TP`) | Đệm Hòa Vốn (`be_offset`) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`BTCUSDc` *(Cơ sở 15m)*** | `160.0` giá | `min(280.0, 0.85 × ATR)` | `800.0 × γ_SL` | `[450.0, 1250.0] × γ_TP` | `25.0` giá |
| **`BTCUSDc [L1 5m / L2 5m]`** | **`420 / 320` giá** | `max(420/320, 0.85 × ATR)` | **`1000 / 800` (`4.2×/3.5× ATR`)** | **`[672..1750] / [400..1300]` (`B2 RR = 1.3`)** | `25.0` giá |
| **`XAUUSDc` *(Chung / X1,X4 5m)*** | `3.50` giá | `min(7.55, 1.10 × ATR)` | `20.00 × γ_SL` | `[10.95, 28.00] × γ_TP` *(riêng `X1, X4`: `SL [10..22], TP [15..34]`, `max_chase=2.5`)* | `0.60` giá |
| **`XAUUSDc [X6 3min]`** | **`12.00` giá** | `max(12.0, 1.10 × ATR)` | **`25.00` (`<= 4.5 × ATR`)** | **`[15.00, 32.50]` (`RR = 1.3`)** | `0.60` giá |
| **`GBPUSDc`** | `0.00075` (`7.5 pips`) | `min(0.00090, 0.80 × ATR)` | `0.00185 × γ_SL` (`18.5p`) | `[0.00125, 0.00300] × γ_TP` | `0.00020` (`2.0p`) |
| **`EURUSDc`** | `0.00075` (`7.5 pips`) | `min(0.00075, 0.80 × ATR)` | `0.00150 × γ_SL` (`15.0p`) | `[0.00109, 0.00260] × γ_TP` | `0.00020` (`2.0p`) |
| **`USDJPYc [J1 30m]`** | **`0.140` (`14.0 pips`)** | `max(0.14, 0.80 × ATR)` | **`0.280` (`<= 3.8 × ATR`)** | **`[0.200, 0.450]` (`RR = 1.5`)** | `0.025` (`2.5p`) |
| **`USTECc [T1 5m]`** | **`38.0` điểm** | `max(38.0, 0.85 × ATR)` | **`130.0` (`<= 3.6 × ATR`)** | **`[50.0, 220.0]` (`RR = 1.35`)** | `6.00` điểm |
| **`USOILc [O1 5m]`** | **`0.260` giá** | `max(0.26, 0.85 × ATR)` | **`0.850` (`<= 3.6 × ATR`)** | **`[0.330, 1.380]` (`RR = 1.3`)** | `0.04` giá |

> **Cơ chế Co Giãn Biên SL/TP Động Theo `Rolling Median ATR_15m` 25 Ngày (`resolve_dynamic_sl_tp_bounds`):** Để triệt tiêu hiện tượng neo cứng điểm tuyệt đối (`Absolute Price Anchoring`) khi giá tài sản dịch chuyển $\pm 40\%$, toàn bộ dải sàn/trần trên tự động nhân với hệ số `regime_scale = Rolling_Median_ATR15m(2,400 bars) / ref_atr_15m` (có vùng đệm chống nhiễu `±10%` `[0.90, 1.10] -> 1.00x`, kẹp `[0.45x, 3.00x]` và sàn bảo vệ `% giá` `min_sl_pct_floor`), được cập nhật tự động qua cả `build_daily_liquidity_map.py` (3 ca/ngày) và `tuning_run.py` (`04:00` hàng ngày).
> **Quy luật sống còn cho Khung Nhỏ (`1m / 3m / 5m`):** Khi hạ khung Trigger xuống `3min` (như `L8`), `ATR_trigger` giảm mạnh theo $\sqrt{\Delta t}$ nhưng biên độ râu quét phụ tại mỏ HTF không co nhỏ theo nến. Bắt buộc cấp trần ATR và sàn SL/TP tuyệt đối rộng hơn tương ứng với mỏ Setup/Macro để không bị quét râu oan trong vùng nhiễu trắng.

---

## 2. CÁC BÀI HỌC ĐỊNH LƯỢNG CHỐNG OVERFIT (`BUILDER v19`)

Từ kiểm toán pháp y dữ liệu tick thực tế và kiểm chứng ngoài mẫu 90 ngày, 4 nguyên tắc chống overfit đã được khóa cứng trong [`strategy_constants.py`](../app/configs/strategy_constants.py):

1. **Không Siết Quá Chặt Độ Tươi Vùng POI (`L1_MAX_PRIOR_TOUCHES = 2`, `L1_REJECT_DEEP_MITIGATED = False`):** Việc cấm chạm lần 2 và xóa vùng ngay khi chạm `50% CE` từng làm bay mất `90–96%` vùng cầu/cung hợp lệ, khiến bot tê liệt sau nhịp giật đầu phiên. Cho phép tối đa `2` lần chạm trước khôi phục dòng tín hiệu chất lượng mà vẫn giữ nguyên chất lượng `Strong OB`.
2. **Không Mở Rộng Khung Chặn Bừa Bài Sang Phiên Âu/Mỹ:** Chỉ khóa cứng khung giao phiên dãn spread thực sự **`21:00 – 00:29 UTC` (`04:00 – 07:30 GMT+7`)** (`dead_rollover_session`), tuyệt đối không cắt mù các khung giờ thanh khoản cao.
3. **Sàn SL Forex Tối Thiểu `7.5 Pips` (`0.00075`):** Ngăn chặn triệt để hiện tượng SL quá mỏng (`5.0 pips`) bị cắn ngay bởi nhịp thở spread `1.5–2.0 pips` đầu phiên Á/Âu.
4. **SFP Nội Khu Luồng 1 Phải Đóng Nến Thuận Chiều & Sát POI (`<= 0.6 ATR`):** Ngăn chặn lỗi bán trên cây nến đóng xanh (hoặc mua trên cây nến đóng đỏ) khi giá đã bật xa khỏi vùng cản.

---

## 3. SỔ TAY THỦ THUẬT CHẨN ĐOÁN & TỐI ƯU THAM SỐ THỰC CHIẾN (PARAMETER OPTIMIZATION PLAYBOOK)

> Ghi chú thực chiến để tra cứu nhanh mỗi khi thấy một luồng có biểu hiện lạ trên bảng Backtest hoặc Nhật ký Live mà không cần mò lại từ đầu.

### 3.1 Thủ thuật 1 — Bắt bệnh tỷ lệ `TP / TR (TRAIL) / BE / SL` & Chỉnh Độ Rộng TP (4 tham số phải đi theo cặp)

- **Cách đọc triệu chứng trên bảng Backtest:**
  - Nếu một luồng có **`TP%` rất thấp (`< 15%`)**, lượng **`TR` + `BE` cao**, hãy kiểm tra xem các lệnh `TR` đang chốt ở mức `R` bao nhiêu so với `Initial R:R`:
    1. **Trường hợp TP thực sự quá rộng (`short_of_TP1 >> past_TP1` kèm nhiều lệnh `BE 0R`):** Giá thường xuyên chạy được `+1.15R .. +1.50R` nhưng không chạm nổi ngưỡng `85% TP1` (ví dụ `TP = 1.8R` thì `85% TP1 = +1.53R` mới kích hoạt chốt 50%!), dẫn tới quay xe cắn `BE (0R)` hoặc `-1R SL` (điển hình trên các luồng quét đảo chiều khung nhỏ `3m/5m` như `XAU L8`, `BTC B2`, `USTEC T1`, `USOIL U1`, hoặc EMA pullback `XAU L9`). ➔ **Thu gọn TP về `1.30R – 1.40R` sẽ tăng vọt `TP%`, `Win%` và xóa hơn một nửa số lệnh `BE` lỡ sóng.**
    2. **Trường hợp `TR` là "cỗ máy gồng lãi vượt `TP1`" (`past_TP1` cao, `avg_TR >= +1.20R`):** Xuất hiện ở các luồng sóng cấu trúc / breakout khung lớn (`BTC B1, B3, B4, B7`, `XAU X1, L2, L10`, `USDJPY J1`). Giá đã đi qua `85% TP1`, bot chốt 50% ăn chắc rồi chủ động đẩy TP ra `Ext1..Ext3` để gồng sóng `+1.8R .. +2.9R` nên lúc đóng hiển thị nhãn `TRAIL`. ➔ **Tuyệt đối KHÔNG bóp TP và KHÔNG tắt `Part50% + Momentum Extension` trên nhóm này** (tắt `Extension` để lấy nhãn `Full TP` làm bốc hơi `~22R` lợi nhuận toàn danh mục!).

- **4 tham số điều khiển độ rộng TP & 2 "bẫy ngầm" rất dễ quên:**
  1. **`primary_rr` / `l2_primary_rr`:** Hệ số nhân mục tiêu gốc (`TP_dist = SL_dist × primary_rr`).
  2. **`tp_floor` (`l1_tp_floor`, `l2_tp_floor`, `cfg.tp_floor`) — ⚠️ BẪY SỐ 1:** Nếu chỉ hạ `primary_rr` (vd `1.8 ➔ 1.3`) mà quên hạ `tp_floor` (vd `tp_floor = 20` giá trên `XAU L8` khi `SL = 12` giá), hàm `max(tp_floor, SL × primary_rr)` sẽ ép ngược TP văng ra `20` giá (`1.67R`) như cũ!
     - **Công thức bắt buộc:** `tp_floor <= sl_min_dist × primary_rr`.
  3. **`tp_ceiling` (`l1_tp_ceiling`, `l2_tp_ceiling`, `cfg.tp_ceiling`) — ⚠️ BẪY PHIÊN MỸ:** Phiên Mỹ (`14:00–21:00 UTC`) cho phép trần SL nới `×1.25` (`US_SESSION_MAX_SL_MULT`). Nếu đặt `tp_ceiling` quá thấp (`< sl_max_dist_US × 1.25`), các lệnh SL rộng phiên Mỹ sẽ bị ép tỷ lệ `TP / SL < 1.20R`, khiến lệnh không bao giờ đủ biên kích hoạt `Break-Even 1.2R`!
     - **Công thức bắt buộc:** `tp_ceiling >= sl_max_dist_US × primary_rr`.
  4. **`l2_max_opposing_rr` & `l2_min_opposing_rr` — ⚠️ BẪY SỐ 2 (Riêng luồng `_select_target` như `L2 / B2`):** Các luồng `L2 / B2` ưu tiên nhắm vào bể thanh khoản đối diện trong dải `[l2_min_opposing_rr .. l2_max_opposing_rr]` (mặc định `[1.3 .. 2.0R]`), chỉ dùng `l2_primary_rr` khi không tìm thấy mỏ đối diện. Muốn thu gọn TP của `B2 / L2`, **phải hạ đồng bộ cả `l2_primary_rr` LẪN `l2_max_opposing_rr`**.

- **Mẹo Backtest Nhanh gấp 50 lần khi dò tham số TP / Vòng đời lệnh (`Fast Lifecycle Replay`):**
  - Các tham số đầu ra (`primary_rr`, `tp_floor`, `tp_ceiling`, `BE`, `Partial 50%`, `DefLock 38%`, `Extension`) **không làm thay đổi tín hiệu vào lệnh ban đầu**. Thay vì quét lại hàng vạn cây nến từ đầu cho mỗi mốc `RR`, hãy nạp trực tiếp mảng `trades` từ file `data/backtest_runs/run_*.json` gần nhất và chạy lại hàm `_sim_forward_live_parity()` trên luồng tick `SymbolPriceStream` (chỉ mất `~15 giây` cho `9` kịch bản × `13` luồng). Sau khi chọn được cấu hình tối ưu mới chạy `scripts/backtest_live_parity.py --full` tuần tự 1 lần cuối để ghi nhận cả các kèo mới được giải phóng nhờ thoát TP sớm.

---

### 3.2 Thủ thuật 2 — Chống Quét Râu Non trên Khung Nhỏ (`1m / 3m / 5m / 9m`)

- **Triệu chứng:** Lệnh bắt đúng chiều sóng lớn nhưng liên tục bị giật râu cắn `SL (-1R)` chỉ vài phút sau khi vào, rồi giá mới chạy thẳng một mạch về `TP`.
- **Nguyên nhân gốc:** Khi hạ khung Trigger xuống `3m / 5m`, chỉ báo `ATR_trigger` giảm mạnh theo $\sqrt{\Delta t}$, nhưng biên độ râu săn thanh khoản phụ (`secondary stop-hunt wick`) và độ giãn spread tại cản HTF là **hằng số vật lý của tài sản**.
- **Cách chỉnh đúng:**
  - Tuyệt đối không dùng trần ATR hẹp của khung `15m` (`1.8× / 2.2× ATR_trig`) cho khung nhỏ.
  - Cấp bộ override rộng cho khung `3m / 5m / 9m`: `buffer_atr_mult = 0.80 – 1.15`, `buffer_cap_atr = 1.00 – 1.35`, `max_sl_atr = 3.4 – 4.5`, `max_sl_chase_atr = 3.6 – 5.5` kèm sàn tuyệt đối `sl_min_dist` đủ thoát vùng nhiễu trắng (`XAU 3m >= 12.0`, `BTC 5m >= 320–420`, `JPY 5m >= 0.14`, `USTEC 5m >= 38`, `USOIL 5m >= 0.26`).
  - **⚠️ Bẫy lệch cặp `max_sl_chase_atr >> max_sl_atr` ("Cắt cụt SL treo lơ lửng"):** Nếu để `max_sl_chase_atr` lớn hơn xa `max_sl_atr` (ví dụ `5.2` vs `3.6` trên luồng Breakout như `USOIL U1`), các lệnh vào muộn có SL cấu trúc nằm giữa `[3.6× .. 5.2× ATR]` sẽ không bị lọc bỏ mà bị kéo SL xích lại ở `3.6× ATR` ngay trước đỉnh/đáy cản thật ➔ rất dễ bị râu test lại quét chết oan. Với luồng Breakout, hãy kéo `max_sl_chase_atr = max_sl_atr` (như `U1: 3.6 = 3.6`) kèm trần chống đuổi quá trớn `max_macro_e21_overshoot_atr <= 0.45` để đứng ngoài hoàn toàn khi sóng chữ V đã chạy quá xa qua `EMA21` khung Macro.

---

### 3.3 Thủ thuật 3 — Chống Chia Vụn Cỡ Mẫu (`Sample Fragmentation`) & Kiểm Soát Trùng Lệnh (`Overlap Audit`)

- **Bẫy chia vụn cỡ mẫu:** Nếu tách cùng một bộ khung thời gian + cùng cửa sổ phiên thành 3–4 luồng nhỏ theo từng loại nến/POI riêng lẻ (mỗi luồng chỉ được `6–9` lệnh / quý), pipeline Tuning `04:00` (`min_flow_trades = 8` trong `14/28` ngày) sẽ **vĩnh viễn không đủ cỡ mẫu** để tự tinh chỉnh, đồng thời thống kê trên `6–9` lệnh cực kỳ dễ ảo giác overfit.
  - **Giải pháp:** Hợp nhất các họ POI tổ chức cùng khung/phiên thành 1 luồng **`Composite POI`** duy nhất (như gộp `L1, L4, L5, L7` trên `XAU 9m/45m/3h` thành **`XAU X1`** ➔ gom đủ `32` lệnh, `Win% = 71.9%`, `PF = 2.81`).
- **Kiểm toán trùng lệnh (`Overlap > 50%`):** Khi mở thêm luồng mới trên cùng một mã, luôn đo tỷ lệ lệnh mở cùng chiều trong khoảng `±30 phút` với các luồng hiện có. Nếu trùng `> 50%` (như `BTC B5` từng trùng `82%` với `BTC B1`), phải loại bỏ ngay luồng hiệu suất thấp hơn để tránh nhân đôi rủi ro ngầm trên cùng một nhịp giá.

---

### 3.4 Thủ thuật 4 — Tránh Bẫy "Sửa Code Mà Quên Xóa Di Chứng SQLite" (`2-Layer Config Precedence`)

- **Triệu chứng rất hay gặp:** Đã chỉnh thông số mặc định trong `symbol_profiles.py`, `experimental_flows.py` hoặc `configs/*.json`, nhưng khi chạy Backtest / WebApp vẫn thấy bot chạy theo thông số cũ!
- **Nguyên nhân:** Kiến trúc ưu tiên **Tầng 2 (`data/paper_trading.sqlite3`: bảng `paper_symbol_auto_state` và `experimental_flow_configs`) đè lên Tầng 1 (Code Default)** để bảo toàn kết quả tự học của Automation `04:00`. Nếu trong SQLite đang lưu thông số cũ (ví dụ di chứng siết quá chật `buf = 0.40, max_pen = 0.70`), code default mới sẽ không có hiệu lực.
- **Checklist bắt buộc mỗi lần chốt tham số mới:**
  1. Cập nhật mặc định trong Code (`app/configs/symbol_profiles.py`, `app/experimental_flows.py`, `configs/experimental_flows_config.json`).
  2. Ghi đè trực tiếp dòng tương ứng trong `data/paper_trading.sqlite3` (`save_auto_state` / `save_experimental_flow_config`).
  3. Tăng **`BUILDER_VERSION + 1`** trong `app/configs/strategy_constants.py` để cache dataset của pipeline Tuning tự động rebuild sạch ở ca `04:00` hôm sau.
  4. Đồng bộ `1:1` sang `scripts/backtest_live_parity.py` & `scripts/tuning_common.py`, chạy đầy đủ các bộ unit test liên quan (hoặc full test suite khi chạm cấu hình/logic dùng chung) và **restart tiến trình Uvicorn** để RAM nạp cấu hình mới.

---

### 3.5 Thủ thuật 5 — Quy tắc Kiểm Chứng Kép Chống Overfit Trước Khi Lên Tiền Thật (`Two-Regime & Plateau Test`)

Không bao giờ đổi tham số chỉ vì tổng `Net R` toàn kỳ tăng nhẹ nếu chưa qua 3 bài kiểm tra sau:
1. **Đồng thuận trên cả 2 chế độ nguồn giá (`TICK-EXACT` + `OHLC-FALLBACK`):** Tham số tốt thật sự phải cải thiện (hoặc giữ vững) hiệu suất trên **cả tập Tick Bid/Ask thật gần nhất** lẫn **tập lịch sử OHLC xa hơn (3–4 tháng)**. Nếu thắng lớn ở lịch sử xa nhưng tụt dốc trên Tick thật gần nhất ➔ bác bỏ.
2. **Kiểm tra Bình nguyên lân cận (`Plateau` thay vì `Spike`):** Khi quét lưới (ví dụ `RR = 1.50, 1.40, 1.35, 1.30, 1.25`), vùng tối ưu phải tạo thành một dải đồi thoải đều nhau, tuyệt đối không chọn một mốc đơn lẻ vọt cao bất thường nằm kẹp giữa hai mốc thua lỗ.
3. **Cổng ủ mẫu `PAPER ➔ LIVE`:** Mọi luồng mới hoặc luồng đang âm kỳ vọng (như nhóm FX `GBP L1/L2`, `EUR L2`, hoặc `BTC B6`) phải chạy `PAPER` cô lập cho đến khi tích lũy đủ `>= 15` lệnh đóng thực tế đạt `PF >= 1.30`, `Net > 0` và `MaxDD <= 12%` mới xét bật `LIVE`.

### 3.6 Thủ thuật 6 — Khiên Xu Hướng HTF cho Liquidity Breakout (`htf_bias_tf`) & Co Giãn `max_chase_atr` theo $\sqrt{\Delta t}$ (`2026-12-16`)

- **Khiên HTF cho `liq_breakout` khung nhỏ (`htf_bias_tf`):** Phá mỏ thanh khoản nội phiên (`5m/15m`) chỉ là *Acceptance / Expansion* khi cấu trúc khung lớn cùng chiều; ngược khung lớn là *Liquidity Run* nạp thanh khoản rồi đảo chiều. Với `poi_kind="liq_breakout"` có `htf_bias_tf`, bắt buộc `determine_structure_bias(htf.tail(80), left=swing_left) == macro_bias` trên nến `htf` đã đóng (`< 12` nến thì fail-closed). Đang bật: `X2` (`htf_bias_tf="2h"`, bậc `2x` trên `1h`: `+12.51R ➔ +14.69R`, `PF 1.57 ➔ 2.47`, `DD 4.72R ➔ 2.21R`), `O2` (`htf_bias_tf="4h"`: `+1.97R ➔ +5.78R`, `PF 1.05 ➔ 1.53`, `DD 7.05R ➔ 4.21R`), `G2` (`htf_bias_tf="4h"`: `-5.19R ➔ -1.65R`, `DD 7.02R ➔ 2.34R`, giữ `PAPER`).
- **Co giãn `l1_default_max_chase_atr` theo căn bậc hai thời gian ($\text{ATR}_{\Delta t} \propto \sqrt{\Delta t}$):** Ngưỡng `3.5x ATR_trigger` gốc của `5m` khi áp lên `15m/1h` (`G1`) và `30m/1h` (`J1`) tương đương đuổi xa `1.75–2.47x ATR_1h` khỏi Order Block `1h` (cuối sóng kiệt sức). Chuẩn hóa `l1_default_max_chase_atr = 1.75` (tâm bình nguyên `[1.25..2.25]`) giúp `G1` đảo chiều `-3.36R ➔ +3.42R` (`PF 0.74 ➔ 1.43`, `DD 6.89R ➔ 3.00R`, `Rejected Exp -0.685R`) và `J1` giảm lỗ `-7.70R ➔ -0.70R` (`DD 7.54R ➔ 2.12R`, loại `7/7` lệnh SL thuần `Rejected Exp -1.000R`).
- **Giả thuyết đã kiểm chứng & bác bỏ:** Dịch `BE_TRIGGER_RR` toàn cục sang `1.0R` (`-9.91R`) hoặc `1.4R` (`MaxDD +1.30R`, `Tick-Exact -3.11R`) đều kém mốc `1.2R`; đổi trực tiếp `macro_tf` của `X2/O2` lên `4h` làm mất mỏ thanh khoản `1h` (`+14.48R ➔ +7.46R`).

---

## 4. GIAO THỨC TỰ TINH CHỈNH THAM SỐ 14/28 NGÀY — 7 CỔNG THỐNG KÊ CỨNG

Vào lúc **`04:00 GMT+7` hàng ngày**, `scripts/tuning_run.py` quét cửa sổ cuốn chiếu **`14 ngày`** (cho 6 luồng lõi & 8 luồng chuyên biệt khung nhỏ `3m/5m/9m`: `L8, X2, X4, B4, B9, T1, U1, U2`) và **`28 ngày`** (cho 10 luồng chuyên biệt khung `15m`: `L9, L10, X3, B3, B6, B7, B8, E2, E3, G2`) với `BUILDER_VERSION = 28` trên nhóm 5 tham số tín hiệu (`displacement_mult`, `max_penetration_atr`, `min_wick_body_ratio`, `eqh_tolerance_atr`, `swing_left`). Một đề xuất chỉ được phép áp dụng khi **vượt đồng thời cả 7 cổng cứng + Holdout OOS 30%** trong [`TUNING_RULES`](../app/configs/strategy_constants.py):

1. **Độ phủ dữ liệu:** $\ge 9.0$ ngày giao dịch thực tế trong 14 ngày.
2. **Cỡ mẫu tối thiểu:** $n_{\text{tổng}} \ge 12$ lệnh đóng (hoặc riêng luồng đang xét $n_{\text{flow}} \ge 8$ lệnh).
3. **Tác động thực chất:** Làm thay đổi kết quả của $\ge 3$ lệnh thực tế so với cấu hình đang chạy.
4. **Kỳ vọng biên dương:** $\Delta \text{Exp}[R] \ge +0.12R/\text{lệnh}$ (hoặc riêng luồng xét $\Delta \text{Exp}[R_{\text{flow}}] \ge +0.15R$ mà không làm âm kỳ vọng gộp).
5. **Tăng tổng lợi nhuận ròng:** $\Delta \Sigma R \ge +1.50R$ (nghiêm cấm cắt lệnh làm đẹp trung bình nhưng gây giảm tổng lãi).
6. **Ổn định hai nửa thời gian & ưu thế ngày thắng:** Cả nửa đầu lẫn nửa sau cửa sổ không kém live quá `0.05R`; cải thiện trên $\ge 2$ ngày và số ngày tốt $>$ số ngày xấu.
7. **Bình nguyên lân cận (`Anti-Spike Plateau`):** Trung bình kỳ vọng của 2 điểm lưới liền kề không thấp hơn cấu hình live + không vi phạm khóa **`Cooldown 3 ngày`** và hạn ngạch tối đa `1 tham số L1 + 1 tham số L2 / mã / lần chạy`.

---

## 5. HẠNG MỤC GHI NHẬN CHỜ ĐÁNH GIÁ NÂNG CẤP (REVIEW BACKLOG)

### 5.1 Đợt Đánh Giá Định Kỳ Ngày `2026-12-08` *(Ghi nhận ngày `2026-12-01` — Sau 1 tuần thu thập mẫu Live FX)*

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

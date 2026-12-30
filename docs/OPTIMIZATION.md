# OPTIMIZATION - HƯỚNG DẪN TỐI ƯU HÓA HỒ SƠ TỪNG MÃ & PIPELINE 7 CỔNG CHỐNG OVERFIT

> **Dự án:** RadarTrading — Hệ thống Đa Luồng SMC Hybrid (`v4.5` — 34 Luồng trên 7 Mã, mỗi luồng tự chọn `LIVE` hoặc `PAPER Cô Lập` qua SQLite SSOT).  
> **Mục tiêu:** Đặc tả bộ hồ sơ tham số chuyên biệt từng mã (`app/configs/`, SQLite `experimental_flow_configs` & JSON seed), định luật co giãn SL/TP động theo `Rolling Median ATR_15m` 25 ngày & vi cấu trúc khung nhỏ, cơ chế `Tiered Clear-Path DOL TP`, **sổ tay thủ thuật chẩn đoán & tối ưu tham số thực chiến**, và quy trình tự tinh chỉnh cuốn chiếu 14/28 ngày không-overfit cho toàn bộ 34 luồng (`Builder v33`).  
> **Tài liệu tham chiếu:** [BA.md](BA.md) | [ARCHITECTURE.md](ARCHITECTURE.md) | [SMC_CONCEPT.md](SMC_CONCEPT.md) | [OPERATION.md](OPERATION.md)

---

## 1. HỒ SƠ CHUYÊN BIỆT HÓA CHO TỪNG MÃ TRONG ĐỘI HÌNH 7 MÃ (`app/configs/`)

Mỗi mã giao dịch có vi cấu trúc sổ lệnh, phiên thanh khoản chính và độ nhiễu râu nến hoàn toàn khác nhau. Toàn bộ thông số dưới đây được tách bạch tại [`symbol_profiles.py`](../app/configs/symbol_profiles.py), [`plan_profiles.py`](../app/configs/plan_profiles.py) và [`risk_profiles.py`](../app/configs/risk_profiles.py):

### 1.1 Bảng Hồ Sơ Chiến Lược & Bản Đồ Thanh Khoản Từng Mã

| Mã | Bộ Khung Chuẩn | Luồng Chạy | Khung Swings & Dealing Range | Điểm Tựa Ngày | Trọng Số Phiên Á / Âu / Mỹ | Ngưỡng Lọc `L2` | Ghi Chú Kiểm Chứng Định Lượng |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **`BTCUSDc`** | **`B1: 5m/1h/4h` • `B8,B11: 3m/9m/1h`<br>`B2,B4..B6,B9,B10: 15m/1h/4h`<br>`B3,B7,B12: 5m/15m/1h`** | **`12 Luồng`**<br>(`B1..B12`) | `4h` Swings • DR `4h / 1h` | **Bật (`1h`)** | `2.90 / 3.00 / 3.20 (US ETF)` | **`2.50đ`** *(T7–CN: `3.00đ`)* | `B1` (`SL [420..1000]`, `1h==4h`, khiên `EMA21_4H 0.25x ATR`); `B2 EMA21` (cản `OB >= 0.87R`), `B3 Breaker 5m/15m/1h`, `B4 V-Reversal`, `B5 Swing RSI Div`, `B6 Liq Breakout 15m`, `B7 Liq S/R Flip 5m`, `B8 Liq SFP Scalp 3m/9m/1h`, `B9 Range Breakout 15m`, `B10 Range Mean Reversion 15m` (`Á & cuối tuần`, `D1 Guard`, cản `OB >= 1.0R`), `B11 ICT Unicorn 3m/9m/1h`, `B12 ICT OTE + POI Confluence 5m/15m/1h`. |
| **`XAUUSDc`** | **`X1,X4,X9,X11: 5m/1h/4h`<br>`X3,X5,X7,X8: 15m/1h/4h`<br>`X6,X10: 3m/9m/45m` • `X2: 5m/15m/1h`** | **`11 Luồng`**<br>(`X1..X11`) | **`3h` Swings • DR `3h / 45min`** | **Bật (`45min`)** | `2.95 / 3.05 / 3.10 (COMEX)` | **`3.00đ`** *(Bỏ HTF Swing)* | **`X1`** Strong OB thuần (`SL [10..22] / TP [15..34]`, `max_chase=2.0`) tách đôi với **`X4`** Breaker OB (`5m/1h/4h`, `max_chase=2.5`); `X2 Liq Breakout 5m`; `X3 Liq S/R Flip 15m`; `X5` SFP `15m`; `X6` SFP `3m`; `X7` EMA21; `X8` Breakout-20; `X9` ICT Unicorn `5m`; `X10` 2022 ICT Model `3m/9m/45m` (`9m == 45m`); `X11` ICT Silver Bullet `5m/1h/4h` (Killzone LDN/NY). |
| **`GBPUSDc`** | **`G1,G4: 15m/1h/4h`<br>`G2: 15m/1h/2h`** | **`3 Luồng`: `G1 + G2 + G4`** | `4h` Swings • DR `4h / 1h` | Tắt | `2.95 / 3.10 (London) / 3.05` | **`2.50đ`** | `G1` chỉ lấy Strong OB (`l1_ob_only=True`); `G2` Liquidity Breakout Âu–Mỹ (`15m/1h/2h`, `htf_bias_tf="4h"`); `G4` OB Breaker `15m/1h/4h`. |
| **`EURUSDc`** | **`E1: 30m/1h/4h`<br>`E2,E3: 15m/1h/4h`** | **`3 Luồng`: `E1 + E2 + E3`** | `4h` Swings • DR `4h / 1h` | Tắt | `2.95 / 3.10 (London) / 3.05` | **`2.50đ`** | Tắt slot 1 chủ đích; `E1` Âu–Mỹ `30m/1h/4h` (`1h == 4h`, `htf_bias_tf="1d"`, `max_setup_adx=22.5`) + `E2` Liq Breakout & `E3` S/R Flip `15m/1h/4h`. |
| **`USDJPYc`** | **`30m / 1h / 4h`** | **Chỉ `J1`** *(Range MR)* | **`1h` Swings • DR `1h / 15min`** | Tắt | **`3.15 (Tokyo)`** `/ 3.00 / 3.10` | `—` | `J1 Range Mean-Reversion` (`30m/1h/4h`, `24h`, `sw=3, RR=1.4`, `max_macro_adx=25.0`), `SL [14..28p], TP [20..45p]`. |
| **`USTECc`** | **`5m / 15m / 1h`** | **Chỉ `T1`** *(Swing-Sweep RSI Div)* | **`1h` Swings • DR `1h / 15min`** | Tắt | `2.85 / 3.00 / 3.20 (NYSE)` | `—` | Khóa phiên `06–13 UTC`, `SL [38..130], TP [50..220], RR=1.35`. |
| **`USOILc`** | **`5m / 15m / 1h`** (`O1..O3`) | **`3 Luồng`: `O1 + O2 + O3`** | **`1h` Swings • DR `1h / 15min`** | Tắt | `2.85 / 3.00 / 3.20 (NYMEX)` | `—` | `O1` khóa phiên NYMEX `13–20 UTC` (`SL [0.26..0.85], TP [0.33..1.38], RR=1.3`) + `O2` Liq Breakout Âu–Mỹ (`TP [0.38..1.65], RR=1.4`) + `O3` OB Breaker `5m/15m/1h` phiên NYMEX `12–20 UTC` (`max_chase=2.5, RR=1.5`). |

---

### 1.2 Bảng Sàn / Trần Dừng Lỗ (SL), Chốt Lời (TP) & Hòa Vốn (`SymbolRiskProfile` + Trần ATR Động)

Hệ thống kết hợp quy đổi khung Trigger ($\gamma_{\text{SL}}, \gamma_{\text{TP}}$), **Trần SL Động theo ATR (`MAX_SL_ATR_L1 = 2.2`, `MAX_SL_ATR_L2 = 1.8`)** và **Neo `50% CE` cho vùng dày (`> 1.5 × ATR_trig`)**:

| Mã Giao Dịch | Sàn SL Tuyệt Đối (`abs_min_dist`) | Sàn SL Động Chuẩn (`min_dist` / `ATR mult`) | Trần SL Chuẩn (`max_dist × γ_SL`) | Dải Chốt Lời Chuẩn (`[tp_floor, tp_ceiling] × γ_TP`) | Đệm Hòa Vốn (`be_offset`) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`BTCUSDc` *(Cơ sở 15m)*** | `160.0` giá | `min(280.0, 0.85 × ATR)` | `800.0 × γ_SL` | `[450.0, 1250.0] × γ_TP` | `25.0` giá |
| **`BTCUSDc [B1 5m / B12 5m / B11 3m]`** | **`420` giá** | `max(420, 0.85 × ATR)` | **`1000` (`4.2× ATR`)** | **`[672..1750]` (`RR = 1.6`; `B2 15m`: `SL [420..1150]`, `TP [700..1900]`, `RR = 1.6`)** | `25.0` giá |
| **`XAUUSDc` *(Chung / X1,X4 5m)*** | `3.50` giá | `min(7.55, 0.75 × ATR)` | `20.00 × γ_SL` | `[10.95, 28.00] × γ_TP` *(riêng `X1, X4, X9, X10, X11`: `SL [10..22], TP [15..34]`)* | `0.60` giá |
| **`XAUUSDc [X6 3min]`** | **`12.00` giá** | `max(12.0, 0.75 × ATR)` | **`25.00` (`<= 4.5 × ATR`)** | **`[15.00, 32.50]` (`RR = 1.3`)** | `0.60` giá |
| **`GBPUSDc`** | `0.00075` (`7.5 pips`) | `min(0.00090, 0.80 × ATR)` | `0.00185 × γ_SL` (`18.5p`) | `[0.00125, 0.00300] × γ_TP` | `0.00020` (`2.0p`) |
| **`EURUSDc`** | `0.00075` (`7.5 pips`) | `min(0.00075, 0.80 × ATR)` | `0.00150 × γ_SL` (`15.0p`) | `[0.00109, 0.00260] × γ_TP` | `0.00020` (`2.0p`) |
| **`USDJPYc [J1 30m]`** | **`0.140` (`14.0 pips`)** | `max(0.14, 0.80 × ATR)` | **`0.280` (`<= 3.8 × ATR`)** | **`[0.200, 0.450]` (`RR = 1.4`)** | `0.025` (`2.5p`) |
| **`USTECc [T1 5m]`** | **`38.0` điểm** | `max(38.0, 0.85 × ATR)` | **`130.0` (`<= 3.6 × ATR`)** | **`[50.0, 220.0]` (`RR = 1.35`)** | `3.0` điểm |
| **`USOILc [O1 5m]`** | **`0.260` giá** | `max(0.26, 0.85 × ATR)` | **`0.850` (`<= 3.6 × ATR`)** | **`[0.330, 1.380]` (`RR = 1.3`)** | `0.035` giá |

> **Cơ chế Co Giãn Biên SL/TP Động Theo `Rolling Median ATR_15m` 25 Ngày (`resolve_dynamic_sl_tp_bounds`):** Để triệt tiêu hiện tượng neo cứng điểm tuyệt đối (`Absolute Price Anchoring`) khi giá tài sản dịch chuyển $\pm 40\%$, toàn bộ dải sàn/trần trên tự động nhân với hệ số `regime_scale = Rolling_Median_ATR15m(2,400 bars) / ref_atr_15m` (có vùng đệm chống nhiễu `±10%` `[0.90, 1.10] -> 1.00x`, kẹp `[0.45x, 3.00x]` và sàn bảo vệ `% giá` `min_sl_pct_floor`), được cập nhật tự động mỗi giờ qua tiến trình In-Process Map Plan `1H` (`XX:00:05 UTC` trong `app/main.py`) và `tuning_run.py` (`04:00` hàng ngày).
> **Quy luật sống còn cho Khung Nhỏ (`1m / 3m / 5m`):** Khi hạ khung Trigger xuống `3min` (như `X6`), `ATR_trigger` giảm mạnh theo $\sqrt{\Delta t}$ nhưng biên độ râu quét phụ tại mỏ HTF không co nhỏ theo nến. Bắt buộc cấp trần ATR và sàn SL/TP tuyệt đối rộng hơn tương ứng với mỏ Setup/Macro để không bị quét râu oan trong vùng nhiễu trắng.

---

## 2. CÁC BÀI HỌC ĐỊNH LƯỢNG CHỐNG OVERFIT (`BUILDER v33`)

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
    1. **Trường hợp TP thực sự quá rộng (`short_of_TP1 >> past_TP1` kèm nhiều lệnh `BE 0R`):** Giá thường xuyên chạy được `+1.15R .. +1.50R` nhưng không chạm nổi ngưỡng `85% TP1` (ví dụ `TP = 1.8R` thì `85% TP1 = +1.53R` mới kích hoạt chốt 50%!), dẫn tới quay xe cắn `BE (0R)` hoặc `-1R SL` (điển hình trên các luồng quét đảo chiều khung nhỏ `3m/5m` như `XAU X6`, `USTEC T1`, `USOIL O1`, hoặc EMA pullback `XAU X7`). ➔ **Thu gọn TP về `1.30R – 1.40R` sẽ tăng vọt `TP%`, `Win%` và xóa hơn một nửa số lệnh `BE` lỡ sóng.**
    2. **Trường hợp `TR` là "cỗ máy gồng lãi vượt `TP1`" (`past_TP1` cao, `avg_TR >= +1.20R`):** Xuất hiện ở các luồng sóng cấu trúc / breakout khung lớn (`BTC B1, B3, B4, B7`, `XAU X1, X5, X8`, `USDJPY J1`). Giá đã đi qua `85% TP1`, bot chốt 50% ăn chắc rồi chủ động đẩy TP ra `Ext1..Ext3` để gồng sóng `+1.8R .. +2.9R` nên lúc đóng hiển thị nhãn `TRAIL`. ➔ **Tuyệt đối KHÔNG bóp TP và KHÔNG tắt `Part50% + Momentum Extension` trên nhóm này** (tắt `Extension` để lấy nhãn `Full TP` làm bốc hơi `~22R` lợi nhuận toàn danh mục!).

- **4 tham số điều khiển độ rộng TP & 2 "bẫy ngầm" rất dễ quên:**
  1. **`primary_rr` / `l2_primary_rr`:** Hệ số nhân mục tiêu gốc (`TP_dist = SL_dist × primary_rr`).
  2. **`tp_floor` (`l1_tp_floor`, `l2_tp_floor`, `cfg.tp_floor`) — ⚠️ BẪY SỐ 1:** Nếu chỉ hạ `primary_rr` (vd `1.8 ➔ 1.3`) mà quên hạ `tp_floor` (vd `tp_floor = 20` giá trên `XAU X6` khi `SL = 12` giá), hàm `max(tp_floor, SL × primary_rr)` sẽ ép ngược TP văng ra `20` giá (`1.67R`) như cũ!
     - **Công thức bắt buộc:** `tp_floor <= sl_min_dist × primary_rr`.
  3. **`tp_ceiling` (`l1_tp_ceiling`, `l2_tp_ceiling`, `cfg.tp_ceiling`) — ⚠️ BẪY PHIÊN MỸ:** Phiên Mỹ (`14:00–21:00 UTC`) cho phép trần SL nới `×1.25` (`US_SESSION_MAX_SL_MULT`). Nếu đặt `tp_ceiling` quá thấp (`< sl_max_dist_US × 1.25`), các lệnh SL rộng phiên Mỹ sẽ bị ép tỷ lệ `TP / SL < 1.20R`, khiến lệnh không bao giờ đủ biên kích hoạt `Break-Even 1.2R`!
     - **Công thức bắt buộc:** `tp_ceiling >= sl_max_dist_US × primary_rr`.
  4. **`l2_max_opposing_rr` & `l2_min_opposing_rr` — ⚠️ BẪY SỐ 2 (Riêng luồng `_select_target` như `X5 / E1`):** Các luồng `SFP` lõi ưu tiên nhắm vào bể thanh khoản đối diện trong dải `[l2_min_opposing_rr .. l2_max_opposing_rr]` (mặc định `[1.3 .. 2.0R]`), chỉ dùng `l2_primary_rr` khi không tìm thấy mỏ đối diện. Muốn thu gọn TP của `X5 / E1`, **phải hạ đồng bộ cả `l2_primary_rr` LẪN `l2_max_opposing_rr`**.

- **Mẹo Backtest Nhanh gấp 50 lần khi dò tham số TP / Vòng đời lệnh (`Fast Lifecycle Replay`):**
  - Các tham số đầu ra (`primary_rr`, `tp_floor`, `tp_ceiling`, `BE`, `Partial 50%`, `DefLock 38%`, `Extension`) **không làm thay đổi tín hiệu vào lệnh ban đầu**. Thay vì quét lại hàng vạn cây nến từ đầu cho mỗi mốc `RR`, hãy nạp trực tiếp mảng `trades` từ file `data/backtest_runs/run_*.json` gần nhất và chạy lại hàm `_sim_forward_live_parity()` trên luồng tick `SymbolPriceStream` (chỉ mất `~15 giây` cho `9` kịch bản × `13` luồng). Sau khi chọn được cấu hình tối ưu mới chạy `scripts/backtest_live_parity.py --full` tuần tự 1 lần cuối để ghi nhận cả các kèo mới được giải phóng nhờ thoát TP sớm.

---

### 3.2 Thủ thuật 2 — Chống Quét Râu Non trên Khung Nhỏ (`1m / 3m / 5m / 9m`)

- **Triệu chứng:** Lệnh bắt đúng chiều sóng lớn nhưng liên tục bị giật râu cắn `SL (-1R)` chỉ vài phút sau khi vào, rồi giá mới chạy thẳng một mạch về `TP`.
- **Nguyên nhân gốc:** Khi hạ khung Trigger xuống `3m / 5m`, chỉ báo `ATR_trigger` giảm mạnh theo $\sqrt{\Delta t}$, nhưng biên độ râu săn thanh khoản phụ (`secondary stop-hunt wick`) và độ giãn spread tại cản HTF là **hằng số vật lý của tài sản**.
- **Cách chỉnh đúng:**
  - Tuyệt đối không dùng trần ATR hẹp của khung `15m` (`1.8× / 2.2× ATR_trig`) cho khung nhỏ.
  - Cấp bộ override rộng cho khung `3m / 5m / 9m`: `buffer_atr_mult = 0.80 – 1.15`, `buffer_cap_atr = 1.00 – 1.35`, `max_sl_atr = 3.4 – 4.5`, `max_sl_chase_atr = 3.6 – 5.5` kèm sàn tuyệt đối `sl_min_dist` đủ thoát vùng nhiễu trắng (`XAU 3m >= 12.0`, `BTC 5m >= 320–420`, `JPY 5m >= 0.14`, `USTEC 5m >= 38`, `USOIL 5m >= 0.26`).
  - **⚠️ Bẫy lệch cặp `max_sl_chase_atr >> max_sl_atr` ("Cắt cụt SL treo lơ lửng"):** Nếu để `max_sl_chase_atr` lớn hơn xa `max_sl_atr` (ví dụ `5.2` vs `3.6` trên luồng Breakout như `USOIL O1`), các lệnh vào muộn có SL cấu trúc nằm giữa `[3.6× .. 5.2× ATR]` sẽ không bị lọc bỏ mà bị kéo SL xích lại ở `3.6× ATR` ngay trước đỉnh/đáy cản thật ➔ rất dễ bị râu test lại quét chết oan. Với luồng Breakout, hãy kéo `max_sl_chase_atr = max_sl_atr` (như `O1: 3.6 = 3.6`) kèm trần chống đuổi quá trớn `max_macro_e21_overshoot_atr <= 0.45` để đứng ngoài hoàn toàn khi sóng chữ V đã chạy quá xa qua `EMA21` khung Macro.

---

### 3.3 Thủ thuật 3 — Chống Chia Vụn Cỡ Mẫu (`Sample Fragmentation`) & Kiểm Soát Trùng Lệnh (`Overlap Audit`)

- **Bẫy chia vụn cỡ mẫu:** Nếu tách cùng một bộ khung thời gian + cùng cửa sổ phiên thành 3–4 luồng nhỏ theo từng loại nến/POI riêng lẻ (mỗi luồng chỉ được `6–9` lệnh / quý), pipeline Tuning `04:00` (`min_flow_trades = 8` trong `14/28` ngày) sẽ **vĩnh viễn không đủ cỡ mẫu** để tự tinh chỉnh, đồng thời thống kê trên `6–9` lệnh cực kỳ dễ ảo giác overfit.
  - **Giải pháp:** Hợp nhất các họ POI tương đồng trên cùng bộ khung/phiên thành một luồng duy nhất có đủ cỡ mẫu thay vì tách nhỏ manh mún (ngược lại, chỉ tách riêng khi cơ chế vào lệnh và hiệu suất thực sự phân kỳ như `X1` Strong OB và `X4` Breaker OB trên `XAU 5m/1h/4h`).
- **Kiểm toán trùng lệnh (`Overlap > 50%`):** Khi mở thêm luồng mới trên cùng một mã, luôn đo tỷ lệ lệnh mở cùng chiều trong khoảng `±30 phút` với các luồng hiện có. Nếu trùng `> 50%` (như `BTC B5` từng trùng `82%` với `BTC B1`), phải loại bỏ ngay luồng hiệu suất thấp hơn để tránh nhân đôi rủi ro ngầm trên cùng một nhịp giá.

---

### 3.4 Thủ thuật 4 — Tránh Bẫy "Sửa Code Mà Quên Đồng Bộ Thứ Tự Ưu Tiên 3 Tầng" (`3-Layer SSOT Config Precedence`)

- **Triệu chứng rất hay gặp:** Đã chỉnh thông số mặc định trong `symbol_profiles.py`, `experimental_flows.py` hoặc `configs/flows_seed.json`, nhưng khi chạy Backtest / WebApp vẫn thấy bot chạy theo thông số cũ!
- **Nguyên nhân:** Kiến trúc `EffectiveConfigSnapshot` (`app/effective_config.py`) ưu tiên **Tầng 1 (`data/paper_trading.sqlite3`: bảng `experimental_flow_configs` và `paper_symbol_auto_state`) ➔ Tầng 2 (`configs/flows_seed.json`) ➔ Tầng 3 (`Code Default`)** để bảo toàn kết quả tự học của Automation `04:00` và cấu hình Web UI. Nếu trong SQLite đang lưu override cũ, thay đổi ở `Code Default` hoặc `JSON Seed` sẽ bị ghi đè (có thể kiểm tra nguồn từng trường qua `radartrading_get_roster_ssot` ➔ `config_sources`).
- **Checklist bắt buộc mỗi lần chốt tham số mới (qua đầy đủ 5 cổng chống overfit):**
  1. Cập nhật mặc định đồng bộ tại Code (`app/configs/symbol_profiles.py`, `app/experimental_flows.py`) và JSON Seed (`configs/flows_seed.json`).
  2. Ghi cấu hình an toàn qua MCP tool **`radartrading_apply_verified_update`** (`tools/radartrading_ops/safe_patch.py`) hoặc `scripts/update_smc_params.py` để tự động kiểm tra khóa vị thế `OPEN` (`Open-Position Lock`) và đồng bộ 2 bảng SQLite *(cấm ghi SQL trực tiếp khi đang có vị thế mở)*.
  3. Nếu thay đổi logic sinh ứng viên hoặc công thức SL/TP, tăng **`BUILDER_VERSION + 1`** trong `app/configs/strategy_constants.py` để cache dataset của pipeline Tuning tự động rebuild sạch ở ca `04:00` hôm sau.
  4. Đồng bộ `1:1` sang `scripts/backtest_live_parity.py` & `scripts/tuning_common.py`, chạy `scripts/shift_left_check.py --quick` và đầy đủ các bộ unit test liên quan (WebApp tự hot-reload cấu hình sau `5s`, chỉ cần restart Uvicorn khi đổi mã nguồn Python). Khi chạy backtest lặp đa biến thể, ưu tiên nạp `MmapBundle` (`RADAR_VECTOR_MMAP_DIR`) và kết thúc mọi phiên nghiên cứu bằng `scripts/research_journal.py add` (kể cả khi `REJECTED`).

---

### 3.5 Thủ thuật 5 — Quy tắc Kiểm Chứng Kép Chống Overfit Trước Khi Lên Tiền Thật (`Two-Regime & Plateau Test`)

Không bao giờ đổi tham số chỉ vì tổng `Net R` toàn kỳ tăng nhẹ nếu chưa qua 3 bài kiểm tra sau:
1. **Đồng thuận trên cả 2 chế độ nguồn giá (`TICK-EXACT` + `OHLC-FALLBACK`):** Tham số tốt thật sự phải cải thiện (hoặc giữ vững) hiệu suất trên **cả tập Tick Bid/Ask thật gần nhất** lẫn **tập lịch sử OHLC xa hơn (3–4 tháng)**. Nếu thắng lớn ở lịch sử xa nhưng tụt dốc trên Tick thật gần nhất ➔ bác bỏ.
2. **Kiểm tra Bình nguyên lân cận (`Plateau` thay vì `Spike`):** Khi quét lưới (ví dụ `RR = 1.50, 1.40, 1.35, 1.30, 1.25`), vùng tối ưu phải tạo thành một dải đồi thoải đều nhau, tuyệt đối không chọn một mốc đơn lẻ vọt cao bất thường nằm kẹp giữa hai mốc thua lỗ.
3. **Cổng ủ mẫu `PAPER ➔ LIVE`:** Mọi luồng mới hoặc luồng đang âm kỳ vọng (như nhóm FX `GBP G1/G2`, `EUR E2/E3`, hoặc `BTC B6`) phải chạy `PAPER` cô lập cho đến khi tích lũy đủ `>= 15` lệnh đóng thực tế đạt `PF >= 1.30`, `Net > 0` và `MaxDD <= 12%` mới xét bật `LIVE`.

### 3.6 Thủ thuật 6 — Khiên Xu Hướng HTF cho Liquidity Breakout (`htf_bias_tf`) & Co Giãn `max_chase_atr` theo $\sqrt{\Delta t}$ (`2026-12-16`)

- **Khiên HTF cho `liq_breakout` khung nhỏ (`htf_bias_tf`):** Phá mỏ thanh khoản nội phiên (`5m/15m`) chỉ là *Acceptance / Expansion* khi cấu trúc khung lớn cùng chiều; ngược khung lớn là *Liquidity Run* nạp thanh khoản rồi đảo chiều. Với `poi_kind="liq_breakout"` có `htf_bias_tf`, bắt buộc `determine_structure_bias(htf.tail(80), left=swing_left) == macro_bias` trên nến `htf` đã đóng (`< 12` nến thì fail-closed). Đang bật: `X2` (`htf_bias_tf="2h"`, bậc `2x` trên `1h`: `+12.51R ➔ +14.69R`, `PF 1.57 ➔ 2.47`, `DD 4.72R ➔ 2.21R`), `O2` (`htf_bias_tf="4h"`: `+1.97R ➔ +5.78R`, `PF 1.05 ➔ 1.53`, `DD 7.05R ➔ 4.21R`), `G2` (`htf_bias_tf="4h"`: `-5.19R ➔ -1.65R`, `DD 7.02R ➔ 2.34R`, giữ `PAPER`).
- **Co giãn `l1_default_max_chase_atr` theo căn bậc hai thời gian ($\text{ATR}_{\Delta t} \propto \sqrt{\Delta t}$):** Ngưỡng `3.5x ATR_trigger` gốc của `5m` khi áp lên `15m/1h` (`G1`) và `30m/1h` (`J1` giai đoạn còn chạy L1 trước khi chuyển sang `range_mean_reversion`) tương đương đuổi xa `1.75–2.47x ATR_1h` khỏi Order Block `1h` (cuối sóng kiệt sức). Chuẩn hóa `l1_default_max_chase_atr = 1.75` (tâm bình nguyên `[1.25..2.25]`) giúp `G1` đảo chiều `-3.36R ➔ +3.42R` (`PF 0.74 ➔ 1.43`, `DD 6.89R ➔ 3.00R`, `Rejected Exp -0.685R`).
- **Giả thuyết đã kiểm chứng & bác bỏ:** Dịch `BE_TRIGGER_RR` toàn cục sang `1.0R` (`-9.91R`) hoặc `1.4R` (`MaxDD +1.30R`, `Tick-Exact -3.11R`) đều kém mốc `1.2R`; đổi trực tiếp `macro_tf` của `X2/O2` lên `4h` làm mất mỏ thanh khoản `1h` (`+14.48R ➔ +7.46R`).

### 3.7 Thủ thuật 7 — Lọc Bỏ Order Block HTF Đã Bị Phá Vỡ Trong Cổng `min_opposing_htf_ob_room_r` (`2026-12-20`)

- **Cơ chế vi cấu trúc & SMC:** Khi kiểm tra khoảng trống tới Order Block đối diện khung `1h/4h` (`min_opposing_htf_ob_room_r`), chỉ các Order Block còn nguyên vẹn (`find_unbroken_order_blocks()`: biên xa chưa bị thân nến đóng cửa phá vỡ sau `formed_at`) mới còn giá trị cản dòng tiền; OB đã bị đóng phá vỡ hoàn toàn đã mất hiệu lực hấp thụ.
- **Kiểm chứng Backtest True Live-Parity 180 ngày (`BTCUSDc`):** `B4` (`room_r=0.6`) giữ nguyên trung tính (`n=14, +4.49R, PF 1.75`); `B7` (`room_r=0.9`) tăng rõ rệt `Net +12.70R ➔ +15.80R`, `PF 1.75 ➔ 1.93`, `Win 60.5% ➔ 62.2%`, `MaxDD 4.06R` không đổi, `Half-1 +5.21R ➔ +8.31R`, `Half-2 +7.49R`, `Added=2 (+3.11R), Removed=0`. Bổ sung kiểm định vùng phẳng đa cửa sổ (`2026-12-25`) cho **`B2`** (`room_r=0.87`, tâm bình nguyên `[0.84..0.90]`): `Aug15 Net +20.38R ➔ +27.77R (+7.39R)`, `PF 1.45 ➔ 1.73`, `MaxDD 8.31R ➔ 6.98R`, `RejExp = -0.148R`; `Full 1Y-2026 Net +20.23R ➔ +33.47R (+13.24R)`, `PF 1.13 ➔ 1.25`, `MaxDD 18.89R ➔ 15.36R`, `Blind OOS H1 -0.16R ➔ +5.70R`. Đã đồng bộ `1:1` giữa `app/experimental_flows.py`, `configs/flows_seed.json`, SQLite và `scripts/backtest_live_parity.py`.

### 3.8 Thủ thuật 8 — Định Giá Độc Lập `SL ⊥ TP ➔ R:R Gate` (`Tiered Clear-Path DOL TP`, `2026-12-28`)

- **Bằng chứng Ablation Đóng Góp Biên (`Marginal Value`):**
  - Mọi thử nghiệm can thiệp trực tiếp vào SL (`V1` từ chối kẹp SL trên POI HTF rộng: `-51.74R, RejExp=+0.402R`; `V1b` bỏ sàn SL ép sát cấu trúc: `-14.04R`; `V4_SL` nới rộng SL vòng qua mỏ thanh khoản lân cận: `-10.58R, RejExp=+1.364R` do pha loãng mẫu số `1R` làm trễ `BE +1.2R`) đều có **Marginal Value âm** và đã bị bác bỏ vĩnh viễn.
  - Ngược lại, giữ nguyên `SL` chuẩn (`legacy_clamped`) rồi định giá **`TP` độc lập theo Bản đồ Thanh khoản Phân tầng (`tp_mode = "tiered_clear_path_dol"` tại tâm vùng phẳng `min_effective_rr=1.22, max_dol_rr_cap=1.90, outward_extra_rr=0.28, dol_front_run_atr=0.11`)** vượt toàn bộ 5 cổng chống overfit kèm vùng phẳng liên tiếp `3/5–5/5` điểm trên **cả `45 ngày` lẫn `90 ngày`** ở **7 luồng (`X2, X7, X10, X11, B2, B4, B6`)**: tăng tổng cộng **`+6.16R` (45d)** và **`+9.77R` (90d)** với `0` luồng âm, xóa cờ `CREEPING_SL_ALERT` và giảm `MaxDD -1.09R` trên `B4`. Các điểm nhọn đơn lẻ (`X3, X5, B5`) và các luồng không hưởng lợi giữ nguyên `tp_mode = "legacy_rr"`.

### 3.9 Thủ thuật 9 — Điều phối Quét Lưới Đa Luồng (`Quant Tournament Harness`) & Giải Phẫu Săn SL (`Anti-Hunt Forensics`)

- **Giải phẫu X-Quang & Anti-Hunt Forensics (`entry_autopsy.py` & `radartrading_inspect_trade_xray`):** Trước khi sửa tham số cho một luồng yếu, chạy `.venv\Scripts\python.exe .agents/skills/quant-entry-optimizer/scripts/entry_autopsy.py --manifest <run.json> --flows <F>` để phân rã 4 bệnh lý lệnh `SL` (`STOP_HUNT_INDUCEMENT`, `DEEP_EARLY_ENTRY`, `GIVEBACK_OPPOSING_BARRIER`, `WRONG_BIAS_OR_CHASE`), kiểm tra độ dốc trượt SL cuối kỳ (`CREEPING_SL_ALERT`) và 5 lỗ hổng phơi nhiễm săn SL (`UNSWEPT_LIQUIDITY_MAGNET_AT_SL`, `SL_INSIDE_SAME_SIDE_HTF_POI_BELLY`, `MID_AIR_CLAMPED_SL`, `PRE_SWEEP_COLD_ENTRY`, `UNFAVORABLE_DEALING_RANGE_CHASE`).
- **Quét lưới đa luồng an toàn RAM (`tools/quant_tournament_harness.py`):**
  1. `scout`: Chọn top luồng ưu tiên tối ưu từ manifest baseline và nhóm theo họ POI.
  2. `run-grid`: Quét `>= 3–5` điểm lân cận trên cùng `start_utc` với `Memory-Aware Semaphore` (giữ `>= 2.5 GB` RAM trống, hỗ trợ `--mmap-dir scratch/vector_mmap/daily_shared --persist-mmap` tái dùng `MmapBundle` zero-copy và tự bỏ qua điểm đã `REJECTED`).
  3. `referee`: Chấm đồng thời 5 cổng chống overfit kèm `Plateau Gate` (`>= 3` điểm lân cận liên tiếp dương, tự loại `REJECTED_SPIKE`).

---

## 4. GIAO THỨC TỰ TINH CHỈNH THAM SỐ 14/28 NGÀY — 7 CỔNG THỐNG KÊ CỨNG

Vào lúc **`04:00 GMT+7` hàng ngày**, `scripts/tuning_run.py` quét cửa sổ cuốn chiếu **`14 ngày`** (`17` luồng khung nhỏ `3m/5m`: `X1, X2, X4, X6, X9, X10, X11, B1, B3, B7, B8, B11, B12, T1, O1, O2, O3`) và **`28 ngày`** (`17` luồng khung `>= 15m`: `X3, X5, X7, X8, B2, B4, B5, B6, B9, B10, E1, E2, E3, G1, G2, G4, J1`, trong đó các slot lõi `X5, E1, G1` vẫn có mặt trong dataset cấp mã `14d`) với `BUILDER_VERSION = 33` trên nhóm 5 tham số tín hiệu (`displacement_mult`, `max_penetration_atr`, `min_wick_body_ratio`, `eqh_tolerance_atr`, `swing_left`). Một đề xuất chỉ được phép áp dụng khi **vượt đồng thời cả 7 cổng cứng + Chặn `CREEPING_SL_ALERT` + Holdout OOS 30%** trong [`TUNING_RULES`](../app/configs/strategy_constants.py):

1. **Độ phủ dữ liệu:** $\ge 9.0$ ngày giao dịch thực tế trong 14 ngày.
2. **Cỡ mẫu tối thiểu:** $n_{\text{tổng}} \ge 12$ lệnh đóng (hoặc riêng luồng đang xét $n_{\text{flow}} \ge 8$ lệnh).
3. **Tác động thực chất:** Làm thay đổi kết quả của $\ge 3$ lệnh thực tế so với cấu hình đang chạy.
4. **Kỳ vọng biên dương:** $\Delta \text{Exp}[R] \ge +0.12R/\text{lệnh}$ (hoặc riêng luồng xét $\Delta \text{Exp}[R_{\text{flow}}] \ge +0.15R$ mà không làm âm kỳ vọng gộp).
5. **Tăng tổng lợi nhuận ròng:** $\Delta \Sigma R \ge +1.50R$ (nghiêm cấm cắt lệnh làm đẹp trung bình nhưng gây giảm tổng lãi).
6. **Ổn định hai nửa thời gian & ưu thế ngày thắng:** Cả nửa đầu lẫn nửa sau cửa sổ không kém live quá `0.05R`; cải thiện trên $\ge 2$ ngày và số ngày tốt $>$ số ngày xấu.
7. **Bình nguyên lân cận (`Anti-Spike Plateau`):** Trung bình kỳ vọng của 2 điểm lưới liền kề không thấp hơn cấu hình live + không vi phạm khóa **`Cooldown 3 ngày`** và hạn ngạch tối đa `1 tham số L1 + 1 tham số L2 / mã / lần chạy`.

---

## 5. KIỂM CHỨNG BỘ LỌC NGỮ CẢNH 7 YẾU TỐ (`MarketContext` Pareto — 60 Ngày Tick Live-Parity)

> *(Nhãn lịch sử tại thời điểm kiểm định 60 ngày: `L1 / L2` trên `XAUUSDc` tương ứng `X1 / X5`; `L1` trên `BTCUSDc` tương ứng `B1` trong roster `34` luồng hiện hành.)*

Kiểm định trên `384` lệnh closed của `XAUUSDc` (`L1, L2, X2–X4, X6–X8`, `n=170`) và `BTCUSDc` (`L1, B2–B10`, `n=214`):
- **`XAUUSDc`:** `Net +70.85R → +74.35R`, `PF 2.20 → 2.77`, `Win% 65.3% → 70.0%` (`Rej=30`: cứu `17` SL / cắt `13` Win, `RejExp = -0.117R`).
- **`BTCUSDc`:** `Net +91.38R → +96.34R`, `PF 2.17 → 2.51`, `Win% 63.6% → 66.7%`, `MaxDD 6.11R → 5.95R` (`Rej=22`: cứu `14` SL / cắt `8` Win, `RejExp = -0.225R`).
- **Tổng hợp (`XAU + BTC`):** `Net +162.23R → +170.69R (+8.46R)`, `PF 2.18 → 2.61`, `Win% 64.3% → 68.1%`, `MaxDD 8.03R → 7.88R`, `RejExp = -0.163R`. Ổn định trong vùng phẳng `max_breakout_stretch_atr = 2.5..2.7` và `max_box_atr = 1.8..2.2`; kiểm định toàn bộ 8 gate bổ sung (`C1–C8`) đều có `Marginal Value` âm/nhiễu nên bị loại bỏ.

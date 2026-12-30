# Sổ tay Chẩn đoán Bệnh lý Entry & Giải pháp Định lượng SMC (34 Luồng RadarTrading)

Tài liệu tham chiếu nội bộ cho Skill `quant-entry-optimizer`. Dùng để chuyển hóa số liệu từ `entry_autopsy.py` thành giả thuyết cải tiến đúng bản chất *Market Microstructure / SMC / ICT*.

---

## 1. Bảng Ánh xạ 4 Bệnh lý Lệnh Thua (`SL`) ➔ Giải pháp Chuẩn SMC

### A. `STOP_HUNT_INDUCEMENT` cao (`>= 25%` tổng số lệnh SL)
- **Triệu chứng trên X-Quang:** Giá vừa khớp lệnh thì cắn SL, chỉ lố qua SL `<= 0.75R` rồi lập tức đảo chiều chạy vượt `+1.0R` theo đúng hướng dự kiến trong vòng `12h`.
- **Bản chất Vi cấu trúc:**
  - Lệnh vào tại **vùng nhử thanh khoản đầu tiên (*Inducement / First Touch*)** ngay trước bể thanh khoản thật, hoặc điểm đón POI đặt ở mép râu quá nông thay vì *Consequent Encroachment (50% CE)* / thân OB.
  - Trên các luồng SFP / Sweep (`X5, X6, E1, B5, B8, T1`): Nhịp quét đầu mới chạm mép râu đơn lẻ, dòng tiền tổ chức làm thêm nhịp *Double-Sweep* quét râu vừa tạo rồi mới đẩy thật.
- **Hướng giải pháp đúng chuẩn SMC (KHÔNG co hẹp SL):**
  - Với luồng cấu trúc `OB / FVG / Breaker / Unicorn` (`B1, B3, B11, X1, X4, X9, G1, G4, O3`): Kiểm tra điều kiện loại `fvg_inducement_under_ob` (FVG nằm lơ lửng ngay trước một Strong OB chưa chạm), hoặc yêu cầu nến Trigger có từ chối thanh khoản (`sweep/wick rejection`) tại vùng POI trước khi nổ `MSS`.
  - Với luồng `Swing-Sweep / SFP`: Kiểm tra cơ chế `allow_double_sweep` (không để râu thăm dò đầu tiên chưa đóng thân nến phá vỡ làm mất hiệu lực mốc thanh khoản gốc).
  - Với mọi luồng khung nhỏ (`3m/5m/9m`): Tuyệt đối **cấm co hẹp sàn SL**; kiểm tra xem `sl_min_dist` hoặc `buffer_atr_mult` có đang bị ép sát vùng nhiễu spread/râu phụ không.

### B. `DEEP_EARLY_ENTRY` cao
- **Triệu chứng trên X-Quang:** Sau khi cắn SL, giá đi lố sâu `> 0.75R` (thường chạm tới OB/Liquidity khung `Setup 15m/1h` sâu hơn bên dưới) rồi mới đảo chiều chạy vượt `+1.0R`.
- **Bản chất Vi cấu trúc:** Tín hiệu Trigger nổ ở vùng *Premium/Discount* chưa đủ chiết khấu (vào BUY ở nửa trên con sóng hoặc SELL ở nửa dưới con sóng hồi).
- **Hướng giải pháp đúng chuẩn SMC:**
  - Kiểm tra ngưỡng chiết khấu sóng `L1_DISCOUNT_PULLBACK_CAP` / độ giãn `max_chase_atr`.
  - Ưu tiên vùng POI nằm trong vùng Discount (`< 50%` dealing range cho BUY) / Premium (`> 50%` cho SELL) hoặc gần cực trị thanh khoản phiên.

### C. `GIVEBACK_OPPOSING_BARRIER` cao (`MFE >= +0.65R` nhưng kết thúc bằng `SL`)
- **Triệu chứng trên X-Quang:** Entry bắt **đúng nhịp sóng** (lệnh đi có lãi `+0.65R .. +1.15R`), nhưng chưa kịp chạm `+1.2R` (mốc kích hoạt Auto Break-Even) hoặc `85% TP` (mốc Partial TP / Defensive Lock) thì đập vào cản đối diện và quay đầu cắn `direct_sl`.
- **Bản chất Vi cấu trúc:**
  - Điểm vào lệnh nằm quá sát một **bức tường đối diện trên khung lớn (`Opposing 1H/4H Strong OB` hoặc `Key Liquidity Pool`)**, khiến dư địa thực tế (*Room-to-Barrier*) nhỏ hơn `1.2R`.
  - Hoặc `primary_rr` / `tp_floor_override` đang neo mục tiêu xa hơn biên độ sóng trung bình thực tế của khung giờ đó.
- **Hướng giải pháp đúng chuẩn SMC:**
  - Kiểm tra chốt chặn **Opposing HTF Room Gate** (`min_opposing_htf_ob_room_r`, hiện đang bật trên **5 luồng BTC**: `B2=0.87`, `B4=0.60`, `B7=0.90`, `B9=0.80`, `B10=1.00`): Từ chối Entry nếu khoảng trống tới `Strong OB / Key Pool` đối diện chưa bị phá nhỏ hơn ngưỡng `room_r` (chỉ tính *unbroken OB*).
  - Kiểm tra cơ chế mục tiêu thanh khoản phân tầng **`tp_mode = "tiered_clear_path_dol"`** (`select_tiered_clear_path_dol_target`, hiện đang bật trên **7 luồng**: `X2, X7, X10, X11, B2, B4, B6`; đệm `spread + slippage + 0.11×ATR`, chặn tường `PMH/PML` / `4H OB` `< 0.85R`, cổng độc lập `R:R >= 1.22R`, trần `1.90R`; `27` luồng còn lại dùng `legacy_rr` + `adjust_tp_for_htf_barriers`).
  - Kiểm tra phân phối `MFE P50 / P75` của luồng để đánh giá xem `primary_rr` hiện hành có đang đặt trên vùng đứt gãy thanh khoản không.

### D. `WRONG_BIAS_OR_CHASE` cao (`MFE < +0.40R`, giá đi ngược một mạch)
- **Triệu chứng trên X-Quang:** Vừa khớp lệnh là âm ngay, `MFE` trung vị rất thấp (`< 0.30R`), cắn SL nhanh và sau đó giá tiếp tục chạy xa theo chiều ngược lại.
- **Bản chất Vi cấu trúc:**
  - Luồng xu hướng / Breakout (`X2, X7, X8, B2, B6, E2, G2, O2`) nhảy vào đúng cây nến **Climax / Exhaustion** cuối sóng (`mss_ratio` quá lớn hoặc giá đã giãn quá xa `EMA21` của khung `Setup/Macro`).
  - Hoặc luồng đảo chiều / hồi quy đang đánh cản đầu tàu hỏa (*Counter-Impulse*) khi khung `Macro` vừa mở biên có thân nến đóng đặc (*Marubozu / High Displacement*).
- **Hướng giải pháp đúng chuẩn SMC:**
  - Với luồng thuận xu hướng / Breakout: Kiểm tra trần chống cạn kiệt `max_mss_body_atr`, `max_chase_atr`, `max_setup_e21_stretch_atr` và cooldown mỏ thanh khoản vừa thất bại (`failed_pool_cooldown_hours`).
  - Với luồng ăn hồi / đảo chiều: Kiểm tra khiên độ dốc/khoảng cách `max_macro_e21_counter_atr` hoặc đồng thuận cấu trúc `align_setup_bias` (`Setup == Macro`).

---

## 2. Bản đồ Nhanh 34 Cá thể Luồng theo Nhóm Bản chất POI

Khi đề xuất bộ lọc, luôn tôn trọng bản chất thiết kế riêng của từng nhóm luồng (không áp rập khuôn luật của Breakout sang SFP/Mean-Reversion và ngược lại):

1. **Nhóm Institutional OB / OB+FVG (`smc_poi_stack`):**
   - `BTC B1` (`5m/1h/4h`, OB+FVG, `1h==4h`, khiên `EMA21_4H 0.25x`), `XAU X1` (`5m/1h/4h`, Strong OB `ob_only`, Âu–Mỹ, `max_chase=2.0`), `GBP G1` (`15m/1h/4h`, Strong OB `ob_only`, `max_chase=1.75`).
2. **Nhóm Key Liquidity SFP (`key_liquidity_sfp` & `sfp_sweep`):**
   - `XAU X5` (`15m/1h/4h`, `score >= 3.0`, bỏ HTF Swing), `XAU X6` (`3m/9m/45m` Scalp xuyên phiên, `score >= 3.0`), `BTC B8` (`3m/9m/1h`, 24/7, `score >= 2.75`), `EUR E1` (`30m/1h/4h`, Âu–Mỹ, `1h == 4h`, `htf_bias_tf="1d"`, `ADX_1h <= 22.5`, `score >= 2.5`).
3. **Nhóm OB Breaker (`breaker_ob`):**
   - `XAU X4` (`5m/1h/4h`, Âu–Mỹ), `BTC B3` (`5m/15m/1h`, 24/7), `GBP G4` (`15m/1h/4h`, Âu–Mỹ, `1h==4h`), `USOIL O3` (`5m/15m/1h`, NYMEX `12–20 UTC`).
4. **Nhóm ICT Unicorn, 2022 ICT Model, Silver Bullet & OTE Confluence (`unicorn`, `ict_2022`, `silver_bullet`, `ote_confluence`):**
   - `XAU X9` (`5m/1h/4h`, Âu–Mỹ, `Breaker ∩ FVG`, `RR=1.8`), `BTC B11` (`3m/9m/1h`, 24/7, `Breaker ∩ FVG`, `RR=1.6`), `XAU X10` (`3m/9m/45m`, Âu–Mỹ, `9m Sweep → 3m FVG`, `9m == 45m`, `RR=1.8`), `XAU X11` (`5m/1h/4h`, ICT Silver Bullet Killzone LDN/NY, `RR=1.6`), `BTC B12` (`5m/15m/1h`, ICT OTE `0.62–0.79 ∩ POI`, `15m == 1h`, `RR=1.6`).
5. **Nhóm Liquidity Acceptance Breakout (`liq_breakout`):**
   - `XAU X2` (`5m/15m/1h`, `htf_bias_tf="2h"`), `BTC B6` (`15m/1h/4h`, cooldown mỏ `12h`), `EUR E2` (`15m/1h/4h`), `GBP G2` (`15m/1h/2h`, `htf_bias_tf="4h"`), `USOIL O2` (`5m/15m/1h`, `htf_bias_tf="4h"`).
6. **Nhóm Broken Liquidity S/R Flip Retest (`liq_flip_retest`):**
   - `XAU X3` (`15m/1h/4h`), `BTC B7` (`5m/15m/1h`, cản `OB >= 0.90R`), `EUR E3` (`15m/1h/4h`).
7. **Nhóm Trend Pullback, Range Breakout, Range Mean-Reversion, V-Reversal & Swing-Sweep RSI Div:**
   - Pullback `EMA21` (`ema_pullback`): `XAU X7` (`15m/1h/4h`), `BTC B2` (`15m/1h/4h`).
   - Range Breakout (`range_breakout`): `XAU X8` (`15m/1h/4h`), `BTC B9` (`15m/1h/4h`, `box <= 4.2 ATR`).
   - Range Mean Reversion (`range_mean_reversion`): `BTC B10` (`15m/1h/4h`, Á & cuối tuần, `D1 Guard`), `JPY J1` (`30m/1h/4h`, 24h, `D1 Guard`).
   - V-Reversal Breakout (`v_reversal_breakout`): `BTC B4` (`15m/1h ngược 4h`), `USOIL O1` (`5m/15m/1h` NYMEX `13–20 UTC`).
   - Swing-Sweep Wilder RSI Divergence (`swing_sweep_div`): `BTC B5` (`15m/1h/4h`), `USTEC T1` (`5m/15m/1h` `06–13 UTC`, `allow_double_sweep=True`).

---

## 3. Ranh giới Bất biến Không Được Đề Xuất Phá Vỡ

- **Không co hẹp SL khung nhỏ** (`3m/5m/9m`) tuyến tính theo `ATR_trigger` khiến SL rơi vào nhiễu quét râu phụ.
- **Không sửa ranh giới an toàn hạ tầng:** Khóa giao phiên `21:00–00:29 UTC`, rủi ro `2%/lệnh`, cô lập `1 lệnh/luồng`, ngắt mạch ngày `-3.0R/luồng` trên `XAU / BTC / USTEC / USOIL`.
- **Luôn kiểm tra chéo cả `Tick-Exact` lẫn `Full Window`:** Với khung Scalp (`3m/5m`), ưu tiên đặc biệt kết quả trên tập `Tick-Exact` để không bị ảo giác khớp nến OHLC.

---

## 4. Playbook Tư Duy Ngược: 5 Lỗ Hổng Bị Nhà Cái Săn (`anti_hunt_forensics`) ➔ Kỹ Thuật Ẩn Mình Không Phình `1R`

> **Định luật Thực nghiệm Cốt lõi (`rj_20261228T081844Z_6f2422`):** Nếu giữ nguyên Entry đuổi ở giá đóng cửa trên cao mà chỉ **nới rộng SL thụ động / bỏ cắt trần `sl_max_dist`**, khoảng cách `1R` bị phình to sẽ làm trễ mốc `Auto BE (+1.2R)` và đẩy `TP` ra ngoài tầm với, gây sụt giảm mạnh `Net R` (`-10.58R` đến `-51.74R`). Mọi giải pháp ẩn mình khỏi cuộc săn của Smart Money bắt buộc phải **tối ưu vị trí/thời điểm Entry** để vừa đặt được SL ở vùng cạn thanh khoản vừa giữ `1R` gọn:

| Cờ Lỗ hổng (`anti_hunt_forensics`) | Cơ chế Nhà Cái Săn SL | Giải pháp Ẩn Mình Đúng Chuẩn SMC (Giữ `1R` gọn) |
| :--- | :--- | :--- |
| **`UNSWEPT_LIQUIDITY_MAGNET_AT_SL`** | Ngay sát hoặc sau SL (`<= 0.85R`) vẫn còn cụm `EQL/EQH`, `PDL/PDH`, `Session High/Low` chưa bị quét râu — đóng vai trò nam châm hút nhà cái đẩy giá xuyên qua SL để khớp lệnh lớn. | Chuyển sang đón **Post-Sweep** (`require_sweep_confirm = True` trên Mean-Rev như `J1`; xử lý *Double-Sweep* `allow_double_sweep = True` trên SFP/Div như `X5, B5`); từ chối Entry nếu sát dưới SL còn `EQL/EQH` nguyên vẹn chưa quét. |
| **`SL_INSIDE_SAME_SIDE_HTF_POI_BELLY`** | SL đặt ở `50% CE` giữa bụng một khối `1H/4H OB` dày hoặc lơ lửng trên một khối OB gốc chưa khai thác; nhà cái hồi sâu về `OTE 62%–79%` của khối OB sẽ quét sạch SL này. | Đợi giá chiết khấu sâu về `OTE 62%–79%` / `50% CE` của khối POI trước khi kích hoạt Entry (tương tự cơ chế `ote_confluence` của `B12`), hoặc bật `enable_fvg_inducement_shield` loại FVG mồi lơ lửng trước OB. |
| **`MID_AIR_CLAMPED_SL`** | Entry đuổi theo cây nến xung lực/breakout quá dài nên `sl_max_dist` cắt cụt và kéo SL treo lơ lửng ngay giữa thân nến / khoảng trống FVG chưa lấp. | Không vào Market đuổi đỉnh nến khi khoảng cách tới đáy cấu trúc vượt trần; chuyển sang đón nhịp hồi lấp FVG/retest biên (trên `ict_2022`, `silver_bullet`, `ema_pullback`) hoặc siết `max_chase_atr` / `max_sl_chase_atr`. |
| **`PRE_SWEEP_COLD_ENTRY`** | Bot vào lệnh "lạnh" ngay lần chạm EMA/BB/POI đầu tiên khi trước đó chưa có bất kỳ cây nến nào quét thanh khoản vi mô (*No Fuel*). | Yêu cầu xác nhận râu từ chối thanh khoản (`sweep_reject` / `wick_body_ratio`) tại vùng đón giá trước hoặc ngay trên cây nến xác nhận `MSS`. |
| **`UNFAVORABLE_DEALING_RANGE_CHASE`** | Mua ở miền đắt `Premium (> 58%)` hoặc Bán ở miền rẻ `Discount (< 42%)` của biên sóng `Setup`, dễ dính nhịp hồi cân bằng `50% Equilibrium`. | Khóa ngưỡng chiết khấu sóng (`discount_pullback_cap`) hoặc chặn đuổi cuối sóng giãn xa `EMA21`. |

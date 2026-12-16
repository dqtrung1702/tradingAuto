# Sổ tay Chẩn đoán Bệnh lý Entry & Giải pháp Định lượng SMC (24 Luồng RadarTrading)

Tài liệu tham chiếu nội bộ cho Skill `quant-entry-optimizer`. Dùng để chuyển hóa số liệu từ `entry_autopsy.py` thành giả thuyết cải tiến đúng bản chất *Market Microstructure / SMC / ICT*.

---

## 1. Bảng Ánh xạ 4 Bệnh lý Lệnh Thua (`SL`) ➔ Giải pháp Chuẩn SMC

### A. `STOP_HUNT_INDUCEMENT` cao (`>= 25%` tổng số lệnh SL)
- **Triệu chứng trên X-Quang:** Giá vừa khớp lệnh thì cắn SL, chỉ lố qua SL `<= 0.75R` rồi lập tức đảo chiều chạy vượt `+1.0R` theo đúng hướng dự kiến trong vòng `12h`.
- **Bản chất Vi cấu trúc:**
  - Lệnh vào tại **vùng nhử thanh khoản đầu tiên (*Inducement / First Touch*)** ngay trước bể thanh khoản thật, hoặc điểm đón POI đặt ở mép râu quá nông thay vì *Consequent Encroachment (50% CE)* / thân OB.
  - Trên các luồng SFP / Sweep (`X5, X6, E1, B5, T1`): Nhịp quét đầu mới chạm mép râu đơn lẻ, dòng tiền tổ chức làm thêm nhịp *Double-Sweep* quét râu vừa tạo rồi mới đẩy thật.
- **Hướng giải pháp đúng chuẩn SMC (KHÔNG co hẹp SL):**
  - Với luồng cấu trúc `OB / FVG / Breaker` (`B1, X1, G1, J1, X4, B3`): Kiểm tra điều kiện loại `fvg_inducement_under_ob` (FVG nằm lơ lửng ngay trước một Strong OB chưa chạm), hoặc yêu cầu nến Trigger có từ chối thanh khoản (`sweep/wick rejection`) tại vùng POI trước khi nổ `MSS`.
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
  - Kiểm tra chốt chặn **Opposing HTF Room Gate** (tương tự `min_opposing_htf_ob_room_r` đang có trên `B7` hoặc `adjust_tp_for_htf_barriers`): Từ chối Entry nếu khoảng trống tới `Strong OB / Key Pool` đối diện chưa bị phá nhỏ hơn `0.9R - 1.1R`.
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

## 2. Bản đồ Nhanh 24 Cá thể Luồng theo Nhóm Bản chất POI

Khi đề xuất bộ lọc, luôn tôn trọng bản chất thiết kế riêng của từng nhóm luồng (không áp rập khuôn luật của Breakout sang SFP và ngược lại):

1. **Nhóm Institutional OB / OB+FVG (`SMCAutoManager` Slot 1):**
   - `BTC B1` (`5m/1h/4h`, OB+FVG, `1h==4h`), `XAU X1` (`5m/1h/4h`, Strong OB `ob_only`, Âu–Mỹ), `GBP G1` (`15m/1h/4h`, Strong OB `ob_only`), `JPY J1` (`30m/1h/4h`, Strong OB `ob_only`, Âu–Mỹ).
2. **Nhóm Key Liquidity SFP (`SMCAutoManager` Slot 2 & Experimental SFP):**
   - `XAU X5` (`15m/1h/4h`, `score >= 3.0`, bỏ HTF Swing), `XAU X6` (`3m/9m/45m` Scalp xuyên phiên, `score >= 3.0`), `EUR E1` (`30m/1h/4h`, Âu–Mỹ, `score >= 2.5`).
3. **Nhóm OB Breaker (`ExperimentalFlowManager`):**
   - `XAU X4` (`5m/1h/4h`, Âu–Mỹ), `BTC B3` (`9m/20m/4h`, 24/7).
4. **Nhóm Liquidity Acceptance Breakout (`liq_breakout`):**
   - `XAU X2` (`5m/15m/1h`), `BTC B6` (`15m/1h/4h`), `EUR E2` (`15m/1h/4h`), `GBP G2` (`15m/1h/4h`), `USOIL O2` (`5m/15m/1h`).
5. **Nhóm Broken Liquidity S/R Flip Retest (`liq_flip_retest`):**
   - `XAU X3` (`15m/1h/4h`), `BTC B7` (`5m/15m/1h`), `EUR E3` (`15m/1h/4h`).
6. **Nhóm Trend Pullback & Range / V-Reversal Breakout & Swing-Sweep RSI Div:**
   - Pullback `EMA21`: `XAU X7` (`15m/1h/4h`), `BTC B2` (`15m/1h/4h`).
   - Range Breakout: `XAU X8` (`15m/1h/4h`).
   - V-Reversal Breakout: `BTC B4` (`15m/1h ngược 4h`), `USOIL O1` (`5m/15m/1h` NYMEX).
   - Swing-Sweep Wilder RSI Divergence: `BTC B5` (`15m/1h/4h`), `USTEC T1` (`5m/15m/1h` `06–13 UTC`).

---

## 3. Ranh giới Bất biến Không Được Đề Xuất Phá Vỡ

- **Không co hẹp SL khung nhỏ** (`3m/5m/9m`) tuyến tính theo `ATR_trigger` khiến SL rơi vào nhiễu quét râu phụ.
- **Không sửa ranh giới an toàn hạ tầng:** Khóa giao phiên `21:00–00:29 UTC`, rủi ro `2%/lệnh`, cô lập `1 lệnh/luồng`, ngắt mạch ngày `-3.0R/luồng` trên `XAU / BTC / USTEC / USOIL`.
- **Luôn kiểm tra chéo cả `Tick-Exact` lẫn `Full Window`:** Với khung Scalp (`3m/5m`), ưu tiên đặc biệt kết quả trên tập `Tick-Exact` để không bị ảo giác khớp nến OHLC.

# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:36+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_max_atr\B1`
- **Luồng đánh giá:** `B1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `5` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `max_sl_atr = 5` (`dNet=+0.83R`, `dMaxDD=-0.02R`, `RejExp=+0.000R`, dải bình nguyên `6` điểm `[3.0, 5.4]`)

## Lưới Tham số `max_sl_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `3` | 8 | `100%` | `+1.97R` | `+0.27R` | `1.48` | `2.05R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->33%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `3.4` | 8 | `100%` | `+1.95R` | `+0.25R` | `1.48` | `2.06R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->33%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `3.8` | 8 | `100%` | `+1.88R` | `+0.18R` | `1.46` | `2.06R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->33%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `4.6` | 8 | `100%` | `+2.41R` | `+0.71R` | `1.56` | `2.09R` | `0 rem` | `FAIL` | `PASS:IMPROVING (60%->33%)` | 6 | `PLATEAU_PASS` | **REJECTED** |
| `5` | 8 | `100%` | `+2.53R` | `+0.83R` | `1.61` | `2.03R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->33%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `5.4` | 8 | `100%` | `+2.53R` | `+0.83R` | `1.61` | `2.03R` | `-1.047R` | `PASS` | `PASS:IMPROVING (60%->33%)` | 6 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_atr` | `5` | `+0.83R` | `+0.51R` | `-0.02R` | `0 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_sl_atr` | `5.4` | `+0.83R` | `+0.51R` | `-0.02R` | `1 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_sl_atr` | `3` | `+0.27R` | `+0.51R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_sl_atr` | `3.4` | `+0.25R` | `+0.51R` | `+0.01R` | `0 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 5 | `max_sl_atr` | `3.8` | `+0.18R` | `+0.51R` | `+0.01R` | `0 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 6 | `max_sl_atr` | `4.6` | `+0.71R` | `+0.51R` | `+0.04R` | `0 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **REJECTED** |

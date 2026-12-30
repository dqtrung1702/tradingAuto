# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:37+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_chase_atr\B1`
- **Luồng đánh giá:** `B1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `max_sl_chase_atr = 6.5` (`dNet=+1.07R`, `dMaxDD=-0.04R`, `RejExp=-1.047R`, dải bình nguyên `3` điểm `[6.0, 7.0]`)

## Lưới Tham số `max_sl_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `4` | 2 | `100%` | `-0.15R` | `-1.85R` | `0.88` | `0.00R` | `+0.089R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (100%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.5` | 7 | `100%` | `+0.76R` | `-0.94R` | `1.18` | `3.27R` | `-0.430R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (75%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `5` | 8 | `100%` | `+1.70R` | `+0.00R` | `1.39` | `2.05R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `6` | 8 | `100%` | `+1.74R` | `+0.04R` | `1.40` | `2.01R` | `-1.047R` | `PASS` | `PASS:IMPROVING (60%->33%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `6.5` | 9 | `100%` | `+2.77R` | `+1.07R` | `1.64` | `2.01R` | `-1.047R` | `PASS` | `PASS:IMPROVING (50%->33%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `7` | 9 | `100%` | `+2.77R` | `+1.07R` | `1.64` | `2.01R` | `-1.047R` | `PASS` | `PASS:IMPROVING (50%->33%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_chase_atr` | `6.5` | `+1.07R` | `+0.73R` | `-0.04R` | `1 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_sl_chase_atr` | `7` | `+1.07R` | `+0.73R` | `-0.04R` | `1 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_sl_chase_atr` | `6` | `+0.04R` | `+0.73R` | `-0.04R` | `1 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_sl_chase_atr` | `5` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_sl_chase_atr` | `4.5` | `-0.94R` | `+0.00R` | `+1.22R` | `2 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_sl_chase_atr` | `4` | `-1.85R` | `+0.00R` | `-2.05R` | `4 / 3` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

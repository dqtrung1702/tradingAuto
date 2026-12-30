# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:43+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\E3`
- **Luồng đánh giá:** `E3`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `displacement_mult = 0.26` (`dNet=+1.00R`, `dMaxDD=-1.00R`, `RejExp=-1.000R`, dải bình nguyên `3` điểm `[0.26, 0.42]`)

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.26` | 5 | `100%` | `+7.07R` | `+1.00R` | `99.00` | `0.00R` | `-1.000R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.34` | 5 | `100%` | `+7.07R` | `+1.00R` | `99.00` | `0.00R` | `-1.000R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.42` | 5 | `100%` | `+7.07R` | `+1.00R` | `99.00` | `0.00R` | `-1.000R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.58` | 6 | `100%` | `+6.07R` | `+0.00R` | `7.07` | `1.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.66` | 6 | `100%` | `+6.07R` | `+0.00R` | `7.07` | `1.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.74` | 6 | `100%` | `+6.07R` | `+0.00R` | `7.07` | `1.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.26` | `+1.00R` | `+1.00R` | `-1.00R` | `1 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `displacement_mult` | `0.34` | `+1.00R` | `+1.00R` | `-1.00R` | `1 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `displacement_mult` | `0.42` | `+1.00R` | `+1.00R` | `-1.00R` | `1 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `displacement_mult` | `0.58` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.66` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.74` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

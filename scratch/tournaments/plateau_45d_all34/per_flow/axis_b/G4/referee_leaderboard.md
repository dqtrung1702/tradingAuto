# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:52+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\G4`
- **Luồng đánh giá:** `G4`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `max_chase_atr = 2.05` (`dNet=+1.55R`, `dMaxDD=+0.00R`, `RejExp=+0.000R`, dải bình nguyên `3` điểm `[2.05, 2.55]`)

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.05` | 1 | `100%` | `+0.97R` | `+0.00R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.3` | 1 | `100%` | `+0.97R` | `+0.00R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.55` | 1 | `100%` | `+0.97R` | `+0.00R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.05` | 2 | `100%` | `+2.52R` | `+1.55R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `2.3` | 2 | `100%` | `+2.52R` | `+1.55R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `2.55` | 2 | `100%` | `+2.52R` | `+1.55R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `2.05` | `+1.55R` | `+1.55R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_chase_atr` | `2.3` | `+1.55R` | `+1.55R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_chase_atr` | `2.55` | `+1.55R` | `+1.55R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_chase_atr` | `1.05` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `1.3` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `1.55` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

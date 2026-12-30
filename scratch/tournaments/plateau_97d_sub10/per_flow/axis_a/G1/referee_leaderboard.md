# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:27+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_a\G1`
- **Luồng đánh giá:** `G1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `4` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `displacement_mult = 0.26` (`dNet=+1.61R`, `dMaxDD=+0.00R`, `RejExp=+0.000R`, dải bình nguyên `4` điểm `[0.26, 0.58]`)

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.26` | 10 | `100%` | `+5.15R` | `+1.61R` | `2.70` | `2.02R` | `0 rem` | `PASS` | `PASS:STABLE (17%->50%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `0.34` | 10 | `100%` | `+5.15R` | `+1.61R` | `2.70` | `2.02R` | `0 rem` | `PASS` | `PASS:STABLE (17%->50%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `0.42` | 10 | `100%` | `+5.15R` | `+1.61R` | `2.70` | `2.02R` | `0 rem` | `PASS` | `PASS:STABLE (17%->50%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `0.58` | 9 | `100%` | `+4.11R` | `+0.57R` | `2.36` | `2.02R` | `-1.010R` | `PASS` | `PASS:CREEPING_SL_ALERT (17%->67%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `0.66` | 8 | `100%` | `+2.52R` | `-1.02R` | `1.84` | `2.02R` | `+0.290R` | `FAIL` | `FAIL:CREEPING_SL_ALERT (20%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.74` | 8 | `100%` | `+2.52R` | `-1.02R` | `1.84` | `2.02R` | `+0.290R` | `FAIL` | `FAIL:CREEPING_SL_ALERT (20%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.26` | `+1.61R` | `+1.35R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `displacement_mult` | `0.34` | `+1.61R` | `+1.35R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `displacement_mult` | `0.42` | `+1.61R` | `+1.35R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `displacement_mult` | `0.58` | `+0.57R` | `+1.35R` | `+0.00R` | `1 / 0` | `PASS:CREEPING_SL_ALERT` | `PLATEAU_PASS` | **APPROVED** |
| 5 | `displacement_mult` | `0.66` | `-1.02R` | `+0.00R` | `+0.00R` | `1 / 1` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.74` | `-1.02R` | `+0.00R` | `+0.00R` | `1 / 1` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |

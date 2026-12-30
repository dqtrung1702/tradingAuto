# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:44+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\E3`
- **Luồng đánh giá:** `E3`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `max_penetration_atr = 0.8` (`dNet=+1.47R`, `dMaxDD=+0.00R`, `RejExp=+0.000R`, dải bình nguyên `3` điểm `[0.7, 0.9]`)

## Lưới Tham số `max_penetration_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.3` | 3 | `100%` | `+4.63R` | `-1.44R` | `99.00` | `0.00R` | `+0.478R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.4` | 3 | `100%` | `+4.63R` | `-1.44R` | `99.00` | `0.00R` | `+0.478R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.5` | 5 | `100%` | `+4.63R` | `-1.44R` | `5.63` | `1.00R` | `+1.437R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.7` | 7 | `100%` | `+6.97R` | `+0.90R` | `7.97` | `1.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.8` | 7 | `100%` | `+7.54R` | `+1.47R` | `8.54` | `1.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.9` | 7 | `100%` | `+7.54R` | `+1.47R` | `8.54` | `1.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_penetration_atr` | `0.8` | `+1.47R` | `+1.28R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_penetration_atr` | `0.9` | `+1.47R` | `+1.28R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_penetration_atr` | `0.7` | `+0.90R` | `+1.28R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_penetration_atr` | `0.3` | `-1.44R` | `+0.00R` | `-1.00R` | `1 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_penetration_atr` | `0.4` | `-1.44R` | `+0.00R` | `-1.00R` | `1 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_penetration_atr` | `0.5` | `-1.44R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

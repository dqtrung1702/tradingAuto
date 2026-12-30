# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:55+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\J1`
- **Luồng đánh giá:** `J1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `2` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `max_macro_adx = 21` (`dNet=+1.09R`, `dMaxDD=+0.00R`, `RejExp=-1.085R`, dải bình nguyên `3` điểm `[19.0, 23.0]`)

## Lưới Tham số `max_macro_adx` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `19` | 1 | `100%` | `-1.01R` | `+0.18R` | `0.00` | `0.00R` | `-0.088R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 3 | `PLATEAU_PASS` | **REJECTED** |
| `21` | 2 | `100%` | `-0.10R` | `+1.09R` | `0.90` | `1.01R` | `-1.085R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `23` | 2 | `100%` | `-0.10R` | `+1.09R` | `0.90` | `1.01R` | `-1.085R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `27` | 3 | `100%` | `-1.19R` | `+0.00R` | `0.43` | `1.01R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `29` | 3 | `100%` | `-1.19R` | `+0.00R` | `0.43` | `1.01R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `31` | 3 | `100%` | `-1.19R` | `+0.00R` | `0.43` | `1.01R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_macro_adx` | `21` | `+1.09R` | `+0.79R` | `+0.00R` | `1 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_macro_adx` | `23` | `+1.09R` | `+0.79R` | `+0.00R` | `1 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_macro_adx` | `19` | `+0.18R` | `+0.79R` | `-1.01R` | `1 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **REJECTED** |
| 4 | `max_macro_adx` | `27` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_macro_adx` | `29` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_macro_adx` | `31` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

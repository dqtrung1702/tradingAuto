# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:34+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_b\J1`
- **Luồng đánh giá:** `J1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `max_macro_adx = 27` (`dNet=+2.30R`, `dMaxDD=+0.00R`, `RejExp=+0.000R`, dải bình nguyên `3` điểm `[27.0, 31.0]`)

## Lưới Tham số `max_macro_adx` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `19` | 4 | `100%` | `+1.99R` | `-5.69R` | `2.96` | `1.01R` | `+0.949R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `21` | 7 | `100%` | `+7.00R` | `-0.68R` | `7.91` | `1.01R` | `+0.227R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `23` | 7 | `100%` | `+7.00R` | `-0.68R` | `7.91` | `1.01R` | `+0.227R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `27` | 12 | `100%` | `+9.98R` | `+2.30R` | `5.76` | `1.19R` | `0 rem` | `PASS` | `PASS:STABLE (0%->50%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `29` | 13 | `100%` | `+8.97R` | `+1.29R` | `3.89` | `1.19R` | `0 rem` | `PASS` | `PASS:STABLE (11%->50%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `31` | 13 | `100%` | `+8.97R` | `+1.29R` | `3.89` | `1.19R` | `0 rem` | `PASS` | `PASS:STABLE (11%->50%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_macro_adx` | `27` | `+2.30R` | `+1.63R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_macro_adx` | `29` | `+1.29R` | `+1.63R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_macro_adx` | `31` | `+1.29R` | `+1.63R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_macro_adx` | `21` | `-0.68R` | `+0.00R` | `-0.18R` | `1 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_macro_adx` | `23` | `-0.68R` | `+0.00R` | `-0.18R` | `1 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_macro_adx` | `19` | `-5.69R` | `+0.00R` | `-0.18R` | `1 / 5` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

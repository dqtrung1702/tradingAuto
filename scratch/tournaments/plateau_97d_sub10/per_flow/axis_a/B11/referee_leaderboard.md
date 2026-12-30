# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:18+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_a\B11`
- **Luồng đánh giá:** `B11`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `2`
- **Ứng viên Khuyến nghị Số 1:** `displacement_mult = 0.79` (`dNet=+9.09R`, `dMaxDD=-3.85R`, `RejExp=-0.203R`, dải bình nguyên `3` điểm `[0.63, 0.79]`)

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.31` | 109 | `99%` | `-5.21R` | `+1.54R` | `0.92` | `14.40R` | `+0.757R` | `FAIL` | `PASS:STABLE (56%->43%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.39` | 106 | `99%` | `-3.23R` | `+3.52R` | `0.95` | `12.38R` | `+1.090R` | `PASS` | `PASS:STABLE (54%->43%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.47` | 102 | `99%` | `-8.26R` | `-1.51R` | `0.86` | `16.35R` | `0 rem` | `FAIL` | `PASS:STABLE (57%->43%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.63` | 90 | `99%` | `-0.63R` | `+6.12R` | `0.99` | `12.09R` | `-0.603R` | `PASS` | `PASS:STABLE (56%->25%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.71` | 77 | `100%` | `+1.35R` | `+8.10R` | `1.03` | `12.30R` | `-0.321R` | `PASS` | `PASS:STABLE (54%->29%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.79` | 70 | `100%` | `+2.34R` | `+9.09R` | `1.06` | `12.13R` | `-0.203R` | `PASS` | `PASS:STABLE (54%->29%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.79` | `+9.09R` | `+7.77R` | `-3.85R` | `21 / 11` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `displacement_mult` | `0.71` | `+8.10R` | `+7.77R` | `-3.68R` | `16 / 6` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `displacement_mult` | `0.63` | `+6.12R` | `+7.77R` | `-3.89R` | `7 / 1` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `displacement_mult` | `0.39` | `+3.52R` | `+0.00R` | `-3.60R` | `1 / 3` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 5 | `displacement_mult` | `0.31` | `+1.54R` | `+0.00R` | `-1.58R` | `2 / 5` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 6 | `displacement_mult` | `0.47` | `-1.51R` | `+0.00R` | `+0.37R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

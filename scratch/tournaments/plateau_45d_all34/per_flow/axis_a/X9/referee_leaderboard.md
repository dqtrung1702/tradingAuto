# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:40+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\X9`
- **Luồng đánh giá:** `X9`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.31` | 13 | `100%` | `+6.28R` | `-3.07R` | `2.03` | `3.02R` | `0 rem` | `FAIL` | `PASS:STABLE (44%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.39` | 12 | `100%` | `+7.30R` | `-2.05R` | `2.44` | `3.02R` | `0 rem` | `FAIL` | `PASS:STABLE (44%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.47` | 11 | `100%` | `+8.33R` | `-1.02R` | `3.07` | `3.02R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.63` | 10 | `100%` | `+9.35R` | `+0.00R` | `4.11` | `2.00R` | `0 rem` | `PASS` | `PASS:STABLE (29%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.71` | 10 | `100%` | `+9.35R` | `+0.00R` | `4.11` | `2.00R` | `0 rem` | `PASS` | `PASS:STABLE (29%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.79` | 9 | `100%` | `+8.23R` | `-1.12R` | `3.74` | `2.00R` | `+1.114R` | `FAIL` | `PASS:STABLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.63` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `displacement_mult` | `0.71` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `displacement_mult` | `0.47` | `-1.02R` | `+0.00R` | `+1.02R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.79` | `-1.12R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.39` | `-2.05R` | `+0.00R` | `+1.02R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.31` | `-3.07R` | `+0.00R` | `+1.02R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

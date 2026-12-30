# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:09+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\X1`
- **Luồng đánh giá:** `X1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.31` | 11 | `100%` | `+5.21R` | `-2.04R` | `2.28` | `3.04R` | `0 rem` | `FAIL` | `FAIL:CREEPING_SL_ALERT (14%->75%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.39` | 10 | `100%` | `+6.23R` | `-1.02R` | `3.05` | `2.03R` | `0 rem` | `FAIL` | `FAIL:CREEPING_SL_ALERT (14%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.47` | 10 | `100%` | `+6.23R` | `-1.02R` | `3.05` | `2.03R` | `0 rem` | `FAIL` | `FAIL:CREEPING_SL_ALERT (14%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.63` | 8 | `100%` | `+6.22R` | `-1.03R` | `4.08` | `1.02R` | `+1.028R` | `FAIL` | `FAIL:CREEPING_SL_ALERT (0%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.71` | 8 | `100%` | `+6.22R` | `-1.03R` | `4.08` | `1.02R` | `+1.028R` | `FAIL` | `FAIL:CREEPING_SL_ALERT (0%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.79` | 8 | `100%` | `+6.22R` | `-1.03R` | `4.08` | `1.02R` | `+1.028R` | `FAIL` | `FAIL:CREEPING_SL_ALERT (0%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.39` | `-1.02R` | `+0.00R` | `+1.01R` | `0 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `displacement_mult` | `0.47` | `-1.02R` | `+0.00R` | `+1.01R` | `0 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `displacement_mult` | `0.63` | `-1.03R` | `+0.00R` | `+0.00R` | `0 / 1` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.71` | `-1.03R` | `+0.00R` | `+0.00R` | `0 / 1` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.79` | `-1.03R` | `+0.00R` | `+0.00R` | `0 / 1` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.31` | `-2.04R` | `+0.00R` | `+2.02R` | `0 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |

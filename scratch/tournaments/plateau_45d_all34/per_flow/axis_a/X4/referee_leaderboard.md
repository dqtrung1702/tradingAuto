# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:25+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\X4`
- **Luồng đánh giá:** `X4`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.31` | 7 | `100%` | `+2.82R` | `-2.05R` | `1.92` | `2.04R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (25%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.39` | 7 | `100%` | `+2.82R` | `-2.05R` | `1.92` | `2.04R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (25%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.47` | 6 | `100%` | `+3.85R` | `-1.02R` | `2.91` | `1.02R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.63` | 5 | `100%` | `+4.87R` | `+0.00R` | `5.85` | `1.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.71` | 5 | `100%` | `+4.87R` | `+0.00R` | `5.85` | `1.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.79` | 4 | `100%` | `+3.85R` | `-1.02R` | `4.84` | `1.00R` | `+1.012R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.63` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `displacement_mult` | `0.71` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `displacement_mult` | `0.79` | `-1.02R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.47` | `-1.02R` | `+0.00R` | `+0.02R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.31` | `-2.05R` | `+0.00R` | `+1.04R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.39` | `-2.05R` | `+0.00R` | `+1.04R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

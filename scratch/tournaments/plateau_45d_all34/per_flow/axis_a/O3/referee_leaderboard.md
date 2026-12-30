# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:03+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\O3`
- **Luồng đánh giá:** `O3`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.26` | 7 | `100%` | `+3.13R` | `+2.63R` | `2.01` | `1.06R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->33%)` | 3 | `PLATEAU_PASS` | **REJECTED** |
| `0.34` | 6 | `100%` | `+2.18R` | `+1.68R` | `1.71` | `1.06R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (67%->33%)` | 3 | `PLATEAU_PASS` | **REJECTED** |
| `0.42` | 6 | `100%` | `+2.18R` | `+1.68R` | `1.71` | `1.06R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (67%->33%)` | 3 | `PLATEAU_PASS` | **REJECTED** |
| `0.58` | 4 | `100%` | `-0.11R` | `-0.61R` | `0.94` | `1.02R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.66` | 4 | `100%` | `-0.11R` | `-0.61R` | `0.94` | `1.02R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.74` | 4 | `100%` | `-0.11R` | `-0.61R` | `0.94` | `1.02R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.26` | `+2.63R` | `+2.00R` | `+0.04R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **REJECTED** |
| 2 | `displacement_mult` | `0.34` | `+1.68R` | `+2.00R` | `+0.04R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **REJECTED** |
| 3 | `displacement_mult` | `0.42` | `+1.68R` | `+2.00R` | `+0.04R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **REJECTED** |
| 4 | `displacement_mult` | `0.58` | `-0.61R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.66` | `-0.61R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.74` | `-0.61R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:15+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\X11`
- **Luồng đánh giá:** `X11`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.29` | 6 | `100%` | `+1.68R` | `+0.00R` | `1.81` | `2.06R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.37` | 6 | `100%` | `+1.68R` | `+0.00R` | `1.81` | `2.06R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.53` | 5 | `100%` | `+0.64R` | `-1.04R` | `1.31` | `2.06R` | `+1.036R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.61` | 5 | `100%` | `+0.64R` | `-1.04R` | `1.31` | `2.06R` | `+1.036R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.69` | 5 | `100%` | `+0.64R` | `-1.04R` | `1.31` | `2.06R` | `+1.036R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.77` | 4 | `100%` | `+1.66R` | `-0.02R` | `2.59` | `1.05R` | `+0.010R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.29` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `displacement_mult` | `0.37` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `displacement_mult` | `0.77` | `-0.02R` | `+0.00R` | `-1.01R` | `1 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.53` | `-1.04R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.61` | `-1.04R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.69` | `-1.04R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

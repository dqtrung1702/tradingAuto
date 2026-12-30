# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:40+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\E2`
- **Luồng đánh giá:** `E2`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.31` | 7 | `86%` | `+1.08R` | `-0.49R` | `1.34` | `1.10R` | `+1.402R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.39` | 7 | `86%` | `+1.08R` | `-0.49R` | `1.34` | `1.10R` | `+1.402R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.47` | 7 | `86%` | `+1.08R` | `-0.49R` | `1.34` | `1.10R` | `+1.402R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.63` | 7 | `86%` | `+1.57R` | `+0.00R` | `1.50` | `1.10R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.71` | 7 | `86%` | `+0.70R` | `-0.87R` | `1.22` | `1.10R` | `+1.402R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.79` | 7 | `86%` | `+0.70R` | `-0.87R` | `1.22` | `1.10R` | `+1.402R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.63` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `displacement_mult` | `0.31` | `-0.49R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `displacement_mult` | `0.39` | `-0.49R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.47` | `-0.49R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.71` | `-0.87R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.79` | `-0.87R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

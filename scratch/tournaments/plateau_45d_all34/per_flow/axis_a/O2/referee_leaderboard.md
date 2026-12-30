# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:00+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\O2`
- **Luồng đánh giá:** `O2`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `2`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.31` | 8 | `100%` | `+5.79R` | `+0.94R` | `3.83` | `1.02R` | `0 rem` | `PASS` | `PASS:IMPROVING (40%->0%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.39` | 7 | `100%` | `+4.85R` | `+0.00R` | `3.37` | `1.02R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.47` | 7 | `100%` | `+4.85R` | `+0.00R` | `3.37` | `1.02R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.63` | 6 | `100%` | `+5.88R` | `+1.03R` | `6.78` | `1.02R` | `-1.031R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->0%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.71` | 4 | `100%` | `+2.32R` | `-2.53R` | `3.28` | `1.02R` | `+0.843R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.79` | 4 | `100%` | `+2.32R` | `-2.53R` | `3.28` | `1.02R` | `+0.843R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.63` | `+1.03R` | `+1.03R` | `+0.00R` | `1 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `displacement_mult` | `0.31` | `+0.94R` | `+0.94R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 3 | `displacement_mult` | `0.39` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.47` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.71` | `-2.53R` | `+0.00R` | `+0.00R` | `1 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.79` | `-2.53R` | `+0.00R` | `+0.00R` | `1 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

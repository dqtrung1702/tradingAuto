# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:35+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\B9`
- **Luồng đánh giá:** `B9`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.26` | 10 | `90%` | `+11.65R` | `+0.00R` | `11.85` | `1.07R` | `0 rem` | `PASS` | `PASS:STABLE (14%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.34` | 10 | `90%` | `+11.65R` | `+0.00R` | `11.85` | `1.07R` | `0 rem` | `PASS` | `PASS:STABLE (14%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.42` | 10 | `90%` | `+11.65R` | `+0.00R` | `11.85` | `1.07R` | `0 rem` | `PASS` | `PASS:STABLE (14%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.58` | 10 | `90%` | `+11.65R` | `+0.00R` | `11.85` | `1.07R` | `0 rem` | `PASS` | `PASS:STABLE (14%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.66` | 9 | `89%` | `+10.09R` | `-1.56R` | `10.39` | `1.07R` | `+1.561R` | `FAIL` | `PASS:IMPROVING (17%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.74` | 8 | `88%` | `+8.72R` | `-2.93R` | `9.12` | `1.07R` | `+1.463R` | `FAIL` | `PASS:IMPROVING (20%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.26` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `displacement_mult` | `0.34` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `displacement_mult` | `0.42` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.58` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.66` | `-1.56R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.74` | `-2.93R` | `+0.00R` | `+0.00R` | `0 / 2` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |

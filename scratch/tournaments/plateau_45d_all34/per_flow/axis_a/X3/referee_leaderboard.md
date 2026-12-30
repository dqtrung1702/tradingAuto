# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:22+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\X3`
- **Luồng đánh giá:** `X3`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.26` | 11 | `100%` | `+3.46R` | `+0.00R` | `1.69` | `1.02R` | `0 rem` | `PASS` | `PASS:IMPROVING (57%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.34` | 11 | `100%` | `+3.46R` | `+0.00R` | `1.69` | `1.02R` | `0 rem` | `PASS` | `PASS:IMPROVING (57%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.42` | 11 | `100%` | `+3.46R` | `+0.00R` | `1.69` | `1.02R` | `0 rem` | `PASS` | `PASS:IMPROVING (57%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.58` | 9 | `100%` | `+1.26R` | `-2.20R` | `1.25` | `1.02R` | `+1.104R` | `FAIL` | `PASS:STABLE (60%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.66` | 8 | `100%` | `+2.26R` | `-1.20R` | `1.56` | `1.02R` | `+0.400R` | `FAIL` | `PASS:IMPROVING (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.74` | 8 | `100%` | `+2.26R` | `-1.20R` | `1.56` | `1.02R` | `+0.400R` | `FAIL` | `PASS:IMPROVING (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.26` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `displacement_mult` | `0.34` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `displacement_mult` | `0.42` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.66` | `-1.20R` | `+0.00R` | `+0.00R` | `1 / 2` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.74` | `-1.20R` | `+0.00R` | `+0.00R` | `1 / 2` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.58` | `-2.20R` | `+0.00R` | `+0.00R` | `0 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

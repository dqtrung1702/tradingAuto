# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:37+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\X8`
- **Luồng đánh giá:** `X8`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.26` | 13 | `100%` | `+7.93R` | `+0.00R` | `3.62` | `1.02R` | `0 rem` | `PASS` | `PASS:STABLE (22%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.34` | 13 | `100%` | `+7.93R` | `+0.00R` | `3.62` | `1.02R` | `0 rem` | `PASS` | `PASS:STABLE (22%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.42` | 13 | `100%` | `+7.93R` | `+0.00R` | `3.62` | `1.02R` | `0 rem` | `PASS` | `PASS:STABLE (22%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.58` | 12 | `100%` | `+6.41R` | `-1.52R` | `3.11` | `1.02R` | `+0.778R` | `FAIL` | `PASS:STABLE (25%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.66` | 11 | `100%` | `+5.58R` | `-2.35R` | `2.84` | `1.02R` | `+0.793R` | `FAIL` | `PASS:STABLE (25%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.74` | 10 | `100%` | `+4.28R` | `-3.65R` | `2.41` | `1.02R` | `+0.920R` | `FAIL` | `PASS:STABLE (29%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.26` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `displacement_mult` | `0.34` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `displacement_mult` | `0.42` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.58` | `-1.52R` | `+0.00R` | `+0.00R` | `0 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.66` | `-2.35R` | `+0.00R` | `+0.00R` | `0 / 3` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.74` | `-3.65R` | `+0.00R` | `+0.00R` | `0 / 4` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

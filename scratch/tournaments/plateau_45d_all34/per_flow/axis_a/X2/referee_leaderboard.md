# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:18+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\X2`
- **Luồng đánh giá:** `X2`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.36` | 10 | `100%` | `+5.53R` | `-1.02R` | `2.82` | `1.02R` | `0 rem` | `FAIL` | `PASS:STABLE (29%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.44` | 10 | `100%` | `+5.53R` | `-1.02R` | `2.82` | `1.02R` | `0 rem` | `FAIL` | `PASS:STABLE (29%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.52` | 9 | `100%` | `+6.55R` | `+0.00R` | `4.24` | `1.01R` | `0 rem` | `PASS` | `PASS:IMPROVING (33%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.68` | 8 | `100%` | `+7.56R` | `+1.01R` | `8.49` | `1.01R` | `-1.011R` | `PASS` | `PASS:IMPROVING (20%->0%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `0.76` | 8 | `100%` | `+7.56R` | `+1.01R` | `8.49` | `1.01R` | `-1.011R` | `PASS` | `PASS:IMPROVING (20%->0%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `0.84` | 6 | `100%` | `+5.29R` | `-1.26R` | `6.25` | `1.01R` | `+0.417R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (33%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.68` | `+1.01R` | `+1.01R` | `+0.00R` | `1 / 0` | `PASS:IMPROVING` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `displacement_mult` | `0.76` | `+1.01R` | `+1.01R` | `+0.00R` | `1 / 0` | `PASS:IMPROVING` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `displacement_mult` | `0.52` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.36` | `-1.02R` | `+0.00R` | `+0.01R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.44` | `-1.02R` | `+0.00R` | `+0.01R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.84` | `-1.26R` | `+0.00R` | `+0.00R` | `1 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

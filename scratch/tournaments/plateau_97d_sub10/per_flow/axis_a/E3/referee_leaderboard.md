# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:25+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_a\E3`
- **Luồng đánh giá:** `E3`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `displacement_mult = 0.26` (`dNet=+1.00R`, `dMaxDD=+0.00R`, `RejExp=-1.000R`, dải bình nguyên `3` điểm `[0.26, 0.42]`)

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.26` | 15 | `100%` | `+8.92R` | `+1.00R` | `2.78` | `2.17R` | `-1.000R` | `PASS` | `PASS:IMPROVING (50%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.34` | 15 | `100%` | `+8.92R` | `+1.00R` | `2.78` | `2.17R` | `-1.000R` | `PASS` | `PASS:IMPROVING (50%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.42` | 15 | `100%` | `+8.92R` | `+1.00R` | `2.78` | `2.17R` | `-1.000R` | `PASS` | `PASS:IMPROVING (50%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.58` | 15 | `100%` | `+6.10R` | `-1.82R` | `2.01` | `2.08R` | `+1.813R` | `FAIL` | `PASS:IMPROVING (50%->20%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.66` | 15 | `100%` | `+6.10R` | `-1.82R` | `2.01` | `2.08R` | `+1.813R` | `FAIL` | `PASS:IMPROVING (50%->20%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.74` | 15 | `100%` | `+6.10R` | `-1.82R` | `2.01` | `2.08R` | `+1.813R` | `FAIL` | `PASS:IMPROVING (50%->20%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.26` | `+1.00R` | `+1.00R` | `+0.00R` | `1 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `displacement_mult` | `0.34` | `+1.00R` | `+1.00R` | `+0.00R` | `1 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `displacement_mult` | `0.42` | `+1.00R` | `+1.00R` | `+0.00R` | `1 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `displacement_mult` | `0.58` | `-1.82R` | `+0.00R` | `-0.09R` | `0 / 1` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.66` | `-1.82R` | `+0.00R` | `-0.09R` | `0 / 1` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.74` | `-1.82R` | `+0.00R` | `-0.09R` | `0 / 1` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |

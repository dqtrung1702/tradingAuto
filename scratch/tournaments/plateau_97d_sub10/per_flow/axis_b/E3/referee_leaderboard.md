# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:26+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_b\E3`
- **Luồng đánh giá:** `E3`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `max_penetration_atr = 0.9` (`dNet=+1.82R`, `dMaxDD=-0.09R`, `RejExp=-1.000R`, dải bình nguyên `3` điểm `[0.7, 0.9]`)

## Lưới Tham số `max_penetration_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.3` | 8 | `100%` | `+3.75R` | `-4.17R` | `2.18` | `3.19R` | `+0.330R` | `FAIL` | `PASS:IMPROVING (60%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.4` | 9 | `100%` | `+2.75R` | `-5.17R` | `1.65` | `3.19R` | `+0.498R` | `FAIL` | `PASS:IMPROVING (67%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.5` | 13 | `100%` | `+5.66R` | `-2.26R` | `2.13` | `1.09R` | `+0.793R` | `FAIL` | `PASS:IMPROVING (44%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.7` | 17 | `100%` | `+8.81R` | `+0.89R` | `2.46` | `2.18R` | `-1.000R` | `PASS` | `PASS:STABLE (42%->20%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.8` | 19 | `100%` | `+9.70R` | `+1.78R` | `2.37` | `2.08R` | `-1.000R` | `PASS` | `PASS:STABLE (43%->20%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.9` | 19 | `100%` | `+9.74R` | `+1.82R` | `2.38` | `2.08R` | `-1.000R` | `PASS` | `PASS:STABLE (43%->20%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_penetration_atr` | `0.9` | `+1.82R` | `+1.50R` | `-0.09R` | `1 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_penetration_atr` | `0.8` | `+1.78R` | `+1.50R` | `-0.09R` | `1 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_penetration_atr` | `0.7` | `+0.89R` | `+1.50R` | `+0.01R` | `1 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_penetration_atr` | `0.5` | `-2.26R` | `+0.00R` | `-1.08R` | `1 / 3` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_penetration_atr` | `0.3` | `-4.17R` | `+0.00R` | `+1.02R` | `4 / 5` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_penetration_atr` | `0.4` | `-5.17R` | `+0.00R` | `+1.02R` | `3 / 5` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |

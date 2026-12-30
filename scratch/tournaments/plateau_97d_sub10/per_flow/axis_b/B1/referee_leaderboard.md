# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:17+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_b\B1`
- **Luồng đánh giá:** `B1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `max_chase_atr = 3.9` (`dNet=+1.02R`, `dMaxDD=+0.00R`, `RejExp=+0.000R`, dải bình nguyên `3` điểm `[3.9, 4.7]`)

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2.3` | 16 | `94%` | `+9.18R` | `-1.99R` | `2.79` | `2.05R` | `+0.994R` | `FAIL` | `PASS:STABLE (27%->40%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.7` | 18 | `94%` | `+11.17R` | `+0.00R` | `3.18` | `2.05R` | `0 rem` | `PASS` | `PASS:STABLE (23%->40%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.1` | 18 | `94%` | `+11.17R` | `+0.00R` | `3.18` | `2.05R` | `0 rem` | `PASS` | `PASS:STABLE (23%->40%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.9` | 19 | `95%` | `+12.19R` | `+1.02R` | `3.38` | `2.05R` | `0 rem` | `PASS` | `PASS:STABLE (29%->20%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `4.3` | 19 | `95%` | `+12.19R` | `+1.02R` | `3.38` | `2.05R` | `0 rem` | `PASS` | `PASS:STABLE (29%->20%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `4.7` | 19 | `95%` | `+12.19R` | `+1.02R` | `3.38` | `2.05R` | `0 rem` | `PASS` | `PASS:STABLE (29%->20%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `3.9` | `+1.02R` | `+1.02R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_chase_atr` | `4.3` | `+1.02R` | `+1.02R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_chase_atr` | `4.7` | `+1.02R` | `+1.02R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_chase_atr` | `2.7` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `3.1` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `2.3` | `-1.99R` | `+0.00R` | `+0.00R` | `0 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

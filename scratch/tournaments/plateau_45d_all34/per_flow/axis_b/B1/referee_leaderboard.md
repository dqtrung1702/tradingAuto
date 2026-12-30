# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:02+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\B1`
- **Luồng đánh giá:** `B1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `max_chase_atr = 3.9` (`dNet=+1.02R`, `dMaxDD=+0.00R`, `RejExp=+0.000R`, dải bình nguyên `3` điểm `[3.9, 4.7]`)

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2.3` | 10 | `90%` | `+3.91R` | `-1.99R` | `1.95` | `2.05R` | `+0.994R` | `FAIL` | `PASS:STABLE (43%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.7` | 12 | `92%` | `+5.90R` | `+0.00R` | `2.43` | `2.05R` | `0 rem` | `PASS` | `PASS:STABLE (44%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.1` | 12 | `92%` | `+5.90R` | `+0.00R` | `2.43` | `2.05R` | `0 rem` | `PASS` | `PASS:STABLE (44%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.9` | 13 | `92%` | `+6.92R` | `+1.02R` | `2.68` | `2.05R` | `0 rem` | `PASS` | `PASS:STABLE (44%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `4.3` | 13 | `92%` | `+6.92R` | `+1.02R` | `2.68` | `2.05R` | `0 rem` | `PASS` | `PASS:STABLE (44%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `4.7` | 13 | `92%` | `+6.92R` | `+1.02R` | `2.68` | `2.05R` | `0 rem` | `PASS` | `PASS:STABLE (44%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `3.9` | `+1.02R` | `+1.02R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_chase_atr` | `4.3` | `+1.02R` | `+1.02R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_chase_atr` | `4.7` | `+1.02R` | `+1.02R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_chase_atr` | `2.7` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `3.1` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `2.3` | `-1.99R` | `+0.00R` | `+0.00R` | `0 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

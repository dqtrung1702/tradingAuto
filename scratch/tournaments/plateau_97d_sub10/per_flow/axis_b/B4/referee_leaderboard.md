# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:21+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_b\B4`
- **Luồng đánh giá:** `B4`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị Số 1:** `max_macro_e21_overshoot_atr = 0.19` (`dNet=+2.92R`, `dMaxDD=-1.98R`, `RejExp=-0.486R`, dải bình nguyên `3` điểm `[0.19, 0.43]`)

## Lưới Tham số `max_macro_e21_overshoot_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.19` | 13 | `92%` | `+6.00R` | `+2.92R` | `2.32` | `2.19R` | `-0.486R` | `PASS` | `PASS:STABLE (22%->50%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.31` | 15 | `93%` | `+4.00R` | `+0.92R` | `1.61` | `3.17R` | `-0.228R` | `PASS` | `PASS:STABLE (36%->50%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.43` | 18 | `94%` | `+4.11R` | `+1.03R` | `1.54` | `3.15R` | `-1.022R` | `PASS` | `PASS:STABLE (38%->40%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.67` | 19 | `95%` | `+3.08R` | `+0.00R` | `1.36` | `4.17R` | `0 rem` | `PASS` | `PASS:STABLE (36%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.79` | 20 | `95%` | `+2.08R` | `-1.00R` | `1.22` | `4.17R` | `0 rem` | `FAIL` | `PASS:STABLE (40%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.91` | 22 | `96%` | `+5.04R` | `+1.96R` | `1.53` | `4.17R` | `0 rem` | `PASS` | `PASS:STABLE (35%->60%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_macro_e21_overshoot_atr` | `0.19` | `+2.92R` | `+1.62R` | `-1.98R` | `4 / 1` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_macro_e21_overshoot_atr` | `0.43` | `+1.03R` | `+1.62R` | `-1.02R` | `1 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_macro_e21_overshoot_atr` | `0.31` | `+0.92R` | `+1.62R` | `-1.00R` | `2 / 1` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_macro_e21_overshoot_atr` | `0.91` | `+1.96R` | `+1.96R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 5 | `max_macro_e21_overshoot_atr` | `0.67` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_macro_e21_overshoot_atr` | `0.79` | `-1.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

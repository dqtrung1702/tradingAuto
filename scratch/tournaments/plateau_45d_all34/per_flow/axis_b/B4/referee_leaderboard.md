# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:22+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\B4`
- **Luồng đánh giá:** `B4`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `3`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_macro_e21_overshoot_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.19` | 7 | `86%` | `+2.83R` | `+3.00R` | `2.28` | `2.19R` | `-0.750R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->67%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.31` | 9 | `89%` | `+0.83R` | `+1.00R` | `1.20` | `3.17R` | `-0.498R` | `PASS` | `FAIL:CREEPING_SL_ALERT (33%->67%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.43` | 10 | `90%` | `+0.86R` | `+1.03R` | `1.20` | `3.15R` | `-1.022R` | `PASS` | `FAIL:CREEPING_SL_ALERT (29%->67%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.67` | 11 | `91%` | `-0.17R` | `+0.00R` | `0.97` | `4.17R` | `0 rem` | `PASS` | `PASS:CREEPING_SL_ALERT (38%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.79` | 11 | `91%` | `-0.17R` | `+0.00R` | `0.97` | `4.17R` | `0 rem` | `PASS` | `PASS:CREEPING_SL_ALERT (38%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.91` | 11 | `91%` | `-0.17R` | `+0.00R` | `0.97` | `4.17R` | `0 rem` | `PASS` | `PASS:CREEPING_SL_ALERT (38%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_macro_e21_overshoot_atr` | `0.19` | `+3.00R` | `+3.00R` | `-1.98R` | `3 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `max_macro_e21_overshoot_atr` | `0.43` | `+1.03R` | `+0.00R` | `-1.02R` | `1 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 3 | `max_macro_e21_overshoot_atr` | `0.31` | `+1.00R` | `+0.00R` | `-1.00R` | `1 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 4 | `max_macro_e21_overshoot_atr` | `0.67` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_macro_e21_overshoot_atr` | `0.79` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_macro_e21_overshoot_atr` | `0.91` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |

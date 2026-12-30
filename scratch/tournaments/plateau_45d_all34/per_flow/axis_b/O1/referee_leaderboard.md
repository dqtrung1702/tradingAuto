# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:59+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\O1`
- **Luồng đánh giá:** `O1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_macro_e21_overshoot_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.09` | 5 | `100%` | `-0.24R` | `+0.16R` | `0.92` | `2.05R` | `-0.078R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->67%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.21` | 7 | `100%` | `-0.41R` | `-0.01R` | `0.90` | `2.05R` | `-1.015R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.33` | 7 | `100%` | `-0.41R` | `-0.01R` | `0.90` | `2.05R` | `-1.015R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.57` | 7 | `100%` | `-0.40R` | `+0.00R` | `0.90` | `2.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.69` | 9 | `100%` | `+3.70R` | `+4.10R` | `1.91` | `2.05R` | `0 rem` | `PASS` | `PASS:STABLE (33%->67%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `0.81` | 10 | `100%` | `+5.10R` | `+5.50R` | `2.25` | `2.05R` | `0 rem` | `PASS` | `PASS:STABLE (33%->50%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_macro_e21_overshoot_atr` | `0.81` | `+5.50R` | `+4.80R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `max_macro_e21_overshoot_atr` | `0.69` | `+4.10R` | `+4.80R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `max_macro_e21_overshoot_atr` | `0.09` | `+0.16R` | `+0.16R` | `+0.00R` | `1 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 4 | `max_macro_e21_overshoot_atr` | `0.57` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_macro_e21_overshoot_atr` | `0.21` | `-0.01R` | `+0.00R` | `+0.00R` | `1 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_macro_e21_overshoot_atr` | `0.33` | `-0.01R` | `+0.00R` | `+0.00R` | `1 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

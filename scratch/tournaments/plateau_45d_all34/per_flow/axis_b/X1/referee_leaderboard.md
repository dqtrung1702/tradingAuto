# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:11+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\X1`
- **Luồng đánh giá:** `X1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.25` | 7 | `100%` | `+7.24R` | `-0.01R` | `8.22` | `1.00R` | `+0.005R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.5` | 7 | `100%` | `+7.24R` | `-0.01R` | `8.22` | `1.00R` | `+0.005R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.75` | 8 | `100%` | `+6.22R` | `-1.03R` | `4.08` | `1.02R` | `+1.028R` | `FAIL` | `FAIL:CREEPING_SL_ALERT (0%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.25` | 9 | `100%` | `+7.25R` | `+0.00R` | `4.59` | `1.02R` | `0 rem` | `PASS` | `PASS:CREEPING_SL_ALERT (0%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.5` | 9 | `100%` | `+7.25R` | `+0.00R` | `4.59` | `1.02R` | `0 rem` | `PASS` | `PASS:CREEPING_SL_ALERT (0%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.75` | 9 | `100%` | `+7.25R` | `+0.00R` | `4.59` | `1.02R` | `0 rem` | `PASS` | `PASS:CREEPING_SL_ALERT (0%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `2.25` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_chase_atr` | `2.5` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_chase_atr` | `2.75` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `1.25` | `-0.01R` | `+0.00R` | `-0.02R` | `1 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `1.5` | `-0.01R` | `+0.00R` | `-0.02R` | `1 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `1.75` | `-1.03R` | `+0.00R` | `+0.00R` | `0 / 1` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |

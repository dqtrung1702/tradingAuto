# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:28+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_b\G1`
- **Luồng đánh giá:** `G1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1` | 5 | `100%` | `+1.93R` | `-1.61R` | `1.95` | `1.02R` | `+0.402R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (33%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.25` | 6 | `100%` | `+0.93R` | `-2.61R` | `1.31` | `2.02R` | `+0.869R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (33%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.5` | 8 | `100%` | `+3.42R` | `-0.12R` | `2.13` | `2.02R` | `+0.114R` | `PASS` | `FAIL:CREEPING_SL_ALERT (20%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2` | 9 | `100%` | `+3.54R` | `+0.00R` | `2.17` | `2.02R` | `0 rem` | `PASS` | `PASS:CREEPING_SL_ALERT (17%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.25` | 11 | `100%` | `+4.42R` | `+0.88R` | `2.10` | `2.02R` | `0 rem` | `FAIL` | `PASS:STABLE (29%->50%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `2.5` | 11 | `100%` | `+4.42R` | `+0.88R` | `2.10` | `2.02R` | `0 rem` | `FAIL` | `PASS:STABLE (29%->50%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `2.25` | `+0.88R` | `+0.88R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `max_chase_atr` | `2.5` | `+0.88R` | `+0.88R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `max_chase_atr` | `2` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `1.5` | `-0.12R` | `+0.00R` | `+0.00R` | `0 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `1` | `-1.61R` | `+0.00R` | `-1.00R` | `1 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `1.25` | `-2.61R` | `+0.00R` | `+0.00R` | `0 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

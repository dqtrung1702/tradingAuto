# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:47+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\G1`
- **Luồng đánh giá:** `G1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1` | 2 | `100%` | `+0.84R` | `-0.02R` | `1.83` | `1.02R` | `+0.006R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.25` | 3 | `100%` | `-0.16R` | `-1.02R` | `0.92` | `2.02R` | `+0.509R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.5` | 4 | `100%` | `+0.75R` | `-0.11R` | `1.37` | `2.02R` | `+0.114R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2` | 5 | `100%` | `+0.86R` | `+0.00R` | `1.43` | `2.02R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.25` | 6 | `100%` | `+2.74R` | `+1.88R` | `2.36` | `2.02R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->67%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `2.5` | 6 | `100%` | `+2.74R` | `+1.88R` | `2.36` | `2.02R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->67%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `2.25` | `+1.88R` | `+1.88R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `max_chase_atr` | `2.5` | `+1.88R` | `+1.88R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `max_chase_atr` | `2` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `1` | `-0.02R` | `+0.00R` | `-1.00R` | `1 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `1.5` | `-0.11R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `1.25` | `-1.02R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

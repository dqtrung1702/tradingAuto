# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:04+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\O3`
- **Luồng đánh giá:** `O3`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.3` | 2 | `100%` | `+0.59R` | `+0.09R` | `1.58` | `0.00R` | `-0.042R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (100%->0%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `1.7` | 3 | `100%` | `-0.44R` | `-0.94R` | `0.78` | `1.02R` | `+0.941R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.1` | 4 | `100%` | `+0.50R` | `+0.00R` | `1.25` | `1.02R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.9` | 4 | `100%` | `+0.50R` | `+0.00R` | `1.25` | `1.02R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.3` | 4 | `100%` | `+0.50R` | `+0.00R` | `1.25` | `1.02R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.7` | 4 | `100%` | `+0.50R` | `+0.00R` | `1.25` | `1.02R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `1.3` | `+0.09R` | `+0.09R` | `-1.02R` | `1 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `max_chase_atr` | `2.1` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_chase_atr` | `2.9` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `3.3` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `3.7` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `1.7` | `-0.94R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

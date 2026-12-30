# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:20+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\X2`
- **Luồng đánh giá:** `X2`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.44` | 7 | `100%` | `+4.34R` | `-2.21R` | `3.15` | `1.01R` | `+1.102R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.56` | 7 | `100%` | `+4.34R` | `-2.21R` | `3.15` | `1.01R` | `+1.102R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.68` | 9 | `100%` | `+6.55R` | `+0.00R` | `4.24` | `1.01R` | `0 rem` | `PASS` | `PASS:IMPROVING (33%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.92` | 9 | `100%` | `+6.55R` | `+0.00R` | `4.24` | `1.01R` | `0 rem` | `PASS` | `PASS:IMPROVING (33%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.04` | 9 | `100%` | `+6.55R` | `+0.00R` | `4.24` | `1.01R` | `0 rem` | `PASS` | `PASS:IMPROVING (33%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.16` | 9 | `100%` | `+6.55R` | `+0.00R` | `4.24` | `1.01R` | `0 rem` | `PASS` | `PASS:IMPROVING (33%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `0.68` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_chase_atr` | `0.92` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_chase_atr` | `1.04` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `1.16` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `0.44` | `-2.21R` | `+0.00R` | `+0.00R` | `0 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `0.56` | `-2.21R` | `+0.00R` | `+0.00R` | `0 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

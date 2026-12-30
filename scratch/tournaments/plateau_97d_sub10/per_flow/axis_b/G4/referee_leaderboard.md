# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:32+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_b\G4`
- **Luồng đánh giá:** `G4`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.05` | 2 | `100%` | `+1.94R` | `-2.40R` | `99.00` | `0.00R` | `+0.800R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.3` | 2 | `100%` | `+1.94R` | `-2.40R` | `99.00` | `0.00R` | `+0.800R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.55` | 5 | `100%` | `+4.34R` | `+0.00R` | `5.34` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.05` | 6 | `100%` | `+5.88R` | `+1.54R` | `6.88` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->0%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `2.3` | 8 | `100%` | `+3.88R` | `-0.46R` | `2.29` | `2.00R` | `0 rem` | `FAIL` | `PASS:IMPROVING (60%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.55` | 8 | `100%` | `+3.88R` | `-0.46R` | `2.29` | `2.00R` | `0 rem` | `FAIL` | `PASS:IMPROVING (60%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `2.05` | `+1.54R` | `+1.54R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `max_chase_atr` | `1.55` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_chase_atr` | `2.3` | `-0.46R` | `+0.00R` | `+2.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `2.55` | `-0.46R` | `+0.00R` | `+2.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `1.05` | `-2.40R` | `+0.00R` | `+0.00R` | `1 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `1.3` | `-2.40R` | `+0.00R` | `+0.00R` | `1 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

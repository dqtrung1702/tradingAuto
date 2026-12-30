# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:31+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_a\G4`
- **Luồng đánh giá:** `G4`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.26` | 6 | `100%` | `+5.88R` | `+1.54R` | `6.88` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->0%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `0.34` | 6 | `100%` | `+5.88R` | `+1.54R` | `6.88` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->0%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `0.42` | 5 | `100%` | `+4.34R` | `+0.00R` | `5.34` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.58` | 5 | `100%` | `+4.34R` | `+0.00R` | `5.34` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.66` | 4 | `100%` | `+5.34R` | `+1.00R` | `99.00` | `0.00R` | `-1.000R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `0.74` | 4 | `100%` | `+5.34R` | `+1.00R` | `99.00` | `0.00R` | `-1.000R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.26` | `+1.54R` | `+1.54R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `displacement_mult` | `0.34` | `+1.54R` | `+1.54R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `displacement_mult` | `0.66` | `+1.00R` | `+1.00R` | `+0.00R` | `1 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 4 | `displacement_mult` | `0.74` | `+1.00R` | `+1.00R` | `+0.00R` | `1 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 5 | `displacement_mult` | `0.42` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.58` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:02+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\O2`
- **Luồng đánh giá:** `O2`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `2`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.49` | 6 | `100%` | `+5.87R` | `+1.02R` | `6.69` | `0.00R` | `-1.017R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->0%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.61` | 7 | `100%` | `+4.85R` | `+0.00R` | `3.37` | `1.02R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.73` | 7 | `100%` | `+4.85R` | `+0.00R` | `3.37` | `1.02R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.97` | 7 | `100%` | `+4.80R` | `-0.05R` | `3.34` | `1.02R` | `+1.510R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.09` | 8 | `100%` | `+5.69R` | `+0.84R` | `3.78` | `1.02R` | `+1.510R` | `PASS` | `PASS:IMPROVING (40%->0%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `1.21` | 9 | `100%` | `+4.65R` | `-0.20R` | `2.50` | `2.06R` | `+1.510R` | `FAIL` | `PASS:IMPROVING (50%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `0.49` | `+1.02R` | `+1.02R` | `-1.02R` | `1 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `max_chase_atr` | `1.09` | `+0.84R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:IMPROVING` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 3 | `max_chase_atr` | `0.61` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `0.73` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `0.97` | `-0.05R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `1.21` | `-0.20R` | `+0.00R` | `+1.04R` | `0 / 1` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |

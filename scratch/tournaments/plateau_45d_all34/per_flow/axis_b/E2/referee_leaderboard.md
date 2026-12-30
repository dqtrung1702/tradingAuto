# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:41+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\E2`
- **Luồng đánh giá:** `E2`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.49` | 4 | `100%` | `+0.18R` | `-1.39R` | `1.08` | `1.10R` | `+0.464R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.61` | 5 | `100%` | `-0.83R` | `-2.40R` | `0.74` | `1.10R` | `+1.199R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (67%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.73` | 6 | `100%` | `+0.62R` | `-0.95R` | `1.20` | `1.10R` | `+0.950R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (67%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.97` | 7 | `86%` | `+1.57R` | `+0.00R` | `1.50` | `1.10R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.09` | 7 | `86%` | `+1.57R` | `+0.00R` | `1.50` | `1.10R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.21` | 8 | `88%` | `+3.03R` | `+1.46R` | `1.97` | `1.10R` | `0 rem` | `PASS` | `PASS:STABLE (40%->33%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `1.21` | `+1.46R` | `+1.46R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `max_chase_atr` | `0.97` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_chase_atr` | `1.09` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `0.73` | `-0.95R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `0.49` | `-1.39R` | `+0.00R` | `+0.00R` | `1 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `0.61` | `-2.40R` | `+0.00R` | `+0.00R` | `0 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

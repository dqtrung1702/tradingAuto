# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:13+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\X10`
- **Luồng đánh giá:** `X10`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1` | 13 | `100%` | `+6.75R` | `+0.02R` | `2.10` | `3.05R` | `0 rem` | `PASS` | `PASS:STABLE (50%->33%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `1.4` | 13 | `100%` | `+6.73R` | `+0.00R` | `2.09` | `3.05R` | `0 rem` | `PASS` | `PASS:STABLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.8` | 13 | `100%` | `+6.73R` | `+0.00R` | `2.09` | `3.05R` | `0 rem` | `PASS` | `PASS:STABLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.8` | 13 | `100%` | `+6.73R` | `+0.00R` | `2.09` | `3.05R` | `0 rem` | `PASS` | `PASS:STABLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.1` | 13 | `100%` | `+6.73R` | `+0.00R` | `2.09` | `3.05R` | `0 rem` | `PASS` | `PASS:STABLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.4` | 13 | `100%` | `+6.73R` | `+0.00R` | `2.09` | `3.05R` | `0 rem` | `PASS` | `PASS:STABLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `1` | `+0.02R` | `+0.02R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `max_chase_atr` | `1.4` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_chase_atr` | `1.8` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `2.8` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `3.1` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `3.4` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

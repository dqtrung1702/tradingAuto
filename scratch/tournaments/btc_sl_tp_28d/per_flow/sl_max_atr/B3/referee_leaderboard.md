# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:43+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_max_atr\B3`
- **Luồng đánh giá:** `B3`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `max_sl_atr = 2.2` (`dNet=+0.24R`, `dMaxDD=+0.00R`, `RejExp=+0.000R`, dải bình nguyên `3` điểm `[2.2, 3.0]`)

## Lưới Tham số `max_sl_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2.2` | 6 | `100%` | `+4.37R` | `+0.24R` | `3.12` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `2.6` | 6 | `100%` | `+4.36R` | `+0.23R` | `3.12` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `3` | 6 | `100%` | `+4.16R` | `+0.03R` | `3.02` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `3.8` | 6 | `100%` | `+3.06R` | `-1.07R` | `2.49` | `1.05R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.2` | 6 | `100%` | `+3.06R` | `-1.07R` | `2.48` | `1.05R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.6` | 6 | `100%` | `+3.02R` | `-1.11R` | `2.46` | `1.05R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_atr` | `2.2` | `+0.24R` | `+0.17R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_sl_atr` | `2.6` | `+0.23R` | `+0.17R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_sl_atr` | `3` | `+0.03R` | `+0.17R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_sl_atr` | `3.8` | `-1.07R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_sl_atr` | `4.2` | `-1.07R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_sl_atr` | `4.6` | `-1.11R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

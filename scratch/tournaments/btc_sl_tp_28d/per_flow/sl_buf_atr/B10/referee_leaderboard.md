# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:10+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_buf_atr\B10`
- **Luồng đánh giá:** `B10`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị Số 1:** `buffer_atr_mult = 0.39` (`dNet=+1.40R`, `dMaxDD=+0.00R`, `RejExp=+0.000R`, dải bình nguyên `3` điểm `[0.39, 0.63]`)

## Lưới Tham số `buffer_atr_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.39` | 3 | `100%` | `+1.79R` | `+1.40R` | `2.77` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.51` | 3 | `100%` | `+1.79R` | `+1.40R` | `2.77` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.63` | 3 | `100%` | `+1.79R` | `+1.40R` | `2.77` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.87` | 2 | `100%` | `+0.39R` | `+0.00R` | `1.38` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.99` | 2 | `100%` | `+0.38R` | `-0.01R` | `1.37` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.11` | 2 | `100%` | `+0.40R` | `+0.01R` | `1.40` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->0%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `buffer_atr_mult` | `0.39` | `+1.40R` | `+1.40R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `buffer_atr_mult` | `0.51` | `+1.40R` | `+1.40R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `buffer_atr_mult` | `0.63` | `+1.40R` | `+1.40R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `buffer_atr_mult` | `1.11` | `+0.01R` | `+0.01R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 5 | `buffer_atr_mult` | `0.87` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `buffer_atr_mult` | `0.99` | `-0.01R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

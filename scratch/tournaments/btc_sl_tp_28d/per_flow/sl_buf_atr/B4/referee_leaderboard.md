# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:46+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_buf_atr\B4`
- **Luồng đánh giá:** `B4`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `buffer_atr_mult = 0.51` (`dNet=+0.62R`, `dMaxDD=-0.62R`, `RejExp=+0.000R`, dải bình nguyên `3` điểm `[0.39, 0.63]`)

## Lưới Tham số `buffer_atr_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.39` | 9 | `100%` | `-1.73R` | `+0.56R` | `0.67` | `3.61R` | `0 rem` | `PASS` | `PASS:STABLE (50%->67%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.51` | 9 | `100%` | `-1.67R` | `+0.62R` | `0.68` | `3.55R` | `0 rem` | `PASS` | `PASS:STABLE (50%->67%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.63` | 9 | `100%` | `-2.26R` | `+0.03R` | `0.57` | `4.14R` | `0 rem` | `PASS` | `PASS:STABLE (50%->67%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.87` | 9 | `100%` | `-2.30R` | `-0.01R` | `0.56` | `4.18R` | `0 rem` | `PASS` | `PASS:STABLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.99` | 9 | `100%` | `-3.36R` | `-1.07R` | `0.47` | `5.24R` | `0 rem` | `FAIL` | `FAIL:CREEPING_SL_ALERT (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.11` | 8 | `100%` | `-2.35R` | `-0.06R` | `0.55` | `4.23R` | `+0.027R` | `FAIL` | `PASS:STABLE (60%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `buffer_atr_mult` | `0.51` | `+0.62R` | `+0.40R` | `-0.62R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `buffer_atr_mult` | `0.39` | `+0.56R` | `+0.40R` | `-0.56R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `buffer_atr_mult` | `0.63` | `+0.03R` | `+0.40R` | `-0.03R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `buffer_atr_mult` | `0.87` | `-0.01R` | `+0.00R` | `+0.01R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `buffer_atr_mult` | `1.11` | `-0.06R` | `+0.00R` | `+0.06R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `buffer_atr_mult` | `0.99` | `-1.07R` | `+0.00R` | `+1.07R` | `0 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |

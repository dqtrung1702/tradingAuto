# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:57+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_chase_atr\B6`
- **Luồng đánh giá:** `B6`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị Số 1:** `max_sl_chase_atr = 2.2` (`dNet=+2.36R`, `dMaxDD=-2.09R`, `RejExp=-0.787R`, dải bình nguyên `3` điểm `[2.2, 3.0]`)

## Lưới Tham số `max_sl_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2.2` | 0 | `0%` | `+0.00R` | `+2.36R` | `0.00` | `0.00R` | `-0.787R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `2.6` | 2 | `100%` | `-2.09R` | `+0.27R` | `0.00` | `1.05R` | `-0.274R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->100%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `3` | 2 | `100%` | `-2.09R` | `+0.27R` | `0.00` | `1.05R` | `-0.274R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->100%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `3.8` | 3 | `100%` | `-2.36R` | `+0.00R` | `0.00` | `2.09R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.2` | 4 | `100%` | `-3.37R` | `-1.01R` | `0.00` | `2.36R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.6` | 8 | `100%` | `-0.76R` | `+1.60R` | `0.83` | `1.28R` | `0 rem` | `FAIL` | `PASS:STABLE (40%->67%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_chase_atr` | `2.2` | `+2.36R` | `+0.97R` | `-2.09R` | `2 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_sl_chase_atr` | `2.6` | `+0.27R` | `+0.97R` | `-1.04R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_sl_chase_atr` | `3` | `+0.27R` | `+0.97R` | `-1.04R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_sl_chase_atr` | `4.6` | `+1.60R` | `+1.60R` | `-0.81R` | `0 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 5 | `max_sl_chase_atr` | `3.8` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_sl_chase_atr` | `4.2` | `-1.01R` | `+0.00R` | `+0.27R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

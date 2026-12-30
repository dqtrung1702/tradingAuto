# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:57+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\tp_rr\B6`
- **Luồng đánh giá:** `B6`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `primary_rr = 1.48` (`dNet=+0.77R`, `dMaxDD=+0.00R`, `RejExp=+0.000R`, dải bình nguyên `3` điểm `[1.24, 1.48]`)

## Lưới Tham số `primary_rr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.24` | 3 | `100%` | `-1.65R` | `+0.71R` | `0.21` | `2.09R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `1.36` | 3 | `100%` | `-1.65R` | `+0.71R` | `0.21` | `2.09R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `1.48` | 3 | `100%` | `-1.59R` | `+0.77R` | `0.24` | `2.09R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `1.72` | 3 | `100%` | `-2.36R` | `+0.00R` | `0.00` | `2.09R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.84` | 3 | `100%` | `-2.36R` | `+0.00R` | `0.00` | `2.09R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.96` | 3 | `100%` | `-2.36R` | `+0.00R` | `0.00` | `2.09R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `primary_rr` | `1.48` | `+0.77R` | `+0.73R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `primary_rr` | `1.24` | `+0.71R` | `+0.73R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `primary_rr` | `1.36` | `+0.71R` | `+0.73R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `primary_rr` | `1.72` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `primary_rr` | `1.84` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `primary_rr` | `1.96` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:20+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\tp_rr\B12`
- **Luồng đánh giá:** `B12`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `primary_rr = 1.96` (`dNet=+0.32R`, `dMaxDD=+0.00R`, `RejExp=+0.000R`, dải bình nguyên `3` điểm `[1.72, 1.96]`)

## Lưới Tham số `primary_rr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.24` | 2 | `100%` | `+2.11R` | `+0.40R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.36` | 2 | `100%` | `+2.34R` | `+0.63R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.48` | 2 | `100%` | `+1.59R` | `-0.12R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.72` | 2 | `100%` | `+1.78R` | `+0.07R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `1.84` | 2 | `100%` | `+1.86R` | `+0.15R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `1.96` | 2 | `100%` | `+2.03R` | `+0.32R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `primary_rr` | `1.96` | `+0.32R` | `+0.18R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `primary_rr` | `1.84` | `+0.15R` | `+0.18R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `primary_rr` | `1.72` | `+0.07R` | `+0.18R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `primary_rr` | `1.36` | `+0.63R` | `+0.52R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 5 | `primary_rr` | `1.24` | `+0.40R` | `+0.52R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 6 | `primary_rr` | `1.48` | `-0.12R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

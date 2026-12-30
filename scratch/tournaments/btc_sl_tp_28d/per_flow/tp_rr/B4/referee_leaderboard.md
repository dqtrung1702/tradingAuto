# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:48+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\tp_rr\B4`
- **Luồng đánh giá:** `B4`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `primary_rr = 1.96` (`dNet=+0.23R`, `dMaxDD=-0.23R`, `RejExp=+0.000R`, dải bình nguyên `3` điểm `[1.72, 1.96]`)

## Lưới Tham số `primary_rr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.24` | 9 | `100%` | `-0.55R` | `+1.74R` | `0.89` | `2.29R` | `0 rem` | `PASS` | `PASS:STABLE (50%->67%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.36` | 9 | `100%` | `-0.22R` | `+2.07R` | `0.96` | `2.08R` | `0 rem` | `PASS` | `PASS:STABLE (50%->67%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.48` | 9 | `100%` | `-2.34R` | `-0.05R` | `0.55` | `4.22R` | `0 rem` | `FAIL` | `PASS:STABLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.72` | 9 | `100%` | `-2.20R` | `+0.09R` | `0.58` | `4.08R` | `0 rem` | `PASS` | `PASS:STABLE (50%->67%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `1.84` | 9 | `100%` | `-2.16R` | `+0.13R` | `0.59` | `4.04R` | `0 rem` | `PASS` | `PASS:STABLE (50%->67%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `1.96` | 9 | `100%` | `-2.06R` | `+0.23R` | `0.61` | `3.94R` | `0 rem` | `PASS` | `PASS:STABLE (50%->67%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `primary_rr` | `1.96` | `+0.23R` | `+0.15R` | `-0.23R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `primary_rr` | `1.84` | `+0.13R` | `+0.15R` | `-0.13R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `primary_rr` | `1.72` | `+0.09R` | `+0.15R` | `-0.09R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `primary_rr` | `1.36` | `+2.07R` | `+1.91R` | `-2.09R` | `0 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 5 | `primary_rr` | `1.24` | `+1.74R` | `+1.91R` | `-1.88R` | `0 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 6 | `primary_rr` | `1.48` | `-0.05R` | `+0.00R` | `+0.05R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

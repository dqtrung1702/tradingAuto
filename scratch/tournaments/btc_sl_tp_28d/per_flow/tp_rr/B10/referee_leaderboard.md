# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:13+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\tp_rr\B10`
- **Luồng đánh giá:** `B10`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `primary_rr = 1.76` (`dNet=+0.36R`, `dMaxDD=+0.00R`, `RejExp=+0.000R`, dải bình nguyên `3` điểm `[1.52, 1.76]`)

## Lưới Tham số `primary_rr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.04` | 2 | `100%` | `+0.03R` | `-0.36R` | `1.03` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.16` | 2 | `100%` | `+0.15R` | `-0.24R` | `1.15` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.28` | 2 | `100%` | `+0.27R` | `-0.12R` | `1.27` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.52` | 2 | `100%` | `+0.51R` | `+0.12R` | `1.50` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `1.64` | 2 | `100%` | `+0.63R` | `+0.24R` | `1.62` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `1.76` | 2 | `100%` | `+0.75R` | `+0.36R` | `1.74` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->0%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `primary_rr` | `1.76` | `+0.36R` | `+0.24R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `primary_rr` | `1.64` | `+0.24R` | `+0.24R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `primary_rr` | `1.52` | `+0.12R` | `+0.24R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `primary_rr` | `1.28` | `-0.12R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `primary_rr` | `1.16` | `-0.24R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `primary_rr` | `1.04` | `-0.36R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:45+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\tp_rr\B3`
- **Luồng đánh giá:** `B3`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `primary_rr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.24` | 6 | `100%` | `+5.24R` | `+1.11R` | `6.18` | `1.01R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (25%->0%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.36` | 6 | `100%` | `+5.51R` | `+1.38R` | `6.45` | `1.01R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (25%->0%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.48` | 6 | `100%` | `+3.83R` | `-0.30R` | `2.86` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.72` | 6 | `100%` | `+3.59R` | `-0.54R` | `2.74` | `1.05R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.84` | 6 | `100%` | `+3.90R` | `-0.23R` | `2.89` | `1.05R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.96` | 6 | `100%` | `+4.43R` | `+0.30R` | `3.15` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `primary_rr` | `1.36` | `+1.38R` | `+1.25R` | `-0.04R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `primary_rr` | `1.24` | `+1.11R` | `+1.25R` | `-0.04R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `primary_rr` | `1.96` | `+0.30R` | `+0.30R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 4 | `primary_rr` | `1.84` | `-0.23R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `primary_rr` | `1.48` | `-0.30R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `primary_rr` | `1.72` | `-0.54R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

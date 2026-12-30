# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:06+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\tp_rr\B8`
- **Luồng đánh giá:** `B8`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `primary_rr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.05` | 6 | `100%` | `+2.30R` | `-0.69R` | `2.12` | `1.05R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.15` | 6 | `100%` | `+2.80R` | `-0.19R` | `2.36` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.25` | 6 | `100%` | `+3.14R` | `+0.15R` | `2.53` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.47` | 6 | `100%` | `+3.33R` | `+0.34R` | `2.62` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.59` | 6 | `100%` | `+2.83R` | `-0.16R` | `2.37` | `1.05R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.71` | 6 | `100%` | `+3.07R` | `+0.08R` | `2.49` | `1.05R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `primary_rr` | `1.47` | `+0.34R` | `+0.24R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `primary_rr` | `1.25` | `+0.15R` | `+0.24R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `primary_rr` | `1.71` | `+0.08R` | `+0.08R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 4 | `primary_rr` | `1.59` | `-0.16R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `primary_rr` | `1.15` | `-0.19R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `primary_rr` | `1.05` | `-0.69R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

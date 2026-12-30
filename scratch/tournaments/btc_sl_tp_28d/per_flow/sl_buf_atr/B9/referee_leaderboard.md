# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:07+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_buf_atr\B9`
- **Luồng đánh giá:** `B9`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `buffer_atr_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.29` | 7 | `100%` | `+4.65R` | `-0.62R` | `3.23` | `1.08R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (25%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.41` | 6 | `100%` | `+5.26R` | `-0.01R` | `5.85` | `1.08R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.53` | 6 | `100%` | `+5.22R` | `-0.05R` | `5.82` | `1.08R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.77` | 6 | `100%` | `+5.25R` | `-0.02R` | `5.84` | `1.08R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.89` | 6 | `100%` | `+5.25R` | `-0.02R` | `5.84` | `1.08R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.01` | 6 | `100%` | `+5.25R` | `-0.02R` | `5.84` | `1.08R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `buffer_atr_mult` | `0.41` | `-0.01R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `buffer_atr_mult` | `0.77` | `-0.02R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `buffer_atr_mult` | `0.89` | `-0.02R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `buffer_atr_mult` | `1.01` | `-0.02R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `buffer_atr_mult` | `0.53` | `-0.05R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `buffer_atr_mult` | `0.29` | `-0.62R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

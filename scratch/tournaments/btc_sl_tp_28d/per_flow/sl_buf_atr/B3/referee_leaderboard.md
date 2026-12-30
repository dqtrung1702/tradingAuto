# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:42+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_buf_atr\B3`
- **Luồng đánh giá:** `B3`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `buffer_atr_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.35` | 6 | `100%` | `+4.10R` | `-0.03R` | `2.99` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.5` | 6 | `100%` | `+4.13R` | `+0.00R` | `3.01` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.65` | 6 | `100%` | `+4.13R` | `+0.00R` | `3.01` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.95` | 6 | `100%` | `+4.13R` | `+0.00R` | `3.01` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.1` | 6 | `100%` | `+4.13R` | `+0.00R` | `3.01` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (25%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.25` | 5 | `100%` | `+2.75R` | `-1.38R` | `2.33` | `1.05R` | `+1.386R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (33%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `buffer_atr_mult` | `0.5` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `buffer_atr_mult` | `0.65` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `buffer_atr_mult` | `0.95` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `buffer_atr_mult` | `1.1` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `buffer_atr_mult` | `0.35` | `-0.03R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `buffer_atr_mult` | `1.25` | `-1.38R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

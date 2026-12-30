# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:03+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_buf_atr\B8`
- **Luồng đánh giá:** `B8`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `buffer_atr_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.55` | 6 | `100%` | `+3.01R` | `+0.02R` | `2.46` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `0.7` | 6 | `100%` | `+3.01R` | `+0.02R` | `2.46` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `0.85` | 6 | `100%` | `+2.99R` | `+0.00R` | `2.46` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.15` | 6 | `100%` | `+2.99R` | `+0.00R` | `2.46` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.3` | 6 | `100%` | `+3.01R` | `+0.02R` | `2.46` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `1.45` | 6 | `100%` | `+2.98R` | `-0.01R` | `2.45` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `buffer_atr_mult` | `0.55` | `+0.02R` | `+0.02R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `buffer_atr_mult` | `0.7` | `+0.02R` | `+0.02R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `buffer_atr_mult` | `1.3` | `+0.02R` | `+0.02R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 4 | `buffer_atr_mult` | `0.85` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `buffer_atr_mult` | `1.15` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `buffer_atr_mult` | `1.45` | `-0.01R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

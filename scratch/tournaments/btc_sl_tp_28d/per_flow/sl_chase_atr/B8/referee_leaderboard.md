# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:05+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_chase_atr\B8`
- **Luồng đánh giá:** `B8`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_sl_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `3.5` | 6 | `100%` | `+2.99R` | `+0.00R` | `2.46` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4` | 6 | `100%` | `+2.99R` | `+0.00R` | `2.46` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.5` | 6 | `100%` | `+2.99R` | `+0.00R` | `2.46` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `5.5` | 6 | `100%` | `+2.99R` | `+0.00R` | `2.46` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `6` | 6 | `100%` | `+2.99R` | `+0.00R` | `2.46` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `6.5` | 6 | `100%` | `+2.99R` | `+0.00R` | `2.46` | `1.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_chase_atr` | `3.5` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_sl_chase_atr` | `4` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_sl_chase_atr` | `4.5` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_sl_chase_atr` | `5.5` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_sl_chase_atr` | `6` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_sl_chase_atr` | `6.5` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

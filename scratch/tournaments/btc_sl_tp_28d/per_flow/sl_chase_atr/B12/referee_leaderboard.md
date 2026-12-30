# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:19+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_chase_atr\B12`
- **Luồng đánh giá:** `B12`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_sl_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2.7` | 1 | `100%` | `+0.04R` | `-1.67R` | `99.00` | `0.00R` | `+1.668R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.2` | 2 | `100%` | `+1.71R` | `+0.00R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.7` | 2 | `100%` | `+1.71R` | `+0.00R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.7` | 2 | `100%` | `+1.71R` | `+0.00R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `5.2` | 2 | `100%` | `+1.71R` | `+0.00R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `5.7` | 2 | `100%` | `+1.71R` | `+0.00R` | `99.00` | `0.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_chase_atr` | `3.2` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_sl_chase_atr` | `3.7` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_sl_chase_atr` | `4.7` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_sl_chase_atr` | `5.2` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_sl_chase_atr` | `5.7` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_sl_chase_atr` | `2.7` | `-1.67R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

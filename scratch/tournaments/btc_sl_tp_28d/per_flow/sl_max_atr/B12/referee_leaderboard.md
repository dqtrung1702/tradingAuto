# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:18+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_max_atr\B12`
- **Luồng đánh giá:** `B12`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_sl_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2.6` | 2 | `100%` | `-0.01R` | `-1.72R` | `1.00` | `1.70R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3` | 2 | `100%` | `-0.16R` | `-1.87R` | `0.91` | `1.70R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.4` | 2 | `100%` | `-0.16R` | `-1.87R` | `0.91` | `1.70R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.8` | 2 | `100%` | `-0.16R` | `-1.87R` | `0.91` | `1.70R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.2` | 2 | `100%` | `-0.16R` | `-1.87R` | `0.91` | `1.70R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.6` | 2 | `100%` | `-0.16R` | `-1.87R` | `0.91` | `1.70R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_atr` | `2.6` | `-1.72R` | `+0.00R` | `+1.70R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_sl_atr` | `3` | `-1.87R` | `+0.00R` | `+1.70R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_sl_atr` | `3.4` | `-1.87R` | `+0.00R` | `+1.70R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_sl_atr` | `3.8` | `-1.87R` | `+0.00R` | `+1.70R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_sl_atr` | `4.2` | `-1.87R` | `+0.00R` | `+1.70R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_sl_atr` | `4.6` | `-1.87R` | `+0.00R` | `+1.70R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:47+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_chase_atr\B4`
- **Luồng đánh giá:** `B4`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `4`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_sl_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `3` | 2 | `100%` | `+0.02R` | `+2.31R` | `1.02` | `0.00R` | `-0.330R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->0%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `3.5` | 6 | `100%` | `-2.00R` | `+0.29R` | `0.50` | `3.01R` | `+0.180R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `4` | 8 | `100%` | `-2.32R` | `-0.03R` | `0.56` | `4.20R` | `+0.027R` | `FAIL` | `PASS:STABLE (60%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `5` | 9 | `100%` | `-2.29R` | `+0.00R` | `0.56` | `4.17R` | `0 rem` | `PASS` | `PASS:STABLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `5.5` | 9 | `100%` | `-2.26R` | `+0.03R` | `0.57` | `4.14R` | `+1.022R` | `PASS` | `PASS:STABLE (50%->67%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `6` | 9 | `100%` | `-2.26R` | `+0.03R` | `0.57` | `4.14R` | `+1.022R` | `PASS` | `PASS:STABLE (50%->67%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_chase_atr` | `3` | `+2.31R` | `+2.31R` | `-4.17R` | `4 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `max_sl_chase_atr` | `3.5` | `+0.29R` | `+0.00R` | `-1.16R` | `1 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 3 | `max_sl_chase_atr` | `5.5` | `+0.03R` | `+0.00R` | `-0.03R` | `0 / 1` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 4 | `max_sl_chase_atr` | `6` | `+0.03R` | `+0.00R` | `-0.03R` | `0 / 1` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 5 | `max_sl_chase_atr` | `5` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_sl_chase_atr` | `4` | `-0.03R` | `+0.00R` | `+0.03R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

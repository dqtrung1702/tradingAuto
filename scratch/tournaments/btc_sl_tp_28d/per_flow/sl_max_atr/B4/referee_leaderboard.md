# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:46+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_max_atr\B4`
- **Luồng đánh giá:** `B4`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `2`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_sl_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.75` | 10 | `100%` | `-2.03R` | `+0.26R` | `0.68` | `4.65R` | `0 rem` | `FAIL` | `PASS:STABLE (57%->67%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `2.1` | 9 | `100%` | `-2.74R` | `-0.45R` | `0.56` | `4.67R` | `0 rem` | `FAIL` | `PASS:STABLE (67%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.45` | 9 | `100%` | `-2.25R` | `+0.04R` | `0.64` | `4.22R` | `0 rem` | `PASS` | `PASS:STABLE (67%->67%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `3.15` | 9 | `100%` | `-4.49R` | `-2.20R` | `0.38` | `6.18R` | `0 rem` | `FAIL` | `FAIL:CREEPING_SL_ALERT (67%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.5` | 9 | `100%` | `-4.43R` | `-2.14R` | `0.38` | `6.09R` | `0 rem` | `FAIL` | `FAIL:CREEPING_SL_ALERT (67%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.85` | 9 | `100%` | `-4.64R` | `-2.35R` | `0.36` | `6.26R` | `0 rem` | `FAIL` | `FAIL:CREEPING_SL_ALERT (67%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_atr` | `2.45` | `+0.04R` | `+0.04R` | `+0.05R` | `0 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `max_sl_atr` | `1.75` | `+0.26R` | `+0.00R` | `+0.48R` | `0 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 3 | `max_sl_atr` | `2.1` | `-0.45R` | `+0.00R` | `+0.50R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_sl_atr` | `3.5` | `-2.14R` | `+0.00R` | `+1.92R` | `0 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_sl_atr` | `3.15` | `-2.20R` | `+0.00R` | `+2.01R` | `0 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_sl_atr` | `3.85` | `-2.35R` | `+0.00R` | `+2.09R` | `0 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |

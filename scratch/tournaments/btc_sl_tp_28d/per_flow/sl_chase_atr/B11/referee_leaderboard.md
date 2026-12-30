# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:15+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_chase_atr\B11`
- **Luồng đánh giá:** `B11`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_sl_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2.7` | 6 | `100%` | `-1.52R` | `-3.06R` | `0.63` | `2.10R` | `+0.185R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (100%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.2` | 11 | `100%` | `-0.76R` | `-2.30R` | `0.88` | `2.17R` | `+0.460R` | `FAIL` | `PASS:STABLE (57%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.7` | 16 | `100%` | `+1.54R` | `+0.00R` | `1.18` | `4.26R` | `0 rem` | `PASS` | `PASS:STABLE (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.7` | 17 | `100%` | `+0.51R` | `-1.03R` | `1.05` | `4.26R` | `0 rem` | `FAIL` | `PASS:STABLE (50%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `5.2` | 17 | `100%` | `+0.51R` | `-1.03R` | `1.05` | `4.26R` | `0 rem` | `FAIL` | `PASS:STABLE (50%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `5.7` | 17 | `100%` | `+0.51R` | `-1.03R` | `1.05` | `4.26R` | `-1.004R` | `FAIL` | `PASS:STABLE (50%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_chase_atr` | `3.7` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_sl_chase_atr` | `4.7` | `-1.03R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_sl_chase_atr` | `5.2` | `-1.03R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_sl_chase_atr` | `5.7` | `-1.03R` | `+0.00R` | `+0.00R` | `1 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_sl_chase_atr` | `3.2` | `-2.30R` | `+0.00R` | `-2.09R` | `2 / 3` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_sl_chase_atr` | `2.7` | `-3.06R` | `+0.00R` | `-2.16R` | `5 / 6` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:00+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_chase_atr\B7`
- **Luồng đánh giá:** `B7`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `4` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `2`
- **Ứng viên Khuyến nghị Số 1:** `max_sl_chase_atr = 2.8` (`dNet=+4.59R`, `dMaxDD=-0.95R`, `RejExp=-0.918R`, dải bình nguyên `4` điểm `[2.8, 4.4]`)

## Lưới Tham số `max_sl_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2.8` | 9 | `89%` | `+5.16R` | `+4.59R` | `2.66` | `1.08R` | `-0.918R` | `PASS` | `PASS:STABLE (33%->33%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `3.2` | 12 | `92%` | `+2.63R` | `+2.06R` | `1.46` | `1.60R` | `-1.027R` | `PASS` | `PASS:STABLE (38%->50%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `3.6` | 12 | `92%` | `+2.63R` | `+2.06R` | `1.46` | `1.60R` | `-1.027R` | `PASS` | `PASS:STABLE (38%->50%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `4.4` | 15 | `93%` | `+2.59R` | `+2.02R` | `1.36` | `2.03R` | `-1.508R` | `PASS` | `PASS:STABLE (50%->40%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `4.8` | 16 | `94%` | `+4.09R` | `+3.52R` | `1.57` | `3.07R` | `-1.508R` | `PASS` | `PASS:STABLE (46%->40%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `5.2` | 16 | `94%` | `+4.09R` | `+3.52R` | `1.57` | `3.07R` | `-1.508R` | `PASS` | `PASS:STABLE (46%->40%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_chase_atr` | `2.8` | `+4.59R` | `+2.68R` | `-0.95R` | `4 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_sl_chase_atr` | `3.2` | `+2.06R` | `+2.68R` | `-0.43R` | `2 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_sl_chase_atr` | `3.6` | `+2.06R` | `+2.68R` | `-0.43R` | `2 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_sl_chase_atr` | `4.4` | `+2.02R` | `+2.68R` | `+0.00R` | `1 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 5 | `max_sl_chase_atr` | `4.8` | `+3.52R` | `+0.00R` | `+1.04R` | `1 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 6 | `max_sl_chase_atr` | `5.2` | `+3.52R` | `+0.00R` | `+1.04R` | `1 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

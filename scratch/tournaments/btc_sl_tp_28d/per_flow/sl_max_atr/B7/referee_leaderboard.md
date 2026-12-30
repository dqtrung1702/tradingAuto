# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:59+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_max_atr\B7`
- **Luồng đánh giá:** `B7`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `4` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `2`
- **Ứng viên Khuyến nghị Số 1:** `max_sl_atr = 4` (`dNet=+1.41R`, `dMaxDD=+0.00R`, `RejExp=-1.508R`, dải bình nguyên `4` điểm `[2.4, 4.0]`)

## Lưới Tham số `max_sl_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2.4` | 14 | `93%` | `+1.92R` | `+1.35R` | `1.27` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (56%->40%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `2.8` | 14 | `93%` | `+1.25R` | `+0.68R` | `1.16` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (56%->40%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `3.2` | 14 | `93%` | `+0.58R` | `+0.01R` | `1.08` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (56%->40%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `4` | 15 | `93%` | `+1.98R` | `+1.41R` | `1.27` | `2.03R` | `-1.508R` | `PASS` | `PASS:STABLE (50%->40%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `4.4` | 16 | `94%` | `+3.88R` | `+3.31R` | `1.54` | `3.07R` | `-1.508R` | `PASS` | `PASS:STABLE (46%->40%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `4.8` | 16 | `94%` | `+3.50R` | `+2.93R` | `1.49` | `3.07R` | `-1.508R` | `PASS` | `PASS:STABLE (46%->40%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_atr` | `4` | `+1.41R` | `+0.86R` | `+0.00R` | `1 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_sl_atr` | `2.4` | `+1.35R` | `+0.86R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_sl_atr` | `2.8` | `+0.68R` | `+0.86R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_sl_atr` | `3.2` | `+0.01R` | `+0.86R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 5 | `max_sl_atr` | `4.4` | `+3.31R` | `+0.00R` | `+1.04R` | `1 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 6 | `max_sl_atr` | `4.8` | `+2.93R` | `+0.00R` | `+1.04R` | `1 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

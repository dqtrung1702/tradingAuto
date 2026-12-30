# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:14+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_max_atr\B11`
- **Luồng đánh giá:** `B11`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `max_sl_atr = 3.4` (`dNet=+0.96R`, `dMaxDD=-0.10R`, `RejExp=-1.075R`, dải bình nguyên `3` điểm `[3.0, 3.8]`)

## Lưới Tham số `max_sl_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `3` | 15 | `100%` | `+2.47R` | `+0.93R` | `1.33` | `4.20R` | `-1.075R` | `PASS` | `PASS:STABLE (56%->33%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `3.4` | 15 | `100%` | `+2.50R` | `+0.96R` | `1.34` | `4.16R` | `-1.075R` | `PASS` | `PASS:STABLE (56%->33%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `3.8` | 15 | `100%` | `+2.43R` | `+0.89R` | `1.33` | `4.17R` | `-1.075R` | `PASS` | `PASS:STABLE (56%->33%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `4.2` | 16 | `100%` | `+1.41R` | `-0.13R` | `1.17` | `4.17R` | `-1.075R` | `FAIL` | `PASS:STABLE (46%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.6` | 16 | `100%` | `+1.41R` | `-0.13R` | `1.17` | `4.17R` | `-1.075R` | `FAIL` | `PASS:STABLE (46%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `5` | 16 | `100%` | `+1.37R` | `-0.17R` | `1.16` | `4.21R` | `-1.039R` | `FAIL` | `PASS:STABLE (46%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_atr` | `3.4` | `+0.96R` | `+0.93R` | `-0.10R` | `1 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_sl_atr` | `3` | `+0.93R` | `+0.93R` | `-0.06R` | `1 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_sl_atr` | `3.8` | `+0.89R` | `+0.93R` | `-0.09R` | `1 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_sl_atr` | `4.2` | `-0.13R` | `+0.00R` | `-0.09R` | `1 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_sl_atr` | `4.6` | `-0.13R` | `+0.00R` | `-0.09R` | `1 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_sl_atr` | `5` | `-0.17R` | `+0.00R` | `-0.05R` | `2 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

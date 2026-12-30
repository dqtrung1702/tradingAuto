# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:39+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_max_atr\B2`
- **Luồng đánh giá:** `B2`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `6` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `max_sl_atr = 2.1` (`dNet=+3.77R`, `dMaxDD=-0.49R`, `RejExp=+0.000R`, dải bình nguyên `6` điểm `[1.75, 3.85]`)

## Lưới Tham số `max_sl_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.75` | 20 | `95%` | `+6.57R` | `+3.67R` | `1.70` | `3.17R` | `0 rem` | `PASS` | `PASS:STABLE (43%->50%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `2.1` | 19 | `95%` | `+6.67R` | `+3.77R` | `1.79` | `3.17R` | `0 rem` | `PASS` | `PASS:STABLE (43%->40%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `2.45` | 19 | `95%` | `+3.15R` | `+0.25R` | `1.33` | `3.91R` | `0 rem` | `PASS` | `PASS:WATCH (43%->60%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `3.15` | 17 | `94%` | `+3.41R` | `+0.51R` | `1.41` | `3.18R` | `-1.002R` | `PASS` | `PASS:WATCH (42%->60%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `3.5` | 17 | `94%` | `+3.47R` | `+0.57R` | `1.42` | `3.12R` | `-1.002R` | `PASS` | `PASS:WATCH (42%->60%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `3.85` | 17 | `94%` | `+3.47R` | `+0.57R` | `1.42` | `3.12R` | `-1.002R` | `PASS` | `PASS:WATCH (42%->60%)` | 6 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_atr` | `2.1` | `+3.77R` | `+1.56R` | `-0.49R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_sl_atr` | `1.75` | `+3.67R` | `+1.56R` | `-0.49R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `max_sl_atr` | `3.5` | `+0.57R` | `+1.56R` | `-0.54R` | `1 / 0` | `PASS:WATCH` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `max_sl_atr` | `3.85` | `+0.57R` | `+1.56R` | `-0.54R` | `1 / 0` | `PASS:WATCH` | `PLATEAU_PASS` | **APPROVED** |
| 5 | `max_sl_atr` | `3.15` | `+0.51R` | `+1.56R` | `-0.48R` | `1 / 0` | `PASS:WATCH` | `PLATEAU_PASS` | **APPROVED** |
| 6 | `max_sl_atr` | `2.45` | `+0.25R` | `+1.56R` | `+0.25R` | `0 / 0` | `PASS:WATCH` | `PLATEAU_PASS` | **APPROVED** |

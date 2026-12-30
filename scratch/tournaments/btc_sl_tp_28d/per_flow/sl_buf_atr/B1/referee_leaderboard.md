# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:36+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_buf_atr\B1`
- **Luồng đánh giá:** `B1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `6` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `buffer_atr_mult = 0.65` (`dNet=+0.04R`, `dMaxDD=-0.04R`, `RejExp=-1.047R`, dải bình nguyên `6` điểm `[0.5, 1.4]`)

## Lưới Tham số `buffer_atr_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.5` | 8 | `100%` | `+1.72R` | `+0.02R` | `1.40` | `2.01R` | `-1.047R` | `PASS` | `PASS:IMPROVING (60%->33%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `0.65` | 8 | `100%` | `+1.74R` | `+0.04R` | `1.41` | `2.01R` | `-1.047R` | `PASS` | `PASS:IMPROVING (60%->33%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `0.8` | 8 | `100%` | `+1.74R` | `+0.04R` | `1.40` | `2.01R` | `-1.047R` | `PASS` | `PASS:IMPROVING (60%->33%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `1.1` | 8 | `100%` | `+1.71R` | `+0.01R` | `1.39` | `2.05R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->33%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `1.25` | 8 | `100%` | `+1.71R` | `+0.01R` | `1.39` | `2.05R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->33%)` | 6 | `PLATEAU_PASS` | **APPROVED** |
| `1.4` | 8 | `100%` | `+1.71R` | `+0.01R` | `1.39` | `2.05R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->33%)` | 6 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `buffer_atr_mult` | `0.65` | `+0.04R` | `+0.02R` | `-0.04R` | `1 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `buffer_atr_mult` | `0.8` | `+0.04R` | `+0.02R` | `-0.04R` | `1 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `buffer_atr_mult` | `0.5` | `+0.02R` | `+0.02R` | `-0.04R` | `1 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `buffer_atr_mult` | `1.1` | `+0.01R` | `+0.02R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 5 | `buffer_atr_mult` | `1.25` | `+0.01R` | `+0.02R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 6 | `buffer_atr_mult` | `1.4` | `+0.01R` | `+0.02R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |

# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:39+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_buf_atr\B2`
- **Luồng đánh giá:** `B2`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `buffer_atr_mult = 0.34` (`dNet=+2.03R`, `dMaxDD=-0.08R`, `RejExp=+0.000R`, dải bình nguyên `3` điểm `[0.34, 0.58]`)

## Lưới Tham số `buffer_atr_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.34` | 19 | `95%` | `+4.93R` | `+2.03R` | `1.52` | `3.58R` | `0 rem` | `PASS` | `PASS:WATCH (43%->60%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.46` | 19 | `95%` | `+4.74R` | `+1.84R` | `1.50` | `3.54R` | `0 rem` | `PASS` | `PASS:WATCH (43%->60%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.58` | 18 | `94%` | `+4.24R` | `+1.34R` | `1.45` | `3.55R` | `0 rem` | `PASS` | `PASS:WATCH (46%->60%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.82` | 18 | `94%` | `+2.49R` | `-0.41R` | `1.26` | `5.26R` | `0 rem` | `FAIL` | `PASS:WATCH (46%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.94` | 18 | `94%` | `+2.85R` | `-0.05R` | `1.29` | `4.98R` | `0 rem` | `FAIL` | `PASS:WATCH (46%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.06` | 18 | `94%` | `+1.99R` | `-0.91R` | `1.21` | `4.91R` | `0 rem` | `FAIL` | `PASS:WATCH (46%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `buffer_atr_mult` | `0.34` | `+2.03R` | `+1.74R` | `-0.08R` | `0 / 0` | `PASS:WATCH` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `buffer_atr_mult` | `0.46` | `+1.84R` | `+1.74R` | `-0.12R` | `0 / 0` | `PASS:WATCH` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `buffer_atr_mult` | `0.58` | `+1.34R` | `+1.74R` | `-0.11R` | `0 / 0` | `PASS:WATCH` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `buffer_atr_mult` | `0.94` | `-0.05R` | `+0.00R` | `+1.32R` | `0 / 0` | `PASS:WATCH` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `buffer_atr_mult` | `0.82` | `-0.41R` | `+0.00R` | `+1.60R` | `0 / 0` | `PASS:WATCH` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `buffer_atr_mult` | `1.06` | `-0.91R` | `+0.00R` | `+1.25R` | `0 / 0` | `PASS:WATCH` | `REJECTED_BASE_GATES` | **REJECTED** |

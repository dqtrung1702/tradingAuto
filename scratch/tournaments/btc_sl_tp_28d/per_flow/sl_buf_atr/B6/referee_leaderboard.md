# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:55+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_buf_atr\B6`
- **Luồng đánh giá:** `B6`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `buffer_atr_mult = 1.25` (`dNet=+0.34R`, `dMaxDD=-1.08R`, `RejExp=-0.274R`, dải bình nguyên `3` điểm `[0.95, 1.25]`)

## Lưới Tham số `buffer_atr_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.35` | 3 | `100%` | `-2.34R` | `+0.02R` | `0.00` | `2.07R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `0.5` | 3 | `100%` | `-2.35R` | `+0.01R` | `0.00` | `2.08R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `0.65` | 3 | `100%` | `-2.41R` | `-0.05R` | `0.00` | `2.13R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.95` | 2 | `100%` | `-2.18R` | `+0.18R` | `0.00` | `1.12R` | `-0.274R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->100%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `1.1` | 2 | `100%` | `-2.07R` | `+0.29R` | `0.00` | `1.06R` | `-0.274R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->100%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `1.25` | 2 | `100%` | `-2.02R` | `+0.34R` | `0.00` | `1.01R` | `-0.274R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (100%->100%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `buffer_atr_mult` | `1.25` | `+0.34R` | `+0.27R` | `-1.08R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `buffer_atr_mult` | `1.1` | `+0.29R` | `+0.27R` | `-1.03R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `buffer_atr_mult` | `0.95` | `+0.18R` | `+0.27R` | `-0.97R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `buffer_atr_mult` | `0.35` | `+0.02R` | `+0.01R` | `-0.02R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 5 | `buffer_atr_mult` | `0.5` | `+0.01R` | `+0.01R` | `-0.01R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 6 | `buffer_atr_mult` | `0.65` | `-0.05R` | `+0.00R` | `+0.04R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:49+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_buf_atr\B5`
- **Luồng đánh giá:** `B5`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `buffer_atr_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.39` | 12 | `100%` | `+2.38R` | `+0.04R` | `1.44` | `2.06R` | `0 rem` | `PASS` | `PASS:STABLE (38%->50%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.51` | 12 | `100%` | `+2.23R` | `-0.11R` | `1.40` | `2.16R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.63` | 12 | `100%` | `+2.28R` | `-0.06R` | `1.41` | `2.09R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.87` | 12 | `100%` | `+3.23R` | `+0.89R` | `1.59` | `2.15R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->50%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `0.99` | 12 | `100%` | `+2.53R` | `+0.19R` | `1.46` | `2.10R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->50%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.11` | 12 | `100%` | `+1.60R` | `-0.74R` | `1.29` | `2.31R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `buffer_atr_mult` | `0.87` | `+0.89R` | `+0.54R` | `+0.07R` | `0 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `buffer_atr_mult` | `0.99` | `+0.19R` | `+0.54R` | `+0.02R` | `0 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `buffer_atr_mult` | `0.39` | `+0.04R` | `+0.04R` | `-0.02R` | `0 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 4 | `buffer_atr_mult` | `0.63` | `-0.06R` | `+0.00R` | `+0.01R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `buffer_atr_mult` | `0.51` | `-0.11R` | `+0.00R` | `+0.08R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `buffer_atr_mult` | `1.11` | `-0.74R` | `+0.00R` | `+0.23R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

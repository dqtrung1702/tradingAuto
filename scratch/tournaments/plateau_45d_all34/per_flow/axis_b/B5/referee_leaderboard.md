# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:24+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\B5`
- **Luồng đánh giá:** `B5`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `counter_htf_min_macro_stretch_atr = 2.25` (`dNet=+3.01R`, `dMaxDD=+0.00R`, `RejExp=-0.754R`, dải bình nguyên `3` điểm `[1.75, 2.25]`)

## Lưới Tham số `counter_htf_min_macro_stretch_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.75` | 24 | `100%` | `+5.37R` | `-0.28R` | `1.46` | `3.34R` | `0 rem` | `FAIL` | `PASS:STABLE (44%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1` | 24 | `100%` | `+5.37R` | `-0.28R` | `1.46` | `3.34R` | `0 rem` | `FAIL` | `PASS:STABLE (44%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.25` | 24 | `100%` | `+5.37R` | `-0.28R` | `1.46` | `3.34R` | `0 rem` | `FAIL` | `PASS:STABLE (44%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.75` | 18 | `100%` | `+6.62R` | `+0.97R` | `1.88` | `4.17R` | `-0.486R` | `PASS` | `PASS:STABLE (50%->17%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `2` | 17 | `100%` | `+7.62R` | `+1.97R` | `2.16` | `4.17R` | `-0.658R` | `PASS` | `PASS:STABLE (46%->17%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `2.25` | 16 | `100%` | `+8.66R` | `+3.01R` | `2.57` | `4.17R` | `-0.754R` | `PASS` | `PASS:STABLE (33%->25%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `counter_htf_min_macro_stretch_atr` | `2.25` | `+3.01R` | `+1.98R` | `+0.00R` | `3 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `counter_htf_min_macro_stretch_atr` | `2` | `+1.97R` | `+1.98R` | `+0.00R` | `2 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `counter_htf_min_macro_stretch_atr` | `1.75` | `+0.97R` | `+1.98R` | `+0.00R` | `1 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `counter_htf_min_macro_stretch_atr` | `0.75` | `-0.28R` | `+0.00R` | `-0.83R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `counter_htf_min_macro_stretch_atr` | `1` | `-0.28R` | `+0.00R` | `-0.83R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `counter_htf_min_macro_stretch_atr` | `1.25` | `-0.28R` | `+0.00R` | `-0.83R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

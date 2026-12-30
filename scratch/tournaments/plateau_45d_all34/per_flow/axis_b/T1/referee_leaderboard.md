# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:07+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\T1`
- **Luồng đánh giá:** `T1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `4` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị Số 1:** `counter_htf_min_macro_stretch_atr = 0.75` (`dNet=+1.05R`, `dMaxDD=-1.04R`, `RejExp=-1.047R`, dải bình nguyên `4` điểm `[0.75, 1.5]`)

## Lưới Tham số `counter_htf_min_macro_stretch_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.75` | 15 | `100%` | `+0.95R` | `+1.05R` | `1.11` | `3.87R` | `-1.047R` | `PASS` | `PASS:WATCH (40%->80%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `1` | 13 | `100%` | `+0.61R` | `+0.71R` | `1.08` | `3.87R` | `-0.236R` | `PASS` | `PASS:WATCH (38%->80%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `1.25` | 13 | `100%` | `+0.61R` | `+0.71R` | `1.08` | `3.87R` | `-0.236R` | `PASS` | `PASS:WATCH (38%->80%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `1.5` | 13 | `100%` | `+0.61R` | `+0.71R` | `1.08` | `3.87R` | `-0.236R` | `PASS` | `PASS:WATCH (38%->80%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `1.75` | 12 | `100%` | `-0.26R` | `-0.16R` | `0.97` | `3.87R` | `+0.040R` | `FAIL` | `PASS:STABLE (43%->80%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2` | 10 | `100%` | `+1.82R` | `+1.92R` | `1.34` | `1.70R` | `-0.334R` | `FAIL` | `PASS:STABLE (50%->50%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `counter_htf_min_macro_stretch_atr` | `0.75` | `+1.05R` | `+0.80R` | `-1.04R` | `1 / 0` | `PASS:WATCH` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `counter_htf_min_macro_stretch_atr` | `1` | `+0.71R` | `+0.80R` | `-1.04R` | `2 / 1` | `PASS:WATCH` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `counter_htf_min_macro_stretch_atr` | `1.25` | `+0.71R` | `+0.80R` | `-1.04R` | `2 / 1` | `PASS:WATCH` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `counter_htf_min_macro_stretch_atr` | `1.5` | `+0.71R` | `+0.80R` | `-1.04R` | `2 / 1` | `PASS:WATCH` | `PLATEAU_PASS` | **APPROVED** |
| 5 | `counter_htf_min_macro_stretch_atr` | `2` | `+1.92R` | `+1.92R` | `-3.21R` | `4 / 2` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 6 | `counter_htf_min_macro_stretch_atr` | `1.75` | `-0.16R` | `+0.00R` | `-1.04R` | `2 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

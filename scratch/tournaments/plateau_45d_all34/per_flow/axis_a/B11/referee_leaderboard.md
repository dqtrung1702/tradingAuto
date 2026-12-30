# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:08+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\B11`
- **Luồng đánh giá:** `B11`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `2`
- **Ứng viên Khuyến nghị Số 1:** `displacement_mult = 0.79` (`dNet=+6.18R`, `dMaxDD=-3.15R`, `RejExp=-0.233R`, dải bình nguyên `3` điểm `[0.63, 0.79]`)

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.31` | 53 | `98%` | `-1.30R` | `+2.34R` | `0.96` | `8.36R` | `+0.667R` | `FAIL` | `PASS:STABLE (59%->43%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.39` | 52 | `98%` | `-1.34R` | `+2.30R` | `0.96` | `8.46R` | `+1.727R` | `FAIL` | `PASS:STABLE (58%->43%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.47` | 49 | `98%` | `-4.81R` | `-1.17R` | `0.84` | `10.29R` | `0 rem` | `FAIL` | `PASS:STABLE (62%->43%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.63` | 40 | `98%` | `+2.46R` | `+6.10R` | `1.11` | `7.11R` | `-0.635R` | `PASS` | `PASS:STABLE (59%->25%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.71` | 35 | `100%` | `+2.50R` | `+6.14R` | `1.13` | `7.11R` | `-0.374R` | `PASS` | `PASS:STABLE (57%->29%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.79` | 33 | `100%` | `+2.54R` | `+6.18R` | `1.14` | `7.11R` | `-0.233R` | `PASS` | `PASS:STABLE (58%->29%)` | 3 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.79` | `+6.18R` | `+6.14R` | `-3.15R` | `10 / 5` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `displacement_mult` | `0.71` | `+6.14R` | `+6.14R` | `-3.15R` | `9 / 3` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `displacement_mult` | `0.63` | `+6.10R` | `+6.14R` | `-3.15R` | `6 / 1` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `displacement_mult` | `0.31` | `+2.34R` | `+0.00R` | `-1.90R` | `1 / 3` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 5 | `displacement_mult` | `0.39` | `+2.30R` | `+0.00R` | `-1.80R` | `0 / 1` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 6 | `displacement_mult` | `0.47` | `-1.17R` | `+0.00R` | `+0.03R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

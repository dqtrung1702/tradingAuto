# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:10+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\B11`
- **Luồng đánh giá:** `B11`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `1` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `max_chase_atr = 2.1` (`dNet=+3.40R`, `dMaxDD=-3.30R`, `RejExp=-0.061R`, dải bình nguyên `3` điểm `[1.3, 2.1]`)

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.3` | 18 | `94%` | `-1.81R` | `+1.83R` | `0.84` | `6.08R` | `-0.098R` | `FAIL` | `PASS:STABLE (75%->33%)` | 3 | `PLATEAU_PASS` | **REJECTED** |
| `1.7` | 26 | `96%` | `-2.59R` | `+1.05R` | `0.84` | `6.69R` | `-0.098R` | `FAIL` | `PASS:STABLE (70%->33%)` | 3 | `PLATEAU_PASS` | **REJECTED** |
| `2.1` | 39 | `97%` | `-0.24R` | `+3.40R` | `0.99` | `6.96R` | `-0.061R` | `PASS` | `PASS:STABLE (64%->25%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `2.9` | 49 | `98%` | `-6.77R` | `-3.13R` | `0.78` | `10.99R` | `-1.006R` | `FAIL` | `PASS:STABLE (63%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.3` | 49 | `98%` | `-6.77R` | `-3.13R` | `0.78` | `10.99R` | `-1.006R` | `FAIL` | `PASS:STABLE (63%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.7` | 49 | `98%` | `-6.77R` | `-3.13R` | `0.78` | `10.99R` | `-1.006R` | `FAIL` | `PASS:STABLE (63%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `2.1` | `+3.40R` | `+2.09R` | `-3.30R` | `5 / 3` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `max_chase_atr` | `1.3` | `+1.83R` | `+2.09R` | `-4.18R` | `17 / 11` | `PASS:STABLE` | `PLATEAU_PASS` | **REJECTED** |
| 3 | `max_chase_atr` | `1.7` | `+1.05R` | `+2.09R` | `-3.57R` | `12 / 8` | `PASS:STABLE` | `PLATEAU_PASS` | **REJECTED** |
| 4 | `max_chase_atr` | `2.9` | `-3.13R` | `+0.00R` | `+0.73R` | `1 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `3.3` | `-3.13R` | `+0.00R` | `+0.73R` | `1 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `3.7` | `-3.13R` | `+0.00R` | `+0.73R` | `1 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

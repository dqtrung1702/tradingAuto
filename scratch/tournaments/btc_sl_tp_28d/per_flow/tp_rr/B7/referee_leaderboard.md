# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:02+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\tp_rr\B7`
- **Luồng đánh giá:** `B7`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `4` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị Số 1:** `primary_rr = 1.81` (`dNet=+3.47R`, `dMaxDD=+0.00R`, `RejExp=+0.000R`, dải bình nguyên `4` điểm `[1.33, 1.81]`)

## Lưới Tham số `primary_rr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.09` | 15 | `93%` | `-1.42R` | `-1.99R` | `0.82` | `2.03R` | `0 rem` | `FAIL` | `PASS:STABLE (50%->40%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.21` | 15 | `93%` | `+0.39R` | `-0.18R` | `1.05` | `2.03R` | `0 rem` | `FAIL` | `PASS:STABLE (50%->40%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.33` | 15 | `93%` | `+1.57R` | `+1.00R` | `1.20` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (50%->40%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `1.57` | 14 | `93%` | `+2.19R` | `+1.62R` | `1.28` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (56%->40%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `1.69` | 14 | `93%` | `+3.49R` | `+2.92R` | `1.45` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (56%->40%)` | 4 | `PLATEAU_PASS` | **APPROVED** |
| `1.81` | 14 | `93%` | `+4.04R` | `+3.47R` | `1.52` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (56%->40%)` | 4 | `PLATEAU_PASS` | **APPROVED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `primary_rr` | `1.81` | `+3.47R` | `+2.25R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `primary_rr` | `1.69` | `+2.92R` | `+2.25R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `primary_rr` | `1.57` | `+1.62R` | `+2.25R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `primary_rr` | `1.33` | `+1.00R` | `+2.25R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 5 | `primary_rr` | `1.21` | `-0.18R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `primary_rr` | `1.09` | `-1.99R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

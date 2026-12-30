# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:23+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_a\B5`
- **Luồng đánh giá:** `B5`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `min_rsi_diff` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1` | 37 | `100%` | `+9.14R` | `-3.21R` | `1.54` | `4.17R` | `+1.089R` | `FAIL` | `PASS:STABLE (42%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.4` | 35 | `100%` | `+11.19R` | `-1.16R` | `1.75` | `4.17R` | `+1.089R` | `FAIL` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.8` | 34 | `100%` | `+12.34R` | `-0.01R` | `1.89` | `4.17R` | `+1.089R` | `PASS` | `PASS:STABLE (39%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.6` | 32 | `100%` | `+10.62R` | `-1.73R` | `1.77` | `4.17R` | `+0.866R` | `FAIL` | `PASS:STABLE (42%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.4` | 27 | `100%` | `+6.96R` | `-5.39R` | `1.55` | `4.17R` | `+0.771R` | `FAIL` | `PASS:STABLE (48%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.2` | 22 | `100%` | `+7.65R` | `-4.70R` | `1.83` | `4.17R` | `+0.392R` | `FAIL` | `PASS:STABLE (44%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `min_rsi_diff` | `1.8` | `-0.01R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `min_rsi_diff` | `1.4` | `-1.16R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `min_rsi_diff` | `2.6` | `-1.73R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `min_rsi_diff` | `1` | `-3.21R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `min_rsi_diff` | `4.2` | `-4.70R` | `+0.00R` | `+0.00R` | `4 / 7` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `min_rsi_diff` | `3.4` | `-5.39R` | `+0.00R` | `+0.00R` | `1 / 5` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

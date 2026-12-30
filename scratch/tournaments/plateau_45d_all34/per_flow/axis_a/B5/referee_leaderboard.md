# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:23+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\B5`
- **Luồng đánh giá:** `B5`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `min_rsi_diff` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1` | 22 | `100%` | `+3.46R` | `-2.19R` | `1.32` | `4.17R` | `0 rem` | `FAIL` | `PASS:STABLE (44%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.4` | 21 | `100%` | `+4.50R` | `-1.15R` | `1.46` | `4.17R` | `0 rem` | `FAIL` | `PASS:STABLE (40%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.8` | 20 | `100%` | `+5.65R` | `+0.00R` | `1.66` | `4.17R` | `0 rem` | `PASS` | `PASS:STABLE (43%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.6` | 18 | `100%` | `+3.92R` | `-1.73R` | `1.46` | `4.17R` | `+0.866R` | `FAIL` | `PASS:STABLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.4` | 16 | `100%` | `+1.81R` | `-3.84R` | `1.21` | `4.17R` | `+0.960R` | `FAIL` | `PASS:STABLE (54%->40%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.2` | 12 | `100%` | `+1.46R` | `-4.19R` | `1.24` | `4.17R` | `+0.523R` | `FAIL` | `PASS:IMPROVING (62%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `min_rsi_diff` | `1.8` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `min_rsi_diff` | `1.4` | `-1.15R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `min_rsi_diff` | `2.6` | `-1.73R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `min_rsi_diff` | `1` | `-2.19R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `min_rsi_diff` | `3.4` | `-3.84R` | `+0.00R` | `+0.00R` | `0 / 3` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `min_rsi_diff` | `4.2` | `-4.19R` | `+0.00R` | `+0.00R` | `2 / 5` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |

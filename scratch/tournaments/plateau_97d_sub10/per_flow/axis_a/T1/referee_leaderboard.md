# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:35+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_a\T1`
- **Luồng đánh giá:** `T1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `min_rsi_diff` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1` | 40 | `100%` | `+8.75R` | `-2.23R` | `1.46` | `6.02R` | `0 rem` | `FAIL` | `PASS:STABLE (36%->86%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.4` | 39 | `100%` | `+9.86R` | `-1.12R` | `1.55` | `4.91R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->71%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.8` | 38 | `100%` | `+10.98R` | `+0.00R` | `1.66` | `4.91R` | `0 rem` | `PASS` | `PASS:STABLE (36%->71%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.6` | 32 | `100%` | `+10.19R` | `-0.79R` | `1.76` | `5.24R` | `+0.132R` | `FAIL` | `FAIL:CREEPING_SL_ALERT (31%->83%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.4` | 29 | `100%` | `+4.96R` | `-6.02R` | `1.37` | `5.24R` | `+0.669R` | `FAIL` | `FAIL:CREEPING_SL_ALERT (35%->83%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.2` | 23 | `100%` | `+4.86R` | `-6.12R` | `1.47` | `5.24R` | `+0.409R` | `FAIL` | `FAIL:CREEPING_SL_ALERT (29%->83%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `min_rsi_diff` | `1.8` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `min_rsi_diff` | `2.6` | `-0.79R` | `+0.00R` | `+0.33R` | `3 / 3` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `min_rsi_diff` | `1.4` | `-1.12R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `min_rsi_diff` | `1` | `-2.23R` | `+0.00R` | `+1.11R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `min_rsi_diff` | `3.4` | `-6.02R` | `+0.00R` | `+0.33R` | `3 / 6` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `min_rsi_diff` | `4.2` | `-6.12R` | `+0.00R` | `+0.33R` | `6 / 9` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |

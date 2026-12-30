# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:06+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\T1`
- **Luồng đánh giá:** `T1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `min_rsi_diff` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1` | 18 | `100%` | `-2.33R` | `-2.23R` | `0.80` | `6.02R` | `0 rem` | `FAIL` | `PASS:WATCH (50%->83%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.4` | 17 | `100%` | `-1.22R` | `-1.12R` | `0.89` | `4.91R` | `0 rem` | `FAIL` | `PASS:WATCH (46%->83%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.8` | 16 | `100%` | `-0.10R` | `+0.00R` | `0.99` | `4.91R` | `0 rem` | `PASS` | `PASS:CREEPING_SL_ALERT (40%->83%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.6` | 13 | `100%` | `+0.75R` | `+0.85R` | `1.10` | `5.24R` | `-0.283R` | `FAIL` | `FAIL:CREEPING_SL_ALERT (33%->100%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `3.4` | 11 | `100%` | `-2.76R` | `-2.66R` | `0.62` | `5.24R` | `+0.533R` | `FAIL` | `FAIL:CREEPING_SL_ALERT (43%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.2` | 11 | `100%` | `-2.76R` | `-2.66R` | `0.62` | `5.24R` | `+0.533R` | `FAIL` | `FAIL:CREEPING_SL_ALERT (43%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `min_rsi_diff` | `2.6` | `+0.85R` | `+0.00R` | `+0.33R` | `2 / 1` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `min_rsi_diff` | `1.8` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `min_rsi_diff` | `1.4` | `-1.12R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:WATCH` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `min_rsi_diff` | `1` | `-2.23R` | `+0.00R` | `+1.11R` | `0 / 0` | `PASS:WATCH` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `min_rsi_diff` | `3.4` | `-2.66R` | `+0.00R` | `+0.33R` | `2 / 3` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `min_rsi_diff` | `4.2` | `-2.66R` | `+0.00R` | `+0.33R` | `2 / 3` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_BASE_GATES` | **REJECTED** |

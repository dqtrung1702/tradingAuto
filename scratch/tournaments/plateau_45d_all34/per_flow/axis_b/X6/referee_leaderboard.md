# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:32+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\X6`
- **Luồng đánh giá:** `X6`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `3`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `min_pool_score` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2.25` | 10 | `100%` | `+4.39R` | `+0.61R` | `2.44` | `2.01R` | `0 rem` | `PASS` | `FAIL:CREEPING_SL_ALERT (14%->67%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `2.5` | 10 | `100%` | `+4.39R` | `+0.61R` | `2.44` | `2.01R` | `0 rem` | `PASS` | `FAIL:CREEPING_SL_ALERT (14%->67%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `2.75` | 8 | `100%` | `+4.57R` | `+0.79R` | `3.28` | `2.01R` | `0 rem` | `PASS` | `FAIL:CREEPING_SL_ALERT (0%->67%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `3.25` | 2 | `100%` | `-0.15R` | `-3.93R` | `0.85` | `1.00R` | `+1.311R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.5` | 2 | `100%` | `-0.15R` | `-3.93R` | `0.85` | `1.00R` | `+1.311R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.75` | 1 | `100%` | `+0.85R` | `-2.93R` | `99.00` | `0.00R` | `+0.732R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `min_pool_score` | `2.75` | `+0.79R` | `+0.00R` | `+1.01R` | `0 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `min_pool_score` | `2.25` | `+0.61R` | `+0.00R` | `+1.01R` | `0 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 3 | `min_pool_score` | `2.5` | `+0.61R` | `+0.00R` | `+1.01R` | `0 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 4 | `min_pool_score` | `3.75` | `-2.93R` | `+0.00R` | `-1.00R` | `1 / 3` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `min_pool_score` | `3.25` | `-3.93R` | `+0.00R` | `+0.00R` | `0 / 3` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `min_pool_score` | `3.5` | `-3.93R` | `+0.00R` | `+0.00R` | `0 / 3` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

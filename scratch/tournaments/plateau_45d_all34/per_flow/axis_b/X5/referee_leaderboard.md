# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:29+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\X5`
- **Luồng đánh giá:** `X5`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `min_pool_score` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2.25` | 20 | `100%` | `+8.92R` | `-0.47R` | `2.23` | `2.05R` | `0 rem` | `FAIL` | `PASS:STABLE (33%->38%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.5` | 20 | `100%` | `+8.92R` | `-0.47R` | `2.23` | `2.05R` | `0 rem` | `FAIL` | `PASS:STABLE (33%->38%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.75` | 19 | `100%` | `+9.98R` | `+0.59R` | `2.61` | `2.05R` | `0 rem` | `PASS` | `PASS:STABLE (27%->38%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `3.25` | 15 | `100%` | `+8.79R` | `-0.60R` | `3.11` | `2.05R` | `+0.298R` | `FAIL` | `PASS:STABLE (20%->40%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.5` | 14 | `100%` | `+7.76R` | `-1.63R` | `2.86` | `2.05R` | `+0.540R` | `FAIL` | `PASS:STABLE (22%->40%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.75` | 14 | `100%` | `+7.76R` | `-1.63R` | `2.86` | `2.05R` | `+0.540R` | `FAIL` | `PASS:STABLE (22%->40%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `min_pool_score` | `2.75` | `+0.59R` | `+0.59R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `min_pool_score` | `2.25` | `-0.47R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `min_pool_score` | `2.5` | `-0.47R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `min_pool_score` | `3.25` | `-0.60R` | `+0.00R` | `+0.00R` | `1 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `min_pool_score` | `3.5` | `-1.63R` | `+0.00R` | `+0.00R` | `1 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `min_pool_score` | `3.75` | `-1.63R` | `+0.00R` | `+0.00R` | `1 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

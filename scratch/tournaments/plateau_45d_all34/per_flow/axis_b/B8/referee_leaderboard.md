# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:34+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\B8`
- **Luồng đánh giá:** `B8`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `min_pool_score` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2` | 15 | `100%` | `+6.56R` | `-1.08R` | `2.26` | `3.17R` | `0 rem` | `FAIL` | `PASS:STABLE (36%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.25` | 15 | `100%` | `+6.56R` | `-1.08R` | `2.26` | `3.17R` | `0 rem` | `FAIL` | `PASS:STABLE (36%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.5` | 15 | `100%` | `+6.56R` | `-1.08R` | `2.26` | `3.17R` | `0 rem` | `FAIL` | `PASS:STABLE (36%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3` | 11 | `100%` | `+6.40R` | `-1.24R` | `3.04` | `1.08R` | `+0.414R` | `FAIL` | `PASS:STABLE (25%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.25` | 8 | `100%` | `+5.18R` | `-2.46R` | `3.49` | `1.07R` | `+0.411R` | `FAIL` | `PASS:STABLE (20%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.5` | 8 | `100%` | `+5.18R` | `-2.46R` | `3.49` | `1.07R` | `+0.411R` | `FAIL` | `PASS:STABLE (20%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `min_pool_score` | `2` | `-1.08R` | `+0.00R` | `+1.09R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `min_pool_score` | `2.25` | `-1.08R` | `+0.00R` | `+1.09R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `min_pool_score` | `2.5` | `-1.08R` | `+0.00R` | `+1.09R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `min_pool_score` | `3` | `-1.24R` | `+0.00R` | `-1.00R` | `1 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `min_pool_score` | `3.25` | `-2.46R` | `+0.00R` | `-1.01R` | `2 / 4` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `min_pool_score` | `3.5` | `-2.46R` | `+0.00R` | `-1.01R` | `2 / 4` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

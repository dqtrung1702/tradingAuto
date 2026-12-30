# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:01+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\B1`
- **Luồng đánh giá:** `B1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.56` | 16 | `94%` | `+5.92R` | `+0.02R` | `1.96` | `3.10R` | `+1.366R` | `PASS` | `PASS:STABLE (46%->20%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.64` | 15 | `93%` | `+3.86R` | `-2.04R` | `1.62` | `3.12R` | `+1.530R` | `FAIL` | `PASS:STABLE (50%->20%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.72` | 13 | `92%` | `+4.79R` | `-1.11R` | `1.92` | `3.12R` | `+1.078R` | `FAIL` | `PASS:STABLE (44%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.88` | 9 | `89%` | `+3.40R` | `-2.50R` | `1.74` | `2.27R` | `+0.202R` | `FAIL` | `PASS:IMPROVING (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.96` | 8 | `88%` | `+4.62R` | `-1.28R` | `2.37` | `1.05R` | `+0.002R` | `FAIL` | `PASS:STABLE (40%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.04` | 5 | `100%` | `+5.87R` | `-0.03R` | `6.60` | `1.05R` | `+0.130R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.56` | `+0.02R` | `+0.00R` | `+1.05R` | `0 / 3` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `displacement_mult` | `1.04` | `-0.03R` | `+0.00R` | `-1.00R` | `3 / 4` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `displacement_mult` | `0.72` | `-1.11R` | `+0.00R` | `+1.07R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.96` | `-1.28R` | `+0.00R` | `-1.00R` | `3 / 3` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.64` | `-2.04R` | `+0.00R` | `+1.07R` | `0 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.88` | `-2.50R` | `+0.00R` | `+0.22R` | `2 / 3` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |

# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:16+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_a\B1`
- **Luồng đánh giá:** `B1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.56` | 23 | `96%` | `+10.19R` | `-0.98R` | `2.24` | `3.10R` | `+1.366R` | `FAIL` | `PASS:STABLE (35%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.64` | 22 | `96%` | `+8.13R` | `-3.04R` | `1.99` | `3.12R` | `+1.530R` | `FAIL` | `PASS:STABLE (38%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.72` | 20 | `95%` | `+9.06R` | `-2.11R` | `2.26` | `3.12R` | `+1.078R` | `FAIL` | `PASS:STABLE (29%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.88` | 14 | `93%` | `+8.65R` | `-2.52R` | `2.54` | `2.27R` | `+0.428R` | `FAIL` | `PASS:STABLE (30%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.96` | 12 | `92%` | `+8.87R` | `-2.30R` | `3.02` | `1.32R` | `+0.334R` | `FAIL` | `PASS:STABLE (38%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.04` | 9 | `100%` | `+10.13R` | `-1.04R` | `5.90` | `1.05R` | `+0.367R` | `FAIL` | `PASS:STABLE (17%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.56` | `-0.98R` | `+0.00R` | `+1.05R` | `0 / 3` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `displacement_mult` | `1.04` | `-1.04R` | `+0.00R` | `-1.00R` | `3 / 6` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `displacement_mult` | `0.72` | `-2.11R` | `+0.00R` | `+1.07R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.96` | `-2.30R` | `+0.00R` | `-0.73R` | `3 / 5` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.88` | `-2.52R` | `+0.00R` | `+0.22R` | `2 / 4` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.64` | `-3.04R` | `+0.00R` | `+1.07R` | `0 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

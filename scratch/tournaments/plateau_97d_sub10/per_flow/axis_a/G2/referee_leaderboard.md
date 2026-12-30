# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:29+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_a\G2`
- **Luồng đánh giá:** `G2`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.31` | 10 | `100%` | `-2.13R` | `+0.00R` | `0.68` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (43%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.39` | 10 | `100%` | `-2.13R` | `+0.00R` | `0.68` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (43%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.47` | 10 | `100%` | `-2.13R` | `+0.00R` | `0.68` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (43%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.63` | 10 | `100%` | `-2.13R` | `+0.00R` | `0.68` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (43%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.71` | 10 | `100%` | `-2.13R` | `+0.00R` | `0.68` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (43%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.79` | 6 | `100%` | `+1.53R` | `+3.66R` | `1.76` | `1.00R` | `-0.917R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.79` | `+3.66R` | `+3.66R` | `-1.03R` | `3 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `displacement_mult` | `0.31` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `displacement_mult` | `0.39` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.47` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.63` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.71` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

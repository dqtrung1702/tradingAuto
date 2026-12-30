# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:26+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\B6`
- **Luồng đánh giá:** `B6`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `3`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.36` | 6 | `100%` | `+2.72R` | `+0.92R` | `2.15` | `2.08R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->67%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.44` | 6 | `100%` | `+2.72R` | `+0.92R` | `2.15` | `2.08R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->67%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.52` | 5 | `100%` | `+3.76R` | `+1.96R` | `3.86` | `1.04R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.68` | 4 | `100%` | `+1.80R` | `+0.00R` | `2.37` | `1.31R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.76` | 3 | `100%` | `+0.20R` | `-1.60R` | `1.15` | `1.31R` | `+1.600R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.84` | 1 | `100%` | `+1.51R` | `-0.29R` | `99.00` | `0.00R` | `+0.095R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.52` | `+1.96R` | `+1.96R` | `-0.27R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `displacement_mult` | `0.36` | `+0.92R` | `+0.00R` | `+0.77R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 3 | `displacement_mult` | `0.44` | `+0.92R` | `+0.00R` | `+0.77R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 4 | `displacement_mult` | `0.68` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.84` | `-0.29R` | `+0.00R` | `-1.31R` | `1 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.76` | `-1.60R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

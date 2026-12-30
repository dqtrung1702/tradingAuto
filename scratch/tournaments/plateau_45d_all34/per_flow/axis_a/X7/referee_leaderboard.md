# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:33+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\X7`
- **Luồng đánh giá:** `X7`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `2`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.36` | 40 | `98%` | `+18.79R` | `+5.46R` | `2.28` | `3.15R` | `+0.630R` | `PASS` | `PASS:STABLE (29%->44%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.44` | 34 | `97%` | `+13.66R` | `+0.33R` | `2.00` | `4.05R` | `+1.460R` | `PASS` | `PASS:STABLE (30%->57%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.52` | 31 | `97%` | `+11.98R` | `-1.35R` | `1.95` | `3.05R` | `+1.460R` | `FAIL` | `PASS:STABLE (29%->57%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.68` | 26 | `96%` | `+9.44R` | `-3.89R` | `1.89` | `3.63R` | `+1.292R` | `FAIL` | `PASS:STABLE (26%->57%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.76` | 26 | `96%` | `+9.67R` | `-3.66R` | `1.92` | `3.63R` | `+1.188R` | `FAIL` | `PASS:STABLE (26%->57%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.84` | 23 | `96%` | `+6.42R` | `-6.91R` | `1.61` | `4.04R` | `+0.907R` | `FAIL` | `PASS:STABLE (35%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.36` | `+5.46R` | `+0.00R` | `+0.12R` | `1 / 2` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `displacement_mult` | `0.44` | `+0.33R` | `+0.00R` | `+1.02R` | `0 / 1` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 3 | `displacement_mult` | `0.52` | `-1.35R` | `+0.00R` | `+0.02R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.76` | `-3.66R` | `+0.00R` | `+0.60R` | `0 / 5` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.68` | `-3.89R` | `+0.00R` | `+0.60R` | `0 / 3` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.84` | `-6.91R` | `+0.00R` | `+1.01R` | `1 / 7` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

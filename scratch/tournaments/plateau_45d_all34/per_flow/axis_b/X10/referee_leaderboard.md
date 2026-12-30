# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:14+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\X10`
- **Luồng đánh giá:** `X10`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `primary_rr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.35` | 13 | `100%` | `+4.10R` | `-2.63R` | `1.66` | `3.05R` | `0 rem` | `FAIL` | `PASS:STABLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.5` | 13 | `100%` | `+4.04R` | `-2.69R` | `1.65` | `3.05R` | `0 rem` | `FAIL` | `PASS:STABLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.65` | 13 | `100%` | `+6.25R` | `-0.48R` | `2.01` | `3.05R` | `0 rem` | `PASS` | `PASS:STABLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.95` | 13 | `100%` | `+5.96R` | `-0.77R` | `1.97` | `3.05R` | `0 rem` | `FAIL` | `PASS:STABLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.1` | 13 | `100%` | `+5.01R` | `-1.72R` | `1.81` | `3.05R` | `0 rem` | `FAIL` | `PASS:STABLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.25` | 13 | `100%` | `+5.42R` | `-1.31R` | `1.88` | `3.05R` | `0 rem` | `FAIL` | `PASS:STABLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `primary_rr` | `1.65` | `-0.48R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `primary_rr` | `1.95` | `-0.77R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `primary_rr` | `2.25` | `-1.31R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `primary_rr` | `2.1` | `-1.72R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `primary_rr` | `1.35` | `-2.63R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `primary_rr` | `1.5` | `-2.69R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

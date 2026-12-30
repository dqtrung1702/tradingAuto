# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:14+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\B2`
- **Luồng đánh giá:** `B2`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `3`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.26` | 47 | `96%` | `+20.31R` | `+5.56R` | `2.05` | `3.35R` | `+0.156R` | `PASS` | `PASS:STABLE (34%->56%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.34` | 44 | `96%` | `+18.71R` | `+3.96R` | `2.06` | `3.35R` | `+0.156R` | `PASS` | `PASS:STABLE (36%->50%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.42` | 41 | `93%` | `+15.24R` | `+0.49R` | `1.87` | `4.28R` | `-0.414R` | `PASS` | `PASS:STABLE (41%->44%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.58` | 29 | `90%` | `+10.69R` | `-4.06R` | `1.79` | `4.28R` | `+0.669R` | `FAIL` | `PASS:STABLE (43%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.66` | 26 | `92%` | `+12.68R` | `-2.07R` | `2.10` | `4.28R` | `+0.107R` | `FAIL` | `PASS:STABLE (42%->43%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.74` | 25 | `92%` | `+13.41R` | `-1.34R` | `2.28` | `4.28R` | `+0.088R` | `FAIL` | `PASS:STABLE (42%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.42` | `+0.49R` | `+0.49R` | `+0.00R` | `2 / 1` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `displacement_mult` | `0.26` | `+5.56R` | `+0.00R` | `-0.93R` | `4 / 4` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 3 | `displacement_mult` | `0.34` | `+3.96R` | `+0.00R` | `-0.93R` | `4 / 4` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 4 | `displacement_mult` | `0.74` | `-1.34R` | `+0.00R` | `+0.00R` | `5 / 5` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.66` | `-2.07R` | `+0.00R` | `+0.00R` | `4 / 4` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.58` | `-4.06R` | `+0.00R` | `+0.00R` | `1 / 4` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

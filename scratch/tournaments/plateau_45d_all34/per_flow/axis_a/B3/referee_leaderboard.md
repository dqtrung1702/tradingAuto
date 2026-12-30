# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:17+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\B3`
- **Luồng đánh giá:** `B3`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.36` | 13 | `100%` | `+2.93R` | `-0.21R` | `1.48` | `2.61R` | `-1.006R` | `FAIL` | `PASS:STABLE (50%->40%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.44` | 12 | `100%` | `+1.33R` | `-1.81R` | `1.22` | `2.42R` | `0 rem` | `FAIL` | `PASS:STABLE (62%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.52` | 9 | `100%` | `+2.14R` | `-1.00R` | `1.53` | `2.04R` | `0 rem` | `FAIL` | `PASS:STABLE (60%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.68` | 7 | `100%` | `+1.12R` | `-2.02R` | `1.37` | `2.04R` | `+0.699R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (50%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.76` | 6 | `100%` | `-0.53R` | `-3.67R` | `0.83` | `2.04R` | `+0.937R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (67%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.84` | 5 | `100%` | `-1.97R` | `-5.11R` | `0.35` | `3.05R` | `+1.037R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (67%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.36` | `-0.21R` | `+0.00R` | `+0.57R` | `1 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `displacement_mult` | `0.52` | `-1.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `displacement_mult` | `0.44` | `-1.81R` | `+0.00R` | `+0.38R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.68` | `-2.02R` | `+0.00R` | `+0.00R` | `1 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.76` | `-3.67R` | `+0.00R` | `+0.00R` | `1 / 3` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.84` | `-5.11R` | `+0.00R` | `+1.01R` | `1 / 4` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

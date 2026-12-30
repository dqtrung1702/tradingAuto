# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:57+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\O1`
- **Luồng đánh giá:** `O1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `min_stretch_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.4` | 7 | `100%` | `-0.40R` | `+0.00R` | `0.90` | `2.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.6` | 7 | `100%` | `-0.40R` | `+0.00R` | `0.90` | `2.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.8` | 7 | `100%` | `-0.40R` | `+0.00R` | `0.90` | `2.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.2` | 7 | `100%` | `-0.40R` | `+0.00R` | `0.90` | `2.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.4` | 7 | `100%` | `-0.40R` | `+0.00R` | `0.90` | `2.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.6` | 7 | `100%` | `-0.40R` | `+0.00R` | `0.90` | `2.05R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `min_stretch_atr` | `0.4` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `min_stretch_atr` | `0.6` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `min_stretch_atr` | `0.8` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `min_stretch_atr` | `1.2` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `min_stretch_atr` | `1.4` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `min_stretch_atr` | `1.6` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:38+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\E1`
- **Luồng đánh giá:** `E1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_setup_adx` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `17` | 0 | `0%` | `+0.00R` | `+0.00R` | `0.00` | `0.00R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `19` | 0 | `0%` | `+0.00R` | `+0.00R` | `0.00` | `0.00R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `21` | 0 | `0%` | `+0.00R` | `+0.00R` | `0.00` | `0.00R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `24.5` | 1 | `100%` | `-1.09R` | `-1.09R` | `0.00` | `0.00R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `27.5` | 1 | `100%` | `-1.09R` | `-1.09R` | `0.00` | `0.00R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `31` | 1 | `100%` | `-1.09R` | `-1.09R` | `0.00` | `0.00R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_setup_adx` | `17` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_setup_adx` | `19` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_setup_adx` | `21` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_setup_adx` | `24.5` | `-1.09R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_setup_adx` | `27.5` | `-1.09R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_setup_adx` | `31` | `-1.09R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

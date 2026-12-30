# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:53+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\J1`
- **Luồng đánh giá:** `J1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `min_setup_e21_stretch_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.75` | 3 | `100%` | `-1.19R` | `+0.00R` | `0.43` | `1.01R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.9` | 3 | `100%` | `-1.19R` | `+0.00R` | `0.43` | `1.01R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.05` | 3 | `100%` | `-1.19R` | `+0.00R` | `0.43` | `1.01R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.35` | 3 | `100%` | `-1.19R` | `+0.00R` | `0.43` | `1.01R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.5` | 3 | `100%` | `-1.19R` | `+0.00R` | `0.43` | `1.01R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.65` | 3 | `100%` | `-1.19R` | `+0.00R` | `0.43` | `1.01R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (50%->100%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `min_setup_e21_stretch_atr` | `0.75` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `min_setup_e21_stretch_atr` | `0.9` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `min_setup_e21_stretch_atr` | `1.05` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `min_setup_e21_stretch_atr` | `1.35` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `min_setup_e21_stretch_atr` | `1.5` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `min_setup_e21_stretch_atr` | `1.65` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

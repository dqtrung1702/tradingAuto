# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:26+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\X4`
- **Luồng đánh giá:** `X4`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.3` | 2 | `100%` | `+3.14R` | `-1.73R` | `99.00` | `0.00R` | `+0.576R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.7` | 4 | `100%` | `+3.85R` | `-1.02R` | `4.84` | `1.00R` | `+1.012R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.1` | 5 | `100%` | `+4.87R` | `+0.00R` | `5.85` | `1.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.9` | 5 | `100%` | `+4.87R` | `+0.00R` | `5.85` | `1.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.3` | 5 | `100%` | `+4.87R` | `+0.00R` | `5.85` | `1.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.7` | 5 | `100%` | `+4.87R` | `+0.00R` | `5.85` | `1.00R` | `0 rem` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `2.1` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_chase_atr` | `2.9` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_chase_atr` | `3.3` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `3.7` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `1.7` | `-1.02R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `1.3` | `-1.73R` | `+0.00R` | `-1.00R` | `1 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

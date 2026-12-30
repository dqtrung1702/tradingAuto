# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:37+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\B9`
- **Luồng đánh giá:** `B9`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.64` | 8 | `88%` | `+8.66R` | `-2.99R` | `9.06` | `1.07R` | `+1.496R` | `FAIL` | `PASS:IMPROVING (20%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.76` | 9 | `89%` | `+10.62R` | `-1.03R` | `10.89` | `1.07R` | `+1.034R` | `FAIL` | `PASS:IMPROVING (17%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.88` | 10 | `90%` | `+11.65R` | `+0.00R` | `11.85` | `1.07R` | `0 rem` | `PASS` | `PASS:STABLE (14%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.12` | 10 | `90%` | `+11.65R` | `+0.00R` | `11.85` | `1.07R` | `0 rem` | `PASS` | `PASS:STABLE (14%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.24` | 10 | `90%` | `+11.65R` | `+0.00R` | `11.85` | `1.07R` | `0 rem` | `PASS` | `PASS:STABLE (14%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.36` | 10 | `90%` | `+11.65R` | `+0.00R` | `11.85` | `1.07R` | `0 rem` | `PASS` | `PASS:STABLE (14%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `0.88` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_chase_atr` | `1.12` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_chase_atr` | `1.24` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `1.36` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `0.76` | `-1.03R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `0.64` | `-2.99R` | `+0.00R` | `+0.00R` | `0 / 2` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |

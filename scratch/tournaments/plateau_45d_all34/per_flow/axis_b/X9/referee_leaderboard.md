# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:42+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\X9`
- **Luồng đánh giá:** `X9`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.3` | 5 | `100%` | `+7.49R` | `-1.86R` | `8.46` | `1.00R` | `+0.372R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.7` | 6 | `100%` | `+9.19R` | `-0.16R` | `10.16` | `1.00R` | `+0.041R` | `PASS` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.1` | 9 | `100%` | `+8.29R` | `-1.06R` | `3.76` | `2.00R` | `+1.055R` | `FAIL` | `PASS:STABLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.9` | 10 | `100%` | `+9.35R` | `+0.00R` | `4.11` | `2.00R` | `0 rem` | `PASS` | `PASS:STABLE (29%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.3` | 10 | `100%` | `+9.35R` | `+0.00R` | `4.11` | `2.00R` | `0 rem` | `PASS` | `PASS:STABLE (29%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.7` | 10 | `100%` | `+9.35R` | `+0.00R` | `4.11` | `2.00R` | `0 rem` | `PASS` | `PASS:STABLE (29%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `2.9` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_chase_atr` | `3.3` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_chase_atr` | `3.7` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `1.7` | `-0.16R` | `+0.00R` | `-1.00R` | `2 / 2` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `2.1` | `-1.06R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `1.3` | `-1.86R` | `+0.00R` | `-1.00R` | `2 / 3` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

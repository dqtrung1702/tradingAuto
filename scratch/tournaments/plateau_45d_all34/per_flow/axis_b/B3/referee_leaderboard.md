# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:18+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\B3`
- **Luồng đánh giá:** `B3`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2.3` | 6 | `100%` | `+2.77R` | `-0.37R` | `2.35` | `1.03R` | `+0.190R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (33%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.7` | 8 | `100%` | `+3.14R` | `+0.00R` | `2.03` | `2.04R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.1` | 8 | `100%` | `+3.14R` | `+0.00R` | `2.03` | `2.04R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.9` | 8 | `100%` | `+3.14R` | `+0.00R` | `2.03` | `2.04R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.3` | 8 | `100%` | `+3.14R` | `+0.00R` | `2.03` | `2.04R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `4.7` | 8 | `100%` | `+3.14R` | `+0.00R` | `2.03` | `2.04R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `2.7` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_chase_atr` | `3.1` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_chase_atr` | `3.9` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `4.3` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `4.7` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `2.3` | `-0.37R` | `+0.00R` | `-1.01R` | `1 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

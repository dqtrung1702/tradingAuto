# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:30+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_b\G2`
- **Luồng đánh giá:** `G2`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.49` | 9 | `100%` | `-3.04R` | `-0.91R` | `0.54` | `2.30R` | `+0.910R` | `FAIL` | `PASS:STABLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.61` | 9 | `100%` | `-3.04R` | `-0.91R` | `0.54` | `2.30R` | `+0.910R` | `FAIL` | `PASS:STABLE (50%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.73` | 10 | `100%` | `-2.13R` | `+0.00R` | `0.68` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (43%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.97` | 10 | `100%` | `-2.13R` | `+0.00R` | `0.68` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (43%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.09` | 10 | `100%` | `-2.13R` | `+0.00R` | `0.68` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (43%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.21` | 10 | `100%` | `-2.13R` | `+0.00R` | `0.68` | `2.03R` | `0 rem` | `PASS` | `PASS:STABLE (43%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `0.73` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_chase_atr` | `0.97` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_chase_atr` | `1.09` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `1.21` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `0.49` | `-0.91R` | `+0.00R` | `+0.27R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `0.61` | `-0.91R` | `+0.00R` | `+0.27R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

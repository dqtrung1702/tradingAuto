# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:12+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\B12`
- **Luồng đánh giá:** `B12`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.05` | 2 | `100%` | `+1.15R` | `-3.30R` | `99.00` | `0.00R` | `+0.825R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.3` | 2 | `100%` | `+1.15R` | `-3.30R` | `99.00` | `0.00R` | `+0.825R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.55` | 5 | `100%` | `+2.85R` | `-1.60R` | `3.83` | `1.01R` | `+1.600R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (33%->0%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.05` | 8 | `100%` | `+5.10R` | `+0.65R` | `3.49` | `1.04R` | `0 rem` | `PASS` | `PASS:STABLE (20%->33%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `2.3` | 9 | `100%` | `+6.12R` | `+1.67R` | `4.00` | `1.04R` | `0 rem` | `PASS` | `PASS:STABLE (17%->33%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `2.55` | 10 | `100%` | `+5.12R` | `+0.67R` | `2.68` | `2.05R` | `0 rem` | `PASS` | `FAIL:CREEPING_SL_ALERT (14%->67%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `2.3` | `+1.67R` | `+1.16R` | `+0.03R` | `0 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `max_chase_atr` | `2.05` | `+0.65R` | `+1.16R` | `+0.03R` | `0 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `max_chase_atr` | `2.55` | `+0.67R` | `+0.00R` | `+1.04R` | `0 / 0` | `FAIL:CREEPING_SL_ALERT` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 4 | `max_chase_atr` | `1.55` | `-1.60R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `1.05` | `-3.30R` | `+0.00R` | `-1.01R` | `1 / 3` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `1.3` | `-3.30R` | `+0.00R` | `-1.01R` | `1 / 3` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

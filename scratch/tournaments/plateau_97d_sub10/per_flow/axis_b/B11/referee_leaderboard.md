# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:19+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_b\B11`
- **Luồng đánh giá:** `B11`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_chase_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.3` | 46 | `98%` | `-11.53R` | `-4.78R` | `0.62` | `14.54R` | `+0.039R` | `FAIL` | `PASS:STABLE (68%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.7` | 61 | `98%` | `-10.72R` | `-3.97R` | `0.72` | `13.72R` | `+0.022R` | `FAIL` | `PASS:STABLE (64%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.1` | 83 | `99%` | `-7.77R` | `-1.02R` | `0.84` | `14.88R` | `+0.169R` | `FAIL` | `PASS:STABLE (60%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.9` | 102 | `99%` | `-9.26R` | `-2.51R` | `0.85` | `16.38R` | `-1.006R` | `FAIL` | `PASS:STABLE (57%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.3` | 103 | `99%` | `-8.23R` | `-1.48R` | `0.86` | `15.34R` | `-1.006R` | `FAIL` | `PASS:STABLE (57%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.7` | 103 | `99%` | `-8.23R` | `-1.48R` | `0.86` | `15.34R` | `-1.006R` | `FAIL` | `PASS:STABLE (57%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_chase_atr` | `2.1` | `-1.02R` | `+0.00R` | `-1.10R` | `8 / 8` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_chase_atr` | `3.3` | `-1.48R` | `+0.00R` | `-0.64R` | `1 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_chase_atr` | `3.7` | `-1.48R` | `+0.00R` | `-0.64R` | `1 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_chase_atr` | `2.9` | `-2.51R` | `+0.00R` | `+0.40R` | `1 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_chase_atr` | `1.7` | `-3.97R` | `+0.00R` | `-2.26R` | `21 / 18` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_chase_atr` | `1.3` | `-4.78R` | `+0.00R` | `-1.44R` | `29 / 24` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

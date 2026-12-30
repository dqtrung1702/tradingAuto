# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:24+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\X3`
- **Luồng đánh giá:** `X3`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_penetration_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.3` | 6 | `100%` | `+2.44R` | `-1.02R` | `1.81` | `1.00R` | `+0.004R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (67%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.4` | 8 | `100%` | `+0.43R` | `-3.03R` | `1.09` | `1.01R` | `+0.509R` | `FAIL` | `PASS:IMPROVING (75%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.5` | 10 | `100%` | `+2.64R` | `-0.82R` | `1.53` | `1.01R` | `-0.086R` | `FAIL` | `PASS:IMPROVING (67%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.7` | 13 | `100%` | `+1.50R` | `-1.96R` | `1.21` | `2.18R` | `+0.827R` | `FAIL` | `PASS:IMPROVING (67%->25%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.8` | 15 | `100%` | `+1.94R` | `-1.52R` | `1.24` | `2.04R` | `+0.839R` | `FAIL` | `PASS:STABLE (60%->40%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.9` | 15 | `100%` | `+1.96R` | `-1.50R` | `1.24` | `2.04R` | `+1.019R` | `FAIL` | `PASS:STABLE (60%->40%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_penetration_atr` | `0.5` | `-0.82R` | `+0.00R` | `-0.01R` | `1 / 1` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_penetration_atr` | `0.3` | `-1.02R` | `+0.00R` | `-0.02R` | `3 / 3` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_penetration_atr` | `0.9` | `-1.50R` | `+0.00R` | `+1.02R` | `0 / 3` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_penetration_atr` | `0.8` | `-1.52R` | `+0.00R` | `+1.02R` | `0 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_penetration_atr` | `0.7` | `-1.96R` | `+0.00R` | `+1.16R` | `0 / 1` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_penetration_atr` | `0.4` | `-3.03R` | `+0.00R` | `-0.01R` | `1 / 3` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |

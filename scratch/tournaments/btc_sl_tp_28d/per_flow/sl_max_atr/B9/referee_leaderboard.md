# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:08+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_max_atr\B9`
- **Luồng đánh giá:** `B9`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_sl_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.75` | 6 | `100%` | `+4.61R` | `-0.66R` | `3.30` | `1.00R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.1` | 6 | `100%` | `+3.86R` | `-1.41R` | `2.90` | `1.02R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->67%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.45` | 6 | `100%` | `+4.72R` | `-0.55R` | `5.17` | `1.13R` | `0 rem` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.15` | 5 | `100%` | `+3.80R` | `-1.47R` | `4.64` | `1.05R` | `+1.540R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.5` | 5 | `100%` | `+2.84R` | `-2.43R` | `3.54` | `1.12R` | `+1.540R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.85` | 5 | `100%` | `+2.84R` | `-2.43R` | `3.54` | `1.12R` | `+1.540R` | `FAIL` | `PASS:INSUFFICIENT_SAMPLE (0%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_atr` | `2.45` | `-0.55R` | `+0.00R` | `+0.05R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_sl_atr` | `1.75` | `-0.66R` | `+0.00R` | `-0.08R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_sl_atr` | `2.1` | `-1.41R` | `+0.00R` | `-0.06R` | `0 / 0` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_sl_atr` | `3.15` | `-1.47R` | `+0.00R` | `-0.03R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_sl_atr` | `3.5` | `-2.43R` | `+0.00R` | `+0.04R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_sl_atr` | `3.85` | `-2.43R` | `+0.00R` | `+0.04R` | `0 / 1` | `PASS:INSUFFICIENT_SAMPLE` | `REJECTED_BASE_GATES` | **REJECTED** |

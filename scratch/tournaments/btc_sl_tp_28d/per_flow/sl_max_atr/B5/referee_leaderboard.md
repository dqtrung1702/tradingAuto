# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:49+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_max_atr\B5`
- **Luồng đánh giá:** `B5`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_sl_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.75` | 12 | `100%` | `+2.33R` | `-0.01R` | `1.43` | `2.10R` | `0 rem` | `PASS` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.1` | 12 | `100%` | `+2.31R` | `-0.03R` | `1.42` | `2.10R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.45` | 12 | `100%` | `+2.34R` | `+0.00R` | `1.43` | `2.08R` | `0 rem` | `PASS` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.15` | 12 | `100%` | `+2.34R` | `+0.00R` | `1.43` | `2.08R` | `0 rem` | `PASS` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.5` | 12 | `100%` | `+2.34R` | `+0.00R` | `1.43` | `2.08R` | `0 rem` | `PASS` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.85` | 12 | `100%` | `+2.34R` | `+0.00R` | `1.43` | `2.08R` | `0 rem` | `PASS` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_sl_atr` | `2.45` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `max_sl_atr` | `3.15` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_sl_atr` | `3.5` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_sl_atr` | `3.85` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_sl_atr` | `1.75` | `-0.01R` | `+0.00R` | `+0.02R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_sl_atr` | `2.1` | `-0.03R` | `+0.00R` | `+0.02R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

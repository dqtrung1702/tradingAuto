# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:38+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\tp_rr\B1`
- **Luồng đánh giá:** `B1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `primary_rr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.24` | 8 | `100%` | `+0.14R` | `-1.56R` | `1.03` | `2.05R` | `0 rem` | `FAIL` | `PASS:IMPROVING (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.36` | 8 | `100%` | `+1.02R` | `-0.68R` | `1.23` | `2.05R` | `0 rem` | `FAIL` | `PASS:IMPROVING (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.48` | 8 | `100%` | `+1.31R` | `-0.39R` | `1.30` | `2.05R` | `0 rem` | `FAIL` | `PASS:IMPROVING (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.72` | 8 | `100%` | `+1.54R` | `-0.16R` | `1.35` | `2.05R` | `0 rem` | `PASS` | `PASS:IMPROVING (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.84` | 8 | `100%` | `+1.20R` | `-0.50R` | `1.28` | `2.05R` | `0 rem` | `FAIL` | `PASS:IMPROVING (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.96` | 8 | `100%` | `+1.40R` | `-0.30R` | `1.32` | `2.05R` | `0 rem` | `FAIL` | `PASS:IMPROVING (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `primary_rr` | `1.72` | `-0.16R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `primary_rr` | `1.96` | `-0.30R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `primary_rr` | `1.48` | `-0.39R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `primary_rr` | `1.84` | `-0.50R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `primary_rr` | `1.36` | `-0.68R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `primary_rr` | `1.24` | `-1.56R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:IMPROVING` | `REJECTED_BASE_GATES` | **REJECTED** |

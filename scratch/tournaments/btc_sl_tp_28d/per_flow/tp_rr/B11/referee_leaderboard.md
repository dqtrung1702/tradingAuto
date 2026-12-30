# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:16+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\tp_rr\B11`
- **Luồng đánh giá:** `B11`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `primary_rr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.24` | 16 | `100%` | `+2.70R` | `+1.16R` | `1.36` | `3.17R` | `0 rem` | `PASS` | `PASS:STABLE (50%->33%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.36` | 16 | `100%` | `+2.88R` | `+1.34R` | `1.38` | `3.17R` | `0 rem` | `PASS` | `PASS:STABLE (50%->33%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.48` | 16 | `100%` | `+1.48R` | `-0.06R` | `1.17` | `4.33R` | `0 rem` | `FAIL` | `PASS:STABLE (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.72` | 16 | `100%` | `+2.45R` | `+0.91R` | `1.29` | `4.20R` | `0 rem` | `FAIL` | `PASS:STABLE (60%->33%)` | 3 | `PLATEAU_PASS` | **REJECTED** |
| `1.84` | 15 | `100%` | `+3.40R` | `+1.86R` | `1.46` | `4.20R` | `-1.075R` | `FAIL` | `PASS:STABLE (56%->33%)` | 3 | `PLATEAU_PASS` | **REJECTED** |
| `1.96` | 15 | `100%` | `+3.95R` | `+2.41R` | `1.53` | `4.20R` | `-1.075R` | `FAIL` | `PASS:STABLE (56%->33%)` | 3 | `PLATEAU_PASS` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `primary_rr` | `1.96` | `+2.41R` | `+1.73R` | `-0.06R` | `1 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **REJECTED** |
| 2 | `primary_rr` | `1.84` | `+1.86R` | `+1.73R` | `-0.06R` | `1 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **REJECTED** |
| 3 | `primary_rr` | `1.72` | `+0.91R` | `+1.73R` | `-0.06R` | `0 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **REJECTED** |
| 4 | `primary_rr` | `1.36` | `+1.34R` | `+1.25R` | `-1.09R` | `0 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 5 | `primary_rr` | `1.24` | `+1.16R` | `+1.25R` | `-1.09R` | `0 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 6 | `primary_rr` | `1.48` | `-0.06R` | `+0.00R` | `+0.07R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

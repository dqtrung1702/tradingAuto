# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:41+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\tp_rr\B2`
- **Luồng đánh giá:** `B2`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `2`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `primary_rr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.24` | 18 | `94%` | `+2.90R` | `+0.00R` | `1.34` | `3.32R` | `-1.002R` | `PASS` | `PASS:WATCH (38%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.36` | 19 | `95%` | `+3.60R` | `+0.70R` | `1.38` | `3.81R` | `0 rem` | `PASS` | `PASS:WATCH (43%->60%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.48` | 19 | `95%` | `+4.17R` | `+1.27R` | `1.44` | `3.73R` | `0 rem` | `PASS` | `PASS:WATCH (43%->60%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.72` | 17 | `94%` | `+3.11R` | `+0.21R` | `1.35` | `3.97R` | `-1.002R` | `FAIL` | `PASS:WATCH (42%->60%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `1.84` | 17 | `94%` | `+3.78R` | `+0.88R` | `1.43` | `3.97R` | `-1.002R` | `FAIL` | `PASS:WATCH (42%->60%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `1.96` | 17 | `94%` | `+1.08R` | `-1.82R` | `1.12` | `4.02R` | `-1.002R` | `FAIL` | `PASS:WATCH (42%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `primary_rr` | `1.48` | `+1.27R` | `+0.98R` | `+0.07R` | `0 / 0` | `PASS:WATCH` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `primary_rr` | `1.36` | `+0.70R` | `+0.98R` | `+0.15R` | `0 / 0` | `PASS:WATCH` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `primary_rr` | `1.84` | `+0.88R` | `+0.00R` | `+0.31R` | `1 / 0` | `PASS:WATCH` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 4 | `primary_rr` | `1.72` | `+0.21R` | `+0.00R` | `+0.31R` | `1 / 0` | `PASS:WATCH` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 5 | `primary_rr` | `1.24` | `+0.00R` | `+0.00R` | `-0.34R` | `1 / 0` | `PASS:WATCH` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `primary_rr` | `1.96` | `-1.82R` | `+0.00R` | `+0.36R` | `1 / 0` | `PASS:WATCH` | `REJECTED_BASE_GATES` | **REJECTED** |

# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:53+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\tp_rr\B5`
- **Luồng đánh giá:** `B5`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `primary_rr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.24` | 12 | `100%` | `+2.39R` | `+0.05R` | `1.44` | `2.08R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->50%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `1.36` | 12 | `100%` | `+1.84R` | `-0.50R` | `1.34` | `2.08R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.48` | 12 | `100%` | `+1.55R` | `-0.79R` | `1.28` | `2.08R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.72` | 12 | `100%` | `+0.98R` | `-1.36R` | `1.18` | `2.30R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.84` | 12 | `100%` | `+0.77R` | `-1.57R` | `1.14` | `2.30R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.96` | 12 | `100%` | `+1.12R` | `-1.22R` | `1.21` | `2.30R` | `0 rem` | `FAIL` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `primary_rr` | `1.24` | `+0.05R` | `+0.05R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `primary_rr` | `1.36` | `-0.50R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `primary_rr` | `1.48` | `-0.79R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `primary_rr` | `1.96` | `-1.22R` | `+0.00R` | `+0.22R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `primary_rr` | `1.72` | `-1.36R` | `+0.00R` | `+0.22R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `primary_rr` | `1.84` | `-1.57R` | `+0.00R` | `+0.22R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

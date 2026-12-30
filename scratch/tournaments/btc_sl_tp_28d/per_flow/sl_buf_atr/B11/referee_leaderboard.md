# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:39:13+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_buf_atr\B11`
- **Luồng đánh giá:** `B11`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `buffer_atr_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.26` | 17 | `100%` | `+0.51R` | `-1.03R` | `1.05` | `4.26R` | `0 rem` | `FAIL` | `PASS:STABLE (50%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.34` | 17 | `100%` | `+0.51R` | `-1.03R` | `1.05` | `4.26R` | `0 rem` | `FAIL` | `PASS:STABLE (50%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.42` | 16 | `100%` | `+1.54R` | `+0.00R` | `1.18` | `4.26R` | `0 rem` | `PASS` | `PASS:STABLE (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.62` | 16 | `100%` | `+1.54R` | `+0.00R` | `1.18` | `4.26R` | `0 rem` | `PASS` | `PASS:STABLE (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.74` | 16 | `100%` | `+1.54R` | `+0.00R` | `1.18` | `4.26R` | `0 rem` | `PASS` | `PASS:STABLE (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.86` | 16 | `100%` | `+1.54R` | `+0.00R` | `1.18` | `4.26R` | `0 rem` | `PASS` | `PASS:STABLE (60%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `buffer_atr_mult` | `0.42` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `buffer_atr_mult` | `0.62` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `buffer_atr_mult` | `0.74` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `buffer_atr_mult` | `0.86` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `buffer_atr_mult` | `0.26` | `-1.03R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `buffer_atr_mult` | `0.34` | `-1.03R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

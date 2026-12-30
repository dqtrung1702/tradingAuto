# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-28T00:38:58+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\baseline\run_baseline_28d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\btc_sl_tp_28d\per_flow\sl_buf_atr\B7`
- **Luồng đánh giá:** `B7`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `3` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị Số 1:** `buffer_atr_mult = 0.5` (`dNet=+5.12R`, `dMaxDD=+0.00R`, `RejExp=-1.508R`, dải bình nguyên `3` điểm `[0.35, 0.65]`)

## Lưới Tham số `buffer_atr_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.35` | 16 | `94%` | `+4.83R` | `+4.26R` | `1.68` | `2.03R` | `-1.508R` | `PASS` | `PASS:STABLE (46%->40%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.5` | 15 | `93%` | `+5.69R` | `+5.12R` | `1.91` | `2.03R` | `-1.508R` | `PASS` | `PASS:IMPROVING (50%->20%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.65` | 15 | `93%` | `+4.79R` | `+4.22R` | `1.77` | `2.03R` | `-1.508R` | `PASS` | `PASS:IMPROVING (50%->20%)` | 3 | `PLATEAU_PASS` | **APPROVED** |
| `0.95` | 14 | `93%` | `-0.42R` | `-0.99R` | `0.95` | `2.70R` | `0 rem` | `FAIL` | `PASS:STABLE (56%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.1` | 13 | `92%` | `+0.46R` | `-0.11R` | `1.06` | `2.50R` | `-1.021R` | `FAIL` | `PASS:STABLE (44%->75%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.25` | 12 | `92%` | `+0.97R` | `+0.40R` | `1.15` | `2.50R` | `-1.027R` | `FAIL` | `PASS:STABLE (38%->75%)` | 0 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `buffer_atr_mult` | `0.5` | `+5.12R` | `+4.53R` | `+0.00R` | `1 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 2 | `buffer_atr_mult` | `0.35` | `+4.26R` | `+4.53R` | `+0.00R` | `1 / 0` | `PASS:STABLE` | `PLATEAU_PASS` | **APPROVED** |
| 3 | `buffer_atr_mult` | `0.65` | `+4.22R` | `+4.53R` | `+0.00R` | `1 / 0` | `PASS:IMPROVING` | `PLATEAU_PASS` | **APPROVED** |
| 4 | `buffer_atr_mult` | `1.25` | `+0.40R` | `+0.00R` | `+0.47R` | `2 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 5 | `buffer_atr_mult` | `1.1` | `-0.11R` | `+0.00R` | `+0.47R` | `1 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `buffer_atr_mult` | `0.95` | `-0.99R` | `+0.00R` | `+0.67R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

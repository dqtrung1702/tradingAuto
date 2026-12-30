# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:23+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_b\B5`
- **Luồng đánh giá:** `B5`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `counter_htf_min_macro_stretch_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.75` | 38 | `100%` | `+12.08R` | `-0.27R` | `1.71` | `3.34R` | `0 rem` | `PASS` | `PASS:STABLE (40%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1` | 38 | `100%` | `+12.08R` | `-0.27R` | `1.71` | `3.34R` | `0 rem` | `PASS` | `PASS:STABLE (40%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.25` | 38 | `100%` | `+12.08R` | `-0.27R` | `1.71` | `3.34R` | `0 rem` | `PASS` | `PASS:STABLE (40%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.75` | 30 | `100%` | `+11.17R` | `-1.18R` | `1.87` | `4.17R` | `+0.295R` | `FAIL` | `PASS:STABLE (46%->17%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2` | 26 | `100%` | `+12.16R` | `-0.19R` | `2.13` | `4.17R` | `+0.025R` | `FAIL` | `PASS:STABLE (45%->17%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.25` | 25 | `100%` | `+13.20R` | `+0.85R` | `2.35` | `4.17R` | `-0.094R` | `FAIL` | `PASS:STABLE (42%->17%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `counter_htf_min_macro_stretch_atr` | `2.25` | `+0.85R` | `+0.85R` | `+0.00R` | `4 / 3` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `counter_htf_min_macro_stretch_atr` | `2` | `-0.19R` | `+0.00R` | `+0.00R` | `3 / 3` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `counter_htf_min_macro_stretch_atr` | `0.75` | `-0.27R` | `+0.00R` | `-0.83R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `counter_htf_min_macro_stretch_atr` | `1` | `-0.27R` | `+0.00R` | `-0.83R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `counter_htf_min_macro_stretch_atr` | `1.25` | `-0.27R` | `+0.00R` | `-0.83R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `counter_htf_min_macro_stretch_atr` | `1.75` | `-1.18R` | `+0.00R` | `+0.00R` | `1 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

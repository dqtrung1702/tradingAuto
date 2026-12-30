# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:36+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_b\T1`
- **Luồng đánh giá:** `T1`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `counter_htf_min_macro_stretch_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.75` | 35 | `100%` | `+9.91R` | `-1.07R` | `1.63` | `3.87R` | `+0.356R` | `FAIL` | `PASS:STABLE (36%->71%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1` | 32 | `100%` | `+8.23R` | `-2.75R` | `1.56` | `3.87R` | `+0.460R` | `FAIL` | `PASS:STABLE (36%->71%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.25` | 32 | `100%` | `+8.23R` | `-2.75R` | `1.56` | `3.87R` | `+0.460R` | `FAIL` | `PASS:STABLE (36%->71%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.5` | 31 | `100%` | `+9.26R` | `-1.72R` | `1.68` | `3.87R` | `+0.246R` | `FAIL` | `PASS:STABLE (33%->71%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.75` | 29 | `100%` | `+7.04R` | `-3.94R` | `1.52` | `4.14R` | `+0.438R` | `FAIL` | `PASS:STABLE (36%->71%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2` | 27 | `100%` | `+9.12R` | `-1.86R` | `1.79` | `4.22R` | `+0.162R` | `FAIL` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `counter_htf_min_macro_stretch_atr` | `0.75` | `-1.07R` | `+0.00R` | `-1.04R` | `1 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 2 | `counter_htf_min_macro_stretch_atr` | `1.5` | `-1.72R` | `+0.00R` | `-1.04R` | `3 / 4` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `counter_htf_min_macro_stretch_atr` | `2` | `-1.86R` | `+0.00R` | `-0.69R` | `5 / 6` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `counter_htf_min_macro_stretch_atr` | `1` | `-2.75R` | `+0.00R` | `-1.04R` | `2 / 4` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `counter_htf_min_macro_stretch_atr` | `1.25` | `-2.75R` | `+0.00R` | `-1.04R` | `2 / 4` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `counter_htf_min_macro_stretch_atr` | `1.75` | `-3.94R` | `+0.00R` | `-0.77R` | `3 / 6` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

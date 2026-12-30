# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:42:20+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_all34\baseline\run_20261227T085504Z_504335f4.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_97d_sub10\per_flow\axis_a\B4`
- **Luồng đánh giá:** `B4`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `min_stretch_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.4` | 19 | `95%` | `+3.08R` | `+0.00R` | `1.36` | `4.17R` | `0 rem` | `PASS` | `PASS:STABLE (36%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.6` | 19 | `95%` | `+3.08R` | `+0.00R` | `1.36` | `4.17R` | `0 rem` | `PASS` | `PASS:STABLE (36%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.8` | 19 | `95%` | `+3.08R` | `+0.00R` | `1.36` | `4.17R` | `0 rem` | `PASS` | `PASS:STABLE (36%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.2` | 17 | `94%` | `+2.31R` | `-0.77R` | `1.30` | `3.19R` | `+0.390R` | `FAIL` | `PASS:STABLE (33%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.4` | 16 | `94%` | `+3.32R` | `+0.24R` | `1.50` | `3.19R` | `-0.079R` | `FAIL` | `PASS:STABLE (27%->60%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `1.6` | 16 | `94%` | `+3.32R` | `+0.24R` | `1.50` | `3.19R` | `-0.079R` | `FAIL` | `PASS:STABLE (27%->60%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `min_stretch_atr` | `1.4` | `+0.24R` | `+0.24R` | `-0.98R` | `2 / 1` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `min_stretch_atr` | `1.6` | `+0.24R` | `+0.24R` | `-0.98R` | `2 / 1` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `min_stretch_atr` | `0.4` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `min_stretch_atr` | `0.6` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `min_stretch_atr` | `0.8` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `min_stretch_atr` | `1.2` | `-0.77R` | `+0.00R` | `-0.98R` | `1 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

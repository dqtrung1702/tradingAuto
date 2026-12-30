# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:16+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\B2`
- **Luồng đánh giá:** `B2`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_mss_body_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.15` | 32 | `88%` | `+9.08R` | `-5.67R` | `1.63` | `4.28R` | `+0.671R` | `FAIL` | `PASS:STABLE (40%->57%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.3` | 32 | `91%` | `+11.66R` | `-3.09R` | `1.86` | `4.28R` | `+1.034R` | `FAIL` | `PASS:STABLE (36%->57%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.45` | 33 | `91%` | `+12.67R` | `-2.08R` | `1.94` | `4.28R` | `+1.053R` | `FAIL` | `PASS:STABLE (36%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.75` | 34 | `91%` | `+14.75R` | `+0.00R` | `2.09` | `4.28R` | `0 rem` | `PASS` | `PASS:STABLE (36%->44%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `1.9` | 35 | `91%` | `+15.81R` | `+1.06R` | `2.17` | `3.02R` | `-1.029R` | `PASS` | `PASS:STABLE (35%->44%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `2.05` | 35 | `91%` | `+15.81R` | `+1.06R` | `2.17` | `3.02R` | `-1.029R` | `PASS` | `PASS:STABLE (35%->44%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_mss_body_atr` | `1.9` | `+1.06R` | `+1.06R` | `-1.26R` | `1 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `max_mss_body_atr` | `2.05` | `+1.06R` | `+1.06R` | `-1.26R` | `1 / 0` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `max_mss_body_atr` | `1.75` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_mss_body_atr` | `1.45` | `-2.08R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_mss_body_atr` | `1.3` | `-3.09R` | `+0.00R` | `+0.00R` | `0 / 2` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_mss_body_atr` | `1.15` | `-5.67R` | `+0.00R` | `+0.00R` | `1 / 3` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

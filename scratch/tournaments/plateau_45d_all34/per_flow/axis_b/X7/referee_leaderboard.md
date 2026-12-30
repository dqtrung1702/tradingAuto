# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:08:35+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\X7`
- **Luồng đánh giá:** `X7`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_mss_body_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `2.25` | 25 | `96%` | `+15.76R` | `+2.43R` | `3.21` | `3.03R` | `-2.434R` | `PASS` | `PASS:STABLE (22%->43%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `2.5` | 26 | `96%` | `+13.33R` | `+0.00R` | `2.40` | `3.03R` | `0 rem` | `PASS` | `PASS:STABLE (26%->43%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `2.75` | 26 | `96%` | `+13.33R` | `+0.00R` | `2.40` | `3.03R` | `0 rem` | `PASS` | `PASS:STABLE (26%->43%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.25` | 26 | `96%` | `+13.33R` | `+0.00R` | `2.40` | `3.03R` | `0 rem` | `PASS` | `PASS:STABLE (26%->43%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.5` | 26 | `96%` | `+13.33R` | `+0.00R` | `2.40` | `3.03R` | `0 rem` | `PASS` | `PASS:STABLE (26%->43%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `3.75` | 26 | `96%` | `+13.33R` | `+0.00R` | `2.40` | `3.03R` | `0 rem` | `PASS` | `PASS:STABLE (26%->43%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_mss_body_atr` | `2.25` | `+2.43R` | `+2.43R` | `+0.00R` | `1 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `max_mss_body_atr` | `2.5` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `max_mss_body_atr` | `2.75` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_mss_body_atr` | `3.25` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_mss_body_atr` | `3.5` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_mss_body_atr` | `3.75` | `+0.00R` | `+0.00R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

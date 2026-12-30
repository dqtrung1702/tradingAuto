# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:29+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_a\B7`
- **Luồng đánh giá:** `B7`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `1`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `displacement_mult` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.26` | 26 | `92%` | `+3.49R` | `-1.20R` | `1.29` | `4.28R` | `0 rem` | `FAIL` | `PASS:STABLE (42%->43%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.34` | 26 | `92%` | `+3.49R` | `-1.20R` | `1.29` | `4.28R` | `0 rem` | `FAIL` | `PASS:STABLE (42%->43%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.42` | 24 | `92%` | `+5.62R` | `+0.93R` | `1.58` | `4.11R` | `0 rem` | `PASS` | `PASS:STABLE (39%->33%)` | 1 | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| `0.58` | 23 | `91%` | `+4.11R` | `-0.58R` | `1.42` | `4.11R` | `+1.527R` | `FAIL` | `PASS:STABLE (35%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.66` | 20 | `90%` | `+4.20R` | `-0.49R` | `1.48` | `4.11R` | `+0.357R` | `FAIL` | `PASS:WATCH (33%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.74` | 19 | `95%` | `+3.25R` | `-1.44R` | `1.37` | `4.11R` | `+0.476R` | `FAIL` | `PASS:WATCH (36%->60%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `displacement_mult` | `0.42` | `+0.93R` | `+0.93R` | `+0.00R` | `0 / 0` | `PASS:STABLE` | `REJECTED_SPIKE` | **REJECTED_SPIKE** |
| 2 | `displacement_mult` | `0.66` | `-0.49R` | `+0.00R` | `+0.00R` | `1 / 2` | `PASS:WATCH` | `REJECTED_BASE_GATES` | **REJECTED** |
| 3 | `displacement_mult` | `0.58` | `-0.58R` | `+0.00R` | `+0.00R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `displacement_mult` | `0.26` | `-1.20R` | `+0.00R` | `+0.17R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `displacement_mult` | `0.34` | `-1.20R` | `+0.00R` | `+0.17R` | `0 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `displacement_mult` | `0.74` | `-1.44R` | `+0.00R` | `+0.00R` | `1 / 3` | `PASS:WATCH` | `REJECTED_BASE_GATES` | **REJECTED** |

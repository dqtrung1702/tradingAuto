# Báo cáo Trọng tài Định lượng 5 Cổng (`Quant Tournament Referee`)

- **Thời điểm chấm (UTC):** `2026-12-27T10:07:30+00:00`
- **Baseline Manifest:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\baseline\run_baseline_45d.json`
- **Grid Directory:** `C:\Users\trung\Desktop\tradingAuto\scratch\tournaments\plateau_45d_all34\per_flow\axis_b\B7`
- **Luồng đánh giá:** `B7`
- **Tổng số điểm lưới:** `6` | **Đạt đủ 5/5 cổng (`PLATEAU_PASS`):** `0` | **Bị loại Spike Overfit (`REJECTED_SPIKE`):** `0`
- **Ứng viên Khuyến nghị:** _Không có điểm nào vượt đủ 5/5 cổng — Giữ nguyên Baseline 100%._

## Lưới Tham số `max_penetration_atr` (Sắp xếp tăng dần $p_1 < p_2 < \dots < p_m$)

| Giá trị | n (Cand) | Tick% | Net R | dNet R | PF | MaxDD | Rej Exp | WF (H1/H2) | SL Drift (Tail) | Span | Cổng Plateau | Kết luận |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `0.3` | 12 | `92%` | `+5.52R` | `+0.83R` | `2.35` | `2.04R` | `-0.075R` | `PASS` | `PASS:STABLE (25%->50%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `0.4` | 16 | `88%` | `+5.96R` | `+1.27R` | `1.98` | `3.10R` | `-0.177R` | `PASS` | `PASS:STABLE (36%->40%)` | 2 | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| `0.5` | 22 | `91%` | `+3.76R` | `-0.93R` | `1.39` | `4.12R` | `+0.488R` | `FAIL` | `PASS:STABLE (38%->50%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.7` | 26 | `96%` | `+4.03R` | `-0.66R` | `1.35` | `4.83R` | `-1.019R` | `FAIL` | `PASS:STABLE (40%->33%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.8` | 28 | `96%` | `+2.53R` | `-2.16R` | `1.19` | `4.84R` | `-0.372R` | `FAIL` | `PASS:STABLE (43%->43%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |
| `0.9` | 32 | `97%` | `+3.06R` | `-1.63R` | `1.20` | `4.42R` | `-0.656R` | `FAIL` | `PASS:STABLE (44%->43%)` | 0 | `REJECTED_BASE_GATES` | **REJECTED** |

## Bảng Xếp hạng Tổng hợp (Leaderboard)

| Hạng | Tham số | Giá trị | dNet R | Mean Span dNet | dMaxDD | Saved SL / Clipped Win | SL Drift | Plateau Status | Verdict |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `max_penetration_atr` | `0.4` | `+1.27R` | `+1.05R` | `-1.01R` | `3 / 2` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 2 | `max_penetration_atr` | `0.3` | `+0.83R` | `+1.05R` | `-2.07R` | `5 / 4` | `PASS:STABLE` | `REJECTED_NARROW_PLATEAU` | **REJECTED** |
| 3 | `max_penetration_atr` | `0.7` | `-0.66R` | `+0.00R` | `+0.72R` | `2 / 0` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 4 | `max_penetration_atr` | `0.5` | `-0.93R` | `+0.00R` | `+0.01R` | `0 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 5 | `max_penetration_atr` | `0.9` | `-1.63R` | `+0.00R` | `+0.31R` | `3 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |
| 6 | `max_penetration_atr` | `0.8` | `-2.16R` | `+0.00R` | `+0.73R` | `2 / 1` | `PASS:STABLE` | `REJECTED_BASE_GATES` | **REJECTED** |

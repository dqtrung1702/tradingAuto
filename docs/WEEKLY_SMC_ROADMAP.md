# Kế hoạch R&D Chiến lược SMC Hàng tuần (XAU & BTC)

- **Tần suất:** Mỗi tuần nghiên cứu & kiểm chứng **2–3 chiến lược SMC/ICT mới** cho `XAUUSDc` và `BTCUSDc`.
- **Quy trình bắt buộc (`AGENTS.md` Mục 2):**
  1. Kiểm định cơ sở lý thuyết SMC / vi cấu trúc (`Wick` ≠ `Body Close`, không điểm mù, đối xứng `BUY ↔ SELL`).
  2. Deep Research & Plateau Grid Search trong `scratch/` trên dữ liệu lịch sử dài hạn (đa cửa sổ `Full 1Y`, `Blind OOS`, `Aug15`, `45d`, tách `Half-1` vs `Half-2`).
  3. Kiểm chứng trên **Zero-Lookahead Tick-Exact Live-Parity (`MmapBundle` + `_sim_forward_live_parity`)** trước khi đưa vào `app/` và `configs/flows_seed.json`.

## Tuần 1 (21–22/12/2026) — Triển khai `X9`, `X10`, `B11`
- **XAUUSDc #1 (`X9`) — `ICT Unicorn` (`Breaker ∩ FVG`, `5m/1h/4h`, Âu–Mỹ, `rr=1.8`):**
  Đã thăng **`LIVE`** sau kiểm định Plateau 6 cửa sổ Zero-Lookahead (`Aug15 Net=+19.42R`, tâm bình nguyên 4–6 điểm).
- **XAUUSDc #2 (`X10`) — `2022 ICT Model` (`9m Sweep → 3m FVG`, `3m/9m/45m`, `9m == 45m`, Âu–Mỹ, `rr=1.8`):**
  Đã thăng **`LIVE`** trên khung Scalp hài hòa `3m/9m/45m` đồng thuận `9m == 45m` (`SL [10..22], TP [15..34]`, `Aug15 Net=+17.55R`).
- **BTCUSDc #1 (`B11`) — `ICT Unicorn` (`Breaker ∩ FVG`, `3m/9m/1h · 24/7`, `rr=1.6`):**
  Ủ `PAPER` trên khung `3m/9m/1h` (`SL [420..1000], TP [672..1750], rr=1.6`, `Full 1Y-2026 Net=+33.74R`).

## Tuần 2 (26/12/2026) — Đã chốt 273 Kịch bản Zero-Lookahead Tick-Exact & Triển khai (`X11`, `B12`)
- **XAUUSDc #3 (`X11`) — `ICT Silver Bullet` (`Killzone Raid → 5m Displacement FVG`, `5m/1h/4h`, `03:00–04:30 & 09:30–11:00 NY DST`, `disp=0.45`, `rr=1.6`):**
  - **Full 1Y-2026 (`100% Tick-Exact`):** `n=50 | WR=56.0% | PF=1.85 | MaxDD=4.12R | Net=+17.59R (BUY=+6.87R, SELL=+10.72R | H1=+4.83R, H2=+12.77R)`
  - **Đa cửa sổ & Anti-Overfit (5/5 Gates PASS):** `Blind OOS 2025=+5.5R (n=17)` | `Blind OOS H1-2026=+6.5R` | `Aug15=+11.0R (PF=2.81)` | `45d=+3.3R` | `Plateau Span=6/6` (`disp_mult` & `primary_rr`) | `Ablation no_raid=-6.91R (Saved SL=97 vs Clipped Win=56, RejExp=-0.155R < 0)` | `Max Overlap=20.0%`. Đã thăng **`LIVE`**.
- **BTCUSDc #2 (`B12`) — `OTE (0.618–0.79) + POI Confluence` (`BOS Leg ≥ 1.8 ATR + OTE ∩ OB/FVG/iFVG`, `5m/15m/1h · 24/7`, `15m == 1h`, `disp=0.42`, `rr=1.6`):**
  - **Full 1Y-2026 (`100% Tick-Exact`):** `n=24 | WR=62.5% | PF=3.43 | MaxDD=2.11R | Net=+15.08R (BUY=+9.55R, SELL=+5.52R | H1=+2.77R, H2=+12.30R)`
  - **Đa cửa sổ & Bổ trợ danh mục:** `OOS H1-2026=+6.8R` | `Aug15=+8.0R (PF=3.56)` | `45d=+3.6R` | `Plateau Span=5..6` (`min_leg_atr`, `disp_mult`, `primary_rr`) | `Max Overlap=18.2%` (`0%` với `B1`/`B11`). Đóng vai trò luồng Sniper nén nhiễu bổ trợ cho `B1`/`B2` (`PF` tăng `1.25 → 3.43`, `MaxDD` giảm `7.84R → 2.11R`). Đã triển khai ủ `PAPER`.
- **Đã kiểm định & Bác bỏ (`REJECTED`):**
  - `Intermarket SMT Divergence` độc lập (`XAU vs USDX_SYNTH/EURUSDc/GBPUSDc`, `BTC vs USTECc` phiên Mỹ): `XAU PF ≤ 1.00 (Net=+0.02R, Span=0..1)`, `BTC Net=-4.56R..-36.35R` do tương quan liên thị trường tách pha trong cú sốc vĩ mô/thanh lý. Giữ SMT làm tín hiệu ngữ cảnh trong `Boss AI`, không mở luồng tự động.
  - `OTE` trên `XAUUSDc` (`Net=-1.21R..-5.19R` do Vàng chạy xu hướng hồi nông) và `AMD / Judas Swing` độc lập (đã tích hợp phần quét biên phiên trước vào `X11 Silver Bullet`).

## Backlog các tuần tiếp theo
- `Standalone iFVG (Inversion FVG)` trên khung Scalp hài hòa (`3m/9m/1h` hoặc `5m/15m/1h`)
- `2022 ICT Model` trên `BTCUSDc` (phiên mở cửa CME/NY hoặc 24/7)
- `Turtle Soup / Double-Sweep External Liquidity` (quét kép thanh khoản tuần/ngày `PDH/PDL`, `PWH/PWL`)
- `NWOG / NDOG (New Week / New Day Opening Gap)` làm mỏ neo thanh khoản phiên Âu–Mỹ

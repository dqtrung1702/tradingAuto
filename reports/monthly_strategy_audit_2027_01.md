# BÁO CÁO KIỂM TOÁN CHIẾN LƯỢC HÀNG THÁNG (30 NGÀY) — 2027-01-01 14:57 GMT+7
- **Khoảng thời gian đánh giá:** `2026-12-02 07:57` → `2027-01-01 07:57` UTC (`30` ngày).
- ** Tổng kết Auto SMC (`116` lệnh):** Winrate=`48.2%`, PF=`0.91`, Payoff=`0.98`, Net PnL=`-512.0 USC` (`$-5.12`), MaxDD=`-1583 USC` (`-$15.83`).
- **Hiệu quả Bộ Quản trị SL/TP mới:** `14` TP đầy đủ | **`29` Khóa lãi Trailing/Partial (`+2678 USC`)** | `6` Hòa vốn BE | `56` SL gốc.
- **Lệnh Thủ công tách biệt (`97` lệnh):** Net PnL=`-3958.6 USC` (`$-39.59`).

## 1. Sức khỏe Thực chiến theo Từng Mã & Phân vai Hybrid
| Symbol | Vai trò (TF) | Số lệnh | WR% | PF | Payoff | TP/Trail/BE/SL | Net PnL | Giữ lệnh TV |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| BTCUSDc | 12 Luồng B1–B12 (5min/1h/4h + 3m/5m/9m/15m/1h) | 47 | 38.6% | 0.51 | 0.81 | 4/11/4/27 | -1501 USC ($-15.01) | 197m |
| XAUUSDc | 11 Luồng X1–X11 (X1 5min/1h/4h + 3m/5m/9m/15m/45m) | 54 | 58.8% | 1.66 | 1.16 | 9/16/2/20 | +1192 USC ($+11.92) | 154m |
| EURUSDc | 3 Luồng E1–E3 (E1 30min/1h/4h + 15m/30m) | 2 | 50.0% | 1.24 | 1.24 | 0/1/0/1 | +19 USC ($+0.19) | 285m |
| USDJPYc | 1 Luồng J1 Range Mean-Reversion (30min/1h/4h) | 4 | 75.0% | 2.79 | 0.93 | 0/0/0/1 | +171 USC ($+1.71) | 509m |
| GBPUSDc | 3 Luồng G1, G2, G4 (15min/1h/4h + 15m) | 4 | 25.0% | 0.19 | 0.56 | 0/1/0/3 | -239 USC ($-2.39) | 711m |
| USTECc | 1 Luồng T1 Swing-Sweep RSI Div (5min/15min/1h) | 2 | 0.0% | 0.00 | - | 0/0/0/2 | -202 USC ($-2.02) | 64m |
| USOILc | 3 Luồng O1–O3 (5min/15min/1h) | 3 | 33.3% | 1.26 | 2.53 | 1/0/0/2 | +48 USC ($+0.48) | 306m |

## 2. Hiệu suất Thực chiến theo Luồng (Live MT5)
| Luồng chiến lược | Số lệnh | WR% | PF | TP/Trail/BE/SL | Net PnL |
|:---:|:---:|:---:|:---:|:---:|:---:|
| XAU X1 (smc_poi_stack 5min — XAUUSDc) | 10 | 25.0% | 0.13 | 0/1/1/6 | -456 USC ($-4.56) |
| XAU X2 (liq_breakout 5min — XAUUSDc · DOL-TP) | 5 | 80.0% | 4.19 | 2/2/0/1 | +305 USC ($+3.05) |
| XAU X3 (liq_flip_retest 15min — XAUUSDc) | 5 | 80.0% | 3.95 | 2/2/0/1 | +280 USC ($+2.80) |
| XAU X4 (breaker_ob 5min — XAUUSDc) | 2 | 50.0% | 1.37 | 1/0/0/1 | +30 USC ($+0.30) |
| XAU X5 (key_liquidity_sfp 15min — XAUUSDc) | 5 | 80.0% | 5.33 | 2/1/0/1 | +368 USC ($+3.68) |
| XAU X6 (sfp_sweep 3min — XAUUSDc) | 7 | 42.9% | 1.34 | 0/3/0/3 | +116 USC ($+1.16) |
| XAU X7 (ema_pullback 15min — XAUUSDc · DOL-TP) | 12 | 66.7% | 2.32 | 2/4/0/4 | +477 USC ($+4.77) |
| XAU X8 (range_breakout 15min — XAUUSDc) | 5 | 50.0% | 1.17 | 0/2/1/2 | +27 USC ($+0.27) |
| XAU X10 (ict_2022 3min — XAUUSDc · DOL-TP) | 2 | 100.0% | 99.00 | 0/1/0/0 | +126 USC ($+1.26) |
| XAU X11 (silver_bullet 5min — XAUUSDc · DOL-TP) | 1 | 0.0% | 0.00 | 0/0/0/1 | -80 USC ($-0.80) |
| BTC B1 (smc_poi_stack 5min — BTCUSDc) | 5 | 40.0% | 0.59 | 0/2/0/3 | -114 USC ($-1.14) |
| BTC B2 (ema_pullback 15min — BTCUSDc · DOL-TP) | 7 | 33.3% | 0.63 | 1/1/1/4 | -164 USC ($-1.64) |
| BTC B3 (breaker_ob 5min — BTCUSDc) | 4 | 75.0% | 2.19 | 0/3/0/1 | +132 USC ($+1.32) |
| BTC B4 (v_reversal_breakout 15min — BTCUSDc · DOL-TP) | 4 | 33.3% | 0.03 | 0/0/2/2 | -199 USC ($-1.99) |
| BTC B5 (swing_sweep_div 15min — BTCUSDc) | 9 | 25.0% | 0.43 | 1/1/1/6 | -304 USC ($-3.04) |
| BTC B7 (liq_flip_retest 5min — BTCUSDc) | 6 | 33.3% | 0.18 | 0/1/0/4 | -366 USC ($-3.65) |
| BTC B8 (sfp_sweep 3min — BTCUSDc) | 5 | 60.0% | 1.47 | 1/2/0/2 | +99 USC ($+0.99) |
| BTC B9 (range_breakout 15min — BTCUSDc) | 2 | 50.0% | 0.78 | 0/1/0/1 | -26 USC ($-0.26) |
| BTC B11 (unicorn 3min — BTCUSDc) | 1 | 100.0% | 99.00 | 1/0/0/0 | +182 USC ($+1.82) |
| USTEC T1 (swing_sweep_div 5min — USTECc) | 2 | 0.0% | 0.00 | 0/0/0/2 | -202 USC ($-2.02) |
| USOIL O1 (v_reversal_breakout 5min — USOILc) | 2 | 0.0% | 0.00 | 0/0/0/2 | -182 USC ($-1.82) |
| USOIL O2 (liq_breakout 5min — USOILc) | 1 | 100.0% | 99.00 | 1/0/0/0 | +230 USC ($+2.30) |
| EUR E1 (key_liquidity_sfp 30min — EURUSDc) | 0 | -% | - | 0/0/0/0 | +0 USC ($+0.00) |
| EUR E2 (liq_breakout 15min — EURUSDc) | 2 | 50.0% | 1.24 | 0/1/0/1 | +19 USC ($+0.19) |
| GBP G1 (smc_poi_stack 15min — GBPUSDc) | 2 | 50.0% | 0.45 | 0/1/0/1 | -67 USC ($-0.67) |
| GBP G2 (liq_breakout 15min — GBPUSDc) | 2 | 0.0% | 0.00 | 0/0/0/2 | -172 USC ($-1.72) |
| JPY J1 (range_mean_reversion 30min — USDJPYc) | 4 | 75.0% | 2.79 | 0/0/0/1 | +171 USC ($+1.71) |
| BOSS AI Review & Execution | 2 | 0.0% | 0.00 | 0/0/0/2 | -550 USC ($-5.50) |
| BTC B2 SFP (Legacy — Đã xóa) | 2 | 0.0% | 0.00 | 0/0/0/2 | -192 USC ($-1.92) |

## 2B. Kiểm Định Tách Biệt Paper Cô Lập & Cổng Chuyển Đổi Paper ⇄ Live (34 Luồng Ngang Hàng)
- **Tổng kết các DB Paper Cô Lập (`69` lệnh):** WR=`36.9%`, PF=`0.32`, Net PnL=`-3845.3 USC` (`$-38.45`).
- **Nhóm Tiered Clear-Path DOL TP (`B2, B4, B6, X10, X11, X2, X7` — `31` lệnh Live):** WR=`58.6%`, PF=`1.39`, Net=`+464.2 USC`.
- **Luồng độc lập BOSS (`boss_paper.db` + Live `flow_BOSS`):** Live=`2` lệnh (`-550.3 USC`) | Paper=`0` lệnh (`+0.0 USC`).
| Mã & Luồng | Chế Độ | Live 30d (n • WR% • PF • Net) | Paper Cô Lập 30d (n • WR% • PF • MaxDD • Net) | Độ Dốc SL (Drift) | Phán Quyết Cổng |
|:---:|:---:|:---:|:---:|:---:|:---:|
| XAUUSDc X1 | LIVE | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | 🟡 Live mẫu nhỏ (n=0) |
| XAUUSDc X2 | LIVE | 1 • 0.0% • 0.00 • -96 USC | 0 lệnh | ⏳ Ít mẫu (1 lệnh/1d) | 🟡 Live mẫu nhỏ (n=1) |
| XAUUSDc X3 | LIVE | 5 • 80.0% • 3.95 • +280 USC | 0 lệnh | ⏳ Ít mẫu (5 lệnh/3d) | 🟡 Live mẫu nhỏ (n=5) |
| XAUUSDc X4 | LIVE | 2 • 50.0% • 1.37 • +30 USC | 0 lệnh | ⏳ Ít mẫu (2 lệnh/2d) | 🟡 Live mẫu nhỏ (n=2) |
| XAUUSDc X5 | LIVE | 1 • 100.0% • 99.00 • +126 USC | 0 lệnh | ⏳ Ít mẫu (1 lệnh/1d) | 🟡 Live mẫu nhỏ (n=1) |
| XAUUSDc X6 | LIVE | 2 • 0.0% • 0.00 • -143 USC | 0 lệnh | ⏳ Ít mẫu (2 lệnh/2d) | 🟡 Live mẫu nhỏ (n=2) |
| XAUUSDc X7 | LIVE | 1 • 100.0% • 99.00 • +79 USC | 0 lệnh | ⏳ Ít mẫu (1 lệnh/1d) | 🟡 Live mẫu nhỏ (n=1) |
| XAUUSDc X8 | LIVE | 5 • 50.0% • 1.17 • +27 USC | 0 lệnh | ⏳ Ít mẫu (5 lệnh/5d) | 🟡 Live mẫu nhỏ (n=5) |
| XAUUSDc X9 | LIVE | 0 lệnh | 1 • 100.0% • 99.00 • -0 • +133 USC | ⏳ Ít mẫu (1 lệnh/1d) | 🟡 Live mẫu nhỏ (n=0) |
| XAUUSDc X10 | LIVE | 2 • 100.0% • 99.00 • +126 USC | 0 lệnh | ⏳ Ít mẫu (2 lệnh/2d) | 🟡 Live mẫu nhỏ (n=2) |
| XAUUSDc X11 | LIVE | 1 • 0.0% • 0.00 • -80 USC | 0 lệnh | ⏳ Ít mẫu (1 lệnh/1d) | 🟡 Live mẫu nhỏ (n=1) |
| BTCUSDc B1 | LIVE | 2 • 50.0% • 0.92 • -9 USC | 0 lệnh | ⏳ Ít mẫu (2 lệnh/2d) | 🟡 Live mẫu nhỏ (n=2) |
| BTCUSDc B2 | PAPER | 0 lệnh | 4 • 0.0% • 0.00 • -396 • -396 USC | ⏳ Ít mẫu (4 lệnh/3d) | ⏳ Tích lũy mẫu (4/15) |
| BTCUSDc B3 | PAPER | 1 • 0.0% • 0.00 • -111 USC | 1 • 0.0% • 0.00 • -93 • -93 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| BTCUSDc B4 | LIVE | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | 🟡 Live mẫu nhỏ (n=0) |
| BTCUSDc B5 | PAPER | 0 lệnh | 1 • 0.0% • 0.00 • -98 • -98 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| BTCUSDc B6 | PAPER | 0 lệnh | 1 • 0.0% • 0.00 • -91 • -91 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| BTCUSDc B7 | PAPER | 1 • 0.0% • 0.00 • -171 USC | 0 lệnh | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (0/15) |
| BTCUSDc B8 | LIVE | 3 • 66.7% • 2.48 • +142 USC | 0 lệnh | ⏳ Ít mẫu (3 lệnh/3d) | 🟡 Live mẫu nhỏ (n=3) |
| BTCUSDc B9 | PAPER | 2 • 50.0% • 0.78 • -26 USC | 1 • 0.0% • 0.00 • -96 • -96 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| BTCUSDc B10 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |
| BTCUSDc B11 | PAPER | 0 lệnh | 4 • 25.0% • 0.33 • -299 • -202 USC | ⏳ Ít mẫu (4 lệnh/3d) | ⏳ Tích lũy mẫu (4/15) |
| BTCUSDc B12 | PAPER | 0 lệnh | 1 • 0.0% • 0.00 • -116 • -116 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| USTECc T1 | PAPER | 0 lệnh | 1 • 100.0% • 99.00 • -0 • +133 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| USOILc O1 | PAPER | 0 lệnh | 1 • 0.0% • 0.00 • -20 • -20 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| USOILc O2 | PAPER | 0 lệnh | 2 • 100.0% • 99.00 • -0 • +178 USC | ⏳ Ít mẫu (2 lệnh/2d) | ⏳ Tích lũy mẫu (2/15) |
| USOILc O3 | PAPER | 0 lệnh | 1 • 0.0% • 0.00 • -95 • -95 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| EURUSDc E1 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |
| EURUSDc E2 | PAPER | 0 lệnh | 2 • 50.0% • 1.43 • -94 • +40 USC | ⏳ Ít mẫu (2 lệnh/2d) | ⏳ Tích lũy mẫu (2/15) |
| EURUSDc E3 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |
| GBPUSDc G1 | PAPER | 0 lệnh | 1 • 0.0% • 0.00 • -115 • -115 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| GBPUSDc G2 | PAPER | 0 lệnh | 1 • 0.0% • 0.00 • -95 • -95 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| GBPUSDc G4 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |
| USDJPYc J1 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |

## 3. Phân bổ Hiệu suất theo Phiên Giao dịch (GMT+7)
| Phiên | Số lệnh | WR% | PF | Net PnL |
|:---:|:---:|:---:|:---:|:---:|
| Phiên Á (07-14h) | 23 | 40.9% | 0.74 | -310 USC ($-3.10) |
| Phiên Âu (14-19h) | 38 | 50.0% | 0.86 | -309 USC ($-3.09) |
| Phiên Mỹ (19-07h) | 55 | 50.0% | 1.05 | +107 USC ($+1.07) |

## 4. Hoạt động của Cổng Rủi ro / Khiên Bảo vệ & Tinh chỉnh Tham số
- Tổng tín hiệu ghi nhận trong `live_journal.jsonl`: `215` | Bị cổng chặn: `172`.
| Symbol | Flow | Gate chặn | Số lần |
|:---:|:---:|:---:|:---:|
| BTCUSDc | B8 | htf_swing_excluded | 25 |
| XAUUSDc | X6 | htf_swing_excluded | 20 |
| BTCUSDc | B11 | chase_filter | 6 |
| BTCUSDc | B3 | dead_rollover | 5 |
| BTCUSDc | B6 | sl_chase_filter | 5 |
| BTCUSDc | B7 | opposing_htf_ob_room | 5 |
| XAUUSDc | X5 | antitrap_shield | 5 |
| BTCUSDc | B2 | dead_rollover | 4 |
| BTCUSDc | B2 | market_context | 4 |
| BTCUSDc | B8 | market_context | 4 |
| USDJPYc | L2 | quote_freshness | 4 |
| USOILc | O1 | market_context | 4 |
| USOILc | O1 | sl_chase_filter | 4 |
| XAUUSDc | X1 | risk_budget | 4 |
| XAUUSDc | X8 | sl_chase_filter | 4 |
| BTCUSDc | B1 | antitrap_shield | 3 |
| BTCUSDc | B4 | sl_chase_filter | 3 |
| BTCUSDc | B7 | sl_chase_filter | 3 |
| GBPUSDc | G2 | sl_chase_filter | 3 |
| XAUUSDc | X2 | sl_chase_filter | 3 |
| BTCUSDc | B11 | dead_rollover | 2 |
| BTCUSDc | B11 | sl_chase_filter | 2 |
| BTCUSDc | B12 | chase_filter | 2 |
| BTCUSDc | B2_LEGACY | antitrap_shield | 2 |
| BTCUSDc | B3 | chase_filter | 2 |
| BTCUSDc | B3 | sl_chase_filter | 2 |
| BTCUSDc | B4 | dead_rollover | 2 |
| BTCUSDc | B7 | dead_rollover | 2 |
| BTCUSDc | B9 | dead_rollover | 2 |
| EURUSDc | E2 | sl_chase_filter | 2 |
| GBPUSDc | G1 | risk_budget | 2 |
| USDJPYc | J1 | risk_budget | 2 |
| XAUUSDc | X6 | dead_rollover | 2 |
| BTCUSDc | B1 | risk_budget | 1 |
| BTCUSDc | B10 | dead_rollover | 1 |
| BTCUSDc | B11 | mss_exhaustion | 1 |
| BTCUSDc | B2 | news_blackout | 1 |
| BTCUSDc | B2 | sl_chase_filter | 1 |
| BTCUSDc | B3 | mss_exhaustion | 1 |
| BTCUSDc | B4 | order_rejected | 1 |
| BTCUSDc | B5 | dead_rollover | 1 |
| BTCUSDc | B5 | market_context | 1 |
| BTCUSDc | B5 | quote_freshness | 1 |
| BTCUSDc | B6 | market_context | 1 |
| BTCUSDc | B8 | dead_rollover | 1 |
| EURUSDc | E1 | antitrap_shield | 1 |
| EURUSDc | E2 | market_context | 1 |
| GBPUSDc | G1 | news_blackout | 1 |
| GBPUSDc | G1 | quote_freshness | 1 |
| GBPUSDc | G2 | order_rejected | 1 |
| USDJPYc | J1 | antitrap_shield | 1 |
| XAUUSDc | L7 | sl_chase_filter | 1 |
| XAUUSDc | X11 | chase_filter | 1 |
| XAUUSDc | X3 | sl_chase_filter | 1 |
| XAUUSDc | X4 | chase_filter | 1 |
| XAUUSDc | X5 | dead_rollover | 1 |
| XAUUSDc | X5 | quote_freshness | 1 |
| XAUUSDc | X5 | risk_budget | 1 |
| XAUUSDc | X7 | news_blackout | 1 |
| XAUUSDc | X7 | sl_chase_filter | 1 |
| XAUUSDc | X8 | risk_budget | 1 |

### 🛡️ Bảng Chấm Điểm Hiệu Quả Khiên Chống Bẫy Thông Minh (`Trap Shield Scorecard`):
| Symbol | Live Bị Chặn | Cứu SL | Lỡ Win | Hiệu quả Ròng (Live) | Chi tiết Loại Bẫy | Đối chiếu Dataset 14d |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| BTCUSDc | 5 | 4 | 1 | +2.03R | weak_doji_vs_impulse:1, dead_rollover_session:4 | - |
| XAUUSDc | 5 | 4 | 1 | +3.39R | weak_doji_vs_impulse:3, dead_rollover_session:2 | - |
| EURUSDc | 1 | 1 | 0 | +1.00R | weak_doji_vs_impulse:1 | - |
| USDJPYc | 1 | 1 | 0 | +1.00R | dead_rollover_session:1 | - |
| GBPUSDc | 0 | 0 | 0 | +0.00R | - | - |
| USTECc | 0 | 0 | 0 | +0.00R | - | - |
| USOILc | 0 | 0 | 0 | +0.00R | - | - |

### Lịch sử tự động vi chỉnh tham số trong 30 ngày (`35` lần):
| Thời điểm UTC | Symbol | Tham số | Thay đổi |
|:---:|:---:|:---:|:---:|
| 2026-12-25T07:32 | BTCUSDc [B3] | macro_tf | 3h → 1h |
| 2026-12-25T07:32 | BTCUSDc [B5] | trigger_tf | 20min → 15min |
| 2026-12-25T07:32 | BTCUSDc [B6] | trigger_tf | 45min → 15min |
| 2026-12-25T07:32 | BTCUSDc [B6] | setup_tf | 3h → 1h |
| 2026-12-25T07:32 | BTCUSDc [B6] | macro_tf | 12h → 4h |
| 2026-12-25T07:32 | BTCUSDc [B8] | macro_tf | 45min → 1h |
| 2026-12-25T07:32 | BTCUSDc [B10] | min_opposing_htf_ob_room_r | None → 1.0 |
| 2026-12-25T08:03 | BTCUSDc [B6] | live_mode | True → False |
| 2026-12-25T08:03 | BTCUSDc [B10] | live_mode | True → False |
| 2026-12-25T08:03 | BTCUSDc [B11] | live_mode | True → False |
| 2026-12-25T16:31 | BTCUSDc [B2] | min_opposing_htf_ob_room_r | None → 0.87 |
| 2026-12-27T10:48 | BTCUSDc [B11] | displacement_mult | 0.55 → 0.79 |
| 2026-12-28T00:57 | BTCUSDc [B7] | buffer_atr_mult | 0.8 → 0.5 |
| 2026-12-28T07:55 | XAUUSDc [X2] | tp_mode | legacy_rr → tiered_clear_path_dol |
| 2026-12-28T07:55 | XAUUSDc [X7] | tp_mode | legacy_rr → tiered_clear_path_dol |
| 2026-12-28T07:55 | XAUUSDc [X10] | tp_mode | legacy_rr → tiered_clear_path_dol |
| 2026-12-28T07:55 | XAUUSDc [X11] | tp_mode | legacy_rr → tiered_clear_path_dol |
| 2026-12-28T07:55 | BTCUSDc [B2] | tp_mode | legacy_rr → tiered_clear_path_dol |
| 2026-12-28T07:56 | BTCUSDc [B4] | tp_mode | legacy_rr → tiered_clear_path_dol |
| 2026-12-28T07:56 | BTCUSDc [B6] | tp_mode | legacy_rr → tiered_clear_path_dol |

## 5. Phễu Cấu trúc & Độ biến động từ Dataset Kiểm định Gần nhất
| Symbol | TF | Ngày GD | Ứng viên | Phễu L1 (Zone→Retest→Trig) | % Nến >=1.0x ATR |
|:---:|:---:|:---:|:---:|:---:|:---:|
| BTCUSDc |  | 14.0 | 0 | 0 → 0 → 0 | - |
| XAUUSDc |  | 8.49 | 0 | 0 → 0 → 0 | - |
| EURUSDc |  | 9.02 | 0 | 0 → 0 → 0 | - |
| USDJPYc |  | 9.02 | 0 | 0 → 0 → 0 | - |
| GBPUSDc |  | 8.98 | 0 | 0 → 0 → 0 | - |
| USTECc |  | 8.47 | 0 | 0 → 0 → 0 | - |
| USOILc |  | 8.48 | 0 | 0 → 0 → 0 | - |

## 6. Kiểm Toán Hiệu Chuẩn Hằng Số Chế Độ Nhóm 2 (`Group-2 Regime Calibration`)
### 📐 6.1. Độ Trôi Biên SL/TP so với Biến Động `ATR_15m` Thực Tế 30 Ngày (`SymbolRiskProfile`)
| Symbol | Med / P85 ATR_15m | Dải SL Hiện Tại | min/Med & max/P85 | Phân Bổ Chạm Biên SL | Khuyến Nghị Hiệu Chuẩn |
|:---:|:---:|:---:|:---:|:---:|:---:|
| BTCUSDc | 223.19 / 375.63 | [334.78 – 797.10] | 1.50x / 2.12x | - | ✅ Động (Scale=0.80x, Wide Anti-Hunt) |
| XAUUSDc | 7.70 / 10.84 | [8.65 – 19.03] | 1.12x / 1.76x | - | ✅ Động (Scale=0.86x, Wide Anti-Hunt) |
| EURUSDc | 0.00051 / 0.00076 | [0.00075 – 0.00150] | 1.47x / 1.97x | - | ✅ Động (Scale=1.00x) |
| USDJPYc | 0.066 / 0.097 | [0.113 – 0.226] | 1.73x / 2.34x | - | ✅ Động (Scale=0.81x, Wide Anti-Hunt) |
| GBPUSDc | 0.00066 / 0.00097 | [0.00090 – 0.00185] | 1.36x / 1.90x | - | ✅ Động (Scale=1.00x) |
| USTECc | 54.68 / 86.23 | [26.80 – 99.55] | 0.49x / 1.15x | - | 📐 Gợi ý: SL [46.48–211.27] |
| USOILc | 0.246 / 0.326 | [0.181 – 0.643] | 0.74x / 1.97x | - | ✅ Động (Scale=0.76x) |

### 🎯 6.2. Đối Chiếu Ngưỡng Lọc `SymbolPlanProfile` & Chốt Chặn Luồng 1
| Symbol | Min Score L2 | Điểm Tựa Ngày | Chốt Chặn L1 | Phổ Kết Quả Theo Ngưỡng Điểm L2 | Khuyến Nghị Plan |
|:---:|:---:|:---:|:---:|:---:|:---:|
| BTCUSDc | Tắt L2 | Bật (1h) | Chuyên biệt L1 (L2 tắt) | - | ✅ Giữ nguyên |
| XAUUSDc | 3.00đ | Bật (45min) | Chase<=2.0x / Disc<=55% | - | ✅ Giữ nguyên |
| EURUSDc | 2.50đ | Tắt (FX) | Tắt (L2 Sniper) | - | ✅ Giữ nguyên |
| USDJPYc | Tắt L2 | Tắt (FX) | Tắt (L2 Sniper) | - | ✅ Giữ nguyên |
| GBPUSDc | Tắt L2 | Tắt (FX) | Chuyên biệt L1 (L2 tắt) | - | ✅ Giữ nguyên |
| USTECc | Tắt L2 | Tắt (FX) | Tắt (L2 Sniper) | - | ✅ Giữ nguyên |
| USOILc | Tắt L2 | Tắt (FX) | Tắt (L2 Sniper) | - | ✅ Giữ nguyên |

## 7. Cờ Chẩn đoán Định lượng Tự động (R&D Evidence Flags)
- ⚠️ **[UNDERPERFORMING_SYMBOL — BTCUSDc]**: 47 lệnh Auto trong 30d nhưng PF=0.51 (-1501 USC). Cần xét lại phân vai Timeframe hoặc siết điều kiện vào lệnh.
- ⚠️ **[WEAK_SESSION_ALPHA — Phiên Á (07-14h)]**: 23 lệnh có PF=0.74 (-310 USC). Kiểm tra dãn spread hoặc giật râu tin tức trong phiên này.
- 📐 **[REGIME_ATR_DRIFT — USTECc]**: Biến động 30d (`Med ATR15=54.68`, `P85=86.23`) làm biên SL hiện tại `[26.80–99.55]` lệch chuẩn (`-`). Gợi ý hiệu chuẩn `risk_profiles.py`: `min_dist=46.48, max_dist=211.27, tp_floor=67.40, tp_ceiling=443.67`.

## 8. Đánh giá Kiến trúc, Hiệu Chuẩn Nhóm 2 & Đề xuất Nâng cấp (Chờ Duyệt)

### 8.1. Tổng quan Kiến trúc & Phán quyết Chuyển đổi `Paper ⇄ Live` (Trụ cột 1)
- **Bức tranh danh mục 30 ngày (`2026-12-02` → `2027-01-01` UTC):**
  - **Auto SMC Live MT5 (`116` lệnh):** WR `48.2%`, PF `0.91`, Payoff `0.98`, Net `-512.0 USC` (`-$5.12`), MaxDD `-$15.83`. Đáng chú ý, chỉ riêng **2 lệnh Live của `flow_BOSS` đã lỗ `-550.3 USC`** (`0/2` WR, bình quân `-275 USC/lệnh` — gấp ~2.5–3x mức SL chuẩn); nếu tách `BOSS`, `114` lệnh Auto SMC cốt lõi thực tế đang ở vùng hòa vốn (`+38.3 USC`).
  - **Paper Cô lập (`69` lệnh):** WR `36.9%`, PF `0.32`, Payoff `0.54`, Net `-3845.3 USC` (`-$38.45`), MaxDD `-$40.12` (chủ yếu phát sinh trên nhóm luồng vừa bị hạ hoặc đang kiểm định).
  - **Lệnh Thủ công tách biệt (`97` lệnh):** WR `59.1%`, PF `0.78`, Payoff `0.54`, Net `-3958.6 USC` (`-$39.59`) — không ảnh hưởng thống kê Auto SMC nhưng là nguồn rò rỉ vốn lớn nhất cấp tài khoản.
- **Phân cực Alpha theo Mã & Họ POI:**
  - **Trụ cột gánh lợi nhuận (`PF >= 1.30`):** **`XAUUSDc`** là điểm sáng vượt trội (`54` lệnh, WR `58.8%`, **PF `1.66`**, Payoff `1.16`, **`+1192 USC`**, MaxDD chỉ `$4.40`). Các họ POI dẫn dắt gồm `ema_pullback 15m` (`X7`: `+477 USC`, PF `2.32`, `n=12`), `key_liquidity_sfp 15m` (`X5`: `+368 USC`, PF `5.33`, `n=5`), `liq_breakout 5m` (`X2`: `+305 USC`, PF `4.19`, `n=5`), `liq_flip_retest 15m` (`X3`: `+280 USC`, PF `3.95`, `n=5`), `ict_2022 3m` (`X10`: `+126 USC`, `n=2`) và `sfp_sweep 3m` (`X6`: `+116 USC`, PF `1.34`, `n=7`). Nhóm vệ tinh `USDJPYc` (`J1`: `+171 USC`, PF `2.79`, `n=4`), `USOILc` (`+48 USC`, PF `1.26`, `n=3`) và `EURUSDc` (`+19 USC`, PF `1.24`, `n=2`) dương nhưng cỡ mẫu nhỏ.
  - **Điểm rò rỉ cấu trúc (`UNDERPERFORMING_SYMBOL`):** **`BTCUSDc`** kéo toàn danh mục đi xuống (`47` lệnh, WR `38.6%`, **PF `0.51`**, Payoff `0.81`, **`-1501 USC`**, SL gốc `27/47 = 57.4%`), rò rỉ cộng hưởng trên `B7` (`-366 USC`, PF `0.18`), `B5` (`-304 USC`, PF `0.43`, `6/9` SL), `B4` (`-199 USC`, PF `0.03`), `B2_LEGACY` (`-192 USC`, đã xóa), `B2` (`-164 USC`, PF `0.63`) và `B1` (`-114 USC`, PF `0.59`). Chỉ `B3` (`+132 USC`, PF `2.19`), `B8` (`+99 USC`, PF `1.47`) và `B11` (`+182 USC`, `n=1` Live) giữ được kỳ vọng dương. Trên Vàng, duy nhất `X1` (`smc_poi_stack 5m`) lỗ nặng (`-456 USC`, PF `0.13`, `n=10`), nhưng toàn bộ `10` lệnh này thuộc **epoch cấu hình cũ** trước đợt cập nhật `2026-12-25 02:54 UTC`.
- **Phán quyết Cổng `Paper ⇄ Live` (Mục 2B — 34 Luồng Ngang Hàng):**
  - Toàn bộ **`14` luồng LIVE** (`X1–X11, B1, B4, B8`) đều đang ở trạng thái `LIVE_WARMING_UP` (`n = 0..5 < 10` trong epoch cấu hình hiện hành) → **0 luồng bị cờ `DEMOTE_TO_PAPER_ALERT`** (riêng `X1` có `n = 0` sau reset `25/12`, không hạ hạng sớm khi chưa có mẫu mới).
  - Toàn bộ **`20` luồng PAPER** (`B2, B3, B5–B7, B9–B12, T1, O1–O3, E1–E3, G1, G2, G4, J1`) đều ở trạng thái `⏳ Tích lũy mẫu` (`n = 0..4 / 15`) → **0 luồng đạt chuẩn `PROMOTE_TO_LIVE_CANDIDATE`** (và chưa đủ điều kiện đối chiếu `Tick-Exact >= 50%` & `>= 5` lệnh tick cho khung `<= 9m`).
  - **Quyết định đội hình:** **Giữ nguyên 100% chế độ `live_mode` hiện tại (`flow_mode_changes = []`)**; hệ thống đã chủ động cô lập `9/12` luồng BTC và toàn bộ nhóm FX/Index/Oil về `PAPER` trong đợt tái cấu trúc `25–28/12`.

---

### 8.2. Quản trị SL/TP, Vòng đời Bảo vệ Lệnh & Khiên Chống Bẫy (Trụ cột 2)
- **Cơ cấu thoát lệnh & nhóm `DOL-TP`:**
  - **Partial TP / Trailing Lock** là điểm tựa bảo vệ lợi nhuận lớn nhất, mang về **`+2678 USC`** qua `29` lệnh (riêng XAU `+1596 USC`, BTC `+929 USC`), bên cạnh `14` TP đầy đủ và `6` BE. Tuy nhiên tỷ lệ **SL gốc `48.3%`** (`56/116`, riêng BTC `57.4%`) vẫn bào mòn lợi nhuận khi gặp pha nhiễu.
  - **Nhóm `Tiered Clear-Path DOL TP`** (`X2, X7, X10, X11, B2, B4, B6` — `31` lệnh Live 30d) đạt WR `58.6%`, **PF `1.39`**, Net **`+464.2 USC`**, MaxDD `$4.99`, vượt trội nhóm `legacy_rr` (`81` lệnh, WR `46.8%`, PF `0.94`, Net `-233.5 USC`, MaxDD `$10.66`). Lưu ý: `tp_mode=tiered_clear_path_dol` mới bật chính thức từ `2026-12-28 07:55 UTC`, nên cần tích lũy đủ mẫu hậu `28/12` trước khi nhân rộng.
- **Độ dốc SL (`SL Drift`) & Phơi nhiễm Săn SL (`Anti-Hunt`):**
  - Toàn bộ 34 luồng hiện ở trạng thái `INSUFFICIENT_SAMPLE` cho `CREEPING_SL_DRIFT` (do reset epoch gần đây). Tuy nhiên, tỷ lệ SL gốc cao lịch sử trên cụm BTC yếu (`B5` `66.7%`, `B7` `66.7%`, `B1` `60%`) và `X1` cũ (`60%`) cùng tần suất kích hoạt dày đặc của `sl_chase_filter` (`36` lần) + `chase_filter` (`12` lần) là dấu hiệu của **vào lệnh đuổi xa điểm Invalidation / vào lạnh trước khi quét thanh khoản**. Cần kiểm toán `entry_autopsy.py` + `radartrading_inspect_trade_xray` cho 5 lỗ hổng (`UNSWEPT_LIQUIDITY_MAGNET_AT_SL`, `SL_INSIDE_SAME_SIDE_HTF_POI_BELLY`, `MID_AIR_CLAMPED_SL`, `PRE_SWEEP_COLD_ENTRY`, `UNFAVORABLE_DEALING_RANGE_CHASE`).
- **Hiệu suất Phiên GMT+7:**
  - **Phiên Mỹ (19–07h):** Phiên duy nhất dương (`55` lệnh, WR `50.0%`, PF `1.05`, `+107 USC`).
  - **Phiên Âu (14–19h):** Lỗ nhẹ (`38` lệnh, WR `50.0%`, PF `0.86`, `-309 USC`).
  - **Phiên Á (07–14h) — ⚠️ `WEAK_SESSION_ALPHA`:** Yếu nhất (`23` lệnh, WR `40.9%`, **PF `0.74`**, **`-310 USC`**) do thanh khoản mỏng và tần suất quét râu giả trong hộp tích lũy cao.
- **Khiên Chống Bẫy (`Trap Shield`) & Các Cổng Bảo vệ Chung (`172/215` tín hiệu bị chặn = `80.0%`):**
  - **`antitrap_shield` xuất sắc, tuyệt đối không nới:** Chặn `12` tín hiệu Live, cứu `10` SL / chỉ lỡ `2` Win → **Hiệu quả ròng `+7.42R`** (`XAU +3.39R`, `BTC +2.03R`, `EUR +1.00R`, `JPY +1.00R`), chủ yếu chặn `dead_rollover_session` (`7`) và `weak_doji_vs_impulse` (`5`).
  - **Cổng chuyên biệt & Ngữ cảnh:** `htf_swing_excluded` (`45` lần: `B8:25, X6:20`) hỗ trợ tốt 2 luồng `sfp_sweep 3m` đang dương; `market_context` (`15` lần) và `opposing_htf_ob_room` (`5` lần trên `B7`) lọc đúng pha cản tàu; `sl_chase_filter` (`36` lần) + `chase_filter` (`12` lần) ngăn đuổi giá.
  - **Chốt hạ tầng & Rủi ro:** `dead_rollover` (`22`), `risk_budget` (`11`), `quote_freshness` (`7`, đáng lưu ý `4` lần trên `USDJPYc L2`), `news_blackout` (`3`), `order_rejected` (`2`: `B4, G2`) vận hành fail-closed chuẩn; cần rà soát riêng log `quote_freshness` của `USDJPYc` và nguyên nhân `order_rejected`.

---

### 8.3. Hiệu Chuẩn Chế độ Biến động Nhóm 2, Độ ổn định Tuning & Ranh giới Nhóm 3 (Trụ cột 3)
- **Biên SL/TP động (`Mục 6.1` — `Rolling ATR_15m 25d`):**
  - **`6/7` mã đang ổn định** ở chế độ động (`Scale 0.76x–1.00x`, Wide Anti-Hunt trên BTC/XAU/JPY): `BTCUSDc` (`1.50x/2.12x`), `XAUUSDc` (`1.12x/1.76x`), `EURUSDc` (`1.47x/1.97x`), `USDJPYc` (`1.73x/2.34x`), `GBPUSDc` (`1.36x/1.90x`), `USOILc` (`0.74x/1.97x`).
  - **⚠️ `REGIME_ATR_DRIFT — USTECc`:** `Med ATR_15m = 54.68`, `P85 = 86.23`, trong khi dải SL hiện tại `[26.80–99.55]` bị bó hẹp (`min/Med = 0.49x`, `max/P85 = 1.15x`), tạo nguy cơ kẹp SL lơ lửng (`MID_AIR_CLAMPED_SL`) ngay trong vùng nhiễu khung 5m của `T1` (`2/2` SL Live trước khi về Paper). Báo cáo gợi ý hiệu chuẩn `risk_profiles.py` sang `min_dist=46.48, max_dist=211.27, tp_floor=67.40, tp_ceiling=443.67` (cần kiểm chứng Backtest-first trước khi áp dụng — xem Đề xuất 2).
- **Ngưỡng Plan `SymbolPlanProfile` (`Mục 6.2`):** Toàn bộ **`7/7` mã** giữ nguyên (`✅ Giữ nguyên`), không có mã nào đạt ngưỡng `PLAN_SCORE_CALIBRATION` (`n >= 8`, `ΔΣR >= +1.50R`, `Δexp >= +0.12R`) → **`plan_overrides = {}`**.
- **Khoảng trống Quan trắc Dữ liệu (`Mục 5` & `Mục 6`):** Dataset kiểm định gần nhất (8.5–14 ngày) của cả `7/7` mã đều ghi nhận **`0` ứng viên** (`Phễu L1: 0 → 0 → 0`), làm trống cột `Phân Bổ Chạm Biên SL` (không thể đo cờ `SL_CAP_MID_AIR_EXPOSURE >= 38%`), `Phổ Kết Quả Điểm L2` và `Đối chiếu Dataset 14d` của Trap Shield.
- **Độ ổn định Tuning (`param_changes.jsonl` — `35` lần/30d):** Không xuất hiện *whipsaw* (không bật tắt qua lại cùng một tham số), nhưng mật độ thay đổi tập trung dày vào `25–28/12` (đổi TF `B3/B5/B6/B8`, hạ `B6/B10/B11` về Paper, thêm `min_opposing_htf_ob_room_r` cho `B2/B10`, siết `B11`/`B7`, bật `DOL-TP` cho 7 luồng) đã reset epoch dữ liệu hàng loạt. **Cần đóng băng tham số cấu trúc tối thiểu 14–21 ngày** để tránh nhiễu đánh giá.
- **Cam kết Nhóm 3 Bất biến (Giữ nguyên 100%):** Không chạm khóa giao phiên `21:00–00:29 UTC`, `Risk 2%/lệnh`, `1 lệnh/luồng`, ngắt mạch `-3.0R/ngày`, và toàn bộ chốt an toàn hạ tầng fail-closed.

---

### 8.4. Khuyến nghị Kiến trúc & Đề xuất Nâng cấp R&D (Trụ cột 4 — Chờ Duyệt)

> **Phán quyết Cấu hình Kỳ này: `GIỮ NGUYÊN KIẾN TRÚC & CẤU HÌNH HIỆN TẠI`** (`plan_overrides = {}`, `flow_mode_changes = []`). Toàn bộ đề xuất nâng cấp dưới đây là **diện R&D Chờ Duyệt**, bắt buộc kiểm chứng Backtest-first 1:1 và tuân thủ tuyệt đối *First-Principles SMC Gate* cùng định luật **`Stealth Entry > Passive SL Widening`**.

#### Đề xuất 1 — Giải phẫu Anti-Hunt & Cải tạo Điểm Entry Ẩn mình (`Stealth Entry`) cho cụm `BTCUSDc` (`B1, B4, B5, B7`) + Kiểm toán Sizing `flow_BOSS`
1. **Vấn đề số liệu chỉ ra:** `BTCUSDc` dính cờ `UNDERPERFORMING_SYMBOL` (`47` lệnh, PF `0.51`, WR `38.6%`, Payoff `0.81`, `-1501 USC`, SL gốc `57.4%`) tập trung tại `B7, B5, B4, B2, B1`; đồng thời Phiên Á dính cờ `WEAK_SESSION_ALPHA` (`23` lệnh, PF `0.74`, `-310 USC`) và `flow_BOSS` lỗ `-550.3 USC` chỉ sau `2` lệnh Live.
2. **Cơ sở lý thuyết học thuật / SMC:** Trên tài sản 24/7 nhiều stop-hunt như BTC, vào lệnh lạnh trước quét thanh khoản (*Pre-Sweep Inducement*) hoặc đuổi ở miền Dealing Range bất lợi (`> 58%` BUY / `< 42%` SELL) khiến SL rơi vào đúng vùng nam châm thanh khoản (`EQL/EQH/Session`) hoặc giữa bụng `50% CE` HTF POI. Theo định luật *Stealth Entry > Passive SL Widening*, không được nới SL thụ động (gây phình `1R`, trễ `+1.2R BE`) mà phải dời điểm Entry về sau nhịp quét râu (`Wick Sweep` ≠ `Body Close`) tại nhịp hồi sâu `FVG / OTE 62%–79%`, đối xứng `BUY ↔ SELL` và cho phép đón nhịp *Double-Sweep*.
3. **Giải pháp kỹ thuật cụ thể:**
   - Chạy mổ xẻ `anti_hunt_forensics` trên toàn bộ lệnh SL của `B1, B4, B5, B7` (và `X1` epoch cũ) để định lượng tỷ trọng 5 lỗ hổng săn SL.
   - Thiết kế thử nghiệm A/B trong `scratch/` (ưu tiên cấu hình profile): bật `require_sweep_confirm` + `allow_double_sweep`, siết lọc `Dealing Range` đối xứng và kiểm định bộ lọc ngữ cảnh Phiên Á (`07–14h GMT+7`) riêng cho cụm BTC yếu (giữ nguyên cho XAU/JPY).
   - Rà soát riêng công thức sizing/risk của `flow_BOSS` (tại sao 2 lệnh SL lỗ `-550.3 USC`) và xem xét khóa `BOSS` về Paper kiểm định nếu vượt chuẩn rủi ro `2%/lệnh`.
4. **Ước tính tác động kỳ vọng:** Loại bỏ `25%–40%` lệnh SL bị quét râu/đuổi giá trên BTC, kỳ vọng cắt giảm `40%–55%` mức lỗ cụm BTC (`+600` đến `+850 USC`/30d), nâng Payoff BTC từ `0.81` lên `>= 1.05` và hạ MaxDD toàn danh mục xuống `< -$10.0`.
5. **Rủi ro đánh đổi:** Giảm `25%–35%` tần suất vào lệnh trên BTC và có thể lỡ các sóng xung lực một chiều không hồi sâu về `OTE`; lọc Phiên Á nếu thiết kế cứng nhắc theo giờ thay vì theo cấu trúc thanh khoản có thể giảm mẫu tích lũy.
6. **Lệnh kiểm chứng 1:1 trước khi áp dụng:**
   ```powershell
   .venv\Scripts\python.exe scripts/entry_autopsy.py --symbol BTCUSDc --days 30
   .venv\Scripts\python.exe scripts/backtest_live_parity.py --symbol BTCUSDc --flows B1,B4,B5,B7 --days 60
   .venv\Scripts\python.exe tools/quant_tournament_harness.py --symbol BTCUSDc --flows B1,B4,B5,B7 --days 60
   ```

#### Đề xuất 2 — Hiệu chuẩn Biên Động Nhóm 2 (`REGIME_ATR_DRIFT`) cho `USTECc` đi kèm Cổng Loại Kèo Đuổi Giá
1. **Vấn đề số liệu chỉ ra:** `USTECc` bị cờ `REGIME_ATR_DRIFT` (`Med ATR_15m = 54.68`, `P85 = 86.23`), dải SL hiện tại `[26.80–99.55]` có `min/Med = 0.49x` và `max/P85 = 1.15x` — quá chật so với biến động Nasdaq 100 thực tế; `T1` (`5m/15m/1h`) dính `2/2` SL Live (`-202 USC`) trước khi về Paper.
2. **Cơ sở lý thuyết học thuật / SMC:** Khi trần `sl_max_dist` chỉ nhỉnh hơn `1x P85 ATR_15m`, SL cấu trúc đặt sau cực trị sweep trên khung `5m` bị kẹp cắt cụt lơ lửng (`MID_AIR_CLAMPED_SL`) ngay trong vùng nhiễu râu — vi phạm bất biến vi cấu trúc khung nhỏ. Để tránh bẫy *Passive SL Widening*, việc mở biên `risk_profiles.py` phải kết hợp ngưỡng `max_sl_chase_atr` nhằm **từ chối kèo đuổi giá có Invalidation quá xa** thay vì kéo SL vào giữa thân nến.
3. **Giải pháp kỹ thuật cụ thể:** Kiểm chứng Backtest-first cập nhật `app/configs/risk_profiles.py` cho `USTECc` (`min_dist: 26.80 → 46.48`, `max_dist: 99.55 → 211.27`, `tp_floor: 67.40`, `tp_ceiling: 443.67`) kết hợp rà soát `max_sl_chase_atr` trên `T1`. Tiếp tục giữ `T1` ở `PAPER` đến khi đủ `>= 15` lệnh (đạt `Tick-Exact >= 50%`, `>= 5` lệnh tick).
4. **Ước tính tác động kỳ vọng:** Đưa tỷ lệ chạm trần SL (`Cap%`) về `< 25%`, loại bỏ SL bị quét nhiễu râu trên `T1`, hướng tới `PF >= 1.25` và `SL% < 55%` trên Paper trước khi xét Promote.
5. **Rủi ro đánh đổi:** `1R` trung bình rộng hơn có thể làm giảm tỷ lệ kích hoạt `+1.2R BE` trong các phiên Nasdaq biến động thấp và giảm số lượng tín hiệu khớp nếu `max_sl_chase_atr` quá chặt.
6. **Lệnh kiểm chứng 1:1 trước khi áp dụng:**
   ```powershell
   .venv\Scripts\python.exe scripts/backtest_live_parity.py --symbol USTECc --flows T1 --days 60
   .venv\Scripts\python.exe tools/quant_tournament_harness.py --symbol USTECc --flows T1 --days 60
   ```

#### Đề xuất 3 — Khắc phục Điểm mù Quan trắc Dataset (`Mục 5` & `Mục 6`) và Đóng băng Tham số 14–21 Ngày Hậu `DOL-TP`
1. **Vấn đề số liệu chỉ ra:** Cả `7/7` mã trong Mục 5 đều ghi nhận `Ứng viên = 0` (`Phễu L1: 0 → 0 → 0`), làm mất dữ liệu `Phân Bổ Chạm Biên SL`, `Phổ Điểm L2` và `Đối chiếu Dataset 14d`. Đồng thời có `35` thay đổi tham số trong 30 ngày (tập trung `25–28/12`) khiến toàn bộ 34 luồng ở Mục 2B chưa đủ cỡ mẫu mới.
2. **Cơ sở lý thuyết học thuật / SMC:** Mọi hiệu chuẩn Nhóm 2 hoặc tối ưu ngưỡng lọc khi thiếu phân bổ chạm biên SL và phễu cấu trúc đều dễ rơi vào *overfitting* trên mẫu nhỏ. Đóng băng tham số hậu cập nhật là điều kiện bắt buộc để đo lường nhân quả thực sự của `tiered_clear_path_dol` và đội hình mới.
3. **Giải pháp kỹ thuật cụ thể:** Kiểm tra pipeline sinh dataset kiểm định / `*_meta.json` để khôi phục thống kê `Floor / Structure / Ceiling`, phễu `Zone → Retest → Trigger` và đối chiếu `Trap Shield 14d`; chạy `scripts/research_journal.py drift` để chốt snapshot các luồng mới sửa ngày `25–28/12`; duy trì đóng băng tham số cấu trúc `14–21` ngày cho 7 luồng `DOL-TP` (`X2, X7, X10, X11, B2, B4, B6`) và cụm luồng mới reset epoch.
4. **Ước tính tác động kỳ vọng:** Khôi phục 100% khả năng phát hiện sớm `SL_CAP_MID_AIR_EXPOSURE` và `PLAN_SCORE_CALIBRATION` vào kỳ kiểm toán tới; bảo toàn alpha dương của `XAUUSDc` (`PF 1.66`) và loại bỏ nguy cơ *whipsaw*.
5. **Rủi ro đánh đổi:** Hoãn quyết định Promote/mở rộng `DOL-TP` thêm 2–3 tuần; không phát sinh rủi ro thua lỗ trực tiếp lên tài khoản Live.
6. **Lệnh kiểm chứng 1:1 trước khi áp dụng:**
   ```powershell
   .venv\Scripts\python.exe scripts/research_journal.py drift
   .venv\Scripts\python.exe scripts/backtest_live_parity.py --symbol XAUUSDc --flows X2,X7,X10,X11 --days 30
   .venv\Scripts\python.exe scripts/monthly_strategy_audit.py --days 30
   ```

```json:radartrading_patch
{
  "summary": "Giu nguyen kien truc va doi hinh hien tai: 0/34 luong dat nguong PROMOTE/DEMOTE trong epoch cau hinh moi (14 LIVE deu n<=5, 20 PAPER deu n<=4/15), 7/7 ma giu nguyen SymbolPlanProfile (khong co co PLAN_SCORE_CALIBRATION). Can dong bang tham so 14-21 ngay sau dot nang cap 25-28/12 va chay kiem chung Backtest-first cho BTC Stealth Entry, USTECc REGIME_ATR_DRIFT va khoi phuc pipeline dataset Muc 5.",
  "plan_overrides": {},
  "flow_mode_changes": []
}
```

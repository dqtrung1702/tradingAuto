# BÁO CÁO KIỂM TOÁN CHIẾN LƯỢC HÀNG THÁNG (30 NGÀY) — 2026-12-29 20:02 GMT+7
- **Khoảng thời gian đánh giá:** `2026-11-29 13:02` → `2026-12-29 13:02` UTC (`30` ngày).
- ** Tổng kết Auto SMC (`111` lệnh):** Winrate=`48.6%`, PF=`0.92`, Payoff=`0.98`, Net PnL=`-412.4 USC` (`$-4.12`), MaxDD=`-1405 USC` (`-$14.05`).
- **Hiệu quả Bộ Quản trị SL/TP mới:** `14` TP đầy đủ | **`27` Khóa lãi Trailing/Partial (`+2476 USC`)** | `6` Hòa vốn BE | `53` SL gốc.
- **Lệnh Thủ công tách biệt (`97` lệnh):** Net PnL=`-3958.6 USC` (`$-39.59`).

## 1. Sức khỏe Thực chiến theo Từng Mã & Phân vai Hybrid
| Symbol | Vai trò (TF) | Số lệnh | WR% | PF | Payoff | TP/Trail/BE/SL | Net PnL | Giữ lệnh TV |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| BTCUSDc | 12 Luồng B1–B12 (5min/1h/4h + 3m/5m/9m/15m/1h) | 46 | 37.2% | 0.49 | 0.82 | 4/10/4/27 | -1566 USC ($-15.66) | 199m |
| XAUUSDc | 11 Luồng X1–X11 (X1 5min/1h/4h + 3m/5m/9m/15m/45m) | 49 | 60.9% | 1.85 | 1.19 | 9/14/2/17 | +1297 USC ($+12.97) | 158m |
| EURUSDc | 3 Luồng E1–E3 (E1 30min/1h/4h + 15m/30m) | 2 | 50.0% | 1.24 | 1.24 | 0/1/0/1 | +19 USC ($+0.19) | 285m |
| USDJPYc | 1 Luồng J1 Range Mean-Reversion (30min/1h/4h) | 4 | 75.0% | 2.79 | 0.93 | 0/0/0/1 | +171 USC ($+1.71) | 509m |
| GBPUSDc | 3 Luồng G1, G2, G4 (15min/1h/4h + 15m) | 5 | 40.0% | 0.39 | 0.59 | 0/2/0/3 | -179 USC ($-1.79) | 146m |
| USTECc | 1 Luồng T1 Swing-Sweep RSI Div (5min/15min/1h) | 2 | 0.0% | 0.00 | - | 0/0/0/2 | -202 USC ($-2.02) | 64m |
| USOILc | 3 Luồng O1–O3 (5min/15min/1h) | 3 | 33.3% | 1.26 | 2.53 | 1/0/0/2 | +48 USC ($+0.48) | 306m |

## 2. Hiệu suất Thực chiến theo Luồng (Live MT5)
| Luồng chiến lược | Số lệnh | WR% | PF | TP/Trail/BE/SL | Net PnL |
|:---:|:---:|:---:|:---:|:---:|:---:|
| XAU X1 (smc_poi_stack 5min — XAUUSDc) | 11 | 22.2% | 0.12 | 0/1/1/7 | -517 USC ($-5.17) |
| XAU X2 (liq_breakout 5min — XAUUSDc · DOL-TP) | 4 | 100.0% | 99.00 | 2/2/0/0 | +400 USC ($+4.00) |
| XAU X3 (liq_flip_retest 15min — XAUUSDc) | 5 | 80.0% | 3.95 | 2/2/0/1 | +280 USC ($+2.80) |
| XAU X4 (breaker_ob 5min — XAUUSDc) | 2 | 50.0% | 1.37 | 1/0/0/1 | +30 USC ($+0.30) |
| XAU X5 (key_liquidity_sfp 15min — XAUUSDc) | 5 | 80.0% | 5.33 | 2/1/0/1 | +368 USC ($+3.68) |
| XAU X6 (sfp_sweep 3min — XAUUSDc) | 6 | 50.0% | 1.79 | 0/3/0/2 | +200 USC ($+2.00) |
| XAU X7 (ema_pullback 15min — XAUUSDc · DOL-TP) | 11 | 63.6% | 2.10 | 2/3/0/4 | +398 USC ($+3.98) |
| XAU X8 (range_breakout 15min — XAUUSDc) | 4 | 66.7% | 2.52 | 0/2/1/1 | +111 USC ($+1.11) |
| XAU X10 (ict_2022 3min — XAUUSDc · DOL-TP) | 1 | 100.0% | 99.00 | 0/0/0/0 | +26 USC ($+0.26) |
| BTC B1 (smc_poi_stack 5min — BTCUSDc) | 6 | 33.3% | 0.46 | 0/2/0/4 | -192 USC ($-1.92) |
| BTC B2 (ema_pullback 15min — BTCUSDc · DOL-TP) | 7 | 33.3% | 0.63 | 1/1/1/4 | -164 USC ($-1.64) |
| BTC B3 (breaker_ob 5min — BTCUSDc) | 4 | 75.0% | 2.19 | 0/3/0/1 | +132 USC ($+1.32) |
| BTC B4 (v_reversal_breakout 15min — BTCUSDc · DOL-TP) | 4 | 33.3% | 0.03 | 0/0/2/2 | -199 USC ($-1.99) |
| BTC B5 (swing_sweep_div 15min — BTCUSDc) | 9 | 25.0% | 0.43 | 1/1/1/6 | -304 USC ($-3.04) |
| BTC B7 (liq_flip_retest 5min — BTCUSDc) | 6 | 33.3% | 0.18 | 0/1/0/4 | -366 USC ($-3.65) |
| BTC B8 (sfp_sweep 3min — BTCUSDc) | 3 | 66.7% | 1.96 | 1/1/0/1 | +112 USC ($+1.12) |
| BTC B9 (range_breakout 15min — BTCUSDc) | 2 | 50.0% | 0.78 | 0/1/0/1 | -26 USC ($-0.26) |
| BTC B11 (unicorn 3min — BTCUSDc) | 1 | 100.0% | 99.00 | 1/0/0/0 | +182 USC ($+1.82) |
| USTEC T1 (swing_sweep_div 5min — USTECc) | 2 | 0.0% | 0.00 | 0/0/0/2 | -202 USC ($-2.02) |
| USOIL O1 (v_reversal_breakout 5min — USOILc) | 2 | 0.0% | 0.00 | 0/0/0/2 | -182 USC ($-1.82) |
| USOIL O2 (liq_breakout 5min — USOILc) | 1 | 100.0% | 99.00 | 1/0/0/0 | +230 USC ($+2.30) |
| EUR E1 (key_liquidity_sfp 30min — EURUSDc) | 0 | -% | - | 0/0/0/0 | +0 USC ($+0.00) |
| EUR E2 (liq_breakout 15min — EURUSDc) | 2 | 50.0% | 1.24 | 0/1/0/1 | +19 USC ($+0.19) |
| GBP G1 (smc_poi_stack 15min — GBPUSDc) | 3 | 66.7% | 0.94 | 0/2/0/1 | -7 USC ($-0.07) |
| GBP G2 (liq_breakout 15min — GBPUSDc) | 2 | 0.0% | 0.00 | 0/0/0/2 | -172 USC ($-1.72) |
| JPY J1 (range_mean_reversion 30min — USDJPYc) | 4 | 75.0% | 2.79 | 0/0/0/1 | +171 USC ($+1.71) |
| BOSS AI Review & Execution | 2 | 0.0% | 0.00 | 0/0/0/2 | -550 USC ($-5.50) |
| BTC B2 SFP (Legacy — Đã xóa) | 2 | 0.0% | 0.00 | 0/0/0/2 | -192 USC ($-1.92) |

## 2B. Kiểm Định Tách Biệt Paper Cô Lập & Cổng Chuyển Đổi Paper ⇄ Live (34 Luồng Ngang Hàng)
- **Tổng kết các DB Paper Cô Lập (`57` lệnh):** WR=`37.7%`, PF=`0.27`, Net PnL=`-3547.2 USC` (`$-35.47`).
- **Nhóm Tiered Clear-Path DOL TP (`B2, B4, B6, X10, X11, X2, X7` — `27` lệnh Live):** WR=`60.0%`, PF=`1.45`, Net=`+461.6 USC`.
- **Luồng độc lập BOSS (`boss_paper.db` + Live `flow_BOSS`):** Live=`2` lệnh (`-550.3 USC`) | Paper=`0` lệnh (`+0.0 USC`).
| Mã & Luồng | Chế Độ | Live 30d (n • WR% • PF • Net) | Paper Cô Lập 30d (n • WR% • PF • MaxDD • Net) | Độ Dốc SL (Drift) | Phán Quyết Cổng |
|:---:|:---:|:---:|:---:|:---:|:---:|
| XAUUSDc X1 | LIVE | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | 🟡 Live mẫu nhỏ (n=0) |
| XAUUSDc X2 | LIVE | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | 🟡 Live mẫu nhỏ (n=0) |
| XAUUSDc X3 | LIVE | 5 • 80.0% • 3.95 • +280 USC | 0 lệnh | ⏳ Ít mẫu (5 lệnh/3d) | 🟡 Live mẫu nhỏ (n=5) |
| XAUUSDc X4 | LIVE | 2 • 50.0% • 1.37 • +30 USC | 0 lệnh | ⏳ Ít mẫu (2 lệnh/2d) | 🟡 Live mẫu nhỏ (n=2) |
| XAUUSDc X5 | LIVE | 1 • 100.0% • 99.00 • +126 USC | 0 lệnh | ⏳ Ít mẫu (1 lệnh/1d) | 🟡 Live mẫu nhỏ (n=1) |
| XAUUSDc X6 | LIVE | 1 • 0.0% • 0.00 • -60 USC | 0 lệnh | ⏳ Ít mẫu (1 lệnh/1d) | 🟡 Live mẫu nhỏ (n=1) |
| XAUUSDc X7 | LIVE | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | 🟡 Live mẫu nhỏ (n=0) |
| XAUUSDc X8 | LIVE | 4 • 66.7% • 2.52 • +111 USC | 0 lệnh | ⏳ Ít mẫu (4 lệnh/4d) | 🟡 Live mẫu nhỏ (n=4) |
| XAUUSDc X9 | LIVE | 0 lệnh | 1 • 100.0% • 99.00 • -0 • +133 USC | ⏳ Ít mẫu (1 lệnh/1d) | 🟡 Live mẫu nhỏ (n=0) |
| XAUUSDc X10 | LIVE | 1 • 100.0% • 99.00 • +26 USC | 0 lệnh | ⏳ Ít mẫu (1 lệnh/1d) | 🟡 Live mẫu nhỏ (n=1) |
| XAUUSDc X11 | LIVE | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | 🟡 Live mẫu nhỏ (n=0) |
| BTCUSDc B1 | LIVE | 2 • 50.0% • 0.92 • -9 USC | 0 lệnh | ⏳ Ít mẫu (2 lệnh/2d) | 🟡 Live mẫu nhỏ (n=2) |
| BTCUSDc B2 | PAPER | 0 lệnh | 2 • 0.0% • 0.00 • -212 • -212 USC | ⏳ Ít mẫu (2 lệnh/1d) | ⏳ Tích lũy mẫu (2/15) |
| BTCUSDc B3 | PAPER | 1 • 0.0% • 0.00 • -111 USC | 1 • 0.0% • 0.00 • -93 • -93 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| BTCUSDc B4 | LIVE | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | 🟡 Live mẫu nhỏ (n=0) |
| BTCUSDc B5 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |
| BTCUSDc B6 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |
| BTCUSDc B7 | PAPER | 1 • 0.0% • 0.00 • -171 USC | 0 lệnh | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (0/15) |
| BTCUSDc B8 | LIVE | 1 • 100.0% • 99.00 • +155 USC | 0 lệnh | ⏳ Ít mẫu (1 lệnh/1d) | 🟡 Live mẫu nhỏ (n=1) |
| BTCUSDc B9 | PAPER | 2 • 50.0% • 0.78 • -26 USC | 0 lệnh | ⏳ Ít mẫu (2 lệnh/2d) | ⏳ Tích lũy mẫu (0/15) |
| BTCUSDc B10 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |
| BTCUSDc B11 | PAPER | 0 lệnh | 2 • 0.0% • 0.00 • -208 • -208 USC | ⏳ Ít mẫu (2 lệnh/2d) | ⏳ Tích lũy mẫu (2/15) |
| BTCUSDc B12 | PAPER | 0 lệnh | 1 • 0.0% • 0.00 • -116 • -116 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| USTECc T1 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |
| USOILc O1 | PAPER | 0 lệnh | 1 • 0.0% • 0.00 • -20 • -20 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| USOILc O2 | PAPER | 0 lệnh | 1 • 100.0% • 99.00 • -0 • +92 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| USOILc O3 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |
| EURUSDc E1 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |
| EURUSDc E2 | PAPER | 0 lệnh | 1 • 0.0% • 0.00 • -94 • -94 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| EURUSDc E3 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |
| GBPUSDc G1 | PAPER | 0 lệnh | 1 • 0.0% • 0.00 • -115 • -115 USC | ⏳ Ít mẫu (1 lệnh/1d) | ⏳ Tích lũy mẫu (1/15) |
| GBPUSDc G2 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |
| GBPUSDc G4 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |
| USDJPYc J1 | PAPER | 0 lệnh | 0 lệnh | ⏳ Ít mẫu (0 lệnh/0d) | ⏳ Tích lũy mẫu (0/15) |

## 3. Phân bổ Hiệu suất theo Phiên Giao dịch (GMT+7)
| Phiên | Số lệnh | WR% | PF | Net PnL |
|:---:|:---:|:---:|:---:|:---:|
| Phiên Á (07-14h) | 24 | 39.1% | 0.70 | -387 USC ($-3.87) |
| Phiên Âu (14-19h) | 39 | 51.4% | 0.90 | -226 USC ($-2.26) |
| Phiên Mỹ (19-07h) | 48 | 51.1% | 1.10 | +201 USC ($+2.01) |

## 4. Hoạt động của Cổng Rủi ro / Khiên Bảo vệ & Tinh chỉnh Tham số
- Tổng tín hiệu ghi nhận trong `live_journal.jsonl`: `210` | Bị cổng chặn: `158`.
| Symbol | Flow | Gate chặn | Số lần |
|:---:|:---:|:---:|:---:|
| BTCUSDc | B8 | htf_swing_excluded | 22 |
| XAUUSDc | X6 | htf_swing_excluded | 16 |
| XAUUSDc | X1 | risk_budget | 6 |
| BTCUSDc | B11 | chase_filter | 5 |
| BTCUSDc | B6 | sl_chase_filter | 5 |
| BTCUSDc | B7 | opposing_htf_ob_room | 5 |
| XAUUSDc | X5 | antitrap_shield | 5 |
| BTCUSDc | B2 | dead_rollover | 4 |
| BTCUSDc | B2 | market_context | 4 |
| BTCUSDc | B3 | dead_rollover | 4 |
| USDJPYc | L2 | quote_freshness | 4 |
| USOILc | O1 | market_context | 4 |
| BTCUSDc | B1 | antitrap_shield | 3 |
| GBPUSDc | G2 | sl_chase_filter | 3 |
| USOILc | O1 | sl_chase_filter | 3 |
| XAUUSDc | X2 | sl_chase_filter | 3 |
| BTCUSDc | B11 | dead_rollover | 2 |
| BTCUSDc | B11 | sl_chase_filter | 2 |
| BTCUSDc | B2_LEGACY | antitrap_shield | 2 |
| BTCUSDc | B3 | sl_chase_filter | 2 |
| BTCUSDc | B4 | dead_rollover | 2 |
| BTCUSDc | B4 | sl_chase_filter | 2 |
| BTCUSDc | B7 | dead_rollover | 2 |
| BTCUSDc | B7 | sl_chase_filter | 2 |
| BTCUSDc | B8 | market_context | 2 |
| BTCUSDc | B9 | dead_rollover | 2 |
| BTCUSDc | L2 | antitrap_shield | 2 |
| EURUSDc | E1 | antitrap_shield | 2 |
| EURUSDc | E2 | sl_chase_filter | 2 |
| GBPUSDc | G1 | risk_budget | 2 |
| USDJPYc | J1 | risk_budget | 2 |
| XAUUSDc | X1 | antitrap_shield | 2 |
| XAUUSDc | X6 | dead_rollover | 2 |
| BTCUSDc | B1 | risk_budget | 1 |
| BTCUSDc | B10 | dead_rollover | 1 |
| BTCUSDc | B11 | mss_exhaustion | 1 |
| BTCUSDc | B2 | news_blackout | 1 |
| BTCUSDc | B2 | sl_chase_filter | 1 |
| BTCUSDc | B3 | chase_filter | 1 |
| BTCUSDc | B3 | mss_exhaustion | 1 |
| BTCUSDc | B4 | order_rejected | 1 |
| BTCUSDc | B5 | quote_freshness | 1 |
| BTCUSDc | B6 | market_context | 1 |
| BTCUSDc | B8 | dead_rollover | 1 |
| BTCUSDc | L2 | daily_loss | 1 |
| BTCUSDc | L2 | news_blackout | 1 |
| GBPUSDc | G1 | news_blackout | 1 |
| GBPUSDc | G1 | quote_freshness | 1 |
| GBPUSDc | L2 | antitrap_shield | 1 |
| USDJPYc | J1 | antitrap_shield | 1 |
| USDJPYc | L2 | antitrap_shield | 1 |
| XAUUSDc | L7 | sl_chase_filter | 1 |
| XAUUSDc | X1 | circuit_breaker | 1 |
| XAUUSDc | X4 | chase_filter | 1 |
| XAUUSDc | X5 | dead_rollover | 1 |
| XAUUSDc | X5 | quote_freshness | 1 |
| XAUUSDc | X5 | risk_budget | 1 |
| XAUUSDc | X7 | news_blackout | 1 |
| XAUUSDc | X7 | sl_chase_filter | 1 |
| XAUUSDc | X8 | risk_budget | 1 |
| XAUUSDc | X8 | sl_chase_filter | 1 |

### 🛡️ Bảng Chấm Điểm Hiệu Quả Khiên Chống Bẫy Thông Minh (`Trap Shield Scorecard`):
| Symbol | Live Bị Chặn | Cứu SL | Lỡ Win | Hiệu quả Ròng (Live) | Chi tiết Loại Bẫy | Đối chiếu Dataset 14d |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| BTCUSDc | 7 | 6 | 1 | +4.03R | weak_doji_vs_impulse:3, dead_rollover_session:4 | - |
| XAUUSDc | 7 | 5 | 2 | +3.79R | weak_doji_vs_impulse:4, dead_rollover_session:3 | - |
| EURUSDc | 2 | 2 | 0 | +2.00R | weak_doji_vs_impulse:2 | - |
| USDJPYc | 2 | 2 | 0 | +2.00R | dead_rollover_session:2 | - |
| GBPUSDc | 1 | 1 | 0 | +1.00R | dead_rollover_session:1 | - |
| USTECc | 0 | 0 | 0 | +0.00R | - | - |
| USOILc | 0 | 0 | 0 | +0.00R | - | - |

### Lịch sử tự động vi chỉnh tham số trong 30 ngày (`38` lần):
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
| BTCUSDc | 231.12 / 380.63 | [346.67 – 825.40] | 1.50x / 2.17x | - | ✅ Động (Scale=0.83x, Wide Anti-Hunt) |
| XAUUSDc | 8.08 / 11.38 | [10.00 – 22.00] | 1.24x / 1.93x | - | ✅ Động (Scale=1.00x, Wide Anti-Hunt) |
| EURUSDc | 0.00051 / 0.00075 | [0.00075 – 0.00150] | 1.48x / 2.00x | - | ✅ Động (Scale=1.00x) |
| USDJPYc | 0.068 / 0.096 | [0.117 – 0.234] | 1.73x / 2.44x | - | ✅ Động (Scale=0.84x, Wide Anti-Hunt) |
| GBPUSDc | 0.00065 / 0.00095 | [0.00090 – 0.00185] | 1.39x / 1.94x | - | ✅ Động (Scale=1.00x) |
| USTECc | 56.33107 / 88.94846 | [27.49600 – 102.12800] | 0.49x / 1.15x | - | 📐 Gợi ý: SL [47.88141–217.92374] |
| USOILc | 0.24321 / 0.33850 | [0.17962 – 0.63614] | 0.74x / 1.88x | - | ✅ Động (Scale=0.75x) |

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
- ⚠️ **[UNDERPERFORMING_SYMBOL — BTCUSDc]**: 46 lệnh Auto trong 30d nhưng PF=0.49 (-1566 USC). Cần xét lại phân vai Timeframe hoặc siết điều kiện vào lệnh.
- ⚠️ **[WEAK_SESSION_ALPHA — Phiên Á (07-14h)]**: 24 lệnh có PF=0.70 (-387 USC). Kiểm tra dãn spread hoặc giật râu tin tức trong phiên này.
- 📐 **[REGIME_ATR_DRIFT — USTECc]**: Biến động 30d (`Med ATR15=56.33107`, `P85=88.94846`) làm biên SL hiện tại `[27.49600–102.12800]` lệch chuẩn (`-`). Gợi ý hiệu chuẩn `risk_profiles.py`: `min_dist=47.88141, max_dist=217.92374, tp_floor=69.42804, tp_ceiling=457.63985`.

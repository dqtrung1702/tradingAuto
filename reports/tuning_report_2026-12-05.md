# BÁO CÁO TINH CHỈNH THAM SỐ SMC HYBRID — LUỒNG 1 + LUỒNG 2 (90 NGÀY) — 2026-12-05 15:06 UTC
Mô phỏng đúng đội hình Hybrid live (`BTC/GBPUSD: 15m/1h/4h [L1V2+L2V3]`, `XAU: 9m/45m/3h [L1V2+L2V3]`, `EURUSD: 15m/1h/4h [L2]`, `USDJPY: 5m/15m/1h [L2]`): 1 lệnh/symbol, L1 ưu tiên cùng nến, SL/TP/BE khớp code live (co giãn `sqrt(tf/15)` + ATR động, L1 bảo vệ mép Zone OB/FVG, mục tiêu chuẩn 1.6R, BE 1.2R + offset, L2 dùng Opposing Liquidity Pool TP `[1.5R, 2.5R]`), SL xét trước TP trong cùng nến. Cho phép tối đa 1 tham số Luồng 1 + 1 tham số Luồng 2 đổi độc lập/symbol/lần chạy.
Cổng quyết định cứng: `{"window_days": 14, "min_trading_days": 9.0, "min_trades": 12, "min_flow_trades": 8, "min_affected_trades": 3, "min_delta_exp_r": 0.12, "min_delta_flow_exp_r": 0.15, "min_delta_sum_r": 1.5, "half_tolerance_r": 0.05, "min_better_days": 2, "cooldown_days": 3, "max_changes_per_flow": 1, "max_changes_per_run": 2, "step_limit": {"displacement_mult": 0.2, "max_penetration_atr": 0.2, "min_wick_body_ratio": 0.3, "eqh_tolerance_atr": 0.04, "swing_left": 1}}`

## TỔNG HỢP LỆNH ĐƯỢC PHÉP ÁP DỤNG (LUỒNG 1 + LUỒNG 2)
- KHÔNG có thay đổi nào của Luồng 1 hay Luồng 2 vượt đủ 7 cổng thống kê. Giữ nguyên toàn bộ tham số hiện tại.

## Theo dõi vận hành live (journal + lịch sử đổi tham số)
**Live journal 90 ngày:** 213 sự kiện.

Tín hiệu live theo luồng:
| symbol | flow | n |
|:---:|:---:|:---:|
| BTCUSDc | L1 | 12 |
| BTCUSDc | L2 | 24 |
| EURJPYc | L1 | 6 |
| EURJPYc | L2 | 4 |
| EURUSDc | L1 | 3 |
| EURUSDc | L2 | 29 |
| GBPUSDc | L1 | 4 |
| GBPUSDc | L2 | 2 |
| USDJPYc | L1 | 3 |
| USDJPYc | L2 | 9 |
| XAUUSDc | L1 | 10 |
| XAUUSDc | L2 | 15 |

Tín hiệu BỊ GATE CHẶN (vận hành, không liên quan tham số SMC):
| symbol | gate | n |
|:---:|:---:|:---:|
| BTCUSDc | antitrap_shield | 3 |
| BTCUSDc | circuit_breaker | 2 |
| BTCUSDc | daily_loss | 5 |
| BTCUSDc | news_blackout | 1 |
| BTCUSDc | quote_freshness | 1 |
| BTCUSDc | risk_budget | 9 |
| EURJPYc | daily_loss | 1 |
| EURUSDc | antitrap_shield | 1 |
| EURUSDc | daily_loss | 3 |
| EURUSDc | quote_freshness | 1 |
| EURUSDc | risk_budget | 1 |
| GBPUSDc | antitrap_shield | 1 |
| USDJPYc | antitrap_shield | 1 |
| USDJPYc | daily_loss | 2 |
| USDJPYc | quote_freshness | 3 |
| XAUUSDc | antitrap_shield | 3 |
| XAUUSDc | circuit_breaker | 2 |
| XAUUSDc | daily_loss | 1 |
| XAUUSDc | quote_freshness | 3 |
| XAUUSDc | risk_budget | 6 |

Đã khớp lệnh live:
| symbol | n |
|:---:|:---:|
| BTCUSDc | 24 |
| EURUSDc | 2 |
| GBPUSDc | 4 |
| USDJPYc | 2 |
| XAUUSDc | 10 |

**Lịch sử đổi tham số 90 ngày gần nhất (`param_changes.jsonl`):**
| thời điểm UTC | symbol | tham số | thay đổi |
|:---:|:---:|:---:|:---:|
| 2026-11-28T06:05 | USDJPYc | trigger_tf | 15min → 5min |
| 2026-11-28T06:05 | USDJPYc | setup_tf | 1h → 15min |
| 2026-11-28T06:05 | USDJPYc | macro_tf | 4h → 1h |
| 2026-11-30T23:37 | GBPUSDc | displacement_mult | 1.0 → 0.8 |
| 2026-12-01T15:32 | XAUUSDc | displacement_mult | 1.0 → 0.7 |
| 2026-12-01T15:32 | GBPUSDc | displacement_mult | 0.8 → 0.65 |

## BTCUSDc
- Cửa sổ 90 ngày: `2026-09-06 14:35` → `2026-12-05 14:35` UTC (span 90.0d lịch / **90.0d giao dịch**, 25920 nến 5min), 528 ứng viên. TF: 5min/1h/4h.
- Tham số live: `disp=0.8`, `buffer=0.95`, `swing_left=3`, `max_pen=1.0`, `min_wick=1.2`, `eqh_tol=0.12`.
- **Baseline 90d (Ghép L1+L2, R:R=1.6R):** n=78 (L1=36, L2=42), WR=57.4%, PF=2.29, exp=0.48R, ΣR=37.74 | Riêng L1: WR=59.4%, exp=0.49R | Riêng L2: WR=55.6%, exp=0.48R.

### Quét `displacement_mult` (L1 — các tham số khác giữ live)
| displacement_mult |  | L1 riêng (n/WR/exp) | n tổng | L1/L2 | đổi (ngày +/-) | WR% | PF | exp R | 1/2 đầu | 1/2 sau | ΣR | maxDD R |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| 0.4 |  | 40 (57% / 0.42R) | 82 | 40/42 | 8 (2+/2-) | 57.7 | 2.29 | 0.48 | 0.37 | 0.58 | 39.59 | 5.00 |
| 0.5 |  | 39 (59% / 0.46R) | 80 | 39/41 | 4 (1+/1-) | 58.0 | 2.31 | 0.49 | 0.40 | 0.56 | 38.99 | 4.72 |
| 0.6 |  | 38 (59% / 0.48R) | 79 | 38/41 | 3 (1+/0-) | 58.0 | 2.34 | 0.50 | 0.42 | 0.56 | 39.34 | 4.72 |
| 0.7 |  | 38 (59% / 0.48R) | 79 | 38/41 | 3 (1+/0-) | 58.0 | 2.34 | 0.50 | 0.42 | 0.56 | 39.34 | 4.72 |
| 0.8 | 👉 live | 36 (59% / 0.49R) | 78 | 36/42 | 0 (0+/0-) | 57.4 | 2.29 | 0.48 | 0.39 | 0.56 | 37.74 | 4.72 |
| 0.9 |  | 31 (61% / 0.55R) | 74 | 31/43 | 14 (3+/5-) | 56.9 | 2.28 | 0.49 | 0.48 | 0.50 | 36.19 | 4.06 |
| 1.0 |  | 21 (60% / 0.55R) | 68 | 21/47 | 26 (9+/9-) | 56.7 | 2.29 | 0.49 | 0.39 | 0.57 | 33.43 | 5.00 |
| 1.1 |  | 15 (50% / 0.31R) | 63 | 15/48 | 33 (10+/13-) | 54.5 | 2.12 | 0.44 | 0.39 | 0.49 | 28.03 | 5.00 |
| 1.2 |  | 12 (45% / 0.15R) | 59 | 12/47 | 35 (8+/16-) | 52.9 | 1.96 | 0.39 | 0.36 | 0.43 | 23.24 | 5.36 |
| 1.3 |  | 10 (50% / 0.30R) | 58 | 10/48 | 34 (10+/15-) | 54.9 | 2.15 | 0.46 | 0.44 | 0.47 | 26.40 | 5.36 |
| 1.4 |  | 5 (40% / 0.04R) | 54 | 5/49 | 38 (11+/16-) | 55.3 | 2.20 | 0.47 | 0.50 | 0.43 | 25.20 | 5.36 |
| 1.5 |  | 1 (100% / 1.60R) | 50 | 1/49 | 42 (12+/17-) | 58.1 | 2.48 | 0.53 | 0.57 | 0.50 | 26.60 | 5.36 |
| 1.6 |  | 0 (-% / -R) | 49 | 0/49 | 43 (12+/17-) | 57.1 | 2.39 | 0.51 | 0.57 | 0.46 | 25.00 | 5.36 |
| 1.7 |  | 0 (-% / -R) | 49 | 0/49 | 43 (12+/17-) | 57.1 | 2.39 | 0.51 | 0.57 | 0.46 | 25.00 | 5.36 |
| 1.8 |  | 0 (-% / -R) | 49 | 0/49 | 43 (12+/17-) | 57.1 | 2.39 | 0.51 | 0.57 | 0.46 | 25.00 | 5.36 |
| 1.9 |  | 0 (-% / -R) | 49 | 0/49 | 43 (12+/17-) | 57.1 | 2.39 | 0.51 | 0.57 | 0.46 | 25.00 | 5.36 |
| 2.0 |  | 0 (-% / -R) | 49 | 0/49 | 43 (12+/17-) | 57.1 | 2.39 | 0.51 | 0.57 | 0.46 | 25.00 | 5.36 |
→ **KEEP**: giữ nguyên; ứng viên gần nhất 1.0 (Δexp +0.01R) trượt: ['Δexp>=0.12R hoặc Δexp_l1>=0.15R (=+0.01R / +0.07R)', 'ΔΣR>=1.5R (=-4.31)', 'ngày cải thiện>=2 & >xấu (9+/9-)', 'không đỉnh nhọn (lân cận >= live)']

### Quét `max_penetration_atr` (L2 — các tham số khác giữ live)
| max_penetration_atr |  | L2 riêng (n/WR/exp) | n tổng | L1/L2 | đổi (ngày +/-) | WR% | PF | exp R | 1/2 đầu | 1/2 sau | ΣR | maxDD R |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| 0.4 |  | 36 (55% / 0.46R) | 72 | 36/36 | 8 (2+/4-) | 57.1 | 2.24 | 0.47 | 0.40 | 0.52 | 33.99 | 5.72 |
| 0.5 |  | 41 (57% / 0.52R) | 77 | 36/41 | 3 (1+/0-) | 58.2 | 2.37 | 0.50 | 0.43 | 0.56 | 38.74 | 4.72 |
| 0.6 |  | 41 (57% / 0.52R) | 77 | 36/41 | 3 (1+/0-) | 58.2 | 2.37 | 0.50 | 0.43 | 0.56 | 38.74 | 4.72 |
| 0.7 |  | 41 (57% / 0.52R) | 77 | 36/41 | 3 (1+/0-) | 58.2 | 2.37 | 0.50 | 0.43 | 0.56 | 38.74 | 4.72 |
| 0.8 |  | 41 (57% / 0.52R) | 77 | 36/41 | 3 (1+/0-) | 58.2 | 2.37 | 0.50 | 0.43 | 0.56 | 38.74 | 4.72 |
| 0.9 |  | 41 (57% / 0.52R) | 77 | 36/41 | 3 (1+/0-) | 58.2 | 2.37 | 0.50 | 0.43 | 0.56 | 38.74 | 4.72 |
| 1.0 | 👉 live | 42 (56% / 0.48R) | 78 | 36/42 | 0 (0+/0-) | 57.4 | 2.29 | 0.48 | 0.39 | 0.56 | 37.74 | 4.72 |
| 1.1 |  | 43 (54% / 0.45R) | 79 | 36/43 | 1 (0+/1-) | 56.5 | 2.21 | 0.47 | 0.35 | 0.56 | 36.74 | 5.00 |
| 1.2 |  | 43 (54% / 0.45R) | 79 | 36/43 | 1 (0+/1-) | 56.5 | 2.21 | 0.47 | 0.35 | 0.56 | 36.74 | 5.00 |
| 1.3 |  | 43 (54% / 0.45R) | 79 | 36/43 | 1 (0+/1-) | 56.5 | 2.21 | 0.47 | 0.35 | 0.56 | 36.74 | 5.00 |
→ **KEEP**: giữ nguyên; ứng viên gần nhất 0.8 (Δexp +0.02R) trượt: ['Δexp>=0.12R hoặc Δexp_l2>=0.15R (=+0.02R / +0.04R)', 'ΔΣR>=1.5R (=+1.00)', 'ngày cải thiện>=2 & >xấu (1+/0-)']

### Quét `min_wick_body_ratio` (L2 — các tham số khác giữ live)
| min_wick_body_ratio |  | L2 riêng (n/WR/exp) | n tổng | L1/L2 | đổi (ngày +/-) | WR% | PF | exp R | 1/2 đầu | 1/2 sau | ΣR | maxDD R |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| 0.8 |  | 45 (55% / 0.46R) | 81 | 36/45 | 3 (2+/1-) | 57.1 | 2.27 | 0.47 | 0.42 | 0.51 | 38.42 | 5.65 |
| 0.95 |  | 42 (56% / 0.48R) | 78 | 36/42 | 0 (0+/0-) | 57.4 | 2.29 | 0.48 | 0.39 | 0.56 | 37.74 | 4.72 |
| 1.1 |  | 42 (56% / 0.48R) | 78 | 36/42 | 0 (0+/0-) | 57.4 | 2.29 | 0.48 | 0.39 | 0.56 | 37.74 | 4.72 |
| 1.2 | 👉 live | 42 (56% / 0.48R) | 78 | 36/42 | 0 (0+/0-) | 57.4 | 2.29 | 0.48 | 0.39 | 0.56 | 37.74 | 4.72 |
| 1.25 |  | 42 (56% / 0.48R) | 78 | 36/42 | 0 (0+/0-) | 57.4 | 2.29 | 0.48 | 0.39 | 0.56 | 37.74 | 4.72 |
| 1.4 |  | 41 (57% / 0.52R) | 77 | 36/41 | 1 (1+/0-) | 58.2 | 2.37 | 0.50 | 0.39 | 0.59 | 38.74 | 4.72 |
| 1.55 |  | 40 (56% / 0.48R) | 76 | 36/40 | 2 (1+/1-) | 57.6 | 2.30 | 0.48 | 0.34 | 0.59 | 36.74 | 4.72 |
| 1.7 |  | 40 (56% / 0.48R) | 76 | 36/40 | 2 (1+/1-) | 57.6 | 2.30 | 0.48 | 0.34 | 0.59 | 36.74 | 4.72 |
| 1.85 |  | 40 (56% / 0.48R) | 76 | 36/40 | 2 (1+/1-) | 57.6 | 2.30 | 0.48 | 0.34 | 0.59 | 36.74 | 4.72 |
| 2.0 |  | 40 (56% / 0.48R) | 76 | 36/40 | 2 (1+/1-) | 57.6 | 2.30 | 0.48 | 0.34 | 0.59 | 36.74 | 4.72 |
→ **KEEP**: giữ nguyên; ứng viên gần nhất 1.4 (Δexp +0.02R) trượt: ['lệnh đổi>=3 (=1)', 'Δexp>=0.12R hoặc Δexp_l2>=0.15R (=+0.02R / +0.04R)', 'ΔΣR>=1.5R (=+1.00)', 'ngày cải thiện>=2 & >xấu (1+/0-)', 'không đỉnh nhọn (lân cận >= live)']

### Quét `eqh_tolerance_atr` (L2 — các tham số khác giữ live)
| eqh_tolerance_atr |  | L2 riêng (n/WR/exp) | n tổng | L1/L2 | đổi (ngày +/-) | WR% | PF | exp R | 1/2 đầu | 1/2 sau | ΣR | maxDD R |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| 0.06 |  | 42 (56% / 0.48R) | 78 | 36/42 | 0 (0+/0-) | 57.4 | 2.29 | 0.48 | 0.39 | 0.56 | 37.74 | 4.72 |
| 0.08 |  | 42 (56% / 0.48R) | 78 | 36/42 | 0 (0+/0-) | 57.4 | 2.29 | 0.48 | 0.39 | 0.56 | 37.74 | 4.72 |
| 0.1 |  | 42 (56% / 0.48R) | 78 | 36/42 | 0 (0+/0-) | 57.4 | 2.29 | 0.48 | 0.39 | 0.56 | 37.74 | 4.72 |
| 0.12 | 👉 live | 42 (56% / 0.48R) | 78 | 36/42 | 0 (0+/0-) | 57.4 | 2.29 | 0.48 | 0.39 | 0.56 | 37.74 | 4.72 |
| 0.14 |  | 42 (56% / 0.48R) | 78 | 36/42 | 0 (0+/0-) | 57.4 | 2.29 | 0.48 | 0.39 | 0.56 | 37.74 | 4.72 |
| 0.16 |  | 42 (56% / 0.48R) | 78 | 36/42 | 0 (0+/0-) | 57.4 | 2.29 | 0.48 | 0.39 | 0.56 | 37.74 | 4.72 |
→ **KEEP**: giữ nguyên; ứng viên gần nhất 0.08 (Δexp +0.00R) trượt: ['lệnh đổi>=3 (=0)', 'Δexp>=0.12R hoặc Δexp_l2>=0.15R (=+0.00R / +0.00R)', 'ΔΣR>=1.5R (=+0.00)', 'ngày cải thiện>=2 & >xấu (0+/0-)']

### Quét `swing_left` (L1 — các tham số khác giữ live)
| swing_left |  | L1 riêng (n/WR/exp) | n tổng | L1/L2 | đổi (ngày +/-) | WR% | PF | exp R | 1/2 đầu | 1/2 sau | ΣR | maxDD R |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| 2 |  | 34 (46% / 0.19R) | 94 | 34/60 | 86 (24+/21-) | 53.2 | 1.95 | 0.38 | 0.38 | 0.38 | 35.64 | 5.00 |
| 3 | 👉 live | 36 (59% / 0.49R) | 78 | 36/42 | 0 (0+/0-) | 57.4 | 2.29 | 0.48 | 0.39 | 0.56 | 37.74 | 4.72 |
→ **KEEP**: giữ nguyên; ứng viên gần nhất 2.0 (Δexp -0.10R) trượt: ['Δexp>=0.12R hoặc Δexp_l1>=0.15R (=-0.10R / -0.30R)', 'ΔΣR>=1.5R (=-2.10)', 'ổn định 2 nửa tuần']

### Chẩn đoán chuyên sâu Luồng 1 & Luồng 2
**Phễu Luồng 1 (swing_left=3):** 330 Zone hợp lệ (OB=90, FVG=240) → 222 được Retest (67%) → 70 có Trigger xác nhận (32%).
**Phân phối nến xung lực thị trường (body/ATR, 25920 nến):** >=0.6x: 31.2%, >=0.8x: 18.9%, >=1.0x: 11.5%, >=1.2x: 6.8%, >=1.4x: 4.3%, >=1.6x: 2.7%.
**Đặc trưng Trigger L1:** mss_ratio p25/p50/p75/p90 = 0.82/0.99/1.19/1.43; 0/50 zone kích hoạt bằng SFP-trigger nội bộ; trần nến dãn biên `<= 1.65×ATR`; độ trễ retest→trigger trung vị = 18 nến.
**Luồng 1 theo loại vùng (OB vs FVG ở disp live):**
| loại vùng | n | WR% | exp R | ΣR |
|:---:|:---:|:---:|:---:|:---:|
| FVG | 34 | 70.0 | 0.71 | 23.97 |
| ORDER_BLOCK | 8 | 16.7 | -0.31 | -2.48 |

**Hiệu lực tham số L2 (ngưỡng Key Liquidity >= 2.5đ):** `min_wick_body_ratio` quyết định riêng 4/64 nến quét (còn lại đã qua nhờ `wick/range>=0.35`); tổng số ứng viên quét đúng cụm `EQH/EQL` (15m/1h/4h) = 7.

**Luồng 2 theo độ xuyên `pen_atr` (kèm % Liquidity Run = LOSS có MFE < 0.2R):**
| dải pen/ATR | n | exp R | Liquidity Run % |
|:---:|:---:|:---:|:---:|
| (0.0, 0.2] | 27 | 0.32 | 19% |
| (0.2, 0.4] | 22 | 0.59 | 14% |
| (0.4, 0.6] | 7 | 0.62 | 0% |
| (0.6, 0.8] | 3 | -0.28 | 0% |
| (0.8, 1.0] | 4 | 1.04 | 0% |
| (1.0, 1.5] | 1 | -1.00 | 100% |

**Luồng 2 theo tỷ lệ râu/thân `wick_ratio` (ở max_pen live):**
| dải wick/body | n | exp R |
|:---:|:---:|:---:|
| (0.0, 1.0] | 23 | 0.54 |
| (1.0, 1.2] | 1 | 1.60 |
| (1.2, 1.5] | 8 | 0.72 |
| (1.5, 2.0] | 12 | 0.45 |
| (2.0, 100.0] | 33 | 0.38 |

**Luồng 2 theo tầng/loại mỏ thanh khoản (chỉ chẩn đoán cấu trúc):**
| tier | pool_kind | n | exp R | Liquidity Run % |
|:---:|:---:|:---:|:---:|:---:|
| major | eqh_setup | 4 | 1.07 | 25% |
| major | eql_setup | 3 | 0.35 | 0% |
| major | london_high | 2 | 0.30 | 0% |
| major | london_low | 1 | 2.00 | 0% |
| major | major_high | 35 | 0.31 | 14% |
| major | major_low | 17 | 0.50 | 12% |
| major | session_high | 1 | 2.00 | 0% |

**Chất lượng MFE/MAE & Đối chiếu mục tiêu R:R (lệnh baseline):**
| luồng | n | % LOSS chết ngay (<0.2R) | % LOSS hụt BE (0.5-1.2R) | exp@1.5R | exp@1.6R | exp@2.0R |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| L1 | 36 | 31% | 23% | 0.46 | 0.49 | 0.49 |
| L2 | 42 | 25% | 38% | 0.39 | 0.48 | 0.41 |

**Theo phiên (lệnh baseline):**
| phiên | n | exp R | ΣR |
|:---:|:---:|:---:|:---:|
| asia | 31 | 0.66 | 20.40 |
| europe | 18 | 0.84 | 15.11 |
| us | 29 | 0.08 | 2.23 |

**Cấu trúc SL:** floor=63%, structure=20%, cap=18% | `buffer_atr_mult` live = 0.95×ATR (code kẹp `min(buffer, 0.6×ATR)` ⇒ hiệu lực = 0.6×ATR).

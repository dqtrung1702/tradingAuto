# BÁO CÁO KIỂM TOÁN CHIẾN LƯỢC HÀNG THÁNG (30 NGÀY) — 2026-11-29 07:43 GMT+7
- **Khoảng thời gian đánh giá:** `2026-10-30 00:43` → `2026-11-29 00:43` UTC (`30` ngày).
- ** Tổng kết Auto SMC (`117` lệnh):** Winrate=`51.5%`, PF=`1.26`, Payoff=`1.19`, Net PnL=`+4130.5 USC` (`$+41.30`), MaxDD=`-4897 USC` (`-$48.97`).
- **Hiệu quả Bộ Quản trị SL/TP mới:** `23` TP đầy đủ | **`2` Khóa lãi Trailing/Partial (`+263 USC`)** | `8` Hòa vốn BE | `44` SL gốc.
- **Lệnh Thủ công tách biệt (`0` lệnh):** Net PnL=`+0.0 USC` (`$+0.00`).

## 1. Sức khỏe Thực chiến theo Từng Mã & Phân vai Hybrid
| Symbol | Vai trò (TF) | Số lệnh | WR% | PF | Payoff | TP/Trail/BE/SL | Net PnL | Giữ lệnh TV |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| BTCUSDc | Swing Trend (15min/1h/4h) | 56 | 50.9% | 1.34 | 1.29 | 9/2/2/20 | +2334 USC ($+23.34) | 36m |
| XAUUSDc | Fast Intraday (9min/45min/3h) | 50 | 47.6% | 1.21 | 1.33 | 14/0/5/22 | +1828 USC ($+18.28) | 9m |
| EURUSDc | Swing Trend (15min/1h/4h) | 11 | 75.0% | 0.59 | 0.20 | 0/0/1/2 | -31 USC ($-0.31) | 64m |
| USDJPYc | Smart Scalp (5min/15min/1h) | 0 | -% | - | - | 0/0/0/0 | +0 USC ($+0.00) | -m |
| EURJPYc | Swing Trend (15min/1h/4h) | 0 | -% | - | - | 0/0/0/0 | +0 USC ($+0.00) | -m |

## 2. Hiệu suất Thực chiến theo Luồng (Luồng 1 vs Luồng 2)
| Luồng chiến lược | Số lệnh | WR% | PF | TP/Trail/BE/SL | Net PnL |
|:---:|:---:|:---:|:---:|:---:|:---:|
| Luồng 1 (POI Retest) | 3 | 0.0% | 0.00 | 0/0/0/3 | -337 USC ($-3.37) |
| Luồng 2 (SFP Sweep) | 10 | 33.3% | 1.09 | 1/0/0/5 | +19 USC ($+0.19) |
| Lệnh trước khi bật Journal | 104 | 54.9% | 1.29 | 22/2/8/36 | +4448 USC ($+44.48) |

## 3. Phân bổ Hiệu suất theo Phiên Giao dịch (GMT+7)
| Phiên | Số lệnh | WR% | PF | Net PnL |
|:---:|:---:|:---:|:---:|:---:|
| Phiên Á (07-14h) | 25 | 47.6% | 1.29 | +1267 USC ($+12.67) |
| Phiên Âu (14-19h) | 23 | 68.2% | 0.97 | -65 USC ($-0.65) |
| Phiên Mỹ (19-07h) | 69 | 46.7% | 1.32 | +2928 USC ($+29.28) |

## 4. Hoạt động của Cổng Rủi ro / Khiên Bảo vệ & Tinh chỉnh Tham số
- Tổng tín hiệu ghi nhận trong `live_journal.jsonl`: `90` | Bị cổng chặn: `32`.
| Symbol | Gate chặn | Số lần |
|:---:|:---:|:---:|
| BTCUSDc | risk_budget | 9 |
| BTCUSDc | daily_loss | 4 |
| XAUUSDc | risk_budget | 4 |
| EURUSDc | daily_loss | 3 |
| BTCUSDc | circuit_breaker | 2 |
| USDJPYc | daily_loss | 2 |
| XAUUSDc | quote_freshness | 2 |
| BTCUSDc | quote_freshness | 1 |
| EURJPYc | daily_loss | 1 |
| EURUSDc | quote_freshness | 1 |
| EURUSDc | risk_budget | 1 |
| XAUUSDc | circuit_breaker | 1 |
| XAUUSDc | daily_loss | 1 |

### 🛡️ Bảng Chấm Điểm Hiệu Quả Khiên Chống Bẫy Thông Minh (`Trap Shield Scorecard`):
| Symbol | Live Bị Chặn | Cứu SL | Lỡ Win | Hiệu quả Ròng (Live) | Chi tiết Loại Bẫy | Đối chiếu Dataset 14d |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| BTCUSDc | 0 | 0 | 0 | +0.00R | - | - |
| XAUUSDc | 0 | 0 | 0 | +0.00R | - | - |
| EURUSDc | 0 | 0 | 0 | +0.00R | - | - |
| USDJPYc | 0 | 0 | 0 | +0.00R | - | - |
| EURJPYc | 0 | 0 | 0 | +0.00R | - | - |

### Lịch sử tự động vi chỉnh tham số trong 30 ngày (`3` lần):
| Thời điểm UTC | Symbol | Tham số | Thay đổi |
|:---:|:---:|:---:|:---:|
| 2026-11-28T06:05 | USDJPYc | trigger_tf | 15min → 5min |
| 2026-11-28T06:05 | USDJPYc | setup_tf | 1h → 15min |
| 2026-11-28T06:05 | USDJPYc | macro_tf | 4h → 1h |

## 5. Phễu Cấu trúc & Độ biến động từ Dataset Kiểm định Gần nhất
| Symbol | TF | Ngày GD | Ứng viên | Phễu L1 (Zone→Retest→Trig) | % Nến >=1.0x ATR |
|:---:|:---:|:---:|:---:|:---:|:---:|
| BTCUSDc | 15min/1h/4h | 14.01 | 250 | 46 → 29 → 26 | 9.8 |
| XAUUSDc | 9min/45min/3h | 9.53 | 282 | 46 → 30 → 26 | 11.0 |
| EURUSDc | 15min/1h/4h | 10.01 | 199 | 22 → 12 → 10 | 10.9 |
| USDJPYc | 15min/1h/4h | 10.0 | 232 | 26 → 19 → 15 | 11.1 |
| EURJPYc | 15min/1h/4h | 10.01 | 133 | 34 → 19 → 12 | 11.7 |

## 6. Cờ Chẩn đoán Định lượng Tự động (R&D Evidence Flags)
- ⚠️ **[UNDERPERFORMING_SYMBOL — EURUSDc]**: 11 lệnh Auto trong 30d nhưng PF=0.59 (-31 USC). Cần xét lại phân vai Timeframe hoặc siết điều kiện vào lệnh.

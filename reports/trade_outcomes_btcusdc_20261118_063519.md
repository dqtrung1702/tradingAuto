# BÁO CÁO ĐÁNH GIÁ KẾT QUẢ GIAO DỊCH THỰC TẾ & TỐI ƯU R:R

> **Mã giao dịch**: `BTCUSDC` | **Khoảng thời gian**: `72.0 giờ` gần nhất
> **Thời gian quét**: từ `2026-11-14 23:09` đến `2026-11-17 23:09`
> **Bộ khung SMC**: Trigger = **`3min`**, Setup = **`15min`**, Macro = **`4h`**
> **Hệ số Displacement**: `0.50x ATR` | **Buffer Stop Loss**: `0.8x ATR`

---

## 1. Tóm Tắt Kết Quả & Khuyến Nghị Tối Ưu

> [!TIP]
> ### Khuyến nghị mức R:R tối ưu: **`1:2.0`**
> - **Kỳ vọng lợi nhuận (Expectancy)**: **`+0.33R`** trên mỗi lệnh giao dịch
> - **Tỷ lệ thắng (Win Rate)**: **`44.4%`** (4 Thắng / 5 Thua)
> - **Profit Factor**: **`1.60`** | **Lợi nhuận ròng**: **`+2.6R`**
> - **Chuỗi thua tối đa**: `2 lệnh` | **Thời gian giữ lệnh TB**: `25 nến` (~74 phút)
> - **Biên độ lợi nhuận đỉnh TB (MFE)**: `1.46R` | **Độ sụt giảm tối đa TB (MAE)**: `1.02R`

---

## 2. Bảng So Sánh Hiệu Suất Theo Các Mục Tiêu R:R (1.0R $\rightarrow$ 3.0R)

| Mục Tiêu R:R | Số Lệnh | Thắng (Win) | Thua (Loss) | Win Rate (%) | Kỳ Vọng (R/lệnh) | Profit Factor | Lợi Nhuận Ròng | Chuỗi Thua Max | Thời Gian Giữ (Nến) | Đánh Giá |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1:1.0** | 10 | 5 | 5 | **50.0%** | +0.00R | 1.00 | +0.0R | 2 | 8.6 | 🛡️ **Win Rate Cao Nhất** |
| **1:1.5** | 10 | 4 | 5 | 44.4% | +0.11R | 1.20 | +0.6R | 2 | 23.7 | ✅ Lợi Nhuận Dương |
| **1:2.0** | 10 | 4 | 5 | **44.4%** | **+0.33R** | 1.60 | **+2.6R** | 2 | 24.7 | 🥇 **Kỳ Vọng Cao Nhất** |
| **1:2.5** | 10 | 3 | 6 | 33.3% | +0.17R | 1.25 | +1.1R | 3 | 36.8 | ✅ Lợi Nhuận Dương |
| **1:3.0** | 10 | 2 | 6 | 25.0% | +0.00R | 1.00 | +0.9R | 3 | 40.4 | ⚠️ Lợi Nhuận Âm |

---

## 3. Nhật Ký Chi Tiết Từng Lệnh Giao Dịch (Trade Journal)

| # | Thời Gian Vào | Chiều | Giá Vào (Entry) | Giá Cắt Lỗ (SL) | Rủi Ro (Pts) | Đỉnh Lời (MFE) | Sụt Giảm (MAE) | Kq 1:1.0 | Kq 1:1.5 | Kq 1:2.0 | Kq 1:3.0 |
| :-: | :---: | :-: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `11-16 01:57` | 🔴 SELL | `64,528.23` | `65,139.33` | `611.1` | `+0.0R` | `-1.1R` | ❌ SL | ❌ SL | ❌ SL | ❌ SL |
| 2 | `11-16 02:48` | 🔴 SELL | `65,017.48` | `65,239.59` | `222.1` | `+3.3R` | `-0.8R` | ✅ TP | ✅ TP | ✅ TP | ✅ TP |
| 3 | `11-16 04:39` | 🔴 SELL | `64,840.45` | `65,111.38` | `270.9` | `+2.9R` | `-0.7R` | ✅ TP | ✅ TP | ✅ TP | ⏱️ +1.2R |
| 4 | `11-16 07:09` | 🔴 SELL | `64,536.92` | `64,943.05` | `406.1` | `+0.4R` | `-1.1R` | ❌ SL | ❌ SL | ❌ SL | ❌ SL |
| 5 | `11-16 07:12` | 🔴 SELL | `64,439.67` | `64,655.13` | `215.5` | `+0.4R` | `-1.1R` | ❌ SL | ❌ SL | ❌ SL | ❌ SL |
| 6 | `11-16 11:45` | 🔴 SELL | `64,454.33` | `64,655.30` | `201.0` | `+3.1R` | `-0.4R` | ✅ TP | ✅ TP | ✅ TP | ✅ TP |
| 7 | `11-16 11:57` | 🔴 SELL | `64,375.82` | `64,650.23` | `274.4` | `+2.0R` | `-2.1R` | ✅ TP | ✅ TP | ✅ TP | ❌ SL |
| 8 | `11-16 13:51` | 🔴 SELL | `64,144.96` | `64,473.13` | `328.2` | `+0.6R` | `-1.1R` | ❌ SL | ❌ SL | ❌ SL | ❌ SL |
| 9 | `11-16 13:54` | 🔴 SELL | `64,082.22` | `64,477.65` | `395.4` | `+0.3R` | `-1.1R` | ❌ SL | ❌ SL | ❌ SL | ❌ SL |
| 10 | `11-16 15:00` | 🔴 SELL | `64,823.45` | `65,351.97` | `528.5` | `+1.5R` | `-0.7R` | ✅ TP | ⏱️ -0.4R | ⏱️ -0.4R | ⏱️ -0.4R |

---

## 4. Phân Tích Chuyên Sâu MAE / MFE & Khuyến Nghị Vận Hành

1. **Phân tích độ sụt giảm tối đa (MAE - Maximum Adverse Excursion)**:
   - **MAE trung bình = `1.02R`**.
   - Lệnh có xu hướng bị lùi sâu về gần Stop Loss. Cần lưu ý không thu hẹp Stop Loss quá mức để tránh bị quét râu nến (whipsaw).

2. **Phân tích tiềm năng lợi nhuận tối đa (MFE - Maximum Favorable Excursion)**:
   - **MFE trung bình = `1.46R`**.
   - Thị trường thường cho phép giá chạy tối đa tới `1.5R`. Việc chốt lời tại mức **`1:2.0`** giúp hiện thực hóa tối đa lợi nhuận trước khi giá quay đầu đảo chiều.

3. **Quy tắc quản lý vốn khuyến nghị cho Bot**:
   - Với chuỗi thua tối đa là `2 lệnh`, để tài khoản $500 an toàn với Daily Loss 2% ($10), mỗi lệnh nên rủi ro tối đa `0.5% - 1.0%` vốn ($2.5 - $5.0 USD).

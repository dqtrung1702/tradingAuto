# BÁO CÁO ĐÁNH GIÁ KẾT QUẢ GIAO DỊCH THỰC TẾ & TỐI ƯU R:R

> **Mã giao dịch**: `BTCUSDC` | **Khoảng thời gian**: `72.0 giờ` gần nhất
> **Thời gian quét**: từ `2026-11-14 23:08` đến `2026-11-17 23:08`
> **Bộ khung SMC**: Trigger = **`2min`**, Setup = **`6min`**, Macro = **`1h`**
> **Hệ số Displacement**: `0.50x ATR` | **Buffer Stop Loss**: `0.8x ATR`

---

## 1. Tóm Tắt Kết Quả & Khuyến Nghị Tối Ưu

> [!TIP]
> ### Khuyến nghị mức R:R tối ưu: **`1:1.5`**
> - **Kỳ vọng lợi nhuận (Expectancy)**: **`-0.29R`** trên mỗi lệnh giao dịch
> - **Tỷ lệ thắng (Win Rate)**: **`28.6%`** (2 Thắng / 5 Thua)
> - **Profit Factor**: **`0.60`** | **Lợi nhuận ròng**: **`-2.1R`**
> - **Chuỗi thua tối đa**: `3 lệnh` | **Thời gian giữ lệnh TB**: `23 nến` (~45 phút)
> - **Biên độ lợi nhuận đỉnh TB (MFE)**: `0.82R` | **Độ sụt giảm tối đa TB (MAE)**: `1.45R`

---

## 2. Bảng So Sánh Hiệu Suất Theo Các Mục Tiêu R:R (1.0R $\rightarrow$ 3.0R)

| Mục Tiêu R:R | Số Lệnh | Thắng (Win) | Thua (Loss) | Win Rate (%) | Kỳ Vọng (R/lệnh) | Profit Factor | Lợi Nhuận Ròng | Chuỗi Thua Max | Thời Gian Giữ (Nến) | Đánh Giá |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1:1.0** | 8 | 2 | 5 | **28.6%** | -0.43R | 0.40 | -3.1R | 3 | 22.2 | 🛡️ **Win Rate Cao Nhất** |
| **1:1.5** | 8 | 2 | 5 | **28.6%** | **-0.29R** | 0.60 | **-2.1R** | 3 | 22.6 | 🥇 **Kỳ Vọng Cao Nhất** |
| **1:2.0** | 8 | 0 | 7 | 0.0% | -1.00R | 0.00 | -7.1R | 7 | 26.6 | ⚠️ Lợi Nhuận Âm |
| **1:2.5** | 8 | 0 | 7 | 0.0% | -1.00R | 0.00 | -7.1R | 7 | 26.6 | ⚠️ Lợi Nhuận Âm |
| **1:3.0** | 8 | 0 | 7 | 0.0% | -1.00R | 0.00 | -7.1R | 7 | 26.6 | ⚠️ Lợi Nhuận Âm |

---

## 3. Nhật Ký Chi Tiết Từng Lệnh Giao Dịch (Trade Journal)

| # | Thời Gian Vào | Chiều | Giá Vào (Entry) | Giá Cắt Lỗ (SL) | Rủi Ro (Pts) | Đỉnh Lời (MFE) | Sụt Giảm (MAE) | Kq 1:1.0 | Kq 1:1.5 | Kq 1:2.0 | Kq 1:3.0 |
| :-: | :---: | :-: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | `11-16 14:08` | 🔴 SELL | `63,948.13` | `64,257.37` | `309.2` | `+0.0R` | `-1.9R` | ❌ SL | ❌ SL | ❌ SL | ❌ SL |
| 2 | `11-17 02:12` | 🔴 SELL | `64,676.25` | `64,888.24` | `212.0` | `+1.7R` | `-1.8R` | ✅ TP | ✅ TP | ❌ SL | ❌ SL |
| 3 | `11-17 02:56` | 🔴 SELL | `64,394.84` | `64,579.14` | `184.3` | `+0.1R` | `-1.0R` | ❌ SL | ❌ SL | ❌ SL | ❌ SL |
| 4 | `11-17 14:04` | 🔴 SELL | `64,965.88` | `65,099.84` | `134.0` | `+1.8R` | `-2.1R` | ✅ TP | ✅ TP | ❌ SL | ❌ SL |
| 5 | `11-17 14:06` | 🔴 SELL | `64,906.88` | `65,101.69` | `194.8` | `+0.9R` | `-1.8R` | ❌ SL | ❌ SL | ❌ SL | ❌ SL |
| 6 | `11-17 14:24` | 🔴 SELL | `64,849.78` | `65,091.68` | `241.9` | `+0.5R` | `-1.7R` | ❌ SL | ❌ SL | ❌ SL | ❌ SL |
| 7 | `11-17 16:28` | 🔴 SELL | `63,851.17` | `64,478.34` | `627.2` | `+0.7R` | `-0.3R` | ⏱️ -0.1R | ⏱️ -0.1R | ⏱️ -0.1R | ⏱️ -0.1R |
| 8 | `11-17 16:40` | 🔴 SELL | `63,694.94` | `64,055.38` | `360.4` | `+0.8R` | `-1.0R` | ❌ SL | ❌ SL | ❌ SL | ❌ SL |

---

## 4. Phân Tích Chuyên Sâu MAE / MFE & Khuyến Nghị Vận Hành

1. **Phân tích độ sụt giảm tối đa (MAE - Maximum Adverse Excursion)**:
   - **MAE trung bình = `1.45R`**.
   - Lệnh có xu hướng bị lùi sâu về gần Stop Loss. Cần lưu ý không thu hẹp Stop Loss quá mức để tránh bị quét râu nến (whipsaw).

2. **Phân tích tiềm năng lợi nhuận tối đa (MFE - Maximum Favorable Excursion)**:
   - **MFE trung bình = `0.82R`**.
   - Thị trường thường cho phép giá chạy tối đa tới `0.8R`. Việc chốt lời tại mức **`1:1.5`** giúp hiện thực hóa tối đa lợi nhuận trước khi giá quay đầu đảo chiều.

3. **Quy tắc quản lý vốn khuyến nghị cho Bot**:
   - Với chuỗi thua tối đa là `3 lệnh`, để tài khoản $500 an toàn với Daily Loss 2% ($10), mỗi lệnh nên rủi ro tối đa `0.5% - 1.0%` vốn ($2.5 - $5.0 USD).

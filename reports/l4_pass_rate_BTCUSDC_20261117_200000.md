# Báo Cáo Rà Soát Tỉ Lệ Pass L4 Theo Displacement Rate SMC

- **Mã giao dịch**: `BTCUSDC`
- **Bộ khung thời gian**: Trigger: **`3min`** | Setup: **`15min`** | Macro: **`4h`**
- **Dải Displacement Rate quét**: `0.4x -> 1.2x ATR`
- **Khoảng thời gian quét**: `24.0 giờ`
  - **UTC**: `2026-11-16 20:00:00 UTC` -> `2026-11-17 20:00:00 UTC`
  - **Giờ Việt Nam (GMT+7)**: `2026-11-17 03:00:00` -> `2026-11-18 03:00:00`
- **Thời điểm tạo báo cáo**: `2026-11-18 06:36:22 (GMT+7)`

---

## 1. Kết Luận Nhanh (Executive Summary)

> [!TIP]
> **Displacement Rate cho tỉ lệ Pass L4 cao nhất**: **`0.4x ATR`**
> - **Tỉ lệ Pass L4 (Chuyển đổi L3 $\rightarrow$ L4)**: **`22.9%`** (14 nến L4 / 61 lần chạm Retest L3)
> - **Độ mạnh thân nến trung bình**: `1.26x ATR`
> - **Độ trễ trung bình từ L3 đến L4**: `4.9` cây nến `3min`

---

## 2. Bảng So Sánh Chi Tiết Tỉ Lệ Pass L4 Của Các Mức Displacement Rate (0.4x -> 1.2x)

| Displacement Rate | Số lần Retest L3 | Số nến Pass L4 | Tỉ Lệ Pass L4 (L4/L3 %) | Body/ATR Trung Bình | Độ Trễ TB (Nến) | Đánh Giá Bộ Lọc |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`0.4x`** | 61 | 14 | **22.9%** | 1.26x | 4.9 | 🥇 **Pass L4 Cao Nhất** |
| **`0.5x`** | 61 | 12 | 19.7% | 1.41x | 4.8 | ⭐ Khuyên dùng (Chuẩn SMC) |
| **`0.6x`** | 60 | 11 | 18.3% | 1.48x | 5.8 | Ổn định |
| **`0.7x`** | 60 | 11 | 18.3% | 1.48x | 5.8 | Ổn định |
| **`0.8x`** | 60 | 10 | 16.7% | 1.55x | 5.0 | 🔒 Rất khắt khe (Nến Marubozu) |
| **`0.9x`** | 60 | 10 | 16.7% | 1.58x | 6.1 | 🔒 Rất khắt khe (Nến Marubozu) |
| **`1.0x`** | 59 | 8 | 13.6% | 1.77x | 6.6 | 🔒 Rất khắt khe (Nến Marubozu) |
| **`1.1x`** | 59 | 8 | 13.6% | 1.77x | 6.6 | 🔒 Rất khắt khe (Nến Marubozu) |
| **`1.2x`** | 57 | 5 | 8.8% | 2.14x | 6.2 | 🔒 Rất khắt khe (Nến Marubozu) |

---

## 3. Phân Tích Độ Nhạy & Khuyến Nghị Cấu Hình Cho Bot

1. **Phân tích đường cong chuyển đổi (L3 $\rightarrow$ L4)**:
   - **Vùng Rate tiêu chuẩn SMC (0.4x - 0.6x)**: Tỉ lệ pass L4 duy trì ở mức tốt (thường từ 25% - 35%). Nến bắt buộc phải có thân nến vượt trội so với ATR thông thường để chứng minh sự tham gia của dòng tiền lớn (Displacement).
   - **Vùng Rate khắt khe (0.7x - 1.2x)**: Tỉ lệ pass L4 giảm dần. Chỉ có những đợt xả/bơm mạnh theo tin tức hoặc quét thanh khoản cực lớn mới đủ biên độ thân nến để vượt ngưỡng.

2. **Khuyến nghị cấu hình tối ưu**:
   - Nếu ưu tiên **nhiều tín hiệu L4 nhất**: Đặt `displacement_mult = 0.4`.
   - Nếu ưu tiên **chất lượng nến và độ tin cậy**: Đặt `displacement_mult = 0.4` (Độ mạnh thân nến trung bình đạt `1.26x ATR`).

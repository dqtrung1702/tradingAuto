# SMC CONCEPT - NGUYÊN LÝ & MÔ HÌNH SMART MONEY CONCEPTS

> **Dự án:** RadarTrading - Hệ thống SMC 2 Luồng.  
> **Mục tiêu:** Cung cấp tài liệu toàn diện về cơ sở lý thuyết, mô hình toán học và nguyên lý dòng tiền tổ chức (Smart Money Concepts) ứng dụng vào giao dịch định lượng.  
> **Tài liệu tham chiếu:** [BA.md](BA.md) | [OPTIMIZATION.md](OPTIMIZATION.md) | [ARCHITECTURE.md](ARCHITECTURE.md) | [OPERATION.md](OPERATION.md)

---

## 1. NGUYÊN LÝ DÒNG TIỀN THÔNG MINH (SMART MONEY CONCEPTS)

Thị trường tài chính không vận hành ngẫu nhiên. Các tổ chức tài chính lớn (Market Makers, Quỹ đầu cơ, Ngân hàng trung ương) cần lượng thanh khoản khổng lồ để khớp các lệnh giao dịch quy mô hàng triệu USD.

```
┌────────────────────────────────────────────────────────────────────────┐
│                      DÒNG CHẢY THANH KHOẢN (LIQUIDITY FLOW)            │
├────────────────────────────────────────────────────────────────────────┤
│ 1. Tích lũy (Accumulation): Gom hàng kín đáo tại vùng giá thấp         │
│ 2. Săn thanh khoản (Manipulation / Sweep): Quét qua các đỉnh/đáy       │
│    kích hoạt hàng loạt lệnh Stop Loss của nhỏ lẻ để hấp thụ vị thế     │
│ 3. Đẩy giá (Distribution / Expansion): Bơm giá theo xu hướng chính     │
└────────────────────────────────────────────────────────────────────────┘
```

Hệ thống SMC của RadarTrading được thiết kế để **không bao giờ đứng cùng phe với nhỏ lẻ bị quét SL**, mà **chờ đợi cú quét diễn ra xong mới tham gia theo chiều dòng tiền lớn**.

---

## 2. CẤU TRÚC THỊ TRƯỜNG & ĐỘNG CƠ 4 TRƯỜNG HỢP (4-CASES SMC ENGINE)

Hệ thống sử dụng thuật toán xác định đỉnh đáy Swing Fractal (`swing_left = 2–3`, `swing_right = 2–3`) trên khung **Macro (1h / 4h)** để phân loại cấu trúc thị trường thành 4 trường hợp toàn diện:

```mermaid
flowchart TD
    A["Phân tích 2 Swing High & 2 Swing Low gần nhất"] --> B{"Hình thái cấu trúc?"}
    B -->|"HH + HL (Đỉnh sau cao hơn, Đáy sau cao hơn)"| C["1. XU HƯỚNG TĂNG (Uptrend) -> Bias BUY"]
    B -->|"LH + LL (Đỉnh sau thấp hơn, Đáy sau thấp hơn)"| D["2. XU HƯỚNG GIẢM (Downtrend) -> Bias SELL"]
    B -->|"LH + HL (Tam giác nén / Consolidation)"| E["3. NÉN BIÊN ĐỘ -> Giữ None chờ Breakout"]
    B -->|"HH + LL (Loa kèn / Broadening Wedge)"| F["4. MỞ RỘNG BIÊN ĐỘ -> Bám theo Swing gần nhất"]
```

### 2.1 Chi tiết 4 trường hợp:
1. **Trường hợp 1 - Uptrend (HH + HL):**
   - Cấu trúc đỉnh sau cao hơn đỉnh trước ($HH$), đáy sau cao hơn đáy trước ($HL$).
   - **Primary Bias:** `BUY`.
   - **Đảo chiều (ChoCH):** Khi có một nến đóng cửa **dưới** Swing Low gần nhất, cấu trúc tăng bị phá vỡ $\rightarrow$ Đảo bias sang `SELL`.
2. **Trường hợp 2 - Downtrend (LH + LL):**
   - Cấu trúc đỉnh sau thấp hơn đỉnh trước ($LH$), đáy sau thấp hơn đáy trước ($LL$).
   - **Primary Bias:** `SELL`.
   - **Đảo chiều (ChoCH):** Khi có một nến đóng cửa **trên** Swing High gần nhất, cấu trúc giảm bị phá vỡ $\rightarrow$ Đảo bias sang `BUY`.
3. **Trường hợp 3 - Squeeze Triangle (LH + HL):**
   - Giá nén trong biên độ hẹp (đỉnh thấp dần nhưng đáy cao dần).
   - Hệ thống giữ Bias `None` bên trong vùng nén để tránh whipsaw. Khi có nến đóng nến bứt phá ra ngoài đỉnh/đáy nén $\rightarrow$ Kích hoạt `BUY` hoặc `SELL`.
4. **Trường hợp 4 - Broadening Wedge (HH + LL):**
   - Biên độ dao động mở rộng về hai phía.
   - Nếu nến phá vỡ ra ngoài thì bám theo hướng phá vỡ; nếu dao động bên trong thì ưu tiên đồng pha theo hướng tạo swing gần nhất thay vì bị treo trạng thái.

---

## 3. VÙNG QUAN TÂM (POINTS OF INTEREST - POI)

Vùng POI là những vùng giá trên khung **Setup (9m / 15m)** nơi dòng tiền lớn để lại dấu chân gom hàng chưa được khớp hết.

### 3.1 Order Block (OB - Khối Lệnh Của Nhà Tạo Lập)
- **Bullish Order Block (OB Mua):** Cây nến giảm cuối cùng trước con sóng tăng mạnh làm phá vỡ đỉnh cấu trúc gần nhất (Break of Structure - BOS).
  - Biên trên: Giá High của nến giảm.
  - Biên dưới: Giá Low của nến giảm.
- **Bearish Order Block (OB Bán):** Cây nến tăng cuối cùng trước con sóng giảm mạnh làm phá vỡ đáy cấu trúc gần nhất.
  - Biên trên: Giá High của nến tăng.
  - Biên dưới: Giá Low của nến tăng.
- **Quy tắc vô hiệu hóa (Invalidation):** Nếu giá đóng cửa xuyên thủng qua mép đối diện của Order Block, vùng OB đó lập tức bị hủy bỏ (Unmitigated $\rightarrow$ Invalidated).

### 3.2 Fair Value Gap (FVG - Khoảng Trống Thanh Khoản)
- Khoảng mất cân bằng giữa lệnh mua và lệnh bán (Imbalance) hình thành qua chuỗi 3 cây nến liên tiếp:
  - **Bullish FVG:** Giá Low của nến 3 **cao hơn** giá High của nến 1. Khoảng cách giữa 2 mức này chính là vùng mất cân bằng thanh khoản.
  - **Bearish FVG:** Giá High của nến 3 **thấp hơn** giá Low của nến 1.

---

## 4. CHI TIẾT 2 LUỒNG SETUP THỰC CHIẾN

```mermaid
flowchart TD
    subgraph DUAL_MODEL ["KIẾN TRÚC 2 LUỒNG SETUP SMC"]
        Macro["Xác định Macro Bias (1h/4h)"] --> Decision{"Kiểm tra điều kiện vào lệnh"}
        
        Decision -->|"Luồng 1: Giá hồi vào POI"| L1["LUỒNG 1: POI RETEST"]
        L1 --> L1_1["Setup Zone (OB/FVG 9m/15m)"]
        L1_1 --> L1_2["Retest Zone thành công"]
        L1_2 --> L1_3["Trigger MSS Displacement hoặc SFP"]
        L1_3 --> Entry1["✅ Mở lệnh Luồng 1"]

        Decision -->|"Luồng 2: Giá không vào POI"| L2["LUỒNG 2: STANDALONE SFP"]
        L2 --> L2_1["Quét qua Đỉnh/Đáy (BSL/SSL 9m/15m/1h)"]
        L2_1 --> L2_2["Rút râu mạnh (Wick/Body >= 1.5)"]
        L2_2 --> L2_3["Nến đóng cửa thuận xu hướng"]
        L2_3 --> Entry2["✅ Mở lệnh Luồng 2"]
    end
```

### 4.1 Luồng 1: POI Retest Model
Mô hình chuẩn cổ điển dành cho các nhịp hồi sâu (Deep Retracements):
1. **Tầng 1 (Macro):** Bias 1H là `BUY`.
2. **Tầng 2 (Setup):** Xuất hiện Bullish OB hoặc Bullish FVG trên 9m/15m.
3. **Tầng 3 (Retest):** Giá rơi về chạm vào vùng OB/FVG này.
4. **Tầng 4 (Trigger):** Trên khung 3m xuất hiện:
   - **MSS (Market Structure Shift):** Nến 3m đóng vượt đỉnh swing 3m gần nhất kèm độ dài thân nến $\ge \text{displacement\_mult} \times \text{ATR}(14)$.
   - HOẶC **SFP:** Nến 3m rút râu từ chối bên trong zone.
5. **Entry & SL:** Entry tại giá đóng nến, SL đặt dưới đáy râu nến gần nhất (kèm ATR buffer).

### 4.2 Luồng 2: Standalone SFP Liquidity Sweep Model
Mô hình hiện đại dành cho các nhịp hồi nông săn thanh khoản (Liquidity Grabs):
1. **Tầng 1 (Macro):** Bias 1H là `BUY`.
2. **Tầng 2 (Không có POI):** Giá không chạm vào bất kỳ OB hay FVG nào ở Tầng 2 & 3.
3. **Tầng 3 (Quét thanh khoản):**
   - Giá đâm xuyên qua một **Đáy Swing Low (SSL)** của khung Setup (9m/15m) hoặc Macro (1h).
   - Độ sâu thọc râu không quá $1.0 \times \text{ATR}(14)$ (chứng minh chỉ là quét râu chứ không phải phá vỡ thật).
   - Râu nến rút lại gấp ít nhất $1.5$ lần thân nến.
   - Cây nến quét râu phải đóng nến **Xanh** (hoặc đóng cửa ở nửa trên của cây nến).
4. **Entry & SL:** Entry ngay khi nến 3m đóng cửa. SL đặt dưới đáy râu vừa quét.

---

## 5. PHÂN TÍCH ĐA KHUNG THỜI GIAN (TOP-DOWN ALIGNMENT)

| Khung thời gian | Tên gọi | Nhiệm vụ chính trong hệ thống SMC |
| :--- | :--- | :--- |
| **Macro TF (1H / 4H)** | **Trend Director** | Xác định hướng đi của dòng tiền lớn. Nghiêm cấm vào lệnh ngược pha Macro Bias. |
| **Setup TF (9m / 15m)** | **Structure & POI** | Xác định vùng tích lũy, các khối OB/FVG và các mốc thanh khoản BSL/SSL trung hạn. |
| **Trigger TF (2m / 3m / 5m)** | **Execution & Risk** | Nơi nổ tín hiệu MSS/SFP. Giúp bóp nghẹt khoảng cách Stop Loss xuống mức tối thiểu để đạt R:R cao. |

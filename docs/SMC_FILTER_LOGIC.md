# SMC Auto Trading: Hệ thống 8 lớp bộ lọc

> Tài liệu mô tả nguyên tắc phân cấp đa khung thời gian (Multi-timeframe SMC), phễu lọc 8 lớp và hệ thống thông báo Telegram tức thì.
>
> Xem thêm cẩm nang tinh chỉnh tham số: [SMC_OPTIMIZATION_TIPS.md](file:///c:/Users/trung/Desktop/tradingAuto/docs/SMC_OPTIMIZATION_TIPS.md) (xử lý thị trường sập/tăng mạnh, thị trường quét 2 đầu, phân kỳ RSI/SMT, tinh chỉnh ATR).

---

## Mục lục

1. [Tổng quan nhanh](#1-tổng-quan-nhanh)
2. [Nguyên tắc phân cấp đa khung thời gian](#2-nguyên-tắc-phân-cấp-đa-khung-thời-gian)
3. [Sơ đồ phễu lọc 8 lớp](#3-sơ-đồ-phễu-lọc-8-lớp)
4. [Chi tiết từng lớp](#4-chi-tiết-từng-lớp)
5. [Bảng tra cứu log](#5-bảng-tra-cứu-log)
6. [Công thức quan trọng](#6-công-thức-quan-trọng)

---

## 1. Tổng quan nhanh

Mỗi tick giá/nến mới phải đi qua lần lượt 8 lớp (Lớp 0 đến Lớp 7). **Chỉ cần một lớp không đạt, bot dừng ngay tại lớp đó** và không mở lệnh.

| Nhóm | Lớp | Vai trò |
| :--- | :---: | :--- |
| An toàn | 0 | Kiểm soát hệ thống và rủi ro tài khoản |
| Xu hướng và vùng | 1, 2 | Khóa hướng đi (Macro) và tìm vùng thanh khoản (Setup) |
| Bấm cò và khớp lệnh | 3, 4, 5, 6 | Retest, xác nhận đảo chiều, tính R:R, khớp lệnh |
| Thông báo | 7 | Gửi Telegram khi mở/đóng lệnh |

---

## 2. Nguyên tắc phân cấp đa khung thời gian

Hệ thống tuân thủ nguyên lý phân cấp **3 tầng** của SMC:

| Tầng | Khung | Nhiệm vụ | Quy tắc chính |
| :--- | :---: | :--- | :--- |
| **Macro** | 1H / 4H | Quyết định xu hướng chính (Primary Bias) | Chỉ giao dịch theo hướng Macro, **cấm ngược sóng** |
| **Setup** | 9m / 15m | Tìm vùng thanh khoản (POI / OB / FVG) | Chỉ tìm vùng **cùng chiều** Macro |
| **Trigger** | 3m / 1m | Bấm cò (Confirmation Entry) | Chờ Retest, MSS và nến xung lực |

### 2.1. Khung Macro (1H / 4H): xu hướng chính

- Quét Fractal xác nhận đỉnh/đáy với `left=2, right=2`.
- **Buy:** cấu trúc Higher High (HH) + Higher Low (HL).
- **Sell:** cấu trúc Lower High (LH) + Lower Low (LL).
- **Quy tắc tuyệt đối:** xu hướng Macro là hướng đi duy nhất được phép giao dịch trong phiên.

### 2.2. Khung Setup (9m / 15m): vùng thanh khoản

- Macro Sell: chỉ tìm **Bearish** OB/FVG.
- Macro Buy: chỉ tìm **Bullish** OB/FVG.
- Không tự ý bẻ lái xu hướng chính khi khung Setup có sóng hồi ngắn hạn.

### 2.3. Khung Trigger (3m / 1m): xác nhận vào lệnh

- Chờ nhịp hồi chạm vào vùng Setup (Retest).
- Xác nhận **Market Structure Shift (MSS)**: phá vỡ đỉnh/đáy vi mô đối diện.
- Xác nhận nến xung lực (Displacement): `|Close − Open| ≥ 0.5 × ATR(14)`.

---

## 3. Sơ đồ phễu lọc 8 lớp

Mũi tên đi xuống là **đạt**, nhánh bên phải là **không đạt**.

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontSize": "13px"}, "flowchart": {"htmlLabels": true, "padding": 28, "nodeSpacing": 50, "rankSpacing": 45, "wrappingWidth": 420}}}%%
flowchart TD
    S([Tick giá / nến mới]) --> L0

    L0["<b>Lớp 0</b> · Kiểm soát hệ thống & rủi ro<br/>Trễ ≤ 5s, lỗ ngày < 2%, đủ nến"]
    L1["<b>Lớp 1</b> · Xu hướng Macro 1H/4H<br/>Fractal HH+HL hoặc LH+LL"]
    L2["<b>Lớp 2</b> · Vùng Setup OB/FVG<br/>Cùng chiều Macro, chưa bị xuyên"]
    L3["<b>Lớp 3</b> · Chạm vùng Retest<br/>Low ≤ Zone trên, High ≥ Zone dưới"]
    L4["<b>Lớp 4</b> · MSS + Displacement<br/>Thân nến ≥ 0.5 × ATR(14)"]
    L5["<b>Lớp 5</b> · R:R & Target<br/>SL = Zone ± 0.2 ATR, R:R ≥ 1:1"]
    L6["<b>Lớp 6</b> · Bước giá & khớp lệnh<br/>Tick 0.01, lot theo 2%, ký quỹ"]
    L7["<b>Lớp 7</b> · Thông báo Telegram<br/>Mở/đóng lệnh, thread nền"]

    L0 -->|Đạt| L1 -->|Đạt| L2 -->|Đạt| L3 -->|Đạt| L4 -->|Đạt| L5 -->|Đạt| L6 -->|Mở vị thế| L7

    L0 -.->|Không đạt| X0[Chặn, bảo vệ tài khoản]
    L1 -.->|Không đạt| X1[Tạm dừng, cấm ngược sóng]
    L2 -.->|Không đạt| X2[Đợi vùng hợp lệ mới]
    L3 -.->|Không đạt| X3[Giữ candidate, chờ hồi]
    L4 -.->|Không đạt| X4[Chờ nến xung lực]
    L5 -.->|Không đạt| X5[Từ chối: rủi ro lớn hơn lợi nhuận]
    L6 -.->|Không đạt| X6[Từ chối: thiếu ký quỹ]
    L7 -.->|Chưa có token| X7[Bỏ qua, không gián đoạn lệnh]
```

---

## 4. Chi tiết từng lớp

### Lớp 0: Kiểm soát hệ thống và rủi ro

Cổng an toàn chạy trước mọi lớp khác.

- Độ trễ báo giá `≤ 5.0s`.
- `Daily Loss < 2%` Equity mốc 00:00 giờ HCM.
- Đã đủ **14** nến Trigger, **5** nến Setup, **9** nến Macro.
- Chưa có vị thế hoặc cycle nào đang mở.

**Không đạt:** chặn vào lệnh, bảo vệ an toàn tài khoản.

### Lớp 1: Xu hướng cấu trúc lớn (Macro Bias)

- Quét Fractal `confirm_swings(left=2, right=2)` trên Macro TF (1H/4H).
- **Buy:** có Higher High **và** Higher Low trên Macro.
- **Sell:** có Lower High **và** Lower Low trên Macro.
- Chỉ khi Macro chưa đủ nến mới tạm dùng Setup TF.

**Không đạt:** tạm dừng, cấm tuyệt đối mở vị thế ngược sóng lớn.

### Lớp 2: Vùng Setup thuận trend (OB / FVG)

- Vùng OB hoặc FVG **bắt buộc cùng chiều Macro Bias**.
- Vùng tạo ở nến đã đóng: `formed_at < last_time`.
- Chưa bị đóng nến xuyên thủng mép:
  - **Buy:** `Close ≥ Zone_lower`
  - **Sell:** `Close ≤ Zone_upper`

**Không đạt:** đợi nến Setup mới tạo vùng thanh khoản hợp lệ.

### Lớp 3: Kiểm tra chạm vùng (Retest)

- Nến Setup hoặc Trigger chạm vào khoảng giá của vùng:

  `Low ≤ Zone_upper` **và** `High ≥ Zone_lower`

**Không đạt:** giữ trạng thái `candidate`, tuyệt đối không mua đuổi/bán đuổi khi giá chưa hồi.

### Lớp 4: Xác nhận đảo chiều (Displacement)

- Nến Trigger đóng cửa sau mốc `retest_at`.
- **BOS/MSS:** nến Trigger phá vỡ đỉnh/đáy vi mô đối diện.
- **Xung lực:** `|Close − Open| ≥ mult × ATR(14)_Trigger`
  (`mult` chỉnh trực tiếp trên UI, mặc định `0.5`).

**Không đạt:** tiếp tục chờ nến Trigger có lực bứt phá rõ ràng.

### Lớp 5: Quản trị R:R và mục tiêu (Target)

| Thành phần | Quy tắc |
| :--- | :--- |
| **Entry** | Giá thị trường thực tế (Bid/Ask) |
| **SL** | Mép ngoài Zone ± `0.2 × ATR(14)_Trigger` |
| **Risk** | `|Entry − SL| > 0` |
| **TP** | Quét pool thanh khoản sao cho `Reward ≥ Risk` (R:R ≥ 1:1) |
| **Dự phòng** | Nếu không có pool xa: tự động phóng chiếu TP theo tỷ lệ cố định **1:1** |

**Không đạt:** từ chối lệnh nếu rủi ro lớn hơn lợi nhuận kỳ vọng.

### Lớp 6: Chuẩn hóa bước giá và khớp lệnh

- **Làm tròn tick size:** `_snap_price` theo bước giá `0.01`, 2 chữ số thập phân của XAUUSD.
- **Quản lý vốn:** tính volume (lot) theo ngân sách rủi ro **2%**.
- **Ký quỹ:** `Margin Required ≤ Margin Available`.

**Không đạt:** từ chối nếu thiếu ký quỹ hoặc sai quy chuẩn sàn.

### Lớp 7: Thông báo Telegram tức thì

| Sự kiện | Nội dung thông báo |
| :--- | :--- |
| **Mở lệnh** | Cặp tiền, chiều lệnh, Lot, Entry, SL, TP, R:R, thời gian, nguồn lệnh (Auto/Thủ công) |
| **Đóng lệnh** | Lý do đóng (Take Profit / Stop Loss / Thủ công) và P&L (USD) |

- Chạy trên **Daemon Background Thread**, không làm trễ tick loop.
- Chưa cấu hình bot token: bỏ qua, không làm gián đoạn lệnh.

---

## 5. Bảng tra cứu log

| Lớp | Tên bộ lọc | Trạng thái trong log | Lý do hiển thị |
| :---: | :--- | :--- | :--- |
| 0 | Hệ thống & rủi ro | `gate: quote_freshness`<br/>`gate: daily_loss`<br/>`gate: recovery` | |
| 1 | Macro Bias | `gate: local_bias` | SMC requires a confirmed macro structure bias |
| 2 | Vùng Setup | `gate: zone` | No valid setup is active |
| 3 | Retest | `gate: retest`<br/>`stage: candidate` | Waiting for a closed retest |
| 4 | MSS + Displacement | `gate: mss_displacement` | No same-side MSS/displacement |
| 5 | R:R & Target | `gate: risk_reward`<br/>`gate: signal_ready` | |
| 6 | Khớp lệnh | `gate: filled` | Vị thế mở thành công |
| 7 | Telegram | `log: Đã gửi thông báo Telegram thành công` | |

---

## 6. Công thức quan trọng

```text
Displacement :  |Close − Open|  ≥  mult × ATR(14)_Trigger        (mult mặc định = 0.5)
Stop Loss    :  SL  =  Zone_edge_ngoài  ±  0.2 × ATR(14)_Trigger
Risk         :  |Entry − SL|  >  0
Reward / Risk:  Reward  ≥  Risk                                   (R:R ≥ 1:1)
Retest       :  Low ≤ Zone_upper   VÀ   High ≥ Zone_lower
Ký quỹ       :  Margin Required  ≤  Margin Available
Daily Loss   :  < 2% Equity mốc 00:00 giờ HCM
```

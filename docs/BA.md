# BA - PHÂN TÍCH NGHIỆP VỤ & YÊU CẦU HỆ THỐNG (BUSINESS ANALYSIS)

> **Dự án:** RadarTrading - Hệ thống giao dịch tự động & bán tự động theo trường phái Smart Money Concepts (SMC).  
> **Phiên bản:** 2.0 (Dual-Model SMC Architecture).  
> **Tài liệu tham chiếu:** [README.md](../README.md) | [ARCHITECTURE.md](ARCHITECTURE.md) | [SMC_CONCEPT.md](SMC_CONCEPT.md) | [OPTIMIZATION.md](OPTIMIZATION.md) | [OPERATION.md](OPERATION.md)

---

## 1. TỔNG QUAN DỰ ÁN & MỤC TIÊU NGHIỆP VỤ

### 1.1 Mục tiêu kinh doanh (Business Goals)
1. **Tự động hóa giao dịch kỷ luật:** Loại bỏ hoàn toàn yếu tố tâm lý (sợ hãi, tham lam, FOMO, gồng lỗ) bằng cách tự động hóa 100% quy trình quét tín hiệu, định cỡ vị thế, vào lệnh và thoát lệnh.
2. **Chiến lược Smart Money Concepts (SMC) chuẩn mực:** Bám theo dấu chân dòng tiền của các tổ chức tài chính lớn (Market Maker / Liquidity Providers), săn tìm thanh khoản tại các vùng Cung - Cầu uy tín và các pha quét râu nến (SFP - Swing Failure Pattern).
3. **Môi trường Paper Trading an toàn trước khi Live:** Cho phép mô phỏng thực chiến (Paper Trading) từng tick giá với dữ liệu Bid/Ask thật từ MT5, kiểm thử toàn diện tỷ lệ thắng (Winrate), PnL, Drawdown trước khi chuyển sang tài khoản Live.
4. **Bảo toàn vốn tối đa (Capital Preservation First):** Đặt mục tiêu sống sót trên thị trường lên hàng đầu với hệ số R:R chuẩn hóa $\ge 1:1.5$, cơ chế dời Stop Loss về hòa vốn (Break-Even), ngắt mạch khi thua liên tiếp (Circuit Breaker) và giới hạn lỗ theo phiên (Session Loss Limit).

---

## 2. PHẠM VI NGHIỆP VỤ & TÀI SẢN GIAO DỊCH

Hệ thống hỗ trợ danh mục tài sản đa dạng, tối ưu đặc thù cho cả tài khoản USD chuẩn và tài khoản **Cent (Exness Cent / USC)**:

| Mã giao dịch (Broker Symbol) | Loại tài sản | Khung thời gian khuyến nghị | Đặc điểm thanh khoản |
| :--- | :--- | :---: | :--- |
| **`EURUSDc`** | Forex Major (Cent) | 3m / 15m / 1h | Spread siêu mỏng, biến động chuẩn mực, tôn trọng cấu trúc SMC cao |
| **`EURJPYc`** | Forex Cross (Cent) | 3m / 15m / 1h | Biên độ sóng tốt, nhịp hồi rõ ràng |
| **`USDJPYc`** | Forex Major (Cent) | 3m / 15m / 1h | Phụ thuộc mạnh vào biến động lãi suất DXY & BoJ |
| **`XAUUSDc`** / `XAUUSDm` | Vàng (Gold Cent/Mini) | 3m / 9m / 1h | Quán tính mạnh, quét thanh khoản dữ dội, lợi nhuận cao kèm rủi ro trượt giá |
| **`BTCUSDc`** | Crypto (Cent) | 5m / 15m / 1h | Giao dịch 24/7, biên độ dao động rộng, dễ quét râu phiên Mỹ |
| **`ETHUSDc`** | Crypto (Cent) | 3m / 15m / 1h | Đồng pha với BTC, hỗ trợ đa dạng hóa danh mục crypto |

---

## 3. CÁC TÍNH NĂNG NGHIỆP VỤ CỐT LÕI

### 3.1 Kiến trúc 2 Luồng Setup Độc lập (Dual-Model SMC)
Hệ thống giải quyết triệt để vấn đề "bỏ lỡ cơ hội khi giá không hồi về Order Block":
1. **Luồng 1 (Model 1 - POI Retest):** Dành cho các đợt hồi sâu về vùng Cung/Cầu giá trị cao.
   - Điều kiện: Macro Bias xác nhận $\rightarrow$ Có Order Block (OB) hoặc Fair Value Gap (FVG) hợp lệ $\rightarrow$ Giá chạm Retest vùng $\rightarrow$ Nến Trigger xác nhận MSS (Market Structure Shift) hoặc SFP.
2. **Luồng 2 (Model 2 - Standalone SFP Liquidity Sweep):** Dành cho các đợt săn thanh khoản tiếp diễn xu hướng.
   - Điều kiện: Macro Bias xác nhận $\rightarrow$ Giá quét qua đỉnh/đáy (BSL/SSL) của khung Setup (9m/15m) hoặc Macro (1h) $\rightarrow$ Nến Trigger rút râu đóng nến xác nhận thuận xu hướng $\rightarrow$ Kích hoạt Entry ngay lập tức mà không cần chờ OB/FVG.

### 3.2 Bộ Quy tắc Quản lý Vốn & Rủi ro Nghiệp vụ (Risk Management)

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        QUY TẮC QUẢN LÝ VỐN                              │
├─────────────────────────────────────────────────────────────────────────┤
│ 1. Rủi ro cố định mỗi lệnh: 1% Equity tài khoản (hoặc cố định 10 USD)  │
│ 2. Dynamic Sizing: Tự tính Volume (Lot) = Rủi ro / Khoảng cách SL       │
│ 3. Giới hạn đồng thời: Tối đa 3 lệnh toàn sàn, tối đa 1 lệnh / mã       │
│ 4. Auto Break-Even: Đạt +1.0R lợi nhuận -> Dời SL về Entry + 1 tick    │
│ 5. Circuit Breaker: Thua 2 lệnh liên tiếp -> Tạm dừng vào lệnh 2 giờ    │
│ 6. Session Loss Limit: Thua quá 2% vốn trong phiên -> Khóa lệnh hết phiên│
└─────────────────────────────────────────────────────────────────────────┘
```

1. **Dynamic Position Sizing (Định cỡ vị thế linh hoạt):**
   - Hệ thống tự động tính toán khối lượng lệnh (Lot size) dựa trên khoảng cách Stop Loss thực tế:
     $$\text{Volume (Lot)} = \frac{\text{Risk Amount (USD)}}{\text{Stop Loss Distance} \times \text{Contract Size} \times \text{Tick Value}}$$
   - Đảm bảo dù SL ngắn hay dài, số tiền mất khi chạm SL luôn cố định đúng mức cho phép (mặc định 10 USD hoặc 1% equity).
2. **Giới hạn số lệnh mở đồng thời (Concurrent Positions Limit):**
   - **Tối đa 1 lệnh cho mỗi mã giao dịch:** Tuyệt đối không nhồi lệnh cùng chiều hay DCA ngược chiều trên cùng một cặp tiền.
   - **Tối đa 3 lệnh đồng thời trên toàn bộ danh mục:** Đảm bảo tổng mức rủi ro mở cùng lúc của toàn tài khoản không bao giờ vượt quá $3 \times 1\% = 3\%$ Equity.
3. **Cơ chế Dời SL Bảo toàn vốn tự động (Auto Break-Even Trailing):**
   - Khi vị thế có lãi đạt tỷ lệ $1.0R$ (khoảng cách giá chạy bằng đúng khoảng cách từ Entry đến SL ban đầu), hệ thống tự động dời Stop Loss về mức giá hòa vốn (Entry + 1 pip bù spread). Lệnh chuyển sang trạng thái **Risk-Free (Không rủi ro)**.
4. **Cơ chế Ngắt mạch tự động (Circuit Breaker):**
   - Nếu hệ thống ghi nhận **2 lệnh dính Stop Loss liên tiếp** trên cùng một mã, bot tự động kích hoạt trạng thái ngắt mạch tạm dừng mở lệnh mới trên mã đó trong vòng **2 giờ** để phòng chống bão quét thanh khoản (whipsaw / black swan).
5. **Giới hạn lỗ theo 4 mốc phiên (Session Drawdown Limit):**
   - 4 mốc phiên cố định mỗi ngày (Giờ Việt Nam GMT+7): `00:00`, `07:00` (Phiên Á), `14:00` (Phiên Âu), `19:00` (Phiên Mỹ).
   - Nếu tổng lỗ đã chốt + chưa chốt trong phiên vượt quá **2% Equity**, bot tự động khóa vào lệnh và chỉ mở lại khi bước sang phiên kế tiếp.

---

## 4. QUY TRÌNH VẬN HÀNH NGHIỆP VỤ HÀNG NGÀY

Quy trình vận hành khép kín kết hợp giữa Trợ lý AI và Hệ thống tự động:

1. **Đầu mỗi phiên (07:00, 13:30, 19:30 GMT+7) - Kế hoạch Giao dịch:**
   - Trợ lý AI quét tin tức vĩ mô (Lịch kinh tế, CPI, Fed, DXY, Dòng tiền BTC ETF, OI Phái sinh).
   - Xác định vùng Dealing Range, Premium/Discount, OTE, BSL/SSL trong ngày.
   - Cập nhật trực tiếp kế hoạch vào `app/daily_plan_xau.py` và `app/daily_plan_btc.py`.
2. **Trong phiên - Bot thực thi tự động (Autonomous Execution):**
   - Bot nhận dữ liệu tick trực tiếp từ MT5 terminal.
   - Liên tục tổng hợp nến đa khung, xác định xu hướng Macro, tìm vùng Setup POI và quét SFP.
   - Mở lệnh, dời Break-Even, chốt lời TP hoặc cắt lỗ SL hoàn toàn tự động.
   - Phát cảnh báo Telegram theo thời gian thực (vào lệnh, dời BE, đóng lệnh, chạm mốc lỗ).
3. **Cuối ngày (22:00 GMT+7) - Báo cáo Tổng kết & Tinh chỉnh tham số:**
   - Xuất toàn bộ nhật ký giao dịch trong ngày bằng `scripts/run_daily_report.py`.
   - AI phân tích nguyên nhân các lệnh thắng/thua, đánh giá độ nhiễu thị trường.
   - Chạy `scripts/update_smc_params.py` để tự động tinh chỉnh bộ tham số tối ưu (khung thời gian, ATR buffer, displacement) áp dụng cho ngày hôm sau.

---

## 5. CÁC TIÊU CHÍ NGHIỆM THU NGHIỆP VỤ (ACCEPTANCE CRITERIA)

- [x] **AC-1:** Hệ thống vào lệnh tự động không cần can thiệp thủ công khi thỏa mãn đủ điều kiện của Luồng 1 hoặc Luồng 2.
- [x] **AC-2:** Tỷ lệ R:R tối thiểu đạt $\ge 1:1.5$ trên mọi lệnh được mở.
- [x] **AC-3:** Không bao giờ mở quá 1 lệnh trên 1 mã và không quá 3 lệnh trên toàn hệ thống.
- [x] **AC-4:** Khi giá chạm ngưỡng +1.0R, SL phải được dời về Entry trong vòng 1 tick giá.
- [x] **AC-5:** Tất cả vị thế, số dư, PnL mô phỏng phải được bảo toàn chính xác trong cơ sở dữ liệu SQLite sau mỗi lần khởi động lại server.
- [x] **AC-6:** Thông báo tức thời gửi về Telegram khi mở lệnh, dời BE, đóng lệnh và ngắt mạch.

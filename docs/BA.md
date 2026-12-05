# BA - PHÂN TÍCH NGHIỆP VỤ & YÊU CẦU HỆ THỐNG (BUSINESS ANALYSIS)

> **Dự án:** RadarTrading — Hệ thống Giao dịch Định lượng Đa Khung Thời Gian Theo Trường Phái Smart Money Concepts (SMC).  
> **Phiên bản:** `3.6` (Đa luồng SMC Hybrid — `13 Luồng Live` tách biệt rõ `XAU L1, L2, L4..L10` & `BTC B1..B5`).  
> **Tài liệu tham chiếu:** [ARCHITECTURE.md](ARCHITECTURE.md) | [SMC_CONCEPT.md](SMC_CONCEPT.md) | [OPTIMIZATION.md](OPTIMIZATION.md) | [OPERATION.md](OPERATION.md) | [RadarTrading_Academic_Whitepaper.md](RadarTrading_Academic_Whitepaper.md)

---

## 1. TỔNG QUAN DỰ ÁN & MỤC TIÊU NGHIỆP VỤ

1. **Kỷ luật Định lượng Tuyệt đối (`Zero Discretion`):** Loại bỏ 100% cảm tính (FOMO, gồng lỗ, đoán đỉnh đáy) bằng chuỗi cổng lọc toán học khép kín từ xác nhận nến đóng đến quản trị vòng đời vị thế.
2. **Kiến trúc Song Kiếm & Chuyên Biệt Hóa Theo Vi Cấu Trúc Tài Sản:** Kết hợp **Luồng 1 V2 (`3-Zone Institutional POI Stack`)** đón nhịp hồi xu hướng và **Luồng 2 V3 (`Behavioral Key Liquidity Sweep`)** săn quét thanh khoản, phân vai riêng cho từng mã dựa trên kiểm chứng thực nghiệm đa giai đoạn.
3. **Đồng nhất Tuyệt đối Paper — Live — Tuning (`Single Source of Truth`):** Toàn bộ hồ sơ chiến lược, bản đồ thanh khoản, biên độ rủi ro SL/TP và từ khóa tin tức vĩ mô được quản lý tập trung tại [`app/configs/`](../app/configs/), bảo đảm mô phỏng Paper, khớp lệnh MT5 Live và bộ tự tinh chỉnh 14 ngày không bao giờ lệch nhau.
4. **Ưu tiên Bảo toàn Vốn Đa Tầng (`Defense-in-Depth`):** Trang bị Khiên Chống Bẫy Vi Cấu Trúc 24/7, Khiên Tin Đỏ Kép (`News Blackout + Pre-News Break-Even`), Chốt lời từng phần `50%` + Nuôi sóng `Runner` 3 nấc, Ngắt mạch theo mã (`Circuit Breaker`) và Trần lỗ theo phiên (`Session Loss Limit`).

---

## 2. DANH MỤC 5 MÃ GIAO DỊCH CHÍNH THỨC & PHÂN VAI CHUYÊN BIỆT

Hệ thống vận hành trên 5 mã tài khoản **Exness Cent (`USC`)** và **USD chuẩn**, định nghĩa tại [`app/configs/symbol_profiles.py`](../app/configs/symbol_profiles.py):

| Mã Giao Dịch | Phân Lớp Tài Sản | Bộ Khung Gốc (`Trig / Setup / Macro`) | Phân Vai Chiến Lược | Hồ Sơ Plan & Điểm Nhấn Vi Cấu Trúc |
| :--- | :--- | :---: | :--- | :--- |
| **`BTCUSDc`** | Crypto Vĩ mô `24/7` | **`B1: 5m/1h/4h`<br>`B2: 5m/15m/4h`** | **Đa luồng `5 Luồng Live` (`B1, B2, B3, B4, B5`)** | `B1` (`SL [420..1000]`) & `B2` (`SL [320..800]`) đồng thuận Setup/Macro chống quét râu; 3 luồng BTC riêng `B3` EMA21 (`15m/1h/4h`), `B4` OB Breaker (`9m/20m/4h`), `B5` Disp FVG (`5m/1h/4h`). |
| **`XAUUSDc`** | Kim loại quý (Vàng) | **`L1: 9m/45m/3h`<br>`L2: 15m/1h/4h`** | **Đa luồng `8 Luồng Live` (`L1, L2, L4, L5, L7, L8, L9, L10`)** | `L1` chỉ lấy Strong OB; `L2` & `L8 (3m/9m/45m)` lọc mốc cứng `>= 3.0đ` (bỏ HTF Swing); `L4/L5/L7/L9/L10` chuyên trách Breaker, IFVG, Disp FVG, EMA21, Breakout-20. |
| **`GBPUSDc`** | FX Biên độ Mở rộng (*Cable*) | **`15min / 1h / 4h`** *(Dual-Flow Swing)* | **Song kiếm `L1 V2 + L2 V3`** | `L1` chỉ lấy Strong OB (`l1_ob_only=True`), ưu tiên phiên `London 3.10đ` & Khiên tin Ngân hàng Anh (`BoE`). |
| **`EURUSDc`** | FX Liên ngân hàng (*Fiber*) | **`15min / 1h / 4h`** *(Swing Sniper)* | **Chuyên biệt `Luồng 2 Sniper`** *(Tắt L1)* | Khóa L1 chống bẫy cấu trúc liên ngân hàng, ưu tiên phiên `Frankfurt/London 3.10đ` & tin `ECB`. |
| **`USDJPYc`** | FX Yên Nhật (*Yen Scalp*) | **`5min / 15min / 1h`** *(Smart Scalp)* | **Chuyên biệt `Luồng 2 Sniper`** *(Tắt L1)* | Đồng bộ Plan về `1H Swings` & Dealing Range `1H / 15min`, nâng phiên gốc `Tokyo 3.15đ` & tin `BoJ`. |

---

## 3. CÁC TÍNH NĂNG NGHIỆP VỤ CỐT LÕI

### 3.1 Kiến trúc Song Kiếm Độc lập & Hàng đợi Ứng viên Thông minh
1. **Luồng 1 V2 (`Institutional 3-Zone POI Stack`):**
   - Duy trì ngăn xếp tối đa `3` vùng cầu/cung tổ chức chưa thủng (`2` vùng Decisional gần nhất + `1` vùng Extreme Origin chân sóng).
   - Bảo vệ chống mua/bán đuổi cuối sóng (`ChaseDist <= 3.5 × ATR_trig`, tự hủy vùng trôi xa `> 4.5 × ATR_trig`), cho phép đón sóng hồi chiết khấu (`Smart Discount Pullback <= 55%`).
2. **Luồng 2 V3 (`Behavioral Key Liquidity Sweep`):**
   - Bắn tỉa các pha quét thanh khoản rút râu (`SFP`) tại các mỏ tâm lý hành vi: `Điểm Tựa Đổi Vai Tuần` (`persistent_sr=True`), `Điểm Tựa Ngày Tự Hủy` (`persistent_sr=False` trên `XAU/BTC`), `Râu Thanh Lý Dây Chuyền H1`, `PMH/PML`, `PWH/PWL`, `PDH/PDL`, `Tokyo/London/NY/ETF Session H-L` và cụm `EQH/EQL`.
   - Tự động đặt mục tiêu chốt lời về mỏ thanh khoản đối ứng (`Opposing Pool Draw on Liquidity [1.3R, 2.0R]`, mặc định `PRIMARY_RR = 1.6`) và kéo TP đón đầu cản cứng `0.15 × ATR` (`HTF Barrier Front-Run`, áp dụng cho cả L1, L2, XAU `L4..L10` và BTC `B3..B5`).
3. **Điều phối Không Nuốt Lệnh:** Nếu cả hai luồng cùng nổ trên một cây nến, `L2 >= 3.4đ` được ưu tiên trước `L1`; nếu ứng viên đầu bị Khiên Chống Bẫy từ chối, hệ thống tự động xét ứng viên còn lại ngay trên cây nến đó.

### 3.2 Quy tắc Quản trị Vốn, Rủi ro & Vòng đời Vị thế (`app/configs/risk_profiles.py`)

| Cơ chế Bảo vệ | Quy tắc Nghiệp vụ Chuẩn Hóa |
| :--- | :--- |
| **Định cỡ Vị thế Động (`Dynamic Sizing`)** | Rủi ro chuẩn **`2%` Equity / lệnh**; khối lượng Lot tự co giãn chính xác theo khoảng cách SL thực tế và tỷ giá quy đổi tài khoản Cent/USD. |
| **Trần Vị thế Mở Đồng thời** | **Mỗi luồng chỉ được `1` lệnh mở**; các luồng **hoàn toàn độc lập** nhau (không có trần tổng danh mục, không trần cùng chiều, không khóa chống nhồi giữa các luồng). Không đè lên lệnh mở tay `Manual` trên cùng mã. XAU/BTC có ngắt mạch ngày UTC riêng từng luồng khi lỗ đã chốt của chính luồng đó chạm `-3.0R`. |
| **Khóa Hòa vốn Tự động (`Auto Break-Even`)** | Khi lãi nổi đạt **`+1.2R`**, tự động dời SL về `Entry ± be_offset` bù đủ spread và phí. |
| **Chốt lời `50%` & Nuôi Sóng `Runner` 3 Nấc** | Khi giá đạt **`>= 85%` quãng TP**: chốt trước **`50%` khối lượng** đút túi lãi; nếu xung lực `15m` mạnh thì nới TP tối đa `3` nấc, nếu xung lực yếu thì khóa lãi phòng thủ tại **`38%` quãng TP (`~ +0.68R`)**. |
| **Khiên Tin Đỏ Kép (`News & Pre-News Shield`)** | Khóa mở lệnh mới trước `20 phút` đến sau `25–45 phút` quanh tin Tier-1 (`Fed, BoE, ECB, BoJ`); đồng thời mọi lệnh Auto đang lãi `>= +0.35R` được kéo SL về Hòa vốn ngay trước giờ ra tin. |
| **Ngắt mạch & Trần Lỗ Phiên** *(⚠️ `Circuit Breaker` và `Session Loss Limit` đang TẠM BYPASS, chưa chặn lệnh; chỉ còn ngắt mạch ngày -3R riêng từng luồng ở XAU/BTC)* | **Circuit Breaker:** Thua `2` lệnh liên tiếp trên một mã ➔ tạm nghỉ `120 phút` trên mã đó.<br>**Session Loss Limit:** Lỗ chạm **`8%` Equity** tính từ mốc đầu phiên (`00:00, 07:00, 14:00, 19:00 GMT+7`) ➔ khóa mở lệnh mới đến phiên kế tiếp. |

---

## 4. CHU TRÌNH VẬN HÀNH TỰ ĐỘNG HÓA 3 TẦNG

1. **Tầng 1 — Đầu mỗi phiên Á – Âu – Mỹ (`06:30, 13:30, 18:30 GMT+7`):** Quét lịch Tin Đỏ quốc tế (`48–60h` tới) và tái tạo Bản đồ Key Liquidity chuyên biệt 5 mã (`data/daily_liquidity_map.json`, hot-reload `0ms`).
2. **Tầng 2 — Hàng ngày (`04:00 GMT+7`):** Chạy Pipeline tự tinh chỉnh cuốn chiếu `14 ngày` (`scripts/tuning_run.py`), chỉ cập nhật tham số vượt qua đồng thời **`7/7` cổng thống kê cứng** + `Cooldown 3 ngày`.
3. **Tầng 3 — Hàng tháng (`09:00 GMT+7` ngày `01`):** Kiểm toán sức khỏe chiến lược 30 ngày (`scripts/monthly_strategy_audit.py`, 100% Read-Only) để đánh giá hiệu quả từng luồng, từng khiên bảo vệ và đề xuất R&D.

---

## 5. TIÊU CHÍ NGHIỆM THU HỆ THỐNG (ACCEPTANCE CRITERIA)

- [x] **AC-1:** Cô lập trạng thái hoàn toàn giữa 5 mã trong `SMCAutoManager`; không có rò rỉ setup hoặc xung đột luồng dữ liệu chéo.
- [x] **AC-2:** Mọi tín hiệu đều được xác nhận trên **nến đã đóng hoàn tất** (`0%` look-ahead bias) và vượt qua toàn bộ 6 tầng cổng lọc trước khi phát lệnh.
- [x] **AC-3:** Bảo đảm mỗi luồng chỉ giữ tối đa `1` vị thế, các luồng độc lập hoàn toàn (không trần tổng danh mục; tôn trọng vị thế `Manual`), kẹp chặt SL/TP trong biên an toàn của `SymbolRiskProfile`.
- [x] **AC-4:** Hỗ trợ chỉnh sửa, ghim mốc thủ công (`📌`) và khóa tin khẩn cấp 1-click ngay trên giao diện Quản lý Plan mà không bị ghi đè khi chạy tự động đầu phiên.
- [x] **AC-5:** Toàn bộ thông số Chiến lược, Plan, Rủi ro và Lịch Vĩ mô đọc từ nguồn chuẩn duy nhất `app/configs/`, kiểm chứng qua bộ Unit Test đích danh đạt `100% PASS`.

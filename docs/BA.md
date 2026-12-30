# BA - PHÂN TÍCH NGHIỆP VỤ & YÊU CẦU HỆ THỐNG (BUSINESS ANALYSIS)

> **Dự án:** RadarTrading — Hệ thống Giao dịch Định lượng Đa Khung Thời Gian Theo Trường Phái Smart Money Concepts (SMC).  
> **Phiên bản:** `4.5` (Đa luồng SMC Hybrid — `34 cá thể luồng ngang hàng` trên `7 mã`: `XAU X1..X11`, `BTC B1..B12`, `GBP G1, G2, G4`, `EUR E1..E3`, `JPY J1`, `USTEC T1`, `USOIL O1..O3`).  
> **Tài liệu tham chiếu:** [ARCHITECTURE.md](ARCHITECTURE.md) | [SMC_CONCEPT.md](SMC_CONCEPT.md) | [OPTIMIZATION.md](OPTIMIZATION.md) | [OPERATION.md](OPERATION.md)

---

## 1. TỔNG QUAN DỰ ÁN & MỤC TIÊU NGHIỆP VỤ

1. **Kỷ luật Định lượng Tuyệt đối (`Zero Discretion`):** Loại bỏ 100% cảm tính (FOMO, gồng lỗ, đoán đỉnh đáy) bằng chuỗi cổng lọc toán học khép kín từ xác nhận nến đóng đến quản trị vòng đời vị thế.
2. **Kiến trúc Song Kiếm & Chuyên Biệt Hóa Theo Vi Cấu Trúc Tài Sản:** Kết hợp **Luồng 1 V2 (`3-Zone Institutional POI Stack`)** đón nhịp hồi xu hướng và **Luồng 2 V3 (`Behavioral Key Liquidity Sweep`)** săn quét thanh khoản, phân vai riêng cho từng mã dựa trên kiểm chứng thực nghiệm đa giai đoạn.
3. **Đồng nhất Tuyệt đối Paper — Live — Tuning (`Single Source of Truth`):** Toàn bộ hồ sơ chiến lược, bản đồ thanh khoản, biên độ rủi ro SL/TP và từ khóa tin tức vĩ mô được quản lý tập trung tại [`app/configs/`](../app/configs/), bảo đảm mô phỏng Paper, khớp lệnh MT5 Live và bộ tự tinh chỉnh 14/28 ngày không bao giờ lệch nhau.
4. **Ưu tiên Bảo toàn Vốn Đa Tầng (`Defense-in-Depth`):** Trang bị Khiên Chống Bẫy Vi Cấu Trúc 24/7, Khiên Tin Đỏ Kép (`News Blackout + Pre-News Break-Even`), Chốt lời từng phần `50%` + Nuôi sóng `Runner` 3 nấc và Ngắt mạch ngày riêng từng luồng (`FLOW_DAILY_STOP_R = -3.0R/luồng` cho `XAU/BTC/USTEC/USOIL`; `Circuit Breaker` và `Session Loss Limit` đang tạm bypass).

---

## 2. DANH MỤC 7 MÃ GIAO DỊCH CHÍNH THỨC & PHÂN VAI CHUYÊN BIỆT

Hệ thống vận hành trên 7 mã tài khoản **Exness Cent (`USC`)** và **USD chuẩn**, định nghĩa tại [`app/configs/symbol_profiles.py`](../app/configs/symbol_profiles.py):

| Mã Giao Dịch | Phân Lớp Tài Sản | Bộ Khung Gốc (`Trig / Setup / Macro`) | Phân Vai Chiến Lược | Hồ Sơ Plan & Điểm Nhấn Vi Cấu Trúc |
| :--- | :--- | :---: | :--- | :--- |
| **`BTCUSDc`** | Crypto Vĩ mô `24/7` | **`B1: 5m/1h/4h`<br>`B2,B4..B6,B9,B10: 15m/1h/4h`<br>`B3,B7,B12: 5m/15m/1h` • `B8,B11: 3m/9m/1h`** | **Đa luồng `12 Luồng Độc Lập` (`B1..B12`)** | `B1` (`SL [420..1000]`, `1h==4h`, khiên `EMA21_4H 0.25x ATR`); `B2` EMA21 Pullback; `B3` OB Breaker (`5m/15m/1h`); `B4` V-Reversal Breakout; `B5` Swing-Sweep RSI Div; `B6` Liquidity Breakout; `B7` Liquidity S/R Flip; `B8` Liquidity SFP Scalp (`3m/9m/1h`); `B9` Range Breakout; `B10` Range Mean Reversion (`Á & cuối tuần`, `D1 Guard`, cản `OB >= 1.0R`); `B11` ICT Unicorn (`3m/9m/1h`); `B12` ICT OTE + POI Confluence (`5m/15m/1h`). |
| **`XAUUSDc`** | Kim loại quý (Vàng) | **`X1,X4,X9,X11: 5m/1h/4h`<br>`X3,X5,X7,X8: 15m/1h/4h`<br>`X6,X10: 3m/9m/45m` • `X2: 5m/15m/1h`** | **Đa luồng `11 Luồng Độc Lập` (`X1..X11`)** | **`X1`** Strong OB thuần (`l1_ob_only=True`, `SL [10..22] / TP [15..34]`, Âu–Mỹ) tách riêng với **`X4`** Breaker OB; `X2/X3` chuyên trách Liq Breakout & S/R Flip; `X5` & `X6` lọc mốc cứng `>= 3.0đ` (bỏ HTF Swing); `X7/X8` chuyên trách EMA21 & Breakout-20; `X9` ICT Unicorn (`5m/1h/4h`), `X10` 2022 ICT Model (`3m/9m/45m`) & `X11` ICT Silver Bullet (`5m/1h/4h`, Killzone LDN/NY). |
| **`GBPUSDc`** | FX Biên độ Mở rộng (*Cable*) | **`G1,G4: 15min/1h/4h`<br>`G2: 15min/1h/2h`** | **`3 Luồng`: `G1 Strong OB` + `G2 Liq Breakout` + `G4 OB Breaker`** | `G1` chỉ lấy Strong OB (`l1_ob_only=True`), `G2` bắt phá vỡ thanh khoản Âu–Mỹ (`15m/1h/2h`, `HTF 4h`), `G4` Breaker OB Âu–Mỹ (`1h == 4h`), ưu tiên phiên `London 3.10đ` & Khiên tin Ngân hàng Anh (`BoE`). |
| **`EURUSDc`** | FX Liên ngân hàng (*Fiber*) | **`E1: 30min/1h/4h`<br>`E2,E3: 15min/1h/4h`** | **`3 Luồng`: `E1 Sniper` + `E2 Liq Breakout` + `E3 S/R Flip`** | Khóa slot 1 chống bẫy cấu trúc liên ngân hàng, khóa phiên Âu–Mỹ `06–20 UTC`, `E1` đồng thuận `1h == 4h` + `HTF 1d` (`ADX_1h <= 22.5`), ưu tiên phiên `Frankfurt/London 3.10đ` & tin `ECB`. |
| **`USDJPYc`** | FX Yên Nhật (*Yen Range Mean-Reversion*) | **`30min / 1h / 4h`** *(Range MR)* | **Chuyên biệt `1 Luồng`: `J1 Range Mean-Reversion`** | Tắt Slot 1 & 2, chạy `24h`, `SL [14..28p]`, `TP [20..45p]`, `RR=1.4`, nâng phiên gốc `Tokyo 3.15đ` & tin `BoJ`. |
| **`USTECc`** | Chỉ số Công nghệ Mỹ (*Nasdaq 100*) | **`5min / 15min / 1h`** *(Scalp Sniper)* | **Chuyên biệt `1 Luồng`: `T1 Swing-Sweep RSI Div`** | Khóa phiên `06:00–13:00 UTC`, `SL [38..130]`, `TP [50..220]`, `RR=1.35`, Khiên Tin Đỏ `USD`. |
| **`USOILc`** | Dầu thô WTI (*NYMEX Energy*) | **`5min / 15min / 1h`** (`O1..O3`) | **`3 Luồng`: `O1 V-Reversal` + `O2 Liq Breakout` + `O3 OB Breaker`** | Khóa phiên NYMEX `13:00–20:00 UTC` cho `O1` (`SL [0.26..0.85]`, `TP [0.33..1.38]`, `RR=1.3`), `O2` Liquidity Breakout Âu–Mỹ & `O3` OB Breaker `5m/15m/1h` phiên NYMEX `12:00–20:00 UTC` (`max_chase=2.5`), Khiên Tin Đỏ `USD` + `EIA Crude Oil`. |

---

## 3. CÁC TÍNH NĂNG NGHIỆP VỤ CỐT LÕI

### 3.1 Kiến trúc Song Kiếm Độc lập & Hàng đợi Ứng viên Thông minh
1. **Luồng 1 V2 (`Institutional 3-Zone POI Stack`):**
   - Duy trì ngăn xếp tối đa `3` vùng cầu/cung tổ chức chưa thủng (`2` vùng Decisional gần nhất + `1` vùng Extreme Origin chân sóng).
   - Bảo vệ chống mua/bán đuổi cuối sóng (`ChaseDist <= 3.5 × ATR_trig`, tự hủy vùng trôi xa `> 4.5 × ATR_trig`), cho phép đón sóng hồi chiết khấu (`Smart Discount Pullback <= 55%`).
2. **Luồng 2 V3 (`Behavioral Key Liquidity Sweep`):**
   - Bắn tỉa các pha quét thanh khoản rút râu (`SFP`) tại các mỏ tâm lý hành vi: `Điểm Tựa Đổi Vai Tuần` (`persistent_sr=True`), `Điểm Tựa Ngày Tự Hủy` (`persistent_sr=False` trên `XAU/BTC`), `Râu Thanh Lý Dây Chuyền H1`, `PMH/PML`, `PWH/PWL`, `PDH/PDL`, `Tokyo/London/NY/ETF Session H-L` và cụm `EQH/EQL`.
   - Tự động đặt mục tiêu chốt lời về mỏ thanh khoản đối ứng (`Opposing Pool Draw on Liquidity [1.3R, 2.0R]`, mặc định `PRIMARY_RR = 1.6`): **`27` luồng `legacy_rr`** kéo TP đón đầu cản cứng `0.15 × ATR` (`adjust_tp_for_htf_barriers`, `>= 1.2R`), còn **`7` luồng `tiered_clear_path_dol`** (`X2, X7, X10, X11, B2, B4, B6`) dùng `select_tiered_clear_path_dol_target` (đệm `spread + slippage + 0.11 × ATR`, chặn tường `< 0.85R`, cổng độc lập `R:R >= 1.22R`, trần `1.90R`).
3. **Điều phối Không Nuốt Lệnh:** Nếu cả hai luồng cùng nổ trên một cây nến, `L2 >= 3.4đ` được ưu tiên trước `L1`; nếu ứng viên đầu bị Khiên Chống Bẫy từ chối, hệ thống tự động xét ứng viên còn lại ngay trên cây nến đó.

### 3.2 Quy tắc Quản trị Vốn, Rủi ro & Vòng đời Vị thế (`app/configs/risk_profiles.py`)

| Cơ chế Bảo vệ | Quy tắc Nghiệp vụ Chuẩn Hóa |
| :--- | :--- |
| **Định cỡ Vị thế Động (`Dynamic Sizing`)** | Rủi ro chuẩn **`2%` Equity / lệnh**; khối lượng Lot tự co giãn chính xác theo khoảng cách SL thực tế và tỷ giá quy đổi tài khoản Cent/USD. |
| **Độc lập Tuyệt đối 34 Luồng & Lệnh `Manual`** | **Mỗi luồng chỉ được `1` lệnh mở**; toàn bộ 34 luồng **hoàn toàn độc lập** với nhau và **độc lập 100% với lệnh mở tay `Manual`** (lệnh `Manual` không chặn bất kỳ luồng Auto nào mở lệnh và ngược lại; không có trần tổng danh mục, không khóa chống nhồi hay cooldown chéo giữa các luồng). `XAU/BTC/USTEC/USOIL` có ngắt mạch ngày UTC riêng từng luồng khi lỗ đã chốt của chính luồng đó chạm `-3.0R`. |
| **Tự Quản lý Lệnh Mở Tay (`Manual`)** | Mặc định `PROTECT_MANUAL_POSITIONS=false`: bot chỉ đồng bộ hiển thị lệnh mở tay trên MT5 (`magic=0` / `SMC_manual`) và **tuyệt đối không tự ý gắn/sửa SL/TP, BE, Partial hay Trailing** lên lệnh tay (luồng nào chỉ quản lý đúng ticket của luồng đó). Chỉ khi chủ động bật `PROTECT_MANUAL_POSITIONS=true` trong `.env` bot mới hỗ trợ bảo vệ lệnh tay. |
| **Khóa Hòa vốn Tự động (`Auto Break-Even`)** | Khi lãi nổi đạt **`+1.2R`**, tự động dời SL về `Entry ± be_offset` bù đủ spread và phí. |
| **Chốt lời `50%` & Nuôi Sóng `Runner` 3 Nấc** | Khi giá đạt **`>= 85%` quãng TP**: chốt trước **`50%` khối lượng** đút túi lãi; nếu xung lực theo **`trigger_tf` thực tế của từng luồng** mạnh *(chỉ fallback `15min` cho lệnh `manual` hoặc khi `< 14` nến)* thì nới TP tối đa `3` nấc, nếu xung lực yếu thì khóa lãi phòng thủ tại **`38%` quãng TP (`~ +0.68R`)**. |
| **Khiên Tin Đỏ Kép (`News & Pre-News Shield`)** | Khóa mở lệnh mới trước `20 phút` đến sau `25–45 phút` quanh tin Tier-1 (`Fed, BoE, ECB, BoJ`); đồng thời mọi lệnh Auto đang lãi `>= +0.35R` được kéo SL về Hòa vốn ngay trước giờ ra tin. |
| **Ngắt mạch & Trần Lỗ Phiên** *(⚠️ `Circuit Breaker` và `Session Loss Limit` đang TẠM BYPASS, chưa chặn lệnh; chỉ còn ngắt mạch ngày -3R riêng từng luồng ở `XAU/BTC/USTEC/USOIL`)* | **Circuit Breaker:** Thua `2` lệnh liên tiếp trên một mã ➔ tạm nghỉ `120 phút` trên mã đó.<br>**Session Loss Limit:** Lỗ chạm **`8%` Equity** tính từ mốc đầu phiên (`00:00, 07:00, 14:00, 19:00 GMT+7`) ➔ khóa mở lệnh mới đến phiên kế tiếp. |

---

## 4. CHU TRÌNH VẬN HÀNH TỰ ĐỘNG HÓA 3 TẦNG

1. **Tầng 1 — Tự động mỗi giờ ngay sau đóng nến `1H` (`XX:00:05 UTC` trong `app/main.py`):** Quét lịch Tin Đỏ quốc tế (`48–60h` tới) và tái tạo Bản đồ Key Liquidity chuyên biệt 7 mã (`data/daily_liquidity_map.json`, hot-reload `0ms`).
2. **Tầng 2 — Hàng ngày (`04:00 GMT+7`):** Chạy Pipeline tự tinh chỉnh cuốn chiếu `14/28 ngày` (`scripts/tuning_run.py --days 14 --no-purge`, kèm làm mới hệ số biên SL/TP động `Rolling ATR_15m 25d`), chạy Kiểm toán Parity `Backtest ↔ Live/Paper` 24h (`tools/parity_drift_audit.py`) trước khi áp dụng tham số vượt qua đồng thời **`7/7` cổng thống kê cứng + Chặn `CREEPING_SL_ALERT` + Holdout OOS 30% + Cooldown 3 ngày**, và chấm điểm Cổng chuyển đổi `Paper ⇄ Live` 30 ngày (`scripts/daily_flow_promotion_audit.py`, `100% Read-Only`).
3. **Tầng 3 — Hàng tháng (`09:00 GMT+7` ngày `01`):** Kiểm toán sức khỏe chiến lược 30 ngày (`scripts/monthly_strategy_audit.py`) để đánh giá hiệu quả từng luồng, từng khiên bảo vệ, xử lý/cập nhật các hạng mục đã qua kiểm chứng Backtest-first và báo cáo vấn đề tồn đọng.

---

## 5. TIÊU CHÍ NGHIỆM THU HỆ THỐNG (ACCEPTANCE CRITERIA)

- [x] **AC-1:** Cô lập trạng thái hoàn toàn giữa 7 mã / 34 luồng trong `SMCAutoManager` & `ExperimentalFlowManager`; không có rò rỉ setup hoặc xung đột luồng dữ liệu chéo.
- [x] **AC-2:** Mọi tín hiệu đều được xác nhận trên **nến đã đóng hoàn tất** (`0%` look-ahead bias) và vượt qua toàn bộ 6 tầng cổng lọc trước khi phát lệnh.
- [x] **AC-3:** Bảo đảm mỗi luồng chỉ giữ tối đa `1` vị thế, các luồng độc lập hoàn toàn (không trần tổng danh mục; tôn trọng vị thế `Manual`), kẹp chặt SL/TP trong biên an toàn của `SymbolRiskProfile`.
- [x] **AC-4:** Hỗ trợ chỉnh sửa, ghim mốc thủ công (`📌`) và khóa tin khẩn cấp 1-click ngay trên giao diện Quản lý Plan mà không bị ghi đè khi chạy tự động đầu phiên.
- [x] **AC-5:** Toàn bộ thông số Chiến lược, Plan, Rủi ro và Lịch Vĩ mô đọc từ nguồn chuẩn duy nhất `app/configs/`, kiểm chứng qua bộ Unit Test toàn diện phủ kín mọi trường hợp biên đạt `100% PASS`.

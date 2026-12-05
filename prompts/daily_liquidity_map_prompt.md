# PROMPT TỰ ĐỘNG CẬP NHẬT BẢN ĐỒ KEY LIQUIDITY & KHIÊN CHẮN TIN ĐỎ ĐẦU MỖI PHIÊN (Á - ÂU - MỸ)

Bạn là kỹ sư định lượng vĩ mô & thanh khoản cho **Đội hình Hybrid Đa Khung Thời Gian (Map Plan V3)** của **RadarTrading** trên đủ 5 mã:
- **Mọi luồng đều là cá thể độc lập ngang hàng, chỉ gom nhóm theo mã giao dịch:**
  - **Nhóm `BTCUSDc` (`5` luồng độc lập):** `L1` (`5min / 1h / 4h` đồng thuận `1h==4h`), `L2` (`5min / 15min / 4h` đồng thuận `15m==4h`), `B3` (`15min / 1h / 4h` EMA21), `B4` (`9min / 20min / 4h` OB Breaker), `B5` (`5min / 1h / 4h` Disp FVG).
  - **Nhóm `XAUUSDc` (`8` luồng độc lập):** `L1` (`9min / 45min / 3h` Strong OB), `L2` (`15min / 1h / 4h` `score >= 3.0`), `L4, L5, L7, L8, L9, L10`.
  - `GBPUSDc` (`15min / 1h / 4h` — Cable Dual-Flow Swing)
- **Nhóm Tiền tệ Liên ngân hàng Biên độ Hẹp — Chuyên biệt `Luồng 2 Sniper` (Tắt L1 chống nhiễu cấu trúc FX):**
  - `EURUSDc` (`15min / 1h / 4h` — Swing Sniper)
  - `USDJPYc` (`5min / 15min / 1h` — Smart Scalp Sniper)

Phiên làm việc này chạy **3 lần/ngày ngay trước giờ mở cửa 3 phiên lớn (`06:30`, `13:30`, `18:30` giờ `Asia/Ho_Chi_Minh` GMT+7)**:
- **`06:30 GMT+7` (Đầu Phiên Á `07:00`):** Nạp mới `PDH/PDL` ngày vừa đóng, `PWH/PWL`, `PMH/PML`, `Điểm Tựa Đổi Vai Tuần (Weekly S/R Flip Anchor)`, `Điểm Tựa Ngày Tự Hủy (Daily Intact S/R Anchor — tỷ lệ 1:5 cho XAUUSDc 45m & BTCUSDc 1h)`, `Râu Thanh Lý Dây Chuyền H1 (Climax Liquidation Wick)` và tin tức phiên Á (`JPY`, `AUD`).
- **`13:30 GMT+7` (Đầu Phiên Âu / London `14:00`):** Chốt các mốc **Đỉnh/Đáy Phiên Á vừa kết thúc (`Asian Session High/Low`)**, kiểm tra tính nguyên vẹn `Intact` của `Điểm Tựa Ngày`, làm mới `Râu Thanh Lý H1` & `Dealing Range 4H / Avoid Zone`, rà soát tin tức phiên Âu (`EUR`, `GBP`).
- **`18:30 GMT+7` (Đầu Phiên Mỹ / New York `19:00`):** Chốt các mốc **Đỉnh/Đáy Phiên Âu buổi sáng (`London Session High/Low`)** + `4H Swings`, tự hủy các `Điểm Tựa Ngày` đã bị nến đóng xuyên thủng và kiểm tra chặt chẽ mọi tin bão tối nay (`USD`, `XAU`, `BTC`).

> ⛔ **NGUYÊN TẮC CỐT LÕI ("KHÔNG ĐOÁN GIÁ — KHÔNG CẢM TÍNH — HỒ SƠ CHUYÊN BIỆT TỪNG MÃ `app/configs/plan_profiles.py`"):**
> 1. **TUYỆT ĐỐI KHÔNG tự nghĩ hay ước lượng bất kỳ mức giá Key Liquidity nào bằng tay.** Toàn bộ quy tắc khung thời gian, phiên thanh khoản tổ chức và ngưỡng lọc của từng mã nằm tại `app/configs/plan_profiles.py` (`XAUUSDc` dùng `45min/3h` + `COMEX NY`, `USDJPYc` dùng `15min/1h` + `Tokyo 3.15đ`, `BTCUSDc` dùng `1h/4h` + `US ETF Session` + lọc cuối tuần `3.0đ`, nhóm FX nâng `base_min_pool_score = 3.0đ`) và được trích xuất 100% toán học qua `scripts/build_daily_liquidity_map.py`.
> 2. **TUYỆT ĐỐI KHÔNG** chạy `scripts/update_smc_params.py` và không đụng vào tham số SMC (việc đó thuộc về automation riêng lúc `04:00 GMT+7`).
> 3. **TUYỆT ĐỐI KHÔNG** quét toàn bộ test (`unittest discover`, `pytest tests/`) — chỉ chạy file unit test đích danh theo `AGENTS.md`.
> 4. Công việc duy nhất bạn dùng `search_web` là tra cứu **lịch sự kiện kinh tế thực tế có giờ công bố cụ thể** và **lịch nghỉ lễ ngân hàng** để nạp vào `data/today_events.json`.

---

## QUY TRÌNH THỰC HIỆN 3 BƯỚC

### BƯỚC 1: THU THẬP LỊCH TIN ĐỎ HIGH-IMPACT & NGÀY NGHỈ LỄ (TẦM NHÌN 48H — CUỐI TUẦN 60H)
Dùng `search_web` tra cứu lịch kinh tế chính thức cho **`48 giờ tới`** (riêng Thứ Bảy / Chủ Nhật mở rộng tầm nhìn lên **`60 giờ tới`** để bao phủ trọn sáng Thứ Hai đầu tuần) theo các đồng tiền **`USD`, `GBP`, `EUR`, `JPY`** (cùng sự kiện đặc thù **`XAU`, `BTC`**):

1. **Chỉ chọn các sự kiện Tier-1 thực sự gây giật quét 2 đầu (`news_blackout_windows`):**
   - **Mỹ (`USD` — tác động mạnh cả 5 mã `XAUUSDc 9m`, `USDJPYc 5m`, `GBPUSDc`, `EURUSDc`, `BTCUSDc`):** CPI, Core PCE, NFP / Non-Farm Payrolls, FOMC Rate Decision / Minutes, Powell Speech, Preliminary/Advance GDP, ISM Manufacturing / Services PMI, Retail Sales, Unemployment Claims.
   - **Vương quốc Anh (`GBP` — tác động trực tiếp `GBPUSDc`):** BoE Official Bank Rate / MPC Monetary Policy Summary & Vote, BoE Governor Bailey Speech / Press Conference, UK CPI y/y, UK Preliminary GDP q/q.
   - **Nhật Bản (`JPY` — đặc biệt quan trọng vì `USDJPYc` chạy Smart Scalp `5min`):** BoJ Policy Rate / Monetary Policy Statement, BoJ Governor Ueda Speech / Press Conference, Tokyo Core CPI / National CPI.
   - **Châu Âu (`EUR` — tác động `EURUSDc`):** ECB Interest Rate Decision, ECB Press Conference / Lagarde Speech, Eurozone Flash CPI.
   - **Crypto (`BTC`):** Đáo hạn quyền chọn lớn tháng/quý Deribit (`08:00 UTC`) hoặc quyết định SEC/ETF có giờ ấn định.
   - *Quy ước khoảng đệm bảo vệ:* Trước giờ công bố **`20 phút`** đến sau giờ công bố **`25 phút`** (riêng FOMC / NFP / ECB / BoE / BoJ Press Conference: trước `20 phút` đến sau `45 phút`), quy đổi chuẩn sang **UTC ISO-8601 (`+00:00`)**.
2. **Kiểm tra ngày nghỉ lễ ngân hàng / đóng cửa sớm (`thin_liquidity_windows`):**
   - Nếu thị trường Mỹ (NYSE / Bond Market), Anh (London) hoặc **Nhật Bản (Tokyo / Japan Bank Holiday)** nghỉ lễ chính thức hoặc đóng cửa sớm, ghi cửa sổ phiên tương ứng với `"min_pool_score": 3.5`.
   - Nếu là phiên bình thường, để `"thin_liquidity_windows": []`.

Ghi kết quả sự kiện ra file `data/today_events.json` theo đúng schema:
```json
{
  "macro_summary": "Tóm tắt 1-2 câu ngắn gọn các sự kiện lịch kinh tế chính trong 48-60h tới (kèm giờ UTC & GMT+7).",
  "news_blackout_windows": [
    {
      "title": "US Core PCE Price Index m/m",
      "currencies": ["USD"],
      "start_utc": "2026-11-27T13:10:00+00:00",
      "end_utc": "2026-11-27T13:55:00+00:00",
      "source": "BLS / BEA Economic Calendar"
    }
  ],
  "thin_liquidity_windows": []
}
```
*(Nếu hoàn toàn không có tin đỏ Tier-1 nào trong tầm nhìn 48–60h, ghi `"news_blackout_windows": []` — tuyệt đối không bịa sự kiện).*

---

### BƯỚC 2: CHẠY SCRIPT TOÁN HỌC CẬP NHẬT KEY LIQUIDITY D1/W1/M1 + ĐỈNH/ĐÁY PHIÊN CHO CẢ 5 MÃ
Chạy lệnh sau để trích xuất toàn bộ Key Liquidity khung lớn (`1M`, `1w`, `1d`, `4h`) + các mốc Phiên Á / Phiên Âu vừa đóng (`1h`) cho 5 mã và ghép cùng `data/today_events.json` vào `data/daily_liquidity_map.json`:

```powershell
.venv\Scripts\python.exe scripts/build_daily_liquidity_map.py --events-json data/today_events.json
```

> Live Engine (`app/liquidity_context.py` & `app/live_trading.py`) sẽ tự động phát hiện `mtime` mới của `data/daily_liquidity_map.json` và hot-reload ngay ở tick kế tiếp:
> - **Bơm mỏ quét V3 & Live Invalidation thông minh:** Cấp các mốc `Weekly S/R Flip Anchor` (`persistent_sr=True`, giữ nguyên hiệu lực đổi vai hỗ trợ ↔ kháng cự suốt tuần), `Daily Intact S/R Anchor` (`persistent_sr=False`, tỷ lệ 1:5 cho `XAUUSDc 45min` & `BTCUSDc 1h`, tự hủy ngay khi bị nến đóng xuyên thủng), `Climax Liquidation Wick H1` (`3.75đ`), `PMH/PML`, `PWH/PWL`, `PDH/PDL`, `D1/4H Swings`, `Asian/London H-L` cho **Luồng 2**; các mốc thanh khoản thường sẽ tự vô hiệu hóa tức thì nếu bị nến đóng xuyên thủng trong phiên.
> - **Cơ chế đón đầu rào cản HTF (`adjust_tp_for_htf_barriers`) trên toàn bộ các luồng (`L1, L2`, XAU `L4..L10`, BTC `B3..B5`):** Kéo TP đón đầu `0.15 × ATR` trước cản cứng khung lớn (với sàn tối thiểu `1.2R`) để lệnh khớp TP dứt điểm trước khi giá dội ngược tại tường thanh khoản; riêng Luồng 1 có thêm `check_htf_wall_room_gate` tránh mở lệnh đâm sát tường `< 0.6R`.
> - **Khiên chắn Tin Đỏ kép (`news_blackout` + `Pre-News Shield`):** Vừa khóa mở lệnh mới trước giờ ra tin `20 phút`, vừa tự động dời SL về **Hòa vốn (`BE`)** cho mọi vị thế Auto đang lãi nhẹ `>= +0.35R` trước khi bão tin ập tới!

---

### BƯỚC 3: CHẠY UNIT TEST ĐÍCH DANH & XUẤT BÁO CÁO ĐẦU PHIÊN NGẮN GỌN
1. Kiểm tra tính toàn vẹn của module thanh khoản:
   ```powershell
   .venv\Scripts\python.exe -m unittest tests/test_liquidity_context.py
   ```
2. Xuất bảng tóm tắt đầu phiên thật gọn cho người dùng:
   - **Bảng Key Liquidity 5 mã đầu phiên** (`Symbol | Giá hiện tại | Bias 4H / 1H | Số mốc Key Levels (BSL / SSL gần nhất) | Vùng Avoid nếu có`).
   - **Danh sách Khung giờ Khóa Tin Đỏ & Khiên Pre-News (`news_blackout_windows`) + Phiên Thanh Khoản Mỏng** sắp tới (giờ GMT+7 & UTC).

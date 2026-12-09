# PROMPT TỰ ĐỘNG CẬP NHẬT BẢN ĐỒ KEY LIQUIDITY & KHIÊN CHẮN TIN ĐỎ ĐẦU MỖI PHIÊN (Á - ÂU - MỸ)

Bạn là kỹ sư định lượng vĩ mô & thanh khoản vận hành **Bản đồ Kế hoạch Thanh khoản Đa Khung (Map Plan V3)** cho toàn bộ **21 cá thể luồng độc lập ngang hàng trên 7 mã (`LIVE_SYMBOLS`)** của hệ thống **RadarTrading**.

## Nguồn sự thật & Phân vai 21 luồng trên 7 mã (đọc theo cấu hình hiện hành)

- **Nguồn cấu hình chuẩn:** `app/configs/symbol_profiles.py` (`LIVE_SYMBOLS`), `app/configs/plan_profiles.py` (+ `configs/symbol_plan_overrides.json` nếu có), `app/configs/macro_calendar_config.py`, và cấu hình 13 luồng chuyên biệt trong SQLite `data/paper_trading.sqlite3` (`experimental_flow_configs`, fallback `configs/*.json`). Nếu roster hoặc thông số override thay đổi trong code/DB, luôn ưu tiên nguồn cấu hình thực tế.
- **Đội hình 21 luồng độc lập theo 7 mã & cơ chế thụ hưởng Bản đồ Thanh khoản:**
  1. **Nhóm `BTCUSDc` (`8` luồng độc lập — Crypto `24/7`, Plan gốc `1h / 4h` + `US ETF Session 13:00–21:00 UTC`):**
     - **Luồng săn mỏ Bản đồ SFP & Phá mỏ / S/R Flip:** `B2` (`5min / 15min / 4h` SFP đồng thuận `15m==4h` — nạp trực tiếp `external_pools`, `base_min_pool_score = 2.50`, Thứ Bảy–Chủ Nhật `3.00`), **`B8`** (`15min / 1h / 4h` Liquidity Breakout `>= 2.75đ`, bỏ `HTF Swing`, Paper), **`B9`** (`5min / 15min / 1h` Broken Liquidity S/R Flip Retest `>= 2.90đ`, `15m==1h`, Paper).
     - **Các luồng cấu trúc / xu hướng / đảo chiều (thụ hưởng cản chốt lời HTF & bảo vệ vị thế Live):** `B1` (`5min / 1h / 4h` OB+FVG `1h==4h`, có thêm `check_htf_wall_room_gate`), `B3` (`15min / 1h / 4h` EMA21 Pullback), `B4` (`9min / 20min / 4h` OB Breaker), `B6` (`15min / 1h ngược 4h` V-Reversal Breakout), `B7` (`15min / 1h / 4h` Intact Swing-Sweep + Wilder RSI Div cục bộ trên `15min`).
  2. **Nhóm `XAUUSDc` (`7` luồng độc lập — Vàng, Plan gốc `45min / 3h` + `COMEX NY Session 13:00–21:00 UTC`):**
     - **2 luồng săn mỏ Bản đồ SFP (cùng ép sàn `min_pool_score >= 3.00` & `exclude_htf_swing=True` — chỉ bắt mốc cứng Map / Session / Anchor / Climax / EQH, chạy xuyên 3 phiên Á–Âu–Mỹ):**
       - `L2` (`15min / 1h / 4h` — Key Liquidity SFP Swing)
       - `L8` (`3min / 9min / 45min` — Key Liquidity SFP Scalp, SL `[12..25]` / TP `[15..32.5]` co giãn động theo `Rolling ATR_15m`)
     - **2 luồng bắt cú thủng mốc thanh khoản cứng (`min_pool_score >= 3.00`, `exclude_htf_swing=True`, `check_htf_wall_room_gate`, Âu–Mỹ `06–20 UTC`, Paper):**
       - `X2` (`5min / 15min / 1h` — Liquidity Acceptance Breakout `15m==1h`)
       - `X3` (`15min / 1h / 4h` — Broken Liquidity S/R Flip Retest)
     - **3 luồng cấu trúc / xu hướng / phá biên (hoạt động cửa sổ Âu–Mỹ `06:00–20:00 UTC` / `13:00–03:00 VN`, thụ hưởng cản chốt lời HTF & Pre-News Shield):**
       - Khung bản địa `9min / 45min / 3h`: **`X1`** (Composite Institutional POI gộp `Strong OB + OB Breaker + Aligned IFVG + Aligned Displacement FVG`, có `check_htf_wall_room_gate`).
       - Khung Swing `15min / 1h / 4h`: `L9` (Trend EMA21 Pullback Aligned), `L10` (Range Breakout-20 Aligned).
  3. **Nhóm `GBPUSDc` (`2` luồng độc lập — Cable High-Beta Dual-Flow `15min / 1h / 4h`, Plan `1h / 4h`):**
     - `L1` (Strong OB + `check_htf_wall_room_gate`) và `L2` (Key Liquidity SFP, `base_min_pool_score = 2.50`, tắt `Điểm Tựa Ngày` chống nhiễu nội biên FX, ưu tiên `London Session 3.10đ` + `NY Session 3.05đ`).
  4. **Nhóm `EURUSDc` (`1` luồng độc lập — Fiber Interbank `Luồng 2 Sniper` `15min / 1h / 4h`, tắt `L1`):**
     - `L2` (Key Liquidity SFP, `base_min_pool_score = 2.50`, tắt `Điểm Tựa Ngày`, ưu tiên `London Session 3.10đ` + `NY Session 3.05đ`).
  5. **Nhóm `USDJPYc` (`1` luồng độc lập — Yen Smart Scalp `J1 Strong OB Aligned` `5min / 15min / 1h`, đã bỏ `L2`):**
     - `J1` (`5min / 15min / 1h`, đồng thuận `15m==1h`, `RR=1.5`, `SL [0.14..0.28] / TP [0.20..0.45]`). Tuy đã tắt `L2 SFP`, Bản đồ Plan của `USDJPYc` (`1h` Swings, Dealing Range `1h / 15min`, `Tokyo Session 3.15đ`, `NY Session 3.10đ`) vẫn phục vụ trực tiếp cho `JPY J1` qua cổng tường Tháng `PMH/PML`, co TP đón đầu cản cứng HTF, khóa Tin Đỏ `JPY/USD` và `Pre-News Shield`.
  6. **Nhóm `USTECc` (`1` luồng độc lập — Nasdaq 100 Scalp `T1 Swing-Sweep RSI Div`, tắt `L1/L2`):**
     - `T1` (`5min / 15min / 1h`, khóa phiên `06:00–13:00 UTC`, `RR=1.6`, `SL [38..130] / TP [60..240]`). Bản đồ Plan (`1h` Swings, Dealing Range `1h / 15min`, `NYSE Cash Session 3.20đ`) cấp cản chốt lời HTF & Khiên Tin Đỏ `USD` (`Pre-News Shield`).
  7. **Nhóm `USOILc` (`1` luồng độc lập — WTI Crude Oil Scalp `U1 V-Reversal Breakout`, tắt `L1/L2`):**
     - `U1` (`5min / 15min / 1h`, khóa phiên NYMEX `13:00–20:00 UTC`, `RR=1.6`, `SL [0.26..0.85] / TP [0.42..1.50]`). Bản đồ Plan (`1h` Swings, Dealing Range `1h / 15min`, `NYMEX Session 3.20đ`) cấp cản chốt lời HTF & Khiên Tin Đỏ `USD` + `Crude Oil Inventories` (`Pre-News Shield`).

---

## LỊCH TRỰC 3 CA ĐẦU PHIÊN (`06:30`, `13:30`, `18:30` GIỜ `Asia/Ho_Chi_Minh` GMT+7)

- **`06:30 GMT+7` (Đầu Phiên Á / Tokyo `07:00` — mở màn cho `JPY J1 5m`, `XAU L2/L8`, `BTC B1..B4, B6, B7 24/7`):**
  Nạp mới `PDH/PDL` ngày vừa đóng, `PWH/PWL`, `PMH/PML`, chốt các mốc **Đỉnh/Đáy Phiên Mỹ vừa khép lại (`US ETF Session` `3.20đ` cho `BTC`, `COMEX NY Session` `3.10đ` cho `XAU`, `NY Session` `3.05–3.10đ` cho `GBP/EUR/JPY`)**, cập nhật `Điểm Tựa Đổi Vai Tuần (Weekly S/R Flip Anchor)`, `Điểm Tựa Ngày Tự Hủy (Daily Intact S/R Anchor — XAUUSDc 45min & BTCUSDc 1h)`, `Râu Thanh Lý Dây Chuyền (Climax Wick)` và rà soát lịch tin phiên Á (`JPY`, đặc biệt nhạy cảm với `USDJPYc 5min`).
- **`13:30 GMT+7` (Đầu Phiên Âu / London `14:00` — ngay khi nhóm Âu–Mỹ `13:00 VN` của `XAU X1, L9, L10` & `USTEC T1` vừa nhập cuộc & chuẩn bị cho `GBP L1/L2`, `EUR L2`):**
  Chốt **Đỉnh/Đáy Phiên Á vừa kết thúc (`Asian Session High/Low`, `00:00–07:00 UTC`)**, kiểm tra tính nguyên vẹn `Intact` của `Điểm Tựa Ngày`, làm mới `Mid-TF Swings`, `Dealing Range / Avoid Zone` & `regime_volatility` (`Rolling Median ATR_15m` 25 ngày) theo đúng bộ khung gốc từng mã (`3h/45min` cho `XAU`, `1h/15min` cho `JPY/USTEC/USOIL`, `4h/1h` cho `BTC/GBP/EUR`), rà soát tin tức & ngày nghỉ lễ phiên Âu (`EUR`, `GBP`).
- **`18:30 GMT+7` (Đầu Phiên Mỹ / COMEX / Spot ETF / NYMEX `19:00–20:00` — cao điểm thanh khoản của toàn bộ 21 luồng):**
  Chốt **Đỉnh/Đáy Phiên Âu buổi sáng (`London Session High/Low`, `07:00–12:00 UTC`)** + `Mid-TF Swings` (`3h / 1h / 4h`), tự hủy mọi `Điểm Tựa Ngày` hoặc mốc thanh khoản thường đã bị nến đóng xuyên thủng, kiểm tra chặt chẽ mọi tin bão tối Mỹ (`USD`, `XAU`, `BTC`).

> ⛔ **NGUYÊN TẮC KỶ LUẬT CỐT LÕI ("KHÔNG ĐOÁN GIÁ — KHÔNG CẢM TÍNH — TÔN TRỌNG HỒ SƠ TỪNG MÃ"):**
> 1. **TUYỆT ĐỐI KHÔNG tự nghĩ, ước lượng hay sửa tay mức giá Key Liquidity trong `data/daily_liquidity_map.json`.** Toàn bộ mốc giá, khung thời gian bản địa và ngưỡng lọc được trích xuất 100% toán học qua `scripts/build_daily_liquidity_map.py` dựa trên `app/configs/plan_profiles.py` (kèm cơ chế `merge_preserving_manual_plan` bảo toàn 100% các mốc ghim thủ công `📌 manual=True` trên Web UI).
> 2. **TUYỆT ĐỐI KHÔNG** gọi `scripts/update_smc_params.py`, không sửa `app/configs/*`, `configs/*.json` hay tham số SMC (thuộc phạm vi riêng của routine Tuning `04:00 GMT+7` và Audit tháng).
> 3. **TUYỆT ĐỐI KHÔNG** quét toàn bộ test (`unittest discover`, `pytest tests/`) — chỉ chạy duy nhất file unit test đích danh theo `AGENTS.md`.
> 4. Công việc duy nhất dùng `search_web` là tra cứu **lịch sự kiện kinh tế thực tế có giờ công bố cụ thể** và **lịch nghỉ lễ ngân hàng** để ghi vào `data/today_events.json`.

---

## QUY TRÌNH THỰC HIỆN (ĐỌC BỐI CẢNH + 3 BƯỚC)

### BƯỚC 0: ĐỌC BỘ NHỚ XUYÊN PHIÊN (`data/routine_context_state.json`)
Đọc nhanh file `data/routine_context_state.json` (nếu đã tồn tại) để nắm ngay bối cảnh vận hành thực tế của 21 luồng từ các ca trước:
- `liquidity_and_macro_memory.recent_completed_blackouts_24h`: các tin đỏ vừa công bố trong 24h qua (tránh đưa nhầm tin đã qua vào lịch khóa mới, đồng thời nắm dư chấn thanh khoản ca trước).
- `flow_modes` & `rolling_7d_health`: kiểm tra chế độ thực tế (`LIVE / PAPER / OFF`) của từng luồng trong 21 luồng, luồng nào đang chuỗi thua (`losing_streak_flows`), và các cổng chặn nhiều nhất 24h (`top_blocked_gates_24h`).
- `audit_memory.active_regime_flags`: cờ chế độ biến động (`REGIME_ATR_DRIFT`, `PROMOTE_TO_LIVE`, `DEMOTE_TO_PAPER`, v.v.) để lưu ý ngắn gọn khi báo cáo đầu phiên.

---

### BƯỚC 1: THU THẬP LỊCH TIN ĐỎ HIGH-IMPACT & NGÀY NGHỈ LỄ (TẦM NHÌN 48H — CUỐI TUẦN 60H)
Dùng `search_web` tra cứu lịch kinh tế chính thức cho **`48 giờ tới`** (riêng Thứ Bảy / Chủ Nhật mở rộng tầm nhìn lên **`60 giờ tới`** để bao phủ trọn sáng Thứ Hai đầu tuần) theo các đồng tiền **`USD`, `GBP`, `EUR`, `JPY`** (cùng sự kiện đặc thù **`XAU`, `BTC`**):

1. **Chỉ chọn các sự kiện Tier-1 thực sự gây giật quét 2 đầu (`news_blackout_windows`):**
   - **Mỹ (`USD` — tác động trực tiếp cả 7 mã `BTCUSDc`, `XAUUSDc`, `GBPUSDc`, `EURUSDc`, `USDJPYc`, `USTECc`, `USOILc`):** CPI, Core PCE / PCE Price Index, NFP / Non-Farm Payrolls & Unemployment Rate, FOMC Rate Decision / Statement / Minutes, Fed Chair Powell Speech / Press Conference, Advance/Preliminary GDP, ISM Manufacturing / Services PMI, Retail Sales, JOLTS Job Openings, Unemployment Claims, **EIA Crude Oil Inventories** *(đặc biệt cho `USOILc` lúc `15:30 UTC` / `22:30 VN` Thứ Tư)*.
   - **Vương quốc Anh (`GBP` — tác động `GBPUSDc` L1 & L2):** BoE Official Bank Rate / MPC Monetary Policy Summary & Vote, BoE Governor Bailey Speech / Press Conference, UK CPI y/y, UK Preliminary GDP q/q, Claimant Count Change.
   - **Nhật Bản (`JPY` — đặc biệt quan trọng cho `JPY J1` khung `5min`):** BoJ Policy Rate / Monetary Policy Statement, BoJ Governor Ueda Speech / Press Conference, Tokyo Core CPI / National CPI.
   - **Châu Âu (`EUR` — tác động `EURUSDc L2`):** ECB Main Refinancing Rate / Monetary Policy Statement, ECB Press Conference / President Lagarde Speech, Eurozone Flash CPI.
   - **Crypto (`BTC` — tác động 6 luồng `BTCUSDc`):** Đáo hạn quyền chọn lớn tháng/quý Deribit (`08:00 UTC`) hoặc quyết định pháp lý SEC / Spot ETF có giờ công bố ấn định.
   - *Quy ước khoảng đệm bảo vệ (khớp `app/configs/macro_calendar_config.py`):* Trước giờ công bố **`20 phút`** đến sau giờ công bố **`25 phút`**; riêng các sự kiện siêu bão (**FOMC / Federal Funds Rate / NFP / Họp báo & Quyết định Lãi suất ECB, BoE, BoJ / Phát biểu Chủ tịch Powell, Bailey, Ueda, Lagarde**) kéo dài đuôi khóa sau tin lên **`45 phút`**. Quy đổi chuẩn sang **UTC ISO-8601 (`+00:00`)**.
2. **Kiểm tra ngày nghỉ lễ ngân hàng / đóng cửa sớm (`thin_liquidity_windows`):**
   - Nếu thị trường **Mỹ (`USD` — NYSE / Bond Market / COMEX; ghi `"currencies": ["USD", "XAU"]`)**, **Anh (`GBP` — London Bank Holiday)**, **Châu Âu (`EUR` — Frankfurt / TARGET2 / Major EU Bank Holiday)** hoặc **Nhật Bản (`JPY` — Tokyo Bank Holiday)** nghỉ lễ chính thức hoặc đóng cửa sớm, ghi cửa sổ phiên tương ứng với `"min_pool_score": 3.5`.
   - Nếu là ngày giao dịch bình thường, để `"thin_liquidity_windows": []`.

Ghi kết quả sự kiện ra file `data/today_events.json` theo đúng schema:
```json
{
  "macro_summary": "Tóm tắt 1-2 câu ngắn gọn các sự kiện lịch kinh tế & nghỉ lễ chính trong 48-60h tới (kèm giờ UTC & GMT+7).",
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

### BƯỚC 2: CHẠY SCRIPT TOÁN HỌC CẬP NHẬT BẢN ĐỒ KEY LIQUIDITY CHO ĐỦ 7 MÃ
Chạy lệnh sau để trích xuất toàn bộ Key Liquidity đa khung (`1M`, `1w`, `1d`, `4h/3h/1h`, `45min/20min/15min`) + các mốc Phiên Tổ chức (`Tokyo / London / COMEX NY / US Spot ETF / NYSE / NYMEX`) cho đủ 7 mã trong `LIVE_SYMBOLS` và hợp nhất thông minh (`Smart Merge`) cùng `data/today_events.json` vào `data/daily_liquidity_map.json`:

```powershell
.venv\Scripts\python.exe scripts/build_daily_liquidity_map.py --events-json data/today_events.json
```

Kiểm tra log in ra màn hình: cả 7 mã (`BTCUSDc`, `XAUUSDc`, `EURUSDc`, `USDJPYc`, `GBPUSDc`, `USTECc`, `USOILc`) đều phải xuất dòng `[✓]` với giá `price`, cặp Bias khung gốc và danh sách `key_levels > 0` (không có mã nào bị `missing_data`). Ngay sau khi lưu `data/daily_liquidity_map.json`, script sẽ tự động gửi thông báo Telegram nội dung Map Plan mới (Vĩ mô / Khiên Tin Đỏ + các mốc BSL/SSL & Avoid Zone của 7 mã) nếu nội dung có thay đổi.

> **Cơ chế Hot-Reload (`0ms` theo `mtime`) từ `data/daily_liquidity_map.json` vào 21 luồng trong Runtime:**
> - **Tầng 1 — Bơm mỏ quét V3, Phá mỏ / S/R Flip & Live Invalidation (`BTC B2/B8/B9`, `XAU L2/L8/X2/X3`, `GBP L2`, `EUR L2`):** Cấp các mốc `PMH/PML` (`3.4đ`), `PWH/PWL` (`3.2đ`), `PDH/PDL` (`3.0đ`), `D1 Swings & D1 OB/FVG Edge`, `Mid-TF Swings` (`3h` XAU, `1h` JPY/USTEC/USOIL, `4h` BTC/GBP/EUR), `Session H-L` (`Tokyo / London / COMEX NY / US ETF / NYSE / NYMEX`), `Weekly S/R Flip Anchor` (`persistent_sr=True`, giữ hiệu lực đổi vai suốt tuần), `Daily Intact S/R Anchor` (`persistent_sr=False`, bật cho `XAU 45min` & `BTC 1h`), `Climax Liquidation Wick` (`3.75đ` trên khung Setup gốc `45min / 15min / 1h`), kèm gom cụm hợp lưu `0.18× ATR` (tối đa `4.2đ`). Mọi mốc `persistent_sr=False` tự vô hiệu hóa tức thì ngay khi có nến đóng xuyên thủng trong phiên; tự nâng ngưỡng điểm khi lọt vào `avoid_zones` (`>= 3.05đ`), cuối tuần Crypto (`>= 3.00đ`) hoặc ngày nghỉ lễ `thin_liquidity_windows` (`>= 3.50đ`).
> - **Tầng 2 — Co TP đón đầu cản cứng HTF, Cổng tường Tháng (`PMH/PML`) & Biên SL/TP động (`regime_volatility`):** `adjust_tp_for_htf_barriers` tự động kéo TP đặt trước cản cứng đối diện (`PDH/PDL, PWH/PWL, PMH/PML, D1 High/Low`) `0.15× ATR_trig` (với sàn `>= 1.2R`) cho **tất cả 21 luồng**. Đồng thời `regime_volatility` (`Rolling Median ATR_15m` 25 ngày = `2,400` nến `15m`, deadband `±10%`) cấp hệ số `regime_scale` tự động co giãn biên SL/TP của cả 7 mã khi mặt bằng giá/biến động dịch chuyển lớn. Riêng 4 luồng `X1/L1/B1/J1` lõi (`< 0.6R`) và 4 luồng phá mỏ `X2/X3/B8/B9` (`< 0.8R`) có thêm `check_htf_wall_room_gate` chặn mở lệnh đâm sát tường Tháng `PMH/PML` (và `LiveMT5TradingService` chặn nới `Momentum TP` xuyên qua `PMH/PML`).
> - **Tầng 3 — Khiên chắn Tin Đỏ kép (`news_blackout` + `Pre-News Shield`):** `check_news_blackout` khóa mở vị thế mới trên **toàn bộ các luồng chạy LIVE MT5** (bao gồm cả luồng lõi lẫn 9 luồng chuyên biệt `XAU L8..L10`, `BTC B3, B4, B6, B7`, `USTEC T1`, `USOIL U1`) cùng `L1 Paper` quanh giờ tin Tier-1; đồng thời `check_pre_news_shield` bảo vệ **100% vị thế Auto đang mở trên LIVE MT5 của mọi luồng**, tự động dời SL về **Hòa vốn (`entry ± be_offset`)** ngay từ `20 phút` trước giờ ra tin nếu vị thế đang lãi nổi `>= +0.35R`.

---

### BƯỚC 3: CHẠY UNIT TEST ĐÍCH DANH & XUẤT BÁO CÁO ĐẦU PHIÊN NGẮN GỌN
1. Kiểm tra tính toàn vẹn của module thanh khoản (chỉ chạy đúng file test đích danh này):
   ```powershell
   .venv\Scripts\python.exe -m unittest tests/test_liquidity_context.py
   ```
2. Xuất bảng tóm tắt đầu phiên thật gọn, sát thực chiến cho người dùng:
   - **Bảng Bản đồ Key Liquidity 7 mã đầu phiên** (`Symbol | Đội hình Luồng Active | Giá hiện tại | Bias Macro / Setup gốc (4H/1H, XAU 3H/45m, JPY/USTEC/USOIL 1H/15m) | Min Score SFP hiệu lực | Số mốc Key Levels (BSL trên / SSL dưới gần nhất) | Vùng Avoid nếu có`).
   - **Lịch Khóa Tin Đỏ & Khiên Pre-News (`news_blackout_windows`) + Phiên Thanh Khoản Mỏng (`thin_liquidity_windows`)** trong 48–60h tới (hiển thị song song giờ `GMT+7` & `UTC`, nêu rõ nhóm mã/luồng chịu tác động), kèm 1–2 dòng ghi chú ngắn từ `data/routine_context_state.json` nếu có tin vừa công bố trong 24h qua, luồng đang chuỗi thua (`losing_streak_flows`) hoặc cờ cảnh báo `active_regime_flags`. *(Lưu ý: `build_daily_liquidity_map.py` đã tự động cập nhật lại `data/routine_context_state.json` ở cuối Bước 2).*

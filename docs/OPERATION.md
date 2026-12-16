# OPERATION - SỔ TAY VẬN HÀNH, QUẢN TRỊ PLAN & AUTOMATION 3 TẦNG (RUNBOOK)

> **Dự án:** RadarTrading — Hệ thống SMC Hybrid Đa Khung Thời Gian (`v3.2`).  
> **Mục tiêu:** Hướng dẫn cài đặt, cấu hình `.env` & `app/configs/`, vận hành **RadarTrading WebApp (`app/main.py`)**, quản trị Bản đồ Plan thời gian thực và quy trình tự động hóa 3 tầng.  
> **Tài liệu tham chiếu:** [BA.md](BA.md) | [ARCHITECTURE.md](ARCHITECTURE.md) | [SMC_CONCEPT.md](SMC_CONCEPT.md) | [OPTIMIZATION.md](OPTIMIZATION.md) | [AGENTS.md](../AGENTS.md)

---

## 1. CÀI ĐẶT MÔI TRƯỜNG & CẤU HÌNH HẠ TẦNG

### 1.1 Yêu cầu hệ thống
- **Hệ điều hành:** Windows 10 / 11 hoặc Windows Server (bắt buộc cho thư viện `MetaTrader5`).
- **Python:** `3.10+` (khuyến nghị `3.11+` trong `.venv`).
- **Terminal:** MetaTrader 5 đăng nhập tài khoản Exness Cent (`BTCUSDc`, `XAUUSDc`, `GBPUSDc`, `EURUSDc`, `USDJPYc`, `USTECc`, `USOILc`) hoặc tài khoản chuẩn USD.

### 1.2 Cài đặt môi trường ảo
```powershell
cd c:\Users\trung\Desktop\tradingAuto
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 1.3 Cấu hình tệp `.env` (Hạ tầng kết nối — đọc bởi [`app/config.py`](../app/config.py))
```ini
# 1. Kết nối MetaTrader 5 & Chế độ Giao dịch
DATA_PROVIDER=mt5
RETENTION_DAYS=90                   # Giữ đủ 90 ngày Parquet ticks cho Backtest True Live-Parity
LIVE_MAGIC_NUMBER=888999
PROTECT_MANUAL_POSITIONS=false      # Mặc định false: lệnh mở tay độc lập 100%, bot không đụng SL/TP/BE/Partial của lệnh tay
MT5_TERMINAL_PATH="C:\Program Files\MetaTrader 5\terminal64.exe"
MT5_LOGIN=123456789
MT5_PASSWORD="YourPassword"
MT5_SERVER="Exness-MT5Real"

# 2. Cảnh báo Telegram Đa Kênh Theo Mã
TELEGRAM_BOT_TOKEN="YOUR_BOT_TOKEN"
TELEGRAM_CHAT_ID="DEFAULT_CHAT_ID"
TELEGRAM_CHAT_ID_BTC=""
TELEGRAM_CHAT_ID_XAU=""
TELEGRAM_CHAT_ID_GBP=""
TELEGRAM_CHAT_ID_EUR=""
TELEGRAM_CHAT_ID_JPY=""
TELEGRAM_CHAT_ID_USTEC=""
TELEGRAM_CHAT_ID_USOIL=""

# 3. Khóa bảo mật REST Bridge API (tùy chọn khi gọi từ xa)
BRIDGE_API_KEY="optional-secret-for-remote-vps"
```

---

## 2. TÙY BIẾN HỒ SƠ TỪNG MÃ TRONG `app/configs/` & GHI ĐÈ NÓNG

Toàn bộ cấu hình nghiệp vụ nằm độc lập tại [`app/configs/`](../app/configs/) (xem chi tiết tại [`configs/README.md`](../configs/README.md)):
1. **Chỉnh sửa cấu hình chuẩn dài hạn:** Sửa trực tiếp hồ sơ từng mã tại [`symbol_profiles.py`](../app/configs/symbol_profiles.py), [`plan_profiles.py`](../app/configs/plan_profiles.py), [`risk_profiles.py`](../app/configs/risk_profiles.py), [`macro_calendar_config.py`](../app/configs/macro_calendar_config.py) hoặc [`strategy_constants.py`](../app/configs/strategy_constants.py).
2. **Ghi đè nóng thông số Plan không cần khởi động lại (`0ms Hot-Override`):**
   - Sao chép [`configs/symbol_plan_overrides.example.json`](../configs/symbol_plan_overrides.example.json) thành `configs/symbol_plan_overrides.json`.
   - Thay đổi bất kỳ trường nào (ví dụ `base_min_pool_score`, `avoid_zone_min_score`, `enable_daily_anchor`); Engine tự nhận diện `mtime` mới ngay ở tick kế tiếp.

---

## 3. KHỞI CHẠY HỆ THỐNG & QUẢN LÝ TRỰC QUAN TRÊN GIAO DIỆN WEB

### 3.1 Khởi chạy RadarTrading WebApp
```powershell
# Khởi động Web Server & Động cơ SMC tại http://127.0.0.1:8000
.\Launch_RadarTrading_Core.bat
# Hoặc chạy trực tiếp qua uvicorn:
.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

### 3.2 Quản lý Bản đồ Plan & Khiên Tin Đỏ Trực Tiếp Trên UI (`Tab Plan`)
Trên giao diện `http://127.0.0.1:8000` ➔ mở tab **`🗺️ Plan & Tin Đỏ`**:
- **Ghim mốc thủ công (`📌`):** Chọn `🎯 Điểm Tựa Vòng Lặp Tuần`, `🎯 Điểm Tựa Ngày (Quét 1 lần)` hoặc `📌 Cản Đơn` để thêm mốc ngay lập tức. Mọi mốc gắn `📌` và trạng thái bật/tắt đều được bảo toàn `100%` khi hệ thống tự tính lại đầu phiên.
- **Khóa Tin Đỏ Khẩn Cấp 1-Click:** Khóa ngay `30 phút / 60 phút / 2 giờ` theo nhóm tiền tệ (`ALL`, `USD & XAU`, `GBP`, `EUR`, `JPY`, `BTC`) — vừa chặn vào lệnh mới vừa kích hoạt `Pre-News Shield` kéo SL về Hòa vốn cho vị thế đang lãi `>= +0.35R`.
- **Nút `🔄 Tự tính lại Plan 7 mã`:** Quét lại lịch kinh tế quốc tế (`Fed / BoE / ECB / BoJ`) và trích xuất lại toàn bộ mốc toán học cho cả 7 mã trong vài giây.

---

### 3.1 Chế độ thực thi hiệu lực (`effective_mode`) — Paper / Live / Blocked theo từng luồng

Mỗi luồng có một trạng thái **hiệu lực** do server tính tập trung ([`app/execution_mode.py`](../app/execution_mode.py)), hiển thị trên tab, tiêu đề luồng, API (`effective_mode` + `effective_reason`) và log khởi động (`[EFFECTIVE MODE]`):

| `effective_mode` | Ý nghĩa |
| :--- | :--- |
| `OFF` | Luồng đang tắt/tạm dừng. Bật/tắt luồng KHÔNG đổi chế độ Paper/Live đã chọn. |
| `PAPER` | Luồng được cấu hình Paper: chạy mô phỏng độc lập, không gửi lệnh thật. |
| `LIVE` | Luồng được cấu hình Live **và** dịch vụ Live MT5 sẵn sàng (đọc được tài khoản): gửi lệnh thật. |
| `BLOCKED` | Luồng YÊU CẦU Live nhưng dịch vụ Live/MT5 chưa sẵn sàng. **Fail-closed:** không gửi lệnh, không âm thầm chạy Paper; kèm lý do. |

- **Nguồn quyết định:** `enabled` (bật/tắt) và chế độ từng luồng (`execution_mode: paper|live`; `X1/B1/G1/J1` qua `POST /api/paper/auto/l1-config`, `X5/E1` qua `POST /api/paper/auto/l2-config`, `X2..X4,X6..X8`/`B2..B7`/`G2`/`E2,E3`/`T1`/`O1,O2` qua `POST /api/paper/experimental-flows/{id}/config`). Cấu hình thiếu mặc định **Paper** (riêng các luồng có `live_mode=True` trong hồ sơ gốc khởi tạo Live nếu chưa bị ghi đè trong SQLite).
- **Cô lập SQLite 100% theo từng luồng/mã (`24` luồng, quy ước đồng nhất `data/<prefix>_<flow_id>_paper_trading.sqlite3`):**
  - `data/xau_x1..x8_paper_trading.sqlite3`: 8 luồng `XAUUSDc` (`X1..X8`).
  - `data/btc_b1..b7_paper_trading.sqlite3`: 7 luồng `BTCUSDc` (`B1..B7`).
  - `data/jpy_j1_paper_trading.sqlite3`, `data/gbp_g1..g2_paper_trading.sqlite3`, `data/eur_e1..e3_paper_trading.sqlite3`, `data/ustec_t1_paper_trading.sqlite3`, `data/usoil_o1..o2_paper_trading.sqlite3`: Paper cô lập của từng luồng Forex, Chỉ số & Dầu thô.
  - `data/paper_trading.sqlite3`: Lưu cấu hình SSOT cho cả 24 luồng (`paper_symbol_auto_state` cho 6 luồng lõi và `experimental_flow_configs` cho 18 luồng chuyên biệt, tự động hot-reload `5s` không cần restart sau khi chỉnh trên Web UI hoặc qua SQLite/CLI) và đối soát các vị thế thật từ MT5 (`LiveMT5TradingService`). Lệnh Paper không bao giờ ghi chung file với MT5 Live nên `sync_positions_with_mt5()` không bao giờ đóng nhầm lệnh Paper.
- **Không còn khóa `TRADING_MODE` cấp server:** Server luôn khởi tạo dịch vụ `LiveMT5TradingService` và tự kiểm tra/phục hồi kết nối MT5; khi người dùng bật **LIVE** cho bất kỳ luồng nào, backend gọi `ensure_ready()` kiểm tra tài khoản MT5 sẵn sàng (từ chối HTTP 409 nếu MT5 chưa kết nối). Nếu luồng đã lưu `LIVE` khi MT5 đang mất kết nối -> `BLOCKED` fail-closed (không rơi xuống Paper), trong khi mọi luồng cấu hình `Paper` vẫn chạy bình thường.
- **Backtest True Live-Parity** không bị ảnh hưởng (chỉ thay đổi định tuyến thực thi, không đổi tín hiệu/SL-TP/lifecycle).


## 4. LỊCH TRÌNH VẬN HÀNH TỰ ĐỘNG HÓA (AUTOMATION RUNBOOK)

| Thời Điểm | Tác Vụ Tự Động | Lệnh CLI & Prompt Chuẩn |
| :---: | :--- | :--- |
| **`XX:00:05 UTC` Hàng giờ (Nội tại Runtime)** | **In-Process Auto-Rebuild Map Plan 7 Mã & Lịch Tin Đỏ ForexFactory (`< 5s` sau đóng nến `1h`)** | Tự chạy ngầm trong `app/main.py` (`rebuild_all_symbols_plan_sync` + `econ_calendar.py`), mở khóa tức thì `PDH/PDL` (`00:00 UTC`), `Asian H/L` (`07:00 UTC`), `London H/L` (`12:00 UTC`), `NY/ETF H/L` (`21:00 UTC`), bảo toàn `today_events.json` & ghim `📌 manual=True`. |
| **`04:00 GMT+7` Hàng ngày** | **Làm Giàu Tin Đỏ `today_events.json` (`48–72h`), Kiểm Toán Parity `Backtest ↔ Live` 24h & Tinh Chỉnh Tham Số SMC (`7 Hard Gates`)** | `.venv\Scripts\python.exe scripts/tuning_run.py --days 14 --no-purge`<br>`.venv\Scripts\python.exe scripts/build_daily_liquidity_map.py --events-json data/today_events.json`<br>`.venv\Scripts\python.exe tools/parity_drift_audit.py --run-backtest --since-vn "YYYY-MM-DD 04:00"`<br>Prompt: [smc_param_tuning_prompt.md](../prompts/smc_param_tuning_prompt.md) |
| **`09:00 GMT+7` Ngày `01` hàng tháng** | **Kiểm Toán Sức Khỏe Chiến Lược 30 Ngày (Read-Only)** | `.venv\Scripts\python.exe scripts/monthly_strategy_audit.py --days 30`<br>Prompt: [monthly_strategy_audit_prompt.md](../prompts/monthly_strategy_audit_prompt.md) |

- **Bộ nhớ xuyên phiên & Nhật ký `No-Trade` 24 luồng:**
  - `data/tuning/live_journal.jsonl`: Ghi sự kiện `signal / blocked / filled` cho toàn bộ 24 cá thể luồng ngang hàng (`X1..X8`, `B1..B7`, `J1`, `G1..G2`, `E1..E3`, `T1`, `O1..O2`), phục vụ hậu kiểm lý do đứng ngoài / bị cổng chặn theo từng luồng.
  - `data/routine_context_state.json`: Bộ nhớ tóm tắt xuyên phiên do [`app/routine_state.py`](../app/routine_state.py) xuất nguyên tử sau mỗi lần chạy `build_daily_liquidity_map.py`, `tuning_report.py` / `update_smc_params.py` và `monthly_strategy_audit.py` — lưu chế độ `LIVE/PAPER/OFF` 24 luồng, sức khỏe 7 ngày, tin đỏ vừa ra trong 24h qua và các cờ `REGIME_ATR_DRIFT` / `PROMOTE_TO_LIVE` / `DEMOTE_TO_PAPER` (Mục 2B của báo cáo kiểm toán tháng).

### Lệnh CLI Cập Nhật Tham Số Riêng Từng Mã (Khi Đã Qua 7 Cổng Kiểm Định)
```powershell
# Ví dụ cập nhật tham số cho từng mã theo đúng bộ khung gốc trong SymbolStrategyProfile:
.venv\Scripts\python.exe scripts/update_smc_params.py --symbol BTCUSDc --trigger-tf 5min --setup-tf 1h --macro-tf 4h --displacement 0.80 --sl-buffer 0.95 --swing-left 3
.venv\Scripts\python.exe scripts/update_smc_params.py --symbol XAUUSDc --trigger-tf 5min --setup-tf 1h --macro-tf 4h --displacement 0.55 --sl-buffer 0.70 --swing-left 2
.venv\Scripts\python.exe scripts/update_smc_params.py --symbol GBPUSDc --trigger-tf 15min --setup-tf 1h --macro-tf 4h --displacement 0.50 --sl-buffer 0.80 --swing-left 2
.venv\Scripts\python.exe scripts/update_smc_params.py --symbol EURUSDc --trigger-tf 30min --setup-tf 1h --macro-tf 4h --max-penetration 1.00 --min-wick-ratio 1.20
.venv\Scripts\python.exe scripts/update_smc_params.py --symbol USDJPYc --trigger-tf 30min --setup-tf 1h --macro-tf 4h --displacement 0.50 --swing-left 2

# Chạy Backtest Continuous-History Live-Parity 1:1 (Tick bid/ask + toàn bộ Lifecycle Live trên lịch sử liên tục;
# không mô phỏng restart server hay đổi mode giữa chừng — runtime đã chặn đổi Paper/Live khi đang còn vị thế mở).
# Cuối output có thêm khối PORTFOLIO REPLAY: replay mọi luồng trên trạng thái chung (mỗi luồng 1 lệnh độc lập 100%, ngắt mạch ngày -3R riêng từng luồng,
# vốn dùng chung lãi kép 2%/lệnh): equity cuối, MaxDD, số lệnh mở đồng thời tối đa, tỷ lệ lệnh tick thật so với suy từ nến OHLC.
.venv\Scripts\python.exe -u scripts/backtest_live_parity.py --symbols XAUUSDc,BTCUSDc,GBPUSDc,EURUSDc,USDJPYc,USTECc,USOILc --flows X1,X2,X3,X4,X5,X6,X7,X8,B1,B2,B3,B4,B5,B6,B7,J1,G1,G2,E1,E2,E3,T1,O1,O2 --full --compare-db
```

---

## 5. XỬ LÝ SỰ CỐ & QUY TẮC KIỂM THỬ BẮT BUỘC

### 5.1 Bảng Chẩn Đoán Nhanh Các Trạng Thái Chặn Cổng (`Gate Reason`)
| Thông báo trên UI / Journal | Ý nghĩa Vận hành & Cách Xử lý |
| :--- | :--- |
| **`News blackout active for ...`** | Đang nằm trong cửa sổ khóa Tin Đỏ Tier-1 (`-20p` đến `+25..45p`); bot tự mở lại ngay khi hết giờ tin. |
| **`Session loss limit reached`** *(đang tạm bypass)* | Vốn giảm chạm trần `8%` so với đầu phiên; tự động mở lại ở mốc phiên kế tiếp (`00h, 07h, 14h, 19h VN`). |
| **`Circuit breaker / cooldown`** *(đang tạm bypass)* | Mã vừa dính `2` lệnh SL liên tiếp ➔ nghỉ mát bảo vệ tài khoản `120 phút` trên riêng mã đó. |
| **`Giá rời xa OB/FVG (>3.5 ATR)`** | Chốt chặn chống mua/bán đuổi cuối sóng của Luồng 1 V2 đang hoạt động đúng thiết kế; chờ giá hồi lại hoặc tạo POI mới. |
| **`Khiên chống bẫy: ...`** | Tín hiệu bị chặn bởi `dead_rollover_session` (`04:00–07:30 VN`), `weak_doji_vs_impulse`, `weekend_crypto_no_mss` hoặc `fvg_inducement_under_ob`. |

### 5.2 Quy Tắc Kiểm Thử Toàn Diện & Chống Lọt Lỗi ([AGENTS.md](../AGENTS.md) Mục 4)
- **Kiểm thử vét cạn mọi ngóc ngách — không áp giới hạn thời gian `5s / 10s`:** Test phải bao phủ đầy đủ luồng chính, giá trị biên, chuyển tiếp trạng thái, xử lý lỗi `fail-closed`, đối xứng `BUY ↔ SELL`, cô lập 24 luồng / 7 mã và đồng bộ `1:1 Live ↔ Paper ↔ Backtest`. Tuyệt đối không cắt bớt kịch bản hay dừng test sớm vì tốc độ, không để lọt bug hay logic sai.
- **Phạm vi chạy test khi sửa code:** Chạy đầy đủ tất cả các file unit test liên quan đến module vừa chỉnh sửa; khi đụng tới logic cốt lõi / cấu hình dùng chung (`app/configs/*`, `smc_strategy.py`, `smc_risk.py`, `smc_auto.py`, `experimental_flows.py`, `live_trading.py`, `paper_store.py`, `liquidity_context.py`, `backtest_live_parity.py`...), chạy toàn bộ các file test bị ảnh hưởng hoặc quét full test suite để chống lỗi hồi quy chéo *(riêng 2 prompt Scheduled Automations định kỳ giữ nguyên quy tắc gọn nhẹ, không quét full test trong ca tự động)*:
  ```powershell
  # Chạy các bộ unit test liên quan tới module vừa sửa:
  .venv\Scripts\python.exe -m unittest tests/test_liquidity_context.py
  .venv\Scripts\python.exe -m unittest tests/test_smc_strategy.py tests/test_smc_risk.py
  .venv\Scripts\python.exe -m unittest tests/test_tuning_pipeline.py

  # Quét toàn bộ test suite khi sửa logic dùng chung / kiểm tra chống hồi quy chéo:
  .venv\Scripts\python.exe -m unittest discover -s tests -p "test_*.py"
  ```

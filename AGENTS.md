# QUY TẮC PHÁT TRIỂN & CHẠY TEST DÀNH CHO TRỢ LÝ AI (AI ASSISTANTS)

> **QUAN TRỌNG:** Tất cả các trợ lý AI khi làm việc trong dự án này (Antigravity, Cursor, Claude, Copilot...) bắt buộc phải tuân thủ nghiêm ngặt các quy tắc sau.

---

## 1. QUY TẮC CHẠY TEST (TESTING GUIDELINES)

### ⛔ ĐIỀU NGHIÊM CẤM:
- **TUYỆT ĐỐI KHÔNG** chạy lệnh quét toàn bộ test: `unittest discover`, `pytest tests/`, `python -m unittest` mà không chỉ định file cụ thể.

### ✅ NGUYÊN TẮC: CHỈ CHẠY TARGETED TEST (CHỈ ĐỊNH ĐÍCH DANH)
Sau khi chỉnh sửa hoặc sửa lỗi ở module nào, AI **chỉ được phép chạy duy nhất file unit test tương ứng** với module đó:

| File / Module vừa chỉnh sửa | File Unit Test DUY NHẤT được phép chạy |
| :--- | :--- |
| `app/notifier.py` | `.venv\Scripts\python.exe -m unittest tests/test_notifier.py` |
| `app/smc_strategy.py` | `.venv\Scripts\python.exe -m unittest tests/test_smc_strategy.py` |
| `app/liquidity_context.py`, `scripts/build_daily_liquidity_map.py` | `.venv\Scripts\python.exe -m unittest tests/test_liquidity_context.py` |
| `app/smc_risk.py` (hoặc logic SL/TP/Risk trong `app/smc_auto.py`) | `.venv\Scripts\python.exe -m unittest tests/test_smc_risk.py` |
| `app/smc_data_quality.py` | `.venv\Scripts\python.exe -m unittest tests/test_smc_data_quality.py` |
| `app/liquidity.py` | `.venv\Scripts\python.exe -m unittest tests/test_liquidity.py` |
| `app/indicators.py` | `.venv\Scripts\python.exe -m unittest tests/test_indicators.py` |
| `app/paper_trading.py` | `.venv\Scripts\python.exe -m unittest tests/test_paper_trading.py` |
| `app/paper_store.py` | `.venv\Scripts\python.exe -m unittest tests/test_paper_store.py` |
| `app/ohlcv_store.py` | `.venv\Scripts\python.exe -m unittest tests/test_ohlcv_store.py` |
| `SMCAutoManager` / cô lập đa mã trong `app/smc_auto.py`, `app/experimental_flows.py` | `.venv\Scripts\python.exe -m unittest tests/test_symbol_isolation.py` |
| `app/bridge_api.py`, `app/plan_api.py`, `app/econ_calendar.py` | `.venv\Scripts\python.exe -m unittest tests/test_bridge_and_calendar.py` |
| `app/live_trading.py` | `.venv\Scripts\python.exe -m unittest tests/test_live_trading.py` |
| `app/tuning_journal.py` | `.venv\Scripts\python.exe -m unittest tests/test_tuning_journal.py` |
| `scripts/tuning_*.py`, `scripts/update_smc_params.py` | `.venv\Scripts\python.exe -m unittest tests/test_tuning_pipeline.py` |
| `scripts/portfolio_replay.py` (Portfolio Replay của `scripts/backtest_live_parity.py`) | `.venv\Scripts\python.exe -m unittest tests/test_portfolio_replay.py` |

---

## 2. GIỚI HẠN THỜI GIAN (TIMEOUT BUDGET)
- Toàn bộ các file unit test trong `tests/` đều gọn nhẹ (< 5 giây). Bất kỳ lệnh test nào chạy quá **10 giây** phải được dừng lại kiểm tra ngay.
- Ưu tiên hiển thị kết quả kiểm tra ngắn gọn, tập trung vào tính đúng đắn của tính năng vừa sửa.

---

## 3. KIẾN TRÚC THUẦN WEBAPP (KHÔNG ĐÓNG GÓI `.EXE` / DESKTOP SUITE)
- Dự án tập trung **100% vào kiến trúc FastAPI WebApp (`app/main.py`) + Python CLI Scripts (`scripts/`)**.
- **TUYỆT ĐỐI KHÔNG** tạo lại thư mục đóng gói desktop hay biên dịch bộ thực thi `.exe` (`PyInstaller`, `Nuitka`).

---

## 4. NGUYÊN TẮC TỐI ƯU HÓA SL/TP TRÊN KHUNG THỜI GIAN NHỎ (`1min / 3min / 5min`)
- **Bản chất vi cấu trúc:** Khi hạ khung Trigger xuống `1min / 3min / 5min`, chỉ báo `ATR_trigger` giảm mạnh theo $\sqrt{\Delta t}$, nhưng **biên độ râu quét thanh khoản phụ (secondary stop-hunt wick), giãn spread và nhiễu giật giá tại các mỏ thanh khoản HTF là hằng số vật lý của tài sản** (không hề co nhỏ theo khung nến).
- **Cấm bóp nghẹt SL/TP tuyến tính theo `ATR_trigger` hoặc $\sqrt{\text{tf}/15}$ trên khung nhỏ:**
  - Nếu dùng trần hệ số ATR hẹp của khung `15m/1h` (ví dụ `1.8x ATR_trig`) áp cho khung `3m/5m`, SL sẽ rơi thẳng vào vùng nhiễu trắng (ví dụ `~6.5` điểm trên `XAUUSDc`), bị quét râu non liên tục trước khi sóng đảo chiều chạy thật.
  - Khi optimize hoặc thiết kế luồng khung nhỏ (`1m/3m/5m`), **bắt buộc cấp hệ số nhân ATR lớn hơn (`buffer_atr_mult`, `max_sl_atr`, `max_sl_chase_atr`) và sàn/trần SL–TP tuyệt đối (`sl_min_dist`, `sl_max_dist`, `tp_floor`, `tp_ceiling`) tương xứng với biên độ mỏ Setup/Macro**, đồng thời luôn kiểm chứng trên **Backtest True Live-Parity (Tick + Lifecycle 1:1)**.

---

## 5. QUY TRÌNH BẮT BUỘC MỖI KHI UPDATE HOẶC OPTIMIZE ỨNG DỤNG (END-TO-END SYNC & AUDIT)
Mỗi lần cập nhật tính năng, tinh chỉnh tham số (optimize), thêm/bớt luồng giao dịch hoặc thay đổi logic chiến lược/quản trị rủi ro của bot, AI **bắt buộc thực hiện trọn vẹn 3 bước kiểm tra khép kín** sau trước khi kết thúc công việc:

1. **Đồng bộ 1:1 với Backtest True Live-Parity (`scripts/backtest_live_parity.py`):**
   - Mọi thay đổi về tín hiệu, bộ lọc, khung thời gian, cơ chế vào lệnh, SL/TP, Break-Even, Partial Close, Defensive Lock, Trailing SL hoặc khiên bảo vệ trong runtime (`app/smc_auto.py`, `app/experimental_flows.py`, `app/smc_strategy.py`, `app/smc_risk.py`, `app/configs/*`, `configs/experimental_flows_config.json`) **phải được cập nhật tương ứng 1:1 sang `scripts/backtest_live_parity.py`**. Không để xảy ra độ lệch logic giữa Live và Backtest.
2. **Review đồng bộ cả 3 Scheduled Automations (`prompts/` & `scripts/`):**
   - **Automation 1 — Tinh chỉnh tham số SMC (`04:00` hàng ngày):** Kiểm tra `prompts/smc_param_tuning_prompt.md` và bộ `scripts/tuning_*.py` (`tuning_backfill.py`, `tuning_build_dataset.py`, `tuning_optimize.py`, `tuning_common.py`, `tuning_run.py`, `update_smc_params.py`) để đảm bảo kéo đủ khung nến, chấm điểm đúng logic hiện hành và không xóa nhầm kho dữ liệu.
   - **Automation 2 — Bản đồ Key Liquidity & Khiên Tin Đỏ (`06:30, 13:30, 18:30`):** Kiểm tra `prompts/daily_liquidity_map_prompt.md`, `scripts/build_daily_liquidity_map.py` và `app/liquidity_context.py`.
   - **Automation 3 — Kiểm toán chiến lược hàng tháng (`09:00` ngày `01`):** Kiểm tra `prompts/monthly_strategy_audit_prompt.md` và `scripts/monthly_strategy_audit.py` (đảm bảo bao phủ đủ `origin` của tất cả các luồng đang chạy).
3. **Đánh giá các luồng phụ trợ, logic hiện hữu & tài liệu liên quan để dọn dẹp kịp thời:**
   - Rà soát các luồng support (`app/notifier.py`, `app/bridge_api.py`, `app/plan_api.py`, `app/paper_store.py`, `app/paper_api.py`, `app/live_trading.py`, `scripts/purge_old_data.py`, UI `app/templates/*.html` & `app/static/js/*.js`) cùng bộ tài liệu (`README.md`, `.env template`, `configs/README.md`, `docs/*.md`).
   - Đánh giá xem có hằng số fallback, nhánh code, bảng/cột DB, thư mục dữ liệu hay tài liệu nào bị thừa, lỗi thời chưa update hoặc không còn phù hợp với kiến trúc hiện tại của bot thì báo cáo rõ, đánh dấu và loại bỏ gọn gàng.

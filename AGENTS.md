# AGENTS.md

Quy tắc **bắt buộc** cho mọi trợ lý AI làm việc trong dự án (Antigravity, Cursor, Claude, Copilot...).

## 0. Tóm tắt quy trình

1. **Trước khi sửa** logic chiến lược, bộ lọc hoặc rủi ro: thẩm định cơ sở lý thuyết SMC/học thuật và backtest chứng minh hiệu quả (mục 2).
2. **Khi sửa:** giữ đúng kiến trúc và quy ước code (mục 1).
3. **Sau khi sửa:** đồng bộ và rà soát end-to-end (mục 3).
4. **Kiểm thử:** chỉ chạy targeted test của module vừa sửa (mục 4).
5. **Kết thúc:** báo cáo kết quả (mục 5).

---

## 1. Kiến trúc và quy ước code

- Tập trung 100% vào **FastAPI WebApp** (`app/main.py`) và **Python CLI scripts** (`scripts/`).
- **Không viết comment hoặc giải thích trong code.**

---

## 2. Backtest-first: kiểm chứng trước, sửa code sau

**Phạm vi:** logic chiến lược, bộ lọc, khung thời gian, SL/TP, Break-Even, Trailing, quản trị rủi ro.

**Cấm** sửa trực tiếp vào `app/` hoặc SQLite khi chưa thẩm định cơ sở lý thuyết và chưa có số liệu kiểm chứng.

### 2.1. Kiểm định cơ sở lý thuyết học thuật & bản chất SMC (First-Principles Gate)

Trước khi thiết kế hoặc thêm **bất kỳ** bộ lọc (`filter`), chốt chặn (`gate`), hay điều kiện hủy vùng/mốc nào, bắt buộc rà soát đủ 4 điểm:

1. **Cơ chế vi cấu trúc thị trường (*Market Microstructure / Auction Market Theory*):** Chỉ rõ bộ lọc phản ánh hành vi dòng tiền tổ chức, hấp thụ thanh khoản hay bẫy giá nào. **Cấm** đặt ngưỡng/điều kiện cơ học chỉ để gọt bỏ vài lệnh thua trong quá khứ (*ad-hoc curve-fitting*) mà không có cơ sở học thuật.
2. **Đúng ngữ nghĩa SMC / ICT (`Wick` ≠ `Body Close`):**
   - Phân biệt rạch ròi giữa **Râu nến thăm dò / quét thanh khoản (`Wick Probe / Sweep / Rejection`)** và **Thân nến đóng cửa chấp nhận giá / phá cấu trúc (`Body Close / Acceptance / Invalidation`)**.
   - Không dùng râu nến đơn lẻ để xóa sổ mốc thanh khoản hoặc vùng POI khi chưa có thân nến đóng phá vỡ, trừ khi chứng minh được bằng lý thuyết và dữ liệu trên đúng khung thời gian đó.
3. **Không tạo điểm mù kỹ thuật giữa các điều kiện:** Kiểm tra trường hợp chuyển tiếp (ví dụ: nhịp nhử đầu tiên chưa đủ điều kiện vào lệnh nhưng lại vô hiệu hóa đáy/đỉnh cũ, trong khi đáy/đỉnh mới chưa đủ `swing_left` nến xác nhận — gây bỏ lỡ mô hình *Double-Sweep / Inducement*).
4. **Tính đối xứng & nhất quán toàn hệ thống:** Đối xứng hợp lý giữa `BUY ↔ SELL` và nhất quán với các hàm lõi trong `app/smc_strategy.py` (không tự viết luật cục bộ ở một luồng mâu thuẫn với chuẩn SMC chung của dự án).

### 2.2. Thử nghiệm trong `scratch/`

- Dựng script chạy trên **Backtest True Live-Parity** (Tick + Lifecycle 1:1).
- Lập bảng so sánh `Baseline (Trước)` và `Phương án đề xuất (Sau)`.
- Chỉ số bắt buộc: `Net R`, `PF`, `Win%`, `MaxDD`, `Saved SL` so với `Clipped Win`.

### 2.3. Kiểm định chống overfit

| Kiểm định | Yêu cầu |
| :--- | :--- |
| Cơ sở học thuật & SMC | Đạt đủ 4 tiêu chí mục `2.1` (không mâu thuẫn lý thuyết SMC / vi cấu trúc) |
| Walk-Forward | Ổn định giữa `Half-1` và `Half-2` |
| Tham số | Nằm trong vùng phẳng (`Plateau`) |
| Nhóm lệnh bị loại | `Rejected Expectancy < 0` |
| Kết hợp nhiều bộ lọc | Từng bộ lọc có đóng góp biên (`Marginal Value`) dương |

Không giữ bộ lọc phụ cắt nhầm lệnh thắng mà không giảm Drawdown, và không áp dụng bộ lọc thiếu cơ sở lý thuyết dù số liệu mẫu ngắn hạn có vẻ dương.

### 2.4. Trung thực và sai lệch Backtest ↔ Live

- **Mọi sai lệch** giữa backtest và live đều phải tìm nguyên nhân gốc và báo cáo, dù nhỏ. Chưa tìm ra thì ghi rõ là chưa xác định.
- **Cấm look-ahead:** chỉ dùng dữ liệu đã có tại thời điểm ra quyết định, không dùng nến chưa đóng như nến đã đóng.
- **Cấm gian lận kết quả:** không loại lệnh thua, chọn lọc giai đoạn đẹp hoặc chỉnh backtest cho khớp kỳ vọng.
- **Cấm giấu lỗi:** lỗi phát hiện trong code, dữ liệu hoặc kết quả đã báo trước đó phải được báo lại ngay, kèm mức ảnh hưởng.
- Kết quả có look-ahead hoặc sai lệch ảnh hưởng đến kết luận thì **không được dùng** để áp dụng thay đổi.

### 2.5. Quyết định

- **Thắng rõ ràng:** áp dụng vào `app/` và SQLite.
- **Số liệu âm hoặc đánh đổi bất lợi:** báo cáo bảng so sánh để người dùng quyết định, giữ nguyên code.

---

## 3. Đồng bộ và rà soát sau thay đổi

Áp dụng cho **mọi** lần cập nhật tính năng, optimize, thêm/bớt luồng giao dịch, đổi logic chiến lược hoặc rủi ro. Phải hoàn thành đủ 3 bước trước khi kết thúc công việc.

### 3.1. Đồng bộ Live ↔ Backtest 1:1

**Nguồn runtime:**

- `app/smc_auto.py`, `app/experimental_flows.py`, `app/smc_strategy.py`, `app/smc_risk.py`
- `app/configs/*`, `configs/experimental_flows_config.json`

**Đích:** `scripts/backtest_live_parity.py`

**Nội dung:** tín hiệu, bộ lọc, khung thời gian, cơ chế vào lệnh, SL/TP, Break-Even, Partial Close, Defensive Lock, Trailing SL, khiên bảo vệ. Không để lệch logic giữa Live và Backtest.

### 3.2. Rà soát 3 Scheduled Automations

| Automation | Lịch chạy | File cần kiểm tra | Điểm cần đảm bảo |
| :--- | :--- | :--- | :--- |
| Tinh chỉnh tham số SMC | `04:00` hàng ngày | `prompts/smc_param_tuning_prompt.md`, `scripts/tuning_*.py` (`backfill`, `build_dataset`, `optimize`, `common`, `run`), `scripts/update_smc_params.py` | Kéo đủ khung nến, chấm điểm đúng logic hiện hành, không xóa nhầm kho dữ liệu |
| Bản đồ Key Liquidity & Khiên Tin Đỏ | `06:30`, `13:30`, `18:30` | `prompts/daily_liquidity_map_prompt.md`, `scripts/build_daily_liquidity_map.py`, `app/liquidity_context.py` | Khớp với logic hiện hành |
| Kiểm toán chiến lược | `09:00` ngày `01` hàng tháng | `prompts/monthly_strategy_audit_prompt.md`, `scripts/monthly_strategy_audit.py` | Bao phủ đủ `origin` của mọi luồng đang chạy |

### 3.3. Dọn dẹp phần liên quan

**Rà soát:**

- **Luồng phụ trợ:** `app/notifier.py`, `app/bridge_api.py`, `app/plan_api.py`, `app/paper_store.py`, `app/paper_api.py`, `app/live_trading.py`, `scripts/purge_old_data.py`
- **UI:** `app/templates/*.html`, `app/static/js/*.js`
- **Tài liệu:** `README.md`, `.env template`, `configs/README.md`, `docs/*.md`

**Tìm:** hằng số fallback, nhánh code, bảng/cột DB, thư mục dữ liệu, tài liệu bị thừa, lỗi thời hoặc không còn hợp kiến trúc.

**Xử lý:** báo cáo rõ, đánh dấu và loại bỏ gọn gàng.

---

## 4. Kiểm thử

### 4.1. Nguyên tắc

- **Chỉ chạy targeted test** tương ứng với module vừa sửa.
- **Không** quét toàn bộ test: `unittest discover`, `pytest tests/`, hoặc `python -m unittest` không chỉ định file.
- Mỗi file test thường chạy dưới **5 giây**. Lệnh chạy quá **10 giây** phải dừng lại để kiểm tra.
- Báo kết quả ngắn gọn, tập trung vào tính đúng đắn của phần vừa sửa.

### 4.2. Lệnh chạy

```powershell
.venv\Scripts\python.exe -m unittest tests/<file_test>
```

### 4.3. Bảng ánh xạ module → test

| Module vừa sửa | `<file_test>` |
| :--- | :--- |
| **Chiến lược & rủi ro** | |
| `app/smc_strategy.py` | `test_smc_strategy.py` |
| `app/smc_risk.py`, logic SL/TP/Risk trong `app/smc_auto.py` | `test_smc_risk.py` |
| `SMCAutoManager` / cô lập đa mã trong `app/smc_auto.py`, `app/experimental_flows.py` | `test_symbol_isolation.py` |
| `app/indicators.py` | `test_indicators.py` |
| **Thanh khoản & dữ liệu** | |
| `app/liquidity.py` | `test_liquidity.py` |
| `app/liquidity_context.py`, `scripts/build_daily_liquidity_map.py` | `test_liquidity_context.py` |
| `app/smc_data_quality.py` | `test_smc_data_quality.py` |
| `app/ohlcv_store.py` | `test_ohlcv_store.py` |
| **Giao dịch** | |
| `app/live_trading.py` | `test_live_trading.py` |
| `app/paper_trading.py` | `test_paper_trading.py` |
| `app/paper_store.py` | `test_paper_store.py` |
| **API & thông báo** | |
| `app/bridge_api.py`, `app/plan_api.py`, `app/econ_calendar.py` | `test_bridge_and_calendar.py` |
| `app/notifier.py` | `test_notifier.py` |
| **Tuning & replay** | |
| `app/tuning_journal.py` | `test_tuning_journal.py` |
| `scripts/tuning_*.py`, `scripts/update_smc_params.py` | `test_tuning_pipeline.py` |
| `scripts/portfolio_replay.py` (Portfolio Replay của `scripts/backtest_live_parity.py`) | `test_portfolio_replay.py` |

---

## 5. Báo cáo cuối công việc

Trước khi kết thúc, báo cáo ngắn gọn:

- **File đã sửa** và thay đổi chính.
- **Test đã chạy** và kết quả.
- **Cơ sở lý thuyết SMC / học thuật** và **bảng backtest** `Baseline` so với `Đề xuất` (nếu thuộc phạm vi mục 2).
- **Phần chưa kiểm chứng**, rủi ro còn lại hoặc việc cần người dùng quyết định.
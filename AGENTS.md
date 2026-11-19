# QUY TẮC PHÁT TRIỂN & CHẠY TEST DÀNH CHO TRỢ LÝ AI (AI ASSISTANTS)

> **QUAN TRỌNG:** Tất cả các trợ lý AI khi làm việc trong dự án này (Antigravity, Cursor, Claude, Copilot...) bắt buộc phải tuân thủ nghiêm ngặt các quy tắc sau.

---

## 1. QUY TẮC CHẠY TEST (TESTING GUIDELINES)

### ⛔ ĐIỀU NGHIÊM CẤM:
- **TUYỆT ĐỐI KHÔNG** chạy lệnh quét toàn bộ test: `unittest discover`, `pytest tests/`, `python -m unittest` mà không chỉ định file cụ thể.
- **TUYỆT ĐỐI KHÔNG** tự ý kích hoạt các file test tích hợp nặng sau mỗi lượt sửa bug/phát triển tính năng nhỏ.

### ✅ NGUYÊN TẮC: CHỈ CHẠY TARGETED TEST (CHỈ ĐỊNH ĐÍCH DANH)
Sau khi chỉnh sửa hoặc sửa lỗi ở module nào, AI **chỉ được phép chạy duy nhất file test tương ứng** với module đó:

| File / Module vừa chỉnh sửa | File Unit Test DUY NHẤT được phép chạy |
| :--- | :--- |
| `app/notifier.py` (hoặc daily plan notify) | `.venv\Scripts\python.exe -m unittest tests/test_notifier.py` |
| `app/daily_plan_btc.py`, `app/daily_plan_xau.py`, `app/daily_plan.py` | `.venv\Scripts\python.exe -m unittest tests/test_notifier.py` |
| `app/smc_strategy.py` | `.venv\Scripts\python.exe -m unittest tests/test_smc_strategy.py` |
| `app/smc_risk.py` | `.venv\Scripts\python.exe -m unittest tests/test_smc_risk.py` |
| `app/indicators.py` | `.venv\Scripts\python.exe -m unittest tests/test_indicators.py` |
| `app/paper_trading.py` | `.venv\Scripts\python.exe -m unittest tests/test_paper_trading.py` |
| `app/paper_store.py` | `.venv\Scripts\python.exe -m unittest tests/test_paper_store.py` |
| `app/ohlcv_store.py` | `.venv\Scripts\python.exe -m unittest tests/test_ohlcv_store.py` |
| `app/symbol_isolation.py` | `.venv\Scripts\python.exe -m unittest tests/test_symbol_isolation.py` |

---

## 2. DANH SÁCH CÁC FILE TEST NẶNG (CẤM TỰ Ý CHẠY)
Các file sau đây là Integration Tests mô phỏng toàn diện, chạy rất chậm và có nguy cơ gây nghẽn/treo:
- `tests/test_paper_api.py` (Khởi tạo DB + mock MT5 45 lần liên tục)
- `tests/test_smc_auto.py` (Mô phỏng hàng ngàn tick nến auto-trade)
- `tests/test_market_data.py` (Có test case reconnect vòng lặp ngầm dễ timeout)

👉 **Chỉ chạy các file này khi có YÊU CẦU TRỰC TIẾP TỪ NGƯỜI DÙNG.**

---

## 3. GIỚI HẠN THỜI GIAN (TIMEOUT BUDGET)
- Bất kỳ lệnh test nào chạy quá **10 giây** phải được xem xét dừng lại ngay.
- Ưu tiên hiển thị kết quả kiểm tra ngắn gọn, tập trung vào tính đúng đắn của tính năng vừa sửa.

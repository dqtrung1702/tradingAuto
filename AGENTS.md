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
| `app/notifier.py`, `app/daily_plan*.py` | `.venv\Scripts\python.exe -m unittest tests/test_notifier.py` |
| `app/smc_strategy.py` | `.venv\Scripts\python.exe -m unittest tests/test_smc_strategy.py` |
| `app/liquidity_context.py`, `scripts/build_daily_liquidity_map.py` | `.venv\Scripts\python.exe -m unittest tests/test_liquidity_context.py` |
| `app/smc_risk.py` (hoặc logic SL/TP/Risk trong `app/smc_auto.py`) | `.venv\Scripts\python.exe -m unittest tests/test_smc_risk.py` |
| `app/smc_data_quality.py` | `.venv\Scripts\python.exe -m unittest tests/test_smc_data_quality.py` |
| `app/liquidity.py` | `.venv\Scripts\python.exe -m unittest tests/test_liquidity.py` |
| `app/indicators.py` | `.venv\Scripts\python.exe -m unittest tests/test_indicators.py` |
| `app/paper_trading.py` | `.venv\Scripts\python.exe -m unittest tests/test_paper_trading.py` |
| `app/paper_store.py` | `.venv\Scripts\python.exe -m unittest tests/test_paper_store.py` |
| `app/ohlcv_store.py` | `.venv\Scripts\python.exe -m unittest tests/test_ohlcv_store.py` |
| `SMCAutoManager` / cô lập đa mã trong `app/smc_auto.py` | `.venv\Scripts\python.exe -m unittest tests/test_symbol_isolation.py` |
| `app/live_trading.py` | `.venv\Scripts\python.exe -m unittest tests/test_live_trading.py` |
| `app/tuning_journal.py` | `.venv\Scripts\python.exe -m unittest tests/test_tuning_journal.py` |
| `scripts/tuning_*.py`, `scripts/update_smc_params.py` | `.venv\Scripts\python.exe -m unittest tests/test_tuning_pipeline.py` |

---

## 2. GIỚI HẠN THỜI GIAN (TIMEOUT BUDGET)
- Toàn bộ các file unit test trong `tests/` đều gọn nhẹ (< 5 giây). Bất kỳ lệnh test nào chạy quá **10 giây** phải được dừng lại kiểm tra ngay.
- Ưu tiên hiển thị kết quả kiểm tra ngắn gọn, tập trung vào tính đúng đắn của tính năng vừa sửa.

---

## 3. QUY TẮC BIÊN DỊCH BỘ THỰC THI C/C++ (`.EXE` / NUITKA / PYINSTALLER)
- **TUYỆT ĐỐI KHÔNG** tự động chạy biên dịch bộ thực thi C/C++ (`desktop_suite/build_windows_suite.py`, `Nuitka`, `PyInstaller`) sau khi chỉnh sửa code.
- Chỉ thực hiện compile bộ `.exe` **KHI VÀ CHỈ KHI** người dùng có yêu cầu rõ ràng bằng lời (ví dụ: *"compile lại bộ exe"*, *"đóng gói exe"*).

# WORKSPACE RULES & TESTING GUIDELINES

> Quyết định này áp dụng tự động cho mọi phiên làm việc của AI trong dự án RadarTrading.

Chi tiết quy tắc xem tại: [AGENTS.md](AGENTS.md)

### Tóm tắt nhanh cho AI:
1. **KHÔNG** chạy `unittest discover` hay quét toàn bộ thư mục `tests/`.
2. **CHỈ** chạy file unit test đích danh cho module vừa sửa (< 5 giây/file, xem bảng ánh xạ trong `AGENTS.md`).
3. **KIẾN TRÚC THUẦN WEBAPP:** Dự án chỉ vận hành qua FastAPI WebApp (`app/main.py`) + Python Scripts (`scripts/`); **KHÔNG** tạo bộ đóng gói `.exe` (`Nuitka` / `PyInstaller`).
4. **MỖI KHI UPDATE / OPTIMIZE ỨNG DỤNG:** Bắt buộc đồng bộ 1:1 với Backtest (`scripts/backtest_live_parity.py`), sau đó review lại 3 Scheduled Automations (`prompts/` & `scripts/`), các luồng support, logic hiện hữu và tài liệu liên quan để cập nhật hoặc loại bỏ ngay các phần thừa/lỗi thời (chi tiết Mục 4 & Mục 5 trong `AGENTS.md`).

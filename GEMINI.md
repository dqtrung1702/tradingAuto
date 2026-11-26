# WORKSPACE RULES & TESTING GUIDELINES

> Quyết định này áp dụng tự động cho mọi phiên làm việc của AI trong dự án RadarTrading.

Chi tiết quy tắc xem tại: [AGENTS.md](AGENTS.md)

### Tóm tắt nhanh cho AI:
1. **KHÔNG** chạy `unittest discover` hay quét toàn bộ thư mục `tests/`.
2. **CHỈ** chạy file unit test đích danh cho module vừa sửa (< 5 giây/file, xem bảng ánh xạ trong `AGENTS.md`).

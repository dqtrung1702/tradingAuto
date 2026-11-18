# WORKSPACE RULES & TESTING GUIDELINES

> Quyết định này áp dụng tự động cho mọi phiên làm việc của AI trong dự án RadarTrading.

Chi tiết quy tắc xem tại: [AGENTS.md](AGENTS.md)

### Tóm tắt nhanh cho AI:
1. **KHÔNG** chạy `unittest discover` hay quét toàn bộ thư mục `tests/`.
2. **CHỈ** chạy test đích danh cho file vừa sửa (ví dụ sửa notify thì chỉ chạy `test_notifier.py` < 1.5s).
3. **CẤM** tự ý chạy `test_paper_api.py`, `test_smc_auto.py`, `test_market_data.py` vì là integration test nặng và dễ treo.

---
trigger: always_on
description: Quy định nghiêm ngặt về việc chạy test - cấm chạy full test suite bừa bãi, chỉ chạy targeted test cho file vừa sửa.
---

# Testing Execution Rules for AI

1. **Strictly Forbidden:**
   - Do NOT run `unittest discover`, `pytest tests/`, or blind test sweeps.
   - Do NOT run heavy integration test suites (`test_paper_api.py`, `test_smc_auto.py`, `test_market_data.py`) unless the user explicitly requests full integration testing.

2. **Mandatory Targeted Testing:**
   - When modifying code or fixing bugs, only execute the single corresponding unit test file (e.g. `tests/test_notifier.py`, `tests/test_smc_strategy.py`).
   - All unit tests must finish in under 5 seconds.

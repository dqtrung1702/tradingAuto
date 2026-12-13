# Testing Execution Rules for AI

1. **Strictly Forbidden:**
   - Do NOT run `unittest discover`, `pytest tests/`, or blind test sweeps.

2. **Mandatory Targeted Testing:**
   - When modifying code or fixing bugs, only execute the single corresponding unit test file mapped in `AGENTS.md` (e.g. `tests/test_smc_strategy.py`, `tests/test_liquidity_context.py`, `tests/test_tuning_pipeline.py`).
   - Run with `.venv\Scripts\python.exe -m unittest tests/<file_test>`.
   - Each test file normally finishes in under 5 seconds; stop and investigate any command running over 10 seconds.

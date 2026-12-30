# Testing Execution Rules for AI

1. **Exhaustive Coverage & Zero-Bug Standard (No Artificial Time Limits):**
   - Do NOT impose artificial 5-second or 10-second time caps on unit tests. Never cut corners, omit test scenarios, or abort valid thorough tests just to keep runtime short.
   - Tests must exhaustively cover all logic branches, edge cases, boundary conditions, state transitions, fail-closed error handling, `BUY ↔ SELL` symmetry, closed-bar causality (zero look-ahead), multi-symbol/multi-flow isolation, and `Live ↔ Paper ↔ Backtest` parity so zero bugs or flawed logic slip through.
   - Every new feature, logic change, or bug fix must include unit/regression tests locking down all relevant corner cases.

2. **Test Execution Scope:**
   - Run all unit test files mapped in `AGENTS.md` that correspond to or depend on the modified modules:
     `.venv\Scripts\python.exe -m unittest tests/<file_test_1> tests/<file_test_2>`
   - When modifying shared/core modules (`app/configs/*`, `app/smc_strategy.py`, `app/smc_risk.py`, `app/smc_auto.py`, `app/experimental_flows.py`, `app/live_trading.py`, `app/paper_store.py`, `app/liquidity_context.py`, `scripts/backtest_live_parity.py`, etc.) or cross-cutting logic, run all affected test files or the full test suite to prevent cross-module regressions:
     `.venv\Scripts\python.exe -m unittest discover -s tests -p "test_*.py"`
   - **Scheduled Automations Exception (`prompts/*.md`):** Only the daily `04:00` Ops & Tuning routine (and in-process `XX:00:05 UTC` hourly liquidity map) keeps its lightweight operational rule and does NOT run full test sweeps during scheduled runs; the day-`01` Monthly Audit (`09:00`), whenever it modifies code or config, MUST run all related test files or the full test suite per `AGENTS.md` Section 4.1.
   - **Zero-Comment Shift-Left Gate:** Run `.venv\Scripts\python.exe scripts\shift_left_check.py --no-comments <modified_py_files>` alongside Ruff strict checks before running tests or committing.

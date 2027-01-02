# Audit follow-up — 2027-01-02

## Where the findings were recorded

The count of 59 guarded write/delete attempts was recorded in session checkpoints `004-guarding-tests-and-fixing-cli.md` and `005-c-ch-ly-test-v-s-a-sqlite-leak.md`, not in a repository report. This report now records the full-suite guarded rerun, per-root-cause attribution, isolation fixes, independent code review results, and remaining deferred items.

## Resolution status of the 9 audit items

1. **Guarded full-suite rerun — COMPLETED.**
   - Ran full unittest discovery under an improved repository-data write guard (blocking file/DB/Parquet mutations across `data/`, `reports/`, `scratch/`, `tuning/`, `configs/` while allowing idempotent `mkdir(..., exist_ok=True)` on existing directories): **1,321 tests run, 0 failures, 1 error** (caused by the guard blocking a real SQLite leak in `test_tuning_pipeline.test_backfill_drops_unclosed_forming_bar_and_keeps_latest_duplicate`, now fixed).
   - The earlier 2 G2 display-name failures are completely resolved (`G2` config drift check: `MATCH` against `rj_20270101T230322Z_8c3407`).

2. **Per-attempt attribution of guarded operations — COMPLETED.**
   - Full-suite guarded run attributed all 282 blocked operations into 6 distinct root-cause groups:
     - **165x `sqlite3.connect` on `data/paper_trading.sqlite3`** from `app/configs/env_settings.py:resolve_default_symbol` (read-only query opened without `mode=ro`). **Fixed:** switched to read-only SQLite URI (`?mode=ro`, `uri=True`).
     - **10x `Path.write_text` on `reports/.trade_history.md.*.tmp`** from `app/paper_api.py:export_trade_history_md` during close hooks in `test_live_trading.py`, `test_infra_fixes.py`, `test_notifier.py`, `test_position_close_review.py`. **Fixed:** added `paper_api.DEFAULT_REPORTS_DIR` and redirected those tests to temporary directories.
     - **2x `sqlite3.connect` on `data/paper_trading.sqlite3`** from `test_tuning_pipeline.py:test_backfill_drops_unclosed_forming_bar_and_keeps_latest_duplicate` (via `tuning_backfill.load_live_params` / `load_specialized_flow_configs`). **Fixed:** isolated both loaders in the test.
     - **1x `os.open` on `data/map_plan_history/news_windows.parquet.lock`** from `test_bridge_and_calendar.py:test_add_news_blackout_preserves_explicit_timezone_offset`. **Fixed:** redirected `map_plan_archive.DEFAULT_ARCHIVE_DIR` to the test's temp directory.
     - **1x `Path.open(mode='a')` on `tuning/live_journal.jsonl`** from `test_symbol_isolation.py:test_specialized_only_symbols_lock_l1_l2_and_live_news_blackout`. **Fixed:** `tests/flow_test_support.py:create_isolated_experimental_flow_manager` now isolates `runner.journal_path` into the temp root.
     - **2x `os.open` on `data/tuning/ohlcv/15min/XAUUSDC/data.parquet.lock`** from `test_wave4_cli_ops_fixes.py` and `test_wave6_cli_tuning_scripts_fixes.py` calling `tuning_run.main()` without mocking `build_daily_liquidity_map.refresh_regime_volatility_in_map`. **Fixed:** patched `build_daily_liquidity_map.refresh_regime_volatility_in_map` in both tests.
     - **101x read-path `.parquet.lock` probes (`ParquetOHLCVStore.load_frame` -> `_file_lock`)** in `test_boss_flow.py` / `test_position_close_review.py` (96x via `BossFlowManager._lookup_symbol_frame`), `test_symbol_isolation.py` (4x), and `test_coordination_and_bug_fixes.py` (1x). These only attempt to acquire the read lock file on `data/ohlcv` or `data/tuning/ohlcv` without modifying parquet data; left noted as low-priority test-fixture cleanup (passing temp `ohlcv_dir` to `Settings` in those tests).

3. **Unsafe dataset deletion (`FLOW_X2_signals.parquet`) — CONFIRMED SAFE.**
   - Zero guard events targeted `data/tuning/datasets/` across all 1,321 tests; untracked `data/tuning/datasets/FLOW_X2_signals.parquet` remains intact.

4. **Map archive test isolation — COMPLETED & CONFIRMED.**
   - `test_liquidity_context` had 0 guard events; the 1 remaining archive leak in `test_bridge_and_calendar.py` was fixed and verified with 0 guard events.

5. **Live lifecycle fallback — DELIBERATELY UNCHANGED.**
   - `app/live_trading.py` and `app/paper_api.py` log warnings on SQLite lifecycle hydration failures while preserving existing fallback semantics. Changing to fail-closed affects live lifecycle/risk behavior and requires a dedicated parity investigation before any implementation.

6. **B4 parity (`INCONCLUSIVE`) — DELIBERATELY UNCHANGED.**
   - Task `T20261229004435f4b7` is closed as `DONE` (`verdict: INCONCLUSIVE`, `rj_20270101T190726Z_9c70fd`, `0 LOGIC_PARITY_ALERT`, confounded by post-entry `tp_mode` migration). No strategy or risk logic was changed.

7. **Pre-existing no-comments violations — PARTIALLY CLEANED, ZERO NEW COMMENTS.**
   - Cleaned all pre-existing comments/docstrings from `app/configs/env_settings.py` so **every modified non-test file and every new test file** passes `shift_left_check.py --no-comments`.
   - Pre-existing comments in untouched regions of `tests/test_bridge_and_calendar.py` (14), `tests/test_liquidity_context.py` (42), and `tests/test_symbol_isolation.py` (118) were deliberately left untouched to avoid noisy diffs; zero new comments or docstrings were added anywhere.

8. **Dirty user data — DELIBERATELY PRESERVED.**
   - Existing changes under `data/`, `reports/`, `scratch/`, and user CSS styling edits in `app/templates/xau_dashboard.html` were preserved without revert.

9. **Independent reviewer check — COMPLETED.**
   - Read-only `research` subagent reviewed all modified `app/`, `configs/`, `scripts/`, `tools/`, and new `tests/` files: **0 Blockers, 0 Medium, 0 Live ↔ Backtest parity regressions**, 4 Low items:
     1. `tests/flow_test_support.py` subdirectory flattening on redirected DB paths — **fixed** (`relative_to(repository_data)`).
     2. `app/paper_store.py` case-sensitive SQLite error substring — **fixed** (`.lower()`).
     3. Missing edge-case tests in `tests/test_paper_api_close_metadata.py` (invalid UTF-8, non-dict JSON) and `tests/test_cli_safety_regressions.py` (empty `--symbols` in `backfill_map_plan_history.py`) — **fixed**.
     4. `app/templates/xau_dashboard.html` CSS palette tweaks (notably `.btn.boss.is-queued` neon-green background with `#eef2ff` text) — **flagged for user confirmation**, left untouched.

## Verification completed

- Guarded full unittest discovery: **1,321 tests run**, 0 failures, 1 guard-induced error (fixed).
- Guarded targeted verification across all 12 fixed/new test modules + `test_specialized_only_symbols_lock_l1_l2_and_live_news_blackout`: **133/133 passed, 0 failures, 0 errors, 0 guard events**.
- Additional mapped suites run: `test_paper_store` + `test_cross_audit_infra` (36/36), `test_paper_trading` + `test_paper_partial_lifecycle` (38/38), `test_experimental_flows_new` (12/12), `test_unified_flows` (5/5), `test_liquidity_context` (20/20), `test_tiered_dol_tp` + `test_tuning_pipeline` (27/27), `test_boss_flow` (30/30), `test_audit_wave_alpha` (21/21), `test_backtest_lookahead_and_parity` (17/17), `test_parity_drift_audit` (16/16), `test_research_journal` + `test_agent_bus` (87/87), `test_wave2_*` + `test_wave3_*` + `test_wave5_*` + `test_wave6_*` + `test_week2_*` + `test_coordination_and_bug_fixes` (106/106).
- `scripts/shift_left_check.py --quick`, `--no-comments` on all 14 modified non-test & new test files, strict `ruff --extend-select F401,F841,F811,B023`, and `git diff --check` all passed.

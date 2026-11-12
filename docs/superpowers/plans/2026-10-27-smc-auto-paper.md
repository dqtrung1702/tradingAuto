# SMC Auto Paper Trading Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add controllable, restart-safe SMC automation that opens paper trades on the selected MT5 symbol without ever sending broker orders.

**Architecture:** Keep deterministic SMC detection in a pure strategy module, keep risk sizing and durable runtime state alongside the existing paper domain/store, and add an auto engine that consumes the existing market-data lifecycle. Expose status and controls through the paper API/UI and route all entries through the existing paper execution validation.

**Tech Stack:** Python, pandas, FastAPI, SQLite, existing MT5 market-data/paper-trading services, `unittest`; no new dependencies.

**Spec:** `docs/superpowers/specs/2026-10-27-smc-auto-paper-design.md`

**Execution note:** The current branch contains unrelated, uncommitted changes,
including several files this plan will modify. Do not stage or commit during
this execution; preserve all existing changes and leave the final diff for the
user to review.

## Global Constraints

- All orders are simulated locally; MT5 is used only for market quotes and symbol metadata.
- H4 decides direction; D1 is informational and never blocks an H4-directed setup.
- Use 9m setup zones and 3m confirmation; only closed candles and confirmed swings may trigger decisions.
- Displacement body is at least 1.5 × ATR(14) on 3m; SL buffer is 0.2 × ATR(14) on 3m.
- Risk per trade is 2% of equity; daily loss limit is 2% of start-of-day equity, including realized and floating P&L, resetting at 00:00 `Asia/Ho_Chi_Minh`.
- TP uses the nearest valid opposing liquidity pool on 9m, falling back to H4; skip if RR is below 1:2 or no target exists.
- Permit at most one open position account-wide; after the daily loss limit is reached, block entries but keep SL/TP and manual close operational.
- Persist ON/OFF mode, current setup and daily baseline; restore the selected mode only after market data, paper recovery, history warm-up and daily risk state are verified.
- No complete backtest UI, trade journal, optimization, or live trading in this release.
- Preserve existing paper data and fail closed when quote, history, symbol support, conversion or risk baseline is unavailable.

## Review Focus

- **Restart after midnight with open or recently closed positions:** reconstruct the 00:00 HCM equity baseline from closed P&L and boundary-time quotes; test that missing history blocks entries.
- **Concurrent manual and automatic entry attempts:** preserve the account-wide one-position limit atomically; test that the second attempt cannot create a position.
- **Stale, missing, or incomplete candles during connection recovery:** do not evaluate an unfinished bar or enter before warm-up; test explicit blocked status.
- **MT5 volume steps, unsupported conversion and margin limits:** floor risk-sized volume and reject unsupported/under-minimum/insufficient-margin orders; test exact boundaries.
- **Symbol change while a setup or position exists:** clear the prior symbol's pending setup while continuing to process its open position; test both effects.

---

### Task 1: Implement deterministic SMC primitives

**Files:**
- Create: `app/smc_strategy.py`
- Test: `tests/test_smc_strategy.py`

**Interfaces:**
- Produces:
  - `Bias = Literal["buy", "sell"]`
  - `SMCSwing(index: int, price: float, kind: Literal["high", "low"])`
  - `SMCZone(lower: float, upper: float, side: Bias, kind: Literal["order_block", "fvg"], formed_at: pd.Timestamp)`
  - `confirmed_swings(frame: pd.DataFrame, left: int = 2, right: int = 2) -> list[SMCSwing]`
  - `determine_h4_bias(frame: pd.DataFrame) -> Bias | None`
  - `find_fvgs(frame: pd.DataFrame, side: Bias) -> list[SMCZone]`
  - `find_order_blocks(frame: pd.DataFrame, side: Bias) -> list[SMCZone]`
  - `has_mss_displacement(frame: pd.DataFrame, side: Bias, displacement_atr: float = 1.5) -> bool`
- Consumes: OHLC frames with `datetime`, `open`, `high`, `low`, and `close` columns.

- [ ] **Step 1: Write failing tests for confirmed swings and H4 bias**

Add `test_confirmed_swings_require_two_bars_on_each_side`,
`test_h4_bias_requires_confirmed_hh_hl_or_ll_lh`, and
`test_unconfirmed_or_ambiguous_h4_structure_has_no_bias`. Assert the exact
confirmed swing indexes and `None` for ambiguous/incomplete structure.

- [ ] **Step 2: Run the focused tests and verify the missing behavior**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_strategy.py -v`
Expected: FAIL because `app.smc_strategy` and its public functions do not exist.

- [ ] **Step 3: Implement swing and bias functions**

Use only closed rows; treat a swing as confirmed after two bars on both sides.
Compare the two latest confirmed swing highs and the two latest confirmed
swing lows in time order; return `buy` only when both the latest high and low
are higher, `sell` only when both are lower, otherwise return `None`.

- [ ] **Step 4: Run the focused tests and verify they pass**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_strategy.py -v`
Expected: PASS for swing and bias tests.

- [ ] **Step 5: Add failing tests for FVG, Order Block, MSS and displacement**

Add `test_fvg_uses_three_candle_gap`,
`test_order_block_is_last_opposite_candle_before_9m_swing_break`,
`test_displacement_requires_body_at_least_one_point_five_atr`, and
`test_mss_requires_close_beyond_confirmed_swing`. Assert zone boundaries and
the exact `1.5 × ATR(14)` threshold, including a just-below-boundary case.

- [ ] **Step 6: Run the focused tests and verify the signal cases fail**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_strategy.py -v`
Expected: FAIL on missing FVG/OB/MSS functions.

- [ ] **Step 7: Implement FVG, Order Block and MSS/displacement functions**

Use the spec's three-candle FVG definition; on 9m, find the last opposite
candle before a candle closes beyond a confirmed swing. Apply the fixed
1.5 × ATR(14) requirement only to the 3m MSS/displacement confirmation. An
Order Block zone is the full high-low range of its source candle.

- [ ] **Step 8: Run strategy tests**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_strategy.py -v`
Expected: PASS.

### Task 2: Add risk sizing and daily-loss calculations

**Files:**
- Create: `app/smc_risk.py`
- Test: `tests/test_smc_risk.py`

**Interfaces:**
- Consumes: `Side`, `SymbolSpec` and Decimal validation/P&L behavior from `app/paper_trading.py`.
- Produces:
  - `size_volume_for_risk(side: Side, entry: Decimal, stop_loss: Decimal, equity: Decimal, risk_fraction: Decimal, spec: SymbolSpec, profit_to_usd: Decimal) -> Decimal`
  - `daily_loss_reached(start_equity: Decimal, current_equity: Decimal, limit_fraction: Decimal = Decimal("0.02")) -> bool`
- Returns a volume rounded down to `spec.volume_step`; raises `PaperTradingError` if the risk budget cannot support `spec.volume_min`, or input/calculation is invalid.

- [ ] **Step 1: Write failing tests for risk-sized volume**

Add `test_risk_volume_is_two_percent_at_stop`,
`test_risk_volume_floors_to_symbol_step`,
`test_risk_volume_below_minimum_is_rejected`, and
`test_risk_volume_rejects_non_finite_or_invalid_inputs`. Assert the projected
loss at SL is no greater than the risk amount.

- [ ] **Step 2: Run the focused tests and verify they fail**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_risk.py -v`
Expected: FAIL because `app.smc_risk` does not exist.

- [ ] **Step 3: Implement risk sizing**

Calculate loss per lot using the same contract size and USD conversion semantics
as paper P&L. Floor to the symbol's volume step; never round upward to minimum.

- [ ] **Step 4: Verify sizing tests pass**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_risk.py -v`
Expected: PASS.

- [ ] **Step 5: Add failing tests for the daily loss boundary**

Add `test_daily_loss_limit_trips_at_two_percent`,
`test_daily_loss_limit_does_not_trip_below_boundary`, and
`test_daily_loss_limit_does_not_treat_profit_as_loss`. Assert the exact
inclusive 2% threshold.

- [ ] **Step 6: Implement and verify the daily-loss predicate**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_risk.py -v`
Expected: PASS.

### Task 3: Persist auto state, daily baseline and single-position invariant

**Files:**
- Modify: `app/paper_store.py`
- Test: `tests/test_paper_store.py`

**Interfaces:**
- Produces `PaperAutoState(enabled: bool, setup_json: str | None, baseline_date: str | None, baseline_equity: Decimal | None)`.
- Produces `PaperStore.get_auto_state() -> PaperAutoState` and
  `PaperStore.save_auto_state(state: PaperAutoState) -> None`.
- Produces `PaperStore.get_history_closed_since(closed_at_msc: int) -> list[PaperTrade]`.
- Produces `PaperStore.get_positions_active_at(timestamp_msc: int) -> list[PaperPosition]`, combining current and closed positions whose open/close interval contains that instant.
- `PaperStore.open_position(...)` rejects a second open position inside its existing SQLite transaction.

- [ ] **Step 1: Write failing tests for persisted auto state**

Add `test_auto_state_defaults_off`,
`test_auto_state_and_daily_baseline_survive_reopen`,
`test_closed_history_since_timestamp_is_ordered_and_bounded`, and
`test_positions_active_at_timestamp_includes_open_and_closed_positions`.
Verify the existing paper account, positions, history and tick cursors remain
unchanged after `initialize()`.

- [ ] **Step 2: Run store tests and verify the new assertions fail**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_paper_store.py -v`
Expected: FAIL because auto state/baseline persistence APIs do not exist.

- [ ] **Step 3: Implement backward-compatible SQLite state storage**

Create the auto-state table with `CREATE TABLE IF NOT EXISTS`; default missing
state to OFF. Persist setup JSON and baseline date/equity without altering
existing account/position/trade tables.

- [ ] **Step 4: Verify persistence tests pass**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_paper_store.py -v`
Expected: PASS.

- [ ] **Step 5: Add failing test for account-wide single position**

Add `test_concurrent_open_position_attempts_allow_only_one`; use two threads
to open distinct positions simultaneously and assert exactly one succeeds and
only one remains open.

- [ ] **Step 6: Enforce and verify one open position in the transaction**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_paper_store.py -v`
Expected: PASS with all existing paper-store tests still passing.

### Task 4: Build the SMC auto engine and recovery gates

**Files:**
- Create: `app/smc_auto.py`
- Create: `tests/test_smc_auto.py`
**Interfaces:**
- Consumes `SMCZone`, bias/signal functions from Task 1; risk functions from Task 2; `PaperStore` state from Task 3.
- The engine calls only the `AutoPaperExecutor` protocol; Task 5 implements it on `PaperTradingService` without importing `paper_api` from the engine.
- `on_symbol_changed` clears the prior symbol's pending setup; the engine ignores strategy ticks for non-selected symbols while paper exits continue to be processed.
- Produces:
  - `AutoTradingStatus(mode: Literal["off", "running", "paused", "blocked"], symbol: str, bias: Bias | None, setup_stage: str, day_pnl: Decimal | None, daily_loss_limit: Decimal | None, entry_block_reason: str | None)`
  - `AutoPaperExecutor` protocol with a `selected_symbol: str` property, `current_equity() -> Decimal`, `equity_at(timestamp_msc: int) -> Decimal`, and `open_position_with_risk(symbol: str, side: Side, stop_loss: Decimal, take_profit: Decimal) -> PaperPosition`
  - `SMCAutoEngine(store: PaperStore, market_data: MT5MarketDataService, settings: Settings, executor: AutoPaperExecutor)`
  - `SMCAutoEngine.initialize() -> None`
  - `SMCAutoEngine.process_tick(quote: Quote) -> None`
  - `SMCAutoEngine.on_symbol_changed(symbol: str) -> None`
  - `SMCAutoEngine.set_enabled(enabled: bool) -> AutoTradingStatus`
  - `SMCAutoEngine.pause() -> AutoTradingStatus`
  - `SMCAutoEngine.resume() -> AutoTradingStatus`
  - `SMCAutoEngine.status() -> AutoTradingStatus`
- `initialize()` warms up from the existing tick parquet and resamples 3m/9m/H4/D1; it requires 14 closed 3m, 5 closed 9m and 9 closed H4 candles and must not use an unfinished candle to signal.
- Persist ON/OFF; pause is a runtime hold and an enabled engine resumes after restart only when all recovery gates pass.

- [ ] **Step 1: Write failing tests for setup state transitions**

Add `test_setup_waits_for_retest_then_3m_mss_displacement_before_entry`,
`test_confirmation_must_close_after_9m_retest_candle_closes`,
`test_setup_uses_only_closed_9m_bars`,
`test_zone_invalidation_or_h4_bias_change_clears_setup`,
`test_setup_is_used_once`, and `test_symbol_change_clears_old_pending_setup`.
Add `test_d1_opposite_does_not_override_h4`,
`test_target_prefers_nearest_9m_pool_then_falls_back_to_h4`, and
`test_rr_below_two_does_not_enter`. Also verify
`test_stop_uses_exactly_point_two_of_3m_atr14`,
`test_stop_does_not_fall_back_when_3m_atr_is_unavailable`, and
`test_warmup_accepts_14_3m_5_9m_and_9_h4_bars`. Use deterministic OHLC/pool
fixtures and assert no entry before the full sequence.

- [ ] **Step 2: Run engine tests and verify they fail**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_auto.py -v`
Expected: FAIL because `app.smc_auto` and its state machine do not exist.

- [ ] **Step 3: Implement the closed-bar setup state machine**

Track candidate → retest → MSS/displacement. Build OB/FVG setup zones from 9m,
select the nearest opposing liquidity pool from `build_pools_for_frame` on
9m then H4, and reject RR below 1:2. Reuse existing liquidity analysis only
to select the exit target, not for H4 bias, OB/FVG, MSS or entry decisions.
Invalidate once bias changes, the zone is closed through, the symbol changes,
or the setup is consumed.

- [ ] **Step 4: Verify setup transition tests pass**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_auto.py -v`
Expected: PASS for the state-machine cases.

- [ ] **Step 5: Add failing tests for entry guards and daily baseline recovery**

Add `test_auto_requires_fresh_quote_and_completed_recovery`,
`test_paused_off_or_existing_position_blocks_entry`,
`test_daily_loss_includes_realized_and_floating_equity`,
`test_daily_loss_trips_at_exact_two_percent_boundary`,
`test_midday_restart_reconstructs_hcm_day_baseline`, and
`test_missing_midnight_history_fails_closed`. Assert the 2% daily stop prevents
new entries but does not stop paper protective exits.

- [ ] **Step 6: Implement entry sizing, baseline reconstruction and fail-closed gates**

Use `ZoneInfo("Asia/Ho_Chi_Minh")` for the date boundary. Persist the 00:00
baseline; on restart reconstruct it from saved closed trades and the latest
available tick at/before the boundary for positions open at that time. If any
required quote/history is unavailable, expose a blocked reason and do not
enter. Before opening, check account-wide position count, daily loss, symbol,
freshness, volume and margin, then call the existing `PaperTradingService`
paper-open path.

- [ ] **Step 7: Verify risk/recovery gates**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_auto.py -v`
Expected: PASS, including fail-closed restart behavior.

### Task 5: Integrate engine lifecycle and expose auto API

**Files:**
- Modify: `app/main.py`
- Modify: `app/paper_api.py`
- Modify: `tests/test_paper_api.py`
- Modify: `tests/test_market_data.py` only if a market-data callback regression test is needed.

**Interfaces:**
- Add `GET /api/paper/auto/status` returning `AutoTradingStatus`.
- Add `POST /api/paper/auto/control` accepting `{ "action": "enable" | "pause" | "resume" | "disable" }`; return the new `AutoTradingStatus`.
- Store the engine on `app.state.smc_auto_engine`.
- Feed each quote to the existing paper exit processing first, then to the auto engine in the same market-data callback.
- Notify the engine after a successful shared-symbol change so it discards a pending setup for the prior symbol.
- Implement `PaperTradingService` as `AutoPaperExecutor` with:
  - `selected_symbol: str` property.
  - `current_equity() -> Decimal`
  - `equity_at(timestamp_msc: int) -> Decimal`, using positions active at that time and the latest market/conversion quotes at or before that timestamp; raise an explicit trading/history error if reconstruction is incomplete.
  - `open_position_with_risk(symbol: str, side: Side, stop_loss: Decimal, take_profit: Decimal) -> PaperPosition`, using 2% equity risk, symbol volume constraints and the existing open-order/margin checks.
- Enforce the account-wide daily loss gate in manual preview/open as well as auto entry; if the baseline is unverified, reject new entries with an explicit reason.

- [ ] **Step 1: Write failing API and lifecycle tests**

Add `test_auto_status_reports_off_and_block_reason`,
`test_auto_control_enable_pause_resume_and_disable`,
`test_auto_control_returns_validation_or_runtime_errors`,
`test_auto_executor_sizes_position_at_two_percent_risk`,
`test_auto_executor_reuses_symbol_freshness_and_margin_validation`,
`test_daily_loss_blocks_manual_preview_and_open`,
`test_unverified_daily_baseline_blocks_new_entries`,
`test_lifespan_feeds_ticks_to_paper_exits_before_auto_entry`, and
`test_auto_mode_restores_but_waits_for_recovery`. Assert that the existing
manual preview/open/close API behavior remains unchanged and that selecting a
new shared symbol clears only its old pending setup.

- [ ] **Step 2: Run the focused API tests and verify they fail**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_paper_api.py -v`
Expected: FAIL because the auto endpoints and lifecycle integration do not exist.

- [ ] **Step 3: Implement auto API and startup/shutdown integration**

Construct and initialize the engine in FastAPI lifespan after paper recovery;
connect a single callback that processes paper exits before auto evaluation.
Restore ON/OFF from SQLite, but keep entries blocked until every recovery gate
is healthy. Return/propagate explicit errors rather than success-shaped
fallbacks.

- [ ] **Step 4: Verify API and lifecycle tests pass**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_paper_api.py -v`
Expected: PASS; existing manual endpoints and one-MT5-session behavior remain
green.

### Task 6: Add auto controls and live status to the paper UI

**Files:**
- Modify: `app/main.py` embedded HTML/JavaScript
- Modify: `tests/test_paper_api.py`

**Interfaces:**
- Add visible Enable/Pause controls and render mode, selected symbol, H4 bias, setup stage, day P&L, daily loss threshold and entry-block reason from `/api/paper/auto/status`.
- Disabling/pause only stops new strategy entries; it must not disable existing SL/TP handling.

- [ ] **Step 1: Write failing UI/API response-shape tests**

Add `test_paper_page_contains_auto_controls_and_status_region` and
`test_auto_ui_control_endpoint_response_contains_saved_mode`. Assert button
labels, accessible status region and all status fields are available.

- [ ] **Step 2: Run focused tests and verify they fail**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_paper_api.py -v`
Expected: FAIL because the auto controls/status region are absent.

- [ ] **Step 3: Implement the UI**

Add explicit enable/pause controls, render the response using text nodes, show
request errors, and refresh auto status with the existing paper polling.
Disable entry activation when the server reports a blocked state; do not hide
the reason.

- [ ] **Step 4: Verify API/UI tests**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_paper_api.py -v`
Expected: PASS, with no change to existing chart/symbol behavior.

### Task 7: Verify complete paper-only behavior and document operations

**Files:**
- Modify: `README.md`
- Test: all existing and new Python tests

**Interfaces:**
- Document how to enable/pause auto-paper, the exact SMC/risk rules, startup restoration, safety blocks, and that no live MT5 order is ever sent.

- [ ] **Step 1: Add or update the README section**

Document 2% per-trade risk, 2% daily limit in `Asia/Ho_Chi_Minh`, H4/D1
priority, 9m/3m signal sequence, 1.5 ATR displacement, 0.2 ATR SL buffer,
9m→H4 liquidity target, RR ≥ 1:2 and the paper-only boundary.

- [ ] **Step 2: Run the focused safety/regression suite**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_*.py -v`
Expected: PASS for every SMC engine, strategy and risk test.

- [ ] **Step 3: Run the full suite and syntax/diff checks**

Run: `.venv\Scripts\python.exe -m unittest discover -v`
Expected: all tests pass, including the existing 69-test baseline and new SMC
tests.

Run: `.venv\Scripts\python.exe -m compileall app tests`
Expected: no syntax errors.

Run: `git diff --check`
Expected: no whitespace errors.

- [ ] **Step 4: Review final diff**

Verify no parquet/log artifacts, unrelated files or MT5 order calls were added.
Leave changes uncommitted for the user to review.

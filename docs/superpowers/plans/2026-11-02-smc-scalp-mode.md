# SMC Scalp 9m/3m Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add an opt-in paper scalp mode with 9m setup, 3m confirmation, bounded DCA, short ATR-based cycle exits, and actionable entry diagnostics without changing the existing SMC mode.

**Architecture:** Keep signal primitives in `smc_strategy.py`, add a bar-quality filter for strategy inputs, persist scalp cycles and their constituent paper positions transactionally, and expose explicit cycle-risk/exit operations through `PaperTradingService`. Extend `SMCAutoEngine` with a persisted strategy mode, cycle state, diagnostics and rolling fill counters; add API/UI selection and a read-only replay command.

**Tech Stack:** Python, pandas, SQLite, FastAPI, embedded HTML/JavaScript, `unittest`.

**Spec:** `docs/superpowers/specs/2026-11-02-smc-scalp-mode-design.md`

## Global Constraints

- The existing SMC mode remains the default and retains H4 bias, 9m setup/targets, 3m confirmation/ATR, and RR ≥ 1:2.
- Scalp setup and retest use closed 9m bars; MSS/displacement at the existing 1.5 × ATR(14) threshold and ATR(14) use closed 3m bars.
- Scalp local direction comes from confirmed 9m HH/HL or LL/LH structure; H4 and D1 are advisory only.
- Scalp TP distance is `max(0.5 × frozen 3m ATR(14), 2 × current spread)`, measured from cycle weighted-average entry; freeze ATR at the first fill and recompute the TP price after each fill.
- A 3m/9m/4h bar is a price discontinuity when its open-to-previous-close gap or high-low range exceeds `max(10 × median true range of the previous 20 clean bars, 2% of previous close)`. Omit the flagged bar from strategy calculations, report it, and use its close as the next bar's gap reference; do not mutate saved ticks.
- A scalp cycle has at most four fills total, and DCA requires price adverse to weighted-average entry plus a fresh same-side 9m/3m confirmation; no minimum ATR spacing.
- The scalp cycle's aggregate loss to its shared stop must be ≤ 2% of equity at cycle start. Manual risk is separate; all positions' P&L still contributes to the existing 2% daily-loss check.
- The 2% cycle limit is planned loss to the stop, not an absolute realized-loss guarantee; quote gaps may overshoot. Do not add a cycle P&L circuit-breaker.
- Manual positions may coexist with a scalp cycle; they are not DCA legs. Another auto-managed cycle blocks a new scalp cycle. Do not change auto strategy while a scalp cycle is open.
- After a scalp stop, do not add a separate rest-of-day lock; apply the existing cumulative HCM-day 2% loss gate.
- No live broker orders, dependencies, commits, or staging. Preserve unrelated dirty worktree changes.

## Review Focus

- **A legacy/manual position must never be treated as a scalp DCA leg.** Test explicit position origin and manual coexistence in Task 2 and Task 3.
- **A partial close, restart, or transaction failure must not leave a half-managed cycle.** Test atomic cycle persistence/closure and recovery in Task 2 and Task 3.
- **Cycle risk must be aggregated across fills, not allocated at 2% per leg; a quote gap may still overshoot planned stop risk.** Test exact remaining-risk sizing, minimum-lot rejection, the four-fill cap, and honest risk-versus-realized-loss status in Task 3 and Task 4.
- **Price gaps/outlier bars must not create cross-regime swings, ATR, or entries.** Test the observed 2000-to-3900 class of discontinuity and clean-bar recovery in Task 1 and Task 4.
- **Fast confirmations and same-direction H4 bias must not bypass closed-bar, adverse-price, quote-freshness, spread, or daily-loss gates.** Test each gate and the preserved legacy mode in Task 4.

---

### Task 1: Adding Local 9m Bias and Strategy Bar-Quality Filtering

**Files:**
- Modify: `app/smc_strategy.py`
- Create: `app/smc_data_quality.py`
- Test: `tests/test_smc_strategy.py`
- Create: `tests/test_smc_data_quality.py`

**Interfaces:**
- Consumes: `confirmed_swings(frame)` and existing closed OHLC frames.
- Produces: `determine_structure_bias(frame: pd.DataFrame) -> Bias | None`; keep `determine_h4_bias(frame)` as a compatibility wrapper.
- Produces: `StrategyBarQuality(frame: pd.DataFrame, flagged_timestamps: tuple[pd.Timestamp, ...], ready: bool, reason: str | None)` and `filter_strategy_bars(frame: pd.DataFrame, timeframe: Literal["3min", "9min", "4h"]) -> StrategyBarQuality`.

- [ ] **Step 1: Write the failing 9m bias tests**

Add tests that HH/HL returns `buy`, LL/LH returns `sell`, ambiguous/insufficient swings returns `None`, and `determine_h4_bias` preserves its current results by delegating to the shared structure function.

- [ ] **Step 2: Run the focused strategy tests**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_strategy.py -v`

Expected: new local-bias tests fail before implementation; all existing primitive tests remain unchanged.

- [ ] **Step 3: Implement the shared structure-bias function**

Use the existing two-confirmed-high/two-confirmed-low HH/HL and LL/LH rule. Keep the existing public H4 function and its call sites compatible.

- [ ] **Step 4: Write failing outlier-filter tests**

In `tests/test_smc_data_quality.py`, assert the exact discontinuity formula for 3m, 9m and 4h frames; omit flagged bars and return their timestamps; preserve ordinary volatility below the threshold; use the flagged close as the next gap reference; drop all bars before the most recent discontinuity to prevent cross-regime swings; and return `ready=False` until 20 clean reference bars exist.

- [ ] **Step 5: Implement `filter_strategy_bars`**

Use preceding clean bars only for the rolling range baseline and the formula in Global Constraints. Keep raw source frames unchanged; return `ready=False` with an explicit reason until the filtered view contains 20 clean bars after the most recent discontinuity. Do not compute swings, ATR or setups from bars before the latest discontinuity.

- [ ] **Step 6: Run focused strategy and data-quality tests**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_strategy.py -v`

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_data_quality.py -v`

Expected: both suites pass, including the 2000/3900-scale jump and ordinary-bar controls.

### Task 2: Persisting Scalp Cycles and Position Membership

**Files:**
- Modify: `app/paper_store.py`
- Test: `tests/test_paper_store.py`

**Interfaces:**
- Produces: `PaperScalpCycle` with `cycle_id`, `symbol`, `side`, `stop_loss`, `frozen_atr`, `initial_equity`, `risk_budget`, `take_profit`, `fill_count`, `opened_at_msc`, `status`, and close metadata.
- Produces: `get_active_scalp_cycle() -> PaperScalpCycle | None`, `get_scalp_cycle_positions(cycle_id: str) -> list[PaperPosition]`, `open_scalp_cycle(cycle: PaperScalpCycle, position: PaperPosition, cursor: str) -> None`, `add_scalp_cycle_position(cycle_id: str, position: PaperPosition, cursor: str) -> None`, `update_scalp_cycle_protection(cycle_id: str, stop_loss: Decimal, take_profit: Decimal) -> None`, and `close_scalp_cycle(cycle_id: str, trades: list[PaperTrade], closed_at_msc: int) -> None`.
- Produces: `get_position_origin(position_id: str) -> Literal["manual", "auto_smc", "auto_scalp", "legacy"]`; `open_position(position, cursor=None, origin="manual")` records explicit origin.
- Preserves: existing `PaperAutoState`, history and single-independent-manual-position behavior; newly created manual positions may coexist with scalp-linked positions. Untagged legacy open positions are treated as unknown and block automated scalp start until closed.

- [ ] **Step 1: Write failing schema and cycle-recovery tests**

Cover schema creation on a fresh DB and an existing DB, an inactive cycle returning `None`, active cycle and fill membership surviving reopen, cycle ID/fill uniqueness, rejection of invalid cycle metadata, explicit origin recording, and legacy open positions resolving as `legacy`.

- [ ] **Step 2: Run the focused store tests**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_paper_store.py -v`

Expected: new cycle tests fail because cycle schema and methods do not exist.

- [ ] **Step 3: Add cycle and membership tables**

Add `paper_auto_cycles` and `paper_position_owners` during `PaperStore.initialize()` without deleting/rebuilding existing tables. Store origin and optional cycle/fill index in the owner table; keep legacy open rows unmapped and report them as `legacy`.

- [ ] **Step 4: Implement atomic cycle persistence methods**

Open initial position and cycle together; add each DCA position and update fill count together; update common stop/TP for every still-open cycle leg in one transaction; close all cycle trades, update balance by the sum of realized P&L, and mark the cycle closed in one transaction. Reject partial/mismatched close lists.

- [ ] **Step 5: Preserve manual-open semantics while allowing scalp coexistence**

Update position-open guards by origin: manual may coexist with scalp-linked positions, but a second independent manual remains rejected; `auto_smc` remains account-exclusive; scalp may coexist only with explicit manual origins and its own cycle. Never infer an untagged legacy position is manual.

- [ ] **Step 6: Run focused store tests**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_paper_store.py -v`

Expected: atomic rollback, coexistence, recovery, and legacy store tests all pass.

### Task 3: Adding Cycle-Risk Sizing and Grouped Paper Exits

**Files:**
- Modify: `app/paper_api.py`
- Modify: `app/paper_store.py`
- Test: `tests/test_paper_api.py`
- Test: `tests/test_paper_store.py`

**Interfaces:**
- Consumes: `PaperScalpCycle` and atomic cycle operations from Task 2.
- Produces: `PaperTradingService.open_scalp_cycle_with_risk(symbol: str, side: Side, stop_loss: Decimal, frozen_atr: Decimal) -> tuple[PaperScalpCycle, PaperPosition]`, `add_scalp_cycle_position_with_risk(cycle_id: str, take_profit: Decimal) -> PaperPosition`, and `close_scalp_cycle(cycle_id: str, reason: Literal["stop_loss", "take_profit", "manual"], quote: Quote) -> list[PaperTrade]`.
- Preserves: current manual `open_position`, `close_position`, margin validation, symbol validation, quote freshness, and daily loss calculation. `open_position_with_risk` tags SMC-engine fills as `auto_smc`; manual API fills remain `manual`.

- [ ] **Step 1: Write failing cycle-sizing and grouped-exit tests**

Assert initial and added volumes use the 2% cycle budget in aggregate; a DCA fill uses only remaining risk; minimum volume above remaining risk is rejected; manual risk is separate; auto_smc fills remain exclusive; a grouped close realizes every cycle leg exactly once; and a quote gap can overshoot stop-risk budget while status labels actual P&L distinctly.

- [ ] **Step 2: Run focused paper API tests**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_paper_api.py -v`

Expected: new cycle API tests fail before cycle-aware sizing/close support.

- [ ] **Step 3: Implement initial/additional cycle-risk sizing**

Use equity captured at cycle start for the monetary budget; the cycle risk budget is exactly 2% of that equity. Convert stop distance and contract/profit-currency values using current symbol metadata; subtract the current cycle's risk-to-shared-stop before sizing each added leg. Reject a result that cannot fit the remaining budget after volume-step rounding.

- [ ] **Step 4: Implement cycle TP/SL updates and grouped closure**

Calculate realized P&L for each cycle position at the same quote, then call the atomic store close. A manual close request for one scalp-linked position closes the whole cycle and prevents more DCA; do not route any cycle leg through the standalone manual-position close transaction.

- [ ] **Step 5: Integrate grouped protection into `process_tick`**

In `PaperTradingService.process_tick`, evaluate each active scalp cycle once before independent manual positions; when shared TP/SL is reached, close all member positions atomically. Do not process a cycle member again through the independent-position exit path.

- [ ] **Step 6: Run paper API and store regression suites**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_paper_api.py -v`

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_paper_store.py -v`

Expected: cycle and manual positions coexist as specified; cycle close is atomic and does not change legacy manual validation.

### Task 4: Implementing Scalp Mode, DCA, and Decision Telemetry

**Files:**
- Modify: `app/smc_auto.py`
- Modify: `app/paper_store.py`
- Test: `tests/test_smc_auto.py`

**Interfaces:**
- Consumes: Task 1 `determine_structure_bias` and `filter_strategy_bars`; Task 2 cycle persistence; Task 3 cycle-risk service methods.
- Produces: `AutoStrategyMode = Literal["smc", "scalp_9m_3m"]`, persisted strategy selection, and status fields for local bias, advisory H4 bias, latest gate, cycle snapshot, rolling fills/hour, cycles/hour, and funnel counts.
- Produces: `set_strategy_mode(mode: AutoStrategyMode) -> AutoTradingStatus`; rejects a mode change while a scalp cycle is active.

- [ ] **Step 1: Add failing compatibility and mode-selection tests**

Assert SMC remains the default after a fresh DB/restart and still enforces H4 bias, 9m liquidity target, and RR ≥ 1:2; scalp mode uses 9m local bias when H4 is `None` or opposite.

- [ ] **Step 2: Add failing diagnostics and gate-funnel tests**

Assert status identifies each first unmet gate (local bias, zone, retest, MSS/displacement, outlier, spread floor, risk budget, daily loss, quote freshness, recovery), with closed-bar timestamps/measurements; counters advance only on new closed-bar decisions and fills; planned loss-to-stop and actual realized P&L use distinct fields.

- [ ] **Step 3: Add failing cycle-entry and DCA tests**

Assert scalp TP distance is `max(0.5 × frozen ATR(14) 3m, 2 × current spread)` from weighted-average entry; ATR stays frozen after DCA; TP recomputes from weighted average; adverse price plus a fresh same-side confirmation adds at most one position per confirmation bar; favorable price does not DCA; four total fills is a hard cap; common stop stays fixed; manual positions are not DCA legs.

- [ ] **Step 4: Add failing persistence, stop, and daily-loss tests**

Assert a restart restores an open scalp cycle without losing fill count, stop, frozen ATR or mode; a saved auto ON/OFF state is unchanged and selecting scalp mode never enables auto; no new cycle starts if another auto-managed position exists; an SL does not independently lock the rest of the day; cumulative equity loss at 2% still blocks new entries.

- [ ] **Step 5: Implement persisted strategy mode and cycle-aware state machine**

Extend `PaperAutoState` with a default `"smc"` mode and migrate existing SQLite rows without changing saved ON/OFF or baseline values. Keep legacy SMC path separate. In scalp mode use cleaned closed frames, 9m structure bias, 9m zone/retest, 3m confirmation, ATR TP and the cycle methods from Task 3.

- [ ] **Step 6: Implement decision events and rolling metrics**

Record only decision transitions, rejected candidates, fills and cycle closes; retain bounded diagnostic history. Compute fills/hour including DCA and report cycles/hour separately over the trailing 60 minutes.

- [ ] **Step 7: Run focused SMC engine tests**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_auto.py -v`

Expected: old state-machine tests pass unchanged in SMC mode; new scalp tests cover the entire signal-to-cycle path.

### Task 5: Exposing Mode Selection and Diagnostics in the API/Dashboard

**Files:**
- Modify: `app/paper_api.py`
- Modify: `app/main.py`
- Test: `tests/test_paper_api.py`

**Interfaces:**
- Produces: `POST /api/paper/auto/strategy` accepting `{"strategy_mode": "smc" | "scalp_9m_3m"}` and returning the updated auto status.
- Consumes: `SMCAutoEngine.set_strategy_mode(...)` and extended status fields from Task 4.

- [ ] **Step 1: Write failing API and dashboard tests**

Assert valid mode selection persists; invalid modes return validation errors; switching mode with an active cycle is rejected; an unknown legacy position blocks automated mode startup with an explicit reason; markup and rendering cover local/advisory bias, cycle legs/risk-to-stop/realized P&L/SL/TP, last decision, fill/hour, cycle/hour, funnel counts, and history/data-quality state.

- [ ] **Step 2: Implement the strategy-selection API**

Add a strict Pydantic request model and route. Surface cycle-state conflicts as HTTP 409 with a user-facing reason; preserve existing `/auto/control` actions and response semantics.

- [ ] **Step 3: Implement the dashboard selector and status view**

Add an opt-in SMC/scalp selector; keep the existing SMC selection as the default. Disable mode changes while a cycle is open and render diagnostics using `textContent` rather than injecting server strings as HTML.

- [ ] **Step 4: Run focused API tests**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_paper_api.py -v`

Expected: API persistence, switch lock, diagnostics fields and existing control UI tests pass.

### Task 6: Adding a Read-Only Scalp Replay and Updating User Documentation

**Files:**
- Create: `app/scalp_replay.py`
- Modify: `app/cli.py`
- Modify: `README.md`
- Modify: `docs/superpowers/specs/2026-10-27-smc-auto-paper-design.md`
- Modify: `docs/superpowers/plans/2026-10-27-smc-auto-paper.md`
- Test: `tests/test_smc_auto.py`
- Test: `tests/test_scalp_replay.py`

**Interfaces:**
- Produces: `ScalpReplayReport(fills_per_hour: float, cycles_per_hour: float, take_profit_cycles: int, stop_loss_cycles: int, max_drawdown: Decimal, net_pnl: Decimal, spread_cost: Decimal)` and `replay_scalp(ticks: pd.DataFrame, symbol: str) -> ScalpReplayReport`.
- Produces: `python -m app.cli replay-scalp --symbol XAUUSDm --days N`; read-only against parquet and paper SQLite, no orders or state writes.

- [ ] **Step 1: Write failing replay tests**

Use deterministic tick fixtures to assert a complete 9m/3m sequence, DCA fill counting versus independent cycles, the exact 2× spread floor, shared TP/SL closure, pessimistic same-bar TP/SL ordering, explicit quote-gap overshoot labeling, and no store/database writes. Add a parser test for positive `--days` and required symbol.

- [ ] **Step 2: Implement replay using shared strategy/data-quality primitives**

Replay only closed candles and the same scalp criteria as Task 4. Use pessimistic stop-first ordering when a bar's range touches both TP and SL; label replay output as an estimate, not live performance.

- [ ] **Step 3: Add CLI options and report formatting**

Validate a positive day window and symbol; report actual observed fills/hour and cycle/hour without changing the target or strategy when the rate is low.

- [ ] **Step 4: Update strategy docs**

Document that original SMC remains H4/9m/3m with liquidity target and RR ≥ 1:2; add scalp-specific 9m local bias, H4 advisory, TP, DCA, risk, data-quality, telemetry and replay instructions.

- [ ] **Step 5: Run replay tests and inspect the saved-data result**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_scalp_replay.py -v`

Run: `.venv\Scripts\python.exe -m app.cli replay-scalp --symbol XAUUSDm --days 5`

Expected: a bounded read-only report includes the observed fill/cycle rates and risk/return measures; any result below 2–3 fills/hour is reported without silently loosening the strategy.

- [ ] **Step 6: Run the full regression suite**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -v`

Expected: all legacy and new tests pass.

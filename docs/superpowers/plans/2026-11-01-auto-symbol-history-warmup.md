# Automatic Symbol History Warm-Up Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Automatically backfill insufficient tick history for the selected symbol, report warm-up progress, and keep SMC auto-entry blocked until required closed bars are verified.

**Architecture:** Extend the existing market-data service to fetch historical ranges through its owned MT5 feed and persist ticks in the existing Parquet store. The SMC engine coordinates deduplicated background warm-up jobs at startup and on symbol changes, publishes progress in its existing status response, and remains fail-closed. The paper UI displays those status fields through its existing polling.

**Tech Stack:** Python, asyncio, FastAPI, pandas, Parquet, existing browser JavaScript and unittest suites.

**Spec:** `docs/superpowers/specs/2026-11-01-auto-symbol-history-warmup-design.md`

## Global Constraints

- Warm-up requires 14 closed 9-minute bars, 5 closed 20-minute bars, and 9 closed 4-hour bars.
- Retry a failed backfill up to three times after the initial attempt.
- Reuse the app's existing tick store, market-data lifecycle, and history rules.
- Never create a competing MT5 session, fabricate candles, lower warm-up requirements, or enter while history is incomplete.
- Backfill only as much history as required; retain paper position management and risk behavior.

## Review Focus

- MT5 returns an error or no ticks for a historical range: report the failure, retry at most three times, and remain blocked. Test in Task 1 and Task 2.
- Fetches succeed but still produce too few closed bars: expand the requested history window only up to the configured snapshot period, then remain blocked. Test in Task 2.
- User changes symbol while a backfill is running: stale work must not mark the newly selected symbol ready. Test in Task 2.
- Concurrent polling and backfill contend for the shared MT5 feed: keep access serialized without preventing status requests from reporting progress. Test in Task 1.
- Warm-up occurs while auto is disabled or during app startup: status must still show the correct warm-up state, and enabling auto must remain fail-closed. Test in Tasks 2 and 3.

---

### Task 1: Fetch and Persist History Through the Shared MT5 Feed

**Files:**
- Modify: `app/market_data.py`
- Modify: `app/ingestion.py` only if a shared tick-normalization helper is needed
- Test: `tests/test_market_data.py`

**Interfaces:**
- Produces: `async def fetch_history_range(self, symbol: str, start_msc: int, end_msc: int) -> list[dict[str, Any]]` on `MT5MarketDataService`. It fetches a bounded range through the service's existing `MT5Feed`; `None`/MT5 errors raise `HistoryUnavailableError`, and successful results are time-ordered. It does not create or close a second feed.
- The engine persists returned history with `ParquetTickStore`; keep the service fetch method independent of engine state.

- [ ] **Step 1: Write failing market-data tests**

Add tests that assert a range fetch returns sorted ticks for the requested symbol, surfaces MT5 `None`/fetch errors as `HistoryUnavailableError`, and uses the existing feed rather than constructing another `MT5Feed`.

- [ ] **Step 2: Run the focused tests and verify they fail**

Run: `python -m unittest tests.test_market_data -v`
Expected: the new tests fail because the history-range interface is not implemented.

- [ ] **Step 3: Implement the shared-feed history-range method**

Implement `MT5MarketDataService.fetch_history_range(...)`, convert feed failures to the existing history error type, and serialize access to the shared feed so the polling loop and history fetch cannot issue overlapping MT5 calls. Keep the event loop responsive while a range fetch is in progress.

- [ ] **Step 4: Run the focused tests and verify they pass**

Run: `python -m unittest tests.test_market_data -v`
Expected: all market-data tests pass, including the new error and shared-feed cases.

### Task 2: Coordinate Background Warm-Up and Retry in the SMC Engine

**Files:**
- Modify: `app/smc_auto.py`
- Modify: `app/main.py`
- Test: `tests/test_smc_auto.py`

**Interfaces:**
- Produces: add these fields to `AutoTradingStatus`: `history_state: Literal["checking", "backfilling", "ready", "unavailable"]`, `history_attempt: int`, `history_progress: str | None`, and `history_error: str | None`.
- Produces: `schedule_history_warmup(self, symbol: str) -> None` on `SMCAutoEngine`, which starts or reuses one background task per symbol. The app lifespan schedules the configured symbol at startup, and the watch route schedules the new symbol after resetting symbol-specific engine state.
- The worker uses Task 1's `fetch_history_range`, persists received ticks to the existing `ParquetTickStore`, rebuilds closed frames, and calls the existing warm-up validation. It retries failed range requests three times after the initial attempt. If successful requests still yield insufficient bars, it expands the lookback in bounded five-day windows, capped at `settings.snapshot_days`.

- [ ] **Step 1: Write failing engine tests**

Add tests asserting: startup schedules warm-up when cached history is insufficient; the job reports checking/backfilling progress and becomes ready only after required bars are present; transient failures recover within three retries; four failed attempts or insufficient history at the lookback cap leave the engine unavailable and blocked; and completion for a previously selected symbol cannot mark the current symbol ready.

- [ ] **Step 2: Run the focused tests and verify they fail**

Run: `python -m unittest tests.test_smc_auto -v`
Expected: the new tests fail because background warm-up state and scheduling are absent.

- [ ] **Step 3: Implement warm-up state and the deduplicated background worker**

Implement the status fields and `schedule_history_warmup`. Reuse the current local-history load and closed-bar validator; do not make a symbol ready until validation succeeds. Maintain state per active symbol, update progress as each bounded window/retry runs, and ignore stale completion for the selected engine state. Schedule the initial warm-up from the async app lifespan; the watch route schedules warm-up after `on_symbol_changed` resets and loads the newly selected symbol.

- [ ] **Step 4: Run the focused tests and verify they pass**

Run: `python -m unittest tests.test_smc_auto -v`
Expected: warm-up scheduling, retries, insufficient-history blocking, and symbol-switch tests pass.

### Task 3: Expose Warm-Up Progress Through the Paper API and UI

**Files:**
- Modify: `app/paper_api.py`
- Modify: `app/main.py`
- Test: `tests/test_paper_api.py`

**Interfaces:**
- Consumes: Task 2's `AutoTradingStatus` fields and `schedule_history_warmup` behavior.
- The existing `GET /api/paper/auto/status` response exposes the new status fields. The existing `POST /api/paper/watch` selects the symbol, resets engine state, and schedules warm-up without waiting for the backfill to finish.

- [ ] **Step 1: Write failing API and UI tests**

Add tests asserting the watch request returns the selected symbol before warm-up completes, auto status exposes the warm-up state/progress/error fields, and rendered UI includes a visible warm-up status with attempt/progress and failure reason.

- [ ] **Step 2: Run the focused tests and verify they fail**

Run: `python -m unittest tests.test_paper_api -v`
Expected: the new assertions fail because watch does not schedule background work and the UI does not render history progress.

- [ ] **Step 3: Connect symbol selection and render the status**

Update the watch route to trigger Task 2's background scheduling without awaiting completion. Render history state, attempt, progress, and error from the existing auto-status polling; preserve current auto controls and error display.

- [ ] **Step 4: Run focused and regression tests**

Run: `python -m unittest tests.test_paper_api tests.test_smc_auto tests.test_market_data -v`
Expected: all selected tests pass, including existing paper-trading and recovery-gate tests.

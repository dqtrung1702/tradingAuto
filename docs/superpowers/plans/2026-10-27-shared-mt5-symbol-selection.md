# Shared MT5 Symbol Selection Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Load canonical symbols from MT5 and make the app's single selected symbol control paper orders, chart snapshots, and liquidity analysis.

**Architecture:** Initialize the shared MT5 feed independently from any configured symbol, resolve user selections to the exact broker-provided symbol name, and retain that canonical name across quotes and watchlists. Keep the existing paper service as the server-side source of the selected symbol; analysis endpoints and the UI use that state, while preview/open requests are rejected if they refer to a stale or different selection.

**Tech Stack:** Python 3.11, FastAPI, unittest, embedded HTML/JavaScript, MetaTrader5 feed abstraction.

**Spec:** `docs/superpowers/specs/2026-10-27-shared-mt5-symbol-selection-design.md`

## Global Constraints

- One server-side symbol selection drives chart, analysis, and new paper orders.
- Use the exact canonical symbol name returned by MT5, including broker case and suffix.
- If the configured symbol is unavailable, choose the first supported listed symbol; if none is supported, report an explicit error and do not claim readiness.
- Keep open-position and currency-conversion symbols watched after changing the selected symbol.
- Analysis reads parquet data for the selected symbol and never substitutes another symbol's data.
- MT5 is quote/metadata-only: do not call account, position, or broker order APIs.
- Do not overwrite or stage unrelated worktree changes or generated parquet/log changes.

## Review Focus

- Configured symbol missing or differently cased/suffixed in MT5: symbol listing still succeeds and a canonical supported default is selected. Test in Task 2.
- MT5 symbol-list failure: return a visible API/UI error rather than an empty success. Test in Task 2.
- No listed symbol has supported trade metadata: block new orders and explain why. Test in Task 2.
- Switching the selected symbol while positions are open: retain open-position and conversion symbols in the market-data watchlist. Test in Task 2.
- No parquet history for the selected symbol: analysis reports no data for that symbol and does not return another symbol's snapshot. Test in Task 3.

---

### Task 1: Resolve MT5 Symbols Using Broker-Canonical Names

**Files:**
- Modify: `app/ingestion.py`
- Modify: `app/market_data.py`
- Test: `tests/test_market_data.py`

**Interfaces:**
- Produces: `MT5Feed.list_symbols() -> list[Any]` initializes the MT5 session without selecting `settings.symbol`.
- Produces: `MT5Feed.ensure_ready(symbol: str) -> None` resolves case-insensitively against MT5's listed names, then calls MT5 with the exact canonical name or raises a clear error.
- Produces: `MT5MarketDataService.get_symbols() -> list[SymbolSpec]` preserves each MT5 symbol name; quote lookup and watchlists preserve those canonical names.

- [ ] **Step 1: Write failing tests** in `tests/test_market_data.py`:
  - `test_list_symbols_does_not_require_configured_symbol` asserts MT5 names are returned when `settings.symbol` is absent from the fake terminal.
  - `test_ensure_ready_uses_canonical_mt5_symbol_name` asserts a case-insensitive request selects the exact broker name, including case and suffix.
  - `test_market_data_preserves_canonical_symbol_name` asserts the returned `SymbolSpec.symbol` and tick-fetch symbol keep the broker spelling.
- [ ] **Step 2: Run the focused tests** with `python -m unittest tests.test_market_data -v`; confirm failures reproduce the default-symbol prerequisite or canonical-name mismatch.
- [ ] **Step 3: Implement MT5 initialization/listing and canonical-name resolution** in `app/ingestion.py`, then preserve canonical names through `app/market_data.py`.
- [ ] **Step 4: Run focused market-data tests** with `python -m unittest tests.test_market_data -v`; expect all tests to pass, including the existing shared-session lifecycle tests.
- [ ] **Step 5: Commit** the feed and market-data implementation with its tests.

### Task 2: Make Paper Trading Own and Enforce the Shared Selection

**Files:**
- Modify: `app/paper_api.py`
- Modify: `app/market_data.py` if watchlist normalization needs adjustment
- Test: `tests/test_paper_api.py`

**Interfaces:**
- Consumes: `MT5MarketDataService.get_symbols()` returns `SymbolSpec` instances with canonical broker names.
- Produces: `PaperTradingService.selected_symbol` contains the canonical selected symbol; `select_symbol(symbol: str) -> None` accepts a case-insensitive match and stores its canonical name.
- Produces: `preview_order()` and `open_position()` reject requests whose symbol is not the current selection.
- Produces: selection changes update the watchlist without removing open-position or currency-conversion symbols.

- [ ] **Step 1: Write failing API/service tests** in `tests/test_paper_api.py`:
  - `test_recover_selects_first_supported_symbol_when_configured_symbol_is_missing` asserts the first supported MT5 name becomes the selected symbol.
  - `test_select_symbol_stores_broker_canonical_name` asserts a case-insensitive request stores the exact MT5 spelling.
  - `test_symbols_api_returns_mt5_listing_error` asserts the endpoint returns HTTP 503 with the MT5 failure detail, not an empty list.
  - `test_no_supported_symbols_blocks_new_orders` asserts readiness is false and opening returns an explicit unsupported-symbol error.
  - `test_preview_rejects_symbol_different_from_selection` and `test_open_rejects_symbol_different_from_selection` assert stale requests cannot preview or create a position after switching.
  - `test_selection_keeps_open_position_symbols_watched` asserts active position and conversion symbols remain in the watchlist.
- [ ] **Step 2: Run those focused tests** with `python -m unittest tests.test_paper_api -v`; confirm expected failures before implementation.
- [ ] **Step 3: Implement canonical selection and selection-bound preview/open validation** in `app/paper_api.py`; preserve all active-position watchlist entries.
- [ ] **Step 4: Run API and market-data tests** with `python -m unittest tests.test_paper_api tests.test_market_data -v`; expect all to pass.
- [ ] **Step 5: Commit** the paper-selection behavior and its tests.

### Task 3: Route Chart and Analysis Through the Shared Selection

**Files:**
- Modify: `app/main.py`
- Modify: `README.md`
- Test: `tests/test_paper_api.py`

**Interfaces:**
- Consumes: `request.app.state.paper_service.selected_symbol` from Task 2.
- Produces: `/api/snapshot` and `/api/liquidity-pools` call their analyzer functions with the current selected symbol.
- Produces: the existing symbol dropdown refreshes chart snapshot and liquidity pools after a successful selection; preview and open payloads use the current server-selected symbol.

- [ ] **Step 1: Write failing endpoint tests** in `tests/test_paper_api.py`:
  - `test_snapshot_uses_selected_symbol` and `test_liquidity_pools_use_selected_symbol` assert the analyzer receives the server-selected canonical symbol.
  - `test_snapshot_does_not_fall_back_when_selected_symbol_has_no_data` asserts the route returns HTTP 404 when that symbol has no history, even if configured-symbol data exists.
- [ ] **Step 2: Run the focused endpoint tests** with `python -m unittest tests.test_paper_api -v`; confirm they fail because the analysis endpoints currently use configuration defaults.
- [ ] **Step 3: Implement shared-symbol routing and UI refresh** in `app/main.py`; on selection, clear stale preview state, refresh analysis, and show API failures explicitly.
- [ ] **Step 4: Ensure startup loads the selected-symbol status before the first chart request**, so the page does not initially display the configured symbol's analysis while the shared selection is being resolved.
- [ ] **Step 5: Update README** with shared symbol selection, canonical broker names, and the behavior when analysis data is unavailable.
- [ ] **Step 6: Run all tests and frontend checks:** `python -m unittest discover -v`, `git diff --check`, and `node --check` on the embedded inline script; expect all tests and checks to pass.
- [ ] **Step 7: Review the full feature diff** and verify no MT5 account/position/order APIs are used; commit only the implementation, tests, and documentation for this feature.

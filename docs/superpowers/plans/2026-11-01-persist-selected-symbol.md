# Persist Selected Symbol Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Keep the last supported paper-trading symbol selected across backend restarts and prevent stale dashboard responses from reverting the dropdown or chart data.

**Architecture:** Add one persisted selected-symbol value to the existing `PaperStore` SQLite database. `PaperTradingService.recover()` restores and validates it, while `select_symbol()` saves the canonical supported symbol before changing in-memory state. The dashboard tracks selection changes so older polling responses cannot render stale status.

**Tech Stack:** Python, SQLite, FastAPI, embedded dashboard JavaScript, `unittest`.

**Spec:** `docs/superpowers/specs/2026-11-01-persist-selected-symbol-design.md`

## Global Constraints

- Use the existing SQLite store and frontend patterns; do not add dependencies.
- A selected supported symbol remains selected after a service/process restart using the same database.
- Missing/unsupported persisted symbols fall back to a supported symbol without preventing startup.
- An older in-flight poll cannot revert the dropdown after a newer selection succeeds.
- An older in-flight snapshot or liquidity-pool response cannot overwrite the dashboard after a newer selection succeeds.
- Run focused tests and the full test suite; preserve unrelated worktree changes.

## Review Focus

- No stored value: startup must retain the existing configured-symbol behavior; cover in the recovery test.
- Stored symbol is valid but has different casing: resolve to and persist the canonical broker symbol; cover in the recovery test.
- Stored symbol is now unsupported or absent: fall back to a supported symbol and replace the stale value; cover in the recovery test.
- SQLite save fails during a user selection: do not report or retain an unsaved selection; cover in the service test.
- A poll started before a successful selection completes afterward: it must not render the old symbol; cover with a browser regression scenario using delayed mocked API responses.
- A snapshot or liquidity-pool request started before a successful selection completes afterward: it must not render old-symbol data or stale error UI; cover with delayed browser responses.

---

### Task 1: Persist the Selected Symbol in SQLite

**Files:**
- Modify: `app/paper_store.py`
- Test: `tests/test_paper_store.py`

**Interfaces:**
- Produces `PaperStore.get_selected_symbol() -> str | None`.
- Produces `PaperStore.save_selected_symbol(symbol: str) -> None`.
- Persist the value in a one-row `paper_selected_symbol` table created by `PaperStore.initialize()`.

- [x] **Step 1: Write failing persistence tests**

Add tests that a missing value returns `None`, a saved symbol is returned, and a reopened store returns the saved value.

- [x] **Step 2: Run the focused tests and verify they fail**

Run: `.venv\Scripts\python.exe -m unittest tests.test_paper_store.PaperStoreTests.test_selected_symbol_defaults_to_none tests.test_paper_store.PaperStoreTests.test_selected_symbol_survives_reopen -v`

Expected: FAIL because the selected-symbol store methods do not exist.

- [x] **Step 3: Implement the SQLite table and store methods**

Create the table during `initialize()` and use a parameterized insert/upsert for the single saved value.

- [x] **Step 4: Run the focused tests and verify they pass**

Run: `.venv\Scripts\python.exe -m unittest tests.test_paper_store -v`

Expected: PASS.

### Task 2: Restore and Save the Canonical Supported Symbol

**Files:**
- Modify: `app/paper_api.py`
- Test: `tests/test_paper_api.py`

**Interfaces:**
- Consumes `PaperStore.get_selected_symbol() -> str | None` and `PaperStore.save_selected_symbol(symbol: str) -> None`.
- `PaperTradingService` continues exposing `selected_symbol` and `select_symbol(symbol: str) -> None`.

- [x] **Step 1: Write failing service tests**

Test that recovery restores a valid saved symbol across service instances, canonicalizes case-insensitive matches, falls back from an unsupported saved symbol and persists the fallback, and preserves configured-symbol behavior when no value is saved. Test that selecting a symbol saves its canonical name, and a store-save exception leaves the current selection unchanged.

- [x] **Step 2: Run the focused tests and verify they fail**

Run: `.venv\Scripts\python.exe -m unittest tests.test_paper_api.PaperApiTests -v`

Expected: FAIL because recovery and selection do not use the persisted value.

- [x] **Step 3: Implement restore, validation, fallback, and save ordering**

During `recover()`, prefer a saved value only if it resolves to a supported broker spec; otherwise retain the current configured-symbol/first-supported fallback and persist the resolved canonical symbol. In `select_symbol()`, save the canonical spec symbol before updating `_selected_symbol` or the watchlist.

- [x] **Step 4: Run the focused API tests and verify they pass**

Run: `.venv\Scripts\python.exe -m unittest tests.test_paper_api -v`

Expected: PASS.

### Task 3: Ignore Stale Dashboard Poll Responses

**Files:**
- Modify: `app/main.py`

**Interfaces:**
- Keep the existing `/api/paper/status`, `/api/paper/symbols`, and `/api/paper/watch` API contracts unchanged.
- A completed user selection is newer than any `loadPaper()` request started before that selection.

- [x] **Step 1: Reproduce the race in a browser**

Use delayed mocked responses for `/api/paper/status` and `/api/paper/symbols`: start a poll reporting the old symbol, complete a successful `/api/paper/watch` for another symbol, then release the old poll. Verify the dropdown incorrectly reverts before the fix.

- [x] **Step 2: Implement selection-version checks and refresh sequencing**

Track a monotonically increasing selection revision. A `loadPaper()` operation must not render status or symbol-list responses if its captured revision is stale. After a selection, wait for or supersede any in-flight poll and fetch current state before marking the shared dashboard symbol ready.

- [x] **Step 3: Repeat the browser scenario and verify it passes**

Expected: the older poll cannot change the dropdown or mark the dashboard ready for the old symbol; the new selection remains visible.

- [x] **Step 4: Ignore stale chart and liquidity-pool responses**

Capture the selection revision at the start of `loadSnapshot()` and `loadPools()`. Before rendering data, and before applying error UI, ignore a response whose revision is no longer current. Browser regressions confirmed delayed old-symbol snapshot and pool responses cannot overwrite EURUSD data after selection.

### Final Verification

- [x] Run: `.venv\Scripts\python.exe -m unittest discover -s tests -v`
- [x] Verify all tests pass and inspect `git status --short` to ensure unrelated changes, including `logs/app.log`, remain untouched.

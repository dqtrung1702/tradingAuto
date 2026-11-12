# Persist Selected Symbol Design

## Intent

Keep the user's selected paper-trading symbol instead of unexpectedly returning to the configured default. The dashboard polls paper status every two seconds and rebuilds the symbol dropdown; there is no explicit browser page reload in this flow. The selected symbol currently exists only in `PaperTradingService` memory, so a backend process restart initializes it from configuration. An in-flight poll can also render an older status after a symbol change.

## Goals

- Restore the last supported selected symbol from the existing paper-trading SQLite database at startup.
- Fall back safely to the configured or first supported symbol if the stored choice is no longer available, then persist the valid choice.
- Ensure stale polling responses cannot replace a more recent user selection in the UI.
- Cover persistence, fallback, and frontend request ordering with regression tests.

## Non-goals

- Persist other dashboard preferences or change the configured default.
- Change trading, warm-up, or symbol-validation behavior beyond preserving the selected symbol.
- Add a browser-storage workaround for state already owned by the backend.

## Approaches

1. Ignore stale frontend polls only: prevents transient dropdown reversion, but does not survive backend restarts.
2. Persist the selection only: survives restarts, but an older poll can still briefly overwrite the dropdown.
3. Persist in SQLite and guard against stale polling: selected because it addresses both observed failure modes without adding another source of truth.

## Chosen design

Store the normalized, supported selection in the existing paper-trading SQLite database. Load and validate it during recovery; if invalid or missing, use the existing safe fallback and persist that result. On the dashboard, prevent a polling response started before a newer symbol selection from rendering its stale selected symbol. Preserve existing polling cadence and API behavior.

## Constraints and acceptance

- Use the existing SQLite store and frontend patterns; do not add dependencies.
- A selected supported symbol remains selected after a service/process restart using the same database.
- Missing/unsupported persisted symbols fall back to a supported symbol without preventing startup.
- An older in-flight poll cannot revert the dropdown after a newer selection succeeds.
- Run focused tests and the full test suite; preserve unrelated worktree changes.

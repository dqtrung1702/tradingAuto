# Automatic Symbol History Warm-Up Design

## Intent

When the user selects a symbol, automatically inspect its saved tick history and
backfill from MT5 in the background when the closed candles required by the SMC
auto engine are missing. Run the same check for the configured symbol at app
startup so warm-up does not depend on reselecting it.

## Goals

- Keep auto-entry blocked until history validation succeeds.
- Report whether history is being checked, backfilled, ready, or unavailable,
  including useful progress and the latest failure reason.
- Retry a failed backfill up to three times. If it still fails or history remains
  incomplete, keep auto blocked and expose the reason.
- Reuse the app's existing tick store, market-data lifecycle, and history rules.

## Non-goals

- Do not fabricate candles, lower warm-up requirements, or place real MT5 orders.
- Do not change paper position management or risk rules.
- Do not backfill the full retention period unless the warm-up requirements need it.

## Constraints

- Warm-up currently requires 14 closed 9-minute bars, 5 closed 20-minute bars,
  and 9 closed 4-hour bars.
- Symbol changes already reset engine history and setup state; the current
  history loader only reads local Parquet data.
- The existing backfill helper is not connected to symbol selection and must not
  create a competing MT5 session for this feature.
- Selecting a symbol should remain responsive while backfill runs.

## Approaches

1. **Synchronous backfill during symbol selection:** simpler, but keeps the
   request and UI waiting and cannot report useful intermediate progress.
2. **Background backfill with status reporting (selected):** keeps selection
   responsive and lets the UI show progress and failure reasons; requires
   coordinated background work and status updates.

The background approach was selected to support progress reporting and avoid
blocking symbol selection.

## Proposed behavior

On startup and after symbol selection, inspect the selected symbol's local
history and validate the resulting closed frames. If insufficient, backfill
only a history range adequate for warm-up, persist the ticks, rebuild the
frames, and validate again. Backfill work runs in the background, reports
progress, and makes up to three retries after an initial failure. If MT5 cannot
provide sufficient history, retain a blocked auto status with an actionable
reason; never treat an empty or partial fetch as success.

Work for outdated symbols must not mark the currently selected symbol ready.
Repeated checks for the same symbol should not launch overlapping backfills.
Existing position management continues while new auto entries are blocked.

## Builder decisions

Choose the smallest status/API/UI integration consistent with existing patterns;
ensure MT5 history fetching uses the app's existing market-data lifecycle,
validate actual closed bars after fetching, and test retry, progress, symbol
switching, startup warm-up, and fail-closed behavior.

# Local MT5-Priced Paper Trading Design

**Status:** Draft for user review  
**Date:** 2026-10-26

## 1. Purpose

Add a local paper-trading workspace to RadarTrading. MetaTrader 5 (MT5) supplies
market quotes and instrument metadata only. The app simulates orders, positions,
balance, profit/loss, and stop-loss/take-profit handling itself. It must never
send an order to the broker or read the live account's balance or positions.

The intended use is one person trading virtually in the existing web app on the
same Windows computer where the MT5 terminal is running. The app and price feed
are available only while that computer and the app are running.

## 2. Existing project context

- `app/main.py` provides a FastAPI app, an embedded chart UI, snapshot and
  liquidity-pool APIs, and a startup task that bootstraps MT5 ingestion.
- `app/ingestion.py` initializes MT5, fetches ticks, and currently condenses
  them to per-second extremes before persisting them for analysis.
- The current app has no paper-trading order API or persistent position store.
- `app/config.py` currently defaults the web server to `0.0.0.0` and contains a
  Telegram token default. The working tree also has pre-existing edits in
  `app/main.py` and `logs/app.log`; implementation must preserve them.
- No project test files were found in the repository scan.

The existing chart, zone analysis, parquet history, and CLI behavior are to
remain intact.

## 3. Agreed requirements

1. **Paper trading only.** Open, close, and stop/target actions update virtual
   state only. No MT5 trade execution API is used.
2. **Price source.** Use raw MT5 Bid/Ask ticks. Do not use the per-second
   aggregated parquet data to decide trade fills or SL/TP events.
3. **Trading controls.** Support market Buy/Sell, manual close, and symbol
   selection from MT5. Default the selection to XAUUSD and keep the currently
   selected symbol subscribed for a fresh order quote. Pending orders and
   automatic strategy execution are out of scope.
4. **Order inputs.** Require manual volume (lot), stop loss, and take profit
   when opening a position. Confirm the complete order preview before
   accepting it.
5. **Virtual account.** Start with 500 USD and 1:200 leverage. Persist the
   account and trade history across app restarts.
6. **Downtime recovery.** On startup, request and replay MT5 historical ticks
   after the last processed tick so that SL/TP events during downtime can be
   simulated in their historical order.
7. **Local access only.** The web app must not be reachable from another
   computer or the public Internet in this scope.
8. **Safety boundary.** The MT5 adapter may read quotes and symbol contract
   metadata only. It must not read live account balances/positions or call
   broker order APIs.

## 4. Recommended architecture

Add a paper-trading service to the existing FastAPI backend and share one
MT5-feed lifecycle with the existing ingestion pipeline. This avoids separate
MT5 `initialize`/`shutdown` lifecycles while keeping order simulation separate
from market-data ingestion and analysis.

### Components

- **MT5 market-data adapter:** Owns MT5 initialization and reconnect behavior;
  lists symbols, reads symbol metadata, and delivers ordered raw ticks for
  requested symbols. It exposes no order-placement or account-state methods.
- **Paper-trading engine:** Applies order validation, quote-side execution,
  P&L, margin, and SL/TP rules to virtual positions.
- **SQLite paper store:** Persists the virtual account, open positions,
  completed trades, and per-symbol tick-recovery cursors using transactions.
  Keep this separate from parquet analytics data.
- **FastAPI trading routes:** Return account/feed/position/history state and
  accept simulated open/close requests. Preserve existing analysis routes.
- **Existing web UI:** Retain the current chart and add a paper-trading panel
  that uses same-origin API requests.

### Data flow

1. The backend starts one shared MT5 market-data lifecycle.
2. Raw ticks for the configured/default symbol, the symbol selected in the
   trading panel, and symbols needed by active positions are delivered in
   timestamp order to the paper engine. The existing per-second parquet
   aggregation continues for analysis.
3. The engine stores the newest processed tick cursor after processing it.
   Ticks are deduplicated on recovery, including overlap around the cursor.
4. A user submits a market order in the UI. The backend revalidates the symbol,
   volume step, quote freshness, margin, and SL/TP direction before committing
   a virtual position.
5. Each incoming tick updates unrealized P&L and checks SL/TP. Completed
   positions and realized P&L are committed atomically to SQLite.
6. On restart, the engine replays historical ticks in bounded, ordered batches
   before declaring recovery complete. If a required history range is
   unavailable, it preserves affected positions, marks recovery unresolved,
   reports the problem, and pauses new opens until recovery is resolved.

## 5. Simulation rules

- Market Buy opens at Ask; market Sell opens at Bid.
- A Buy position is valued and closed using Bid. A Sell position is valued and
  closed using Ask.
- Buy SL/TP levels must be below/above the entry respectively. Sell SL/TP
  levels must be above/below the entry respectively.
- Validate lot size against the selected symbol's minimum, maximum, and volume
  step. Validate prices against its tick size and digits.
- Calculate unrealized and realized P&L from the virtual position and supported
  symbol contract metadata; calculate margin using the virtual 1:200 leverage.
  Do not use the live account's balance, leverage, or position data.
- Reject an opening order if its required margin exceeds available virtual
  margin. The first version does not perform margin-call liquidation or model
  commission, swap, or financing fees; display that P&L is gross of those costs.
- Check protective levels against the executable close-side quote on every raw
  tick: Bid for Buy positions and Ask for Sell positions.
- If price gaps across a protective level, simulate a fill at the first
  observed executable quote beyond the level, not at the requested level.
- If symbol metadata or a required currency conversion is unavailable, disable
  that symbol for paper orders and explain why rather than displaying
  misleading USD P&L or margin.
- When MT5 is disconnected or the latest quote is stale (more than five
  seconds), disable new opens and show the feed as stale. Existing positions
  remain persisted and are checked when ticks resume.

## 6. API and UI behavior

Add same-origin APIs for:

- feed status and symbol choices;
- virtual account summary (balance, equity, used/free margin, leverage);
- open positions and completed trade history;
- opening a market Buy/Sell paper position;
- manually closing a paper position.

The web panel shows connection/quote freshness, selected symbol, lot, SL, TP,
and a confirmation preview before opening. It also shows account metrics, open
positions with live P&L and a close action, and completed trades with exit
reason (manual, SL, or TP). API validation and errors are authoritative; hiding
an invalid option in the UI is not sufficient.

Use a loopback host (`127.0.0.1`) and same-origin requests. Until a separate
authenticated remote-access design is approved, reject non-loopback bind
addresses for the paper-trading app.

## 7. Configuration and security

- Keep MT5 credentials out of the web form. The current terminal session is
  only a market-data source; its account type does not affect the virtual
  account.
- Remove the committed Telegram token from source defaults and read it only
  from environment configuration. The previously exposed token must be rotated
  by the user before relying on Telegram notifications.
- Restrict CORS to same-origin or remove it where same-origin requests suffice.
- Do not log credentials, full environment settings, or sensitive order
  payloads.
- Keep the market-data interface structurally separate from broker trading
  methods. Tests and review must verify that paper actions cannot call MT5
  order APIs.

## 8. Error handling and recovery

- MT5 initialization, symbol metadata, stale prices, and history-replay errors
  must be visible in the API/UI and logged with actionable details.
- Never treat missing quotes or missing historical ticks as a successful
  recovery or as an untriggered stop.
- Do not accept a new position while feed recovery is unresolved or quote data
  is stale.
- Use SQLite transactions and idempotent processing so reconnects or overlapping
  tick batches cannot duplicate a position close or realized P&L.
- A manual close requires a fresh executable quote; otherwise return an
  explicit error and keep the position open.

## 9. Validation plan

Use Python's standard-library `unittest` with a fake market-data adapter; tests
must not require a live terminal or broker account. Cover:

- Buy/Sell entry and close quote sides, realized/unrealized P&L, and margin;
- lot/price precision, SL/TP direction, insufficient margin, and unsupported
  symbol metadata;
- SL and TP triggering on ordered ticks, gap fills, and both-side behavior;
- restart recovery, overlapping tick deduplication, history gaps, stale feed,
  and manual-close failure without a fresh quote;
- API validation and persistence of account/positions/history;
- a guard/test that confirms no MT5 order placement or live account-state APIs
  are used.

Preserve existing app behavior and run the targeted test suite plus a local
FastAPI startup/smoke check. The acceptance criteria are that existing chart and
analysis routes still work, a virtual order changes only SQLite paper state,
SL/TP and history survive restart/replay, and no order is visible in or sent to
the MT5 account.

## 10. Open implementation assumptions for review

- One virtual account is sufficient for the first release.
- SL/TP inputs are absolute symbol prices, not pip distances.
- Gross P&L excludes commission, swap, and financing costs.
- A virtual position is not forcibly liquidated on a margin call in this
  release; new opens are rejected when free margin is insufficient.
- Symbol discovery can return many broker symbols, but only symbols with
  complete contract and USD-conversion information are enabled for trading.
- If the local MT5 terminal cannot replay a full downtime interval, new paper
  opens remain paused until the unavailable history is resolved.

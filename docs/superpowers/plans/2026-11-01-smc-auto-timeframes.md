# SMC Auto Timeframes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Change SMC auto to use 9m setup zones and liquidity targets, followed by 3m confirmation.

**Architecture:** Resample closed 3m and 9m frames alongside the existing H4/D1 frames. Advance setup/retest state on 9m closes, evaluate MSS/displacement and ATR-based SL on 3m closes, and select target pools on 9m before falling back to H4. Keep strategy docs and warm-up gates aligned with runtime behavior.

**Tech Stack:** Python, pandas, FastAPI application services, `unittest`.

**Spec:** `docs/superpowers/specs/2026-11-01-smc-auto-timeframes-design.md`

## Global Constraints

- H4 remains the directional-bias timeframe; D1 remains informational.
- Setup zones and first-choice liquidity targets use 9m closed candles.
- MSS/displacement confirmation and its 1.5 × ATR(14) threshold use 3m closed candles.
- SL remains outside the setup zone with a 0.2 × ATR(14) buffer, now calculated from 3m candles.
- H4 remains the target fallback; RR remains at least 1:2.
- Preserve paper-only execution, risk limits, and closed-candle safeguards.
- Do not stage or commit; preserve existing uncommitted changes.

## Review Focus

- An unfinished 9m candle must not create, retest, or invalidate a setup.
- A 3m confirmation closing before the 9m retest candle closes must not enter; a later closed 3m MSS/displacement may enter.
- 3m warm-up must provide 14 closed bars for ATR(14), while setup warm-up requires 5 closed 9m bars.
- Target selection must prefer the nearest valid 9m pool, fall back to H4 only when none is valid, and still enforce RR ≥ 1:2.
- Missing/invalid 3m ATR must block entry rather than silently fall back to another timeframe.

---

### Task 1: Migrate SMC Auto Strategy and Documentation to 9m/3m

**Files:**
- Modify: `app/smc_auto.py`
- Test: `tests/test_smc_auto.py`, `tests/test_smc_strategy.py`
- Modify: `docs/superpowers/specs/2026-10-27-smc-auto-paper-design.md`
- Modify: `docs/superpowers/plans/2026-10-27-smc-auto-paper.md`
- Modify: `README.md`

**Interfaces:**
- Consumes: existing `resample_ticks(ticks, timeframe)`, `find_order_blocks(frame, side)`, `find_fvgs(frame, side)`, `has_mss_displacement(frame, side)`, and `build_pools_for_frame(frame, zones, timeframe=...)`.
- Produces: `SMCAutoEngine` resamples `3min`, `9min`, `4h`, and `1d`; 9m setup/target processing; 3m confirmation/ATR processing.

- [x] **Step 1: Write or adapt failing timeframe regressions**

Update the deterministic state-machine fixtures and assertions in
`tests/test_smc_auto.py` to cover:

- Adapt `test_setup_waits_for_retest_then_mss_displacement_before_entry` to
  assert 9m retest followed by a later 3m confirmation.
- Adapt `test_confirmation_must_close_after_retest_candle_closes` to prove a
  3m close at/before the retest 9m close cannot enter, while a later close can.
- Add `test_setup_uses_only_closed_9m_bars` for setup creation and invalidation.
- Adapt `test_stop_uses_exactly_point_two_of_9m_atr14` and
  `test_stop_does_not_fall_back_when_9m_atr_is_unavailable` to assert 3m ATR.
- Adapt `test_target_prefers_nearest_20m_pool_then_falls_back_to_h4` to assert
  the 9m pool is preferred and H4 is used only when no valid 9m target exists.
- Adapt warm-up tests to require 14 closed 3m bars, 5 closed 9m bars, and 9
  closed H4 bars, and to report each deficient timeframe.
- Rename the Order Block primitive test and use 9m-spaced fixture candles to
  reflect that setup zones now consume 9m data.

Assert that an unfinished 9m bar cannot create or invalidate a setup, early 3m
confirmation cannot enter, 9m pools are preferred to H4, RR below 1:2 blocks
entry, and missing 3m ATR blocks entry.

- [x] **Step 2: Run the focused tests and verify the old timeframe behavior fails**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_auto.py -v`

Expected: FAIL because runtime still uses 20m setup/target and 9m
confirmation/ATR frames.

- [x] **Step 3: Implement the 9m setup/target and 3m confirmation pipeline**

In `app/smc_auto.py`, set `TIMEFRAMES` to `3min`, `9min`, `4h`, and `1d`.
Update `_verify_warmup_history`, `_warm_up_closed_frames`,
`_process_closed_frames`, `_advance_setup`, `_try_mss_entry`, `_select_target`,
and `_stop_price` so restored setup checks, setup creation/retest/invalidation,
and 5-bar setup warm-up use 9m; each new closed 3m candle drives confirmation;
and target selection checks `9m` before `H4`. Compare the 3m candle close
timestamp with `setup.retest_at + TIMEFRAMES["9min"]`. Calculate
MSS/displacement and the SL buffer ATR from 3m, and require 14 closed 3m bars
in warm-up.

- [x] **Step 4: Run focused strategy tests**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_auto.py -v`

Expected: PASS for setup sequencing, confirmation timing, ATR, target fallback, warm-up, and existing risk guards.

- [x] **Step 5: Update the original spec, plan, and README**

Replace the old 20m/9m signal sequence consistently: 9m supplies setup zones,
invalidation, retests, and first-choice TP liquidity; 3m supplies MSS/
displacement and the 1.5 × ATR(14) displacement / 0.2 × ATR(14) SL
calculations; H4 remains the bias timeframe and target fallback. Update the
documented warm-up gate to require 14 closed 3m bars, 5 closed 9m bars, and 9
closed H4 bars. Update the original plan's strategy-specific requirements and
test names as well as README operations guidance. Preserve unrelated
requirements and completed task history.

- [x] **Step 6: Run SMC and full regression suites**

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -p test_smc_*.py -v`

Expected: PASS for all SMC tests.

Run: `.venv\Scripts\python.exe -m unittest discover -s tests -v`

Expected: full suite PASS.

# SMC Auto Timeframes Design

## Intent

Align the SMC auto strategy with the requested faster signal sequence: 9m setup zones and liquidity targets, followed by 3m confirmation.

## Goals

- Build and invalidate OB/FVG setup zones using closed 9m candles.
- Find the nearest opposing liquidity target from 9m, falling back to H4; continue skipping entries when no target exists or RR is below 1:2.
- Confirm retest setups using closed 3m MSS/displacement candles.
- Apply the existing 1.5 × ATR(14) displacement threshold and 0.2 × ATR(14) stop buffer using 3m candles.
- Update warm-up/resampling requirements, tests, implementation plan, and strategy spec together.
- Preserve H4 directional bias, D1 informational behavior, paper-only execution, risk limits, and existing closed-candle safeguards.

## Non-goals

- Change H4 bias logic, account-wide position limits, daily risk limits, volume sizing, or live-trading boundaries.
- Change entry sequencing beyond replacing setup/confirmation/target timeframes.

## Approaches

1. **Update the strategy end-to-end (selected):** migrate setup zones and target pools to 9m, confirmation and ATR calculations to 3m, and update code, tests, spec, and plan. This keeps executable behavior and documentation aligned, with the tradeoff that 9m targets can be closer and more sensitive than 20m targets.
2. **Update only the plan wording:** fast and limited in scope, but the application would continue using 20m setup/targets and 9m confirmation, contradicting the requested behavior.

## Constraints and implementation calls

- Reuse existing tick resampling and closed-candle processing; do not introduce new dependencies.
- Keep H4 as the fallback target timeframe and preserve the existing RR ≥ 1:2 gate.
- Change confirmation-based MSS/displacement and ATR-based stop calculation to 3m.
- Ensure 3m history warm-up has enough closed bars for ATR(14) and confirmed-swing/MSS detection.

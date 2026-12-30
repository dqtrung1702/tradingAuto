from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scratch.optimize_market_context import _eval_rule, _extract_features, _load_or_build_cache
from scratch.verify_market_context import _compute_metrics


def _rule_breakout_stretch(r: dict[str, Any], max_st: float = 2.5) -> bool:
    if r["poi_kind"] in ("range_breakout", "liq_breakout"):
        if r["stretch_dir"] >= max_st or r["stretch_dir"] < 0.0:
            return False
    return True


def _rule_accum_counter_cont(r: dict[str, Any], box_atr: float = 2.2) -> bool:
    lbox = r["boxes"][box_atr]
    if lbox is None:
        return True
    if lbox.status in ("BROKEN_UP", "BROKEN_DOWN") and lbox.elapsed_since_breakout_mins <= lbox.effect_window_mins:
        brk_side = "buy" if lbox.status == "BROKEN_UP" else "sell"
        if r["poi_kind"] in ("ema_pullback", "range_breakout", "liq_breakout") and r["trade"].side != brk_side:
            return False
    return True


def _rule_sweep_in_or_align_box(r: dict[str, Any], box_atr: float = 2.2) -> bool:
    if r["poi_kind"] not in ("sfp_sweep", "v_reversal_breakout", "swing_sweep_div"):
        return True
    lbox = r["boxes"][box_atr]
    if lbox is None:
        return True
    if lbox.status == "ACTIVE" and lbox.box_low <= r["cur_px"] <= lbox.box_high:
        return False
    if lbox.status in ("BROKEN_UP", "BROKEN_DOWN") and lbox.elapsed_since_breakout_mins <= lbox.effect_window_mins:
        brk_side = "buy" if lbox.status == "BROKEN_UP" else "sell"
        if r["trade"].side == brk_side:
            return False
    return True


def _rule_mean_rev_no_trend(r: dict[str, Any]) -> bool:
    if r["poi_kind"] == "range_mean_reversion" and r["leg_count"] >= 1:
        return False
    return True


def _rule_combined(r: dict[str, Any], max_st: float = 2.5, box_atr: float = 2.2) -> bool:
    return (
        _rule_breakout_stretch(r, max_st=max_st)
        and _rule_accum_counter_cont(r, box_atr=box_atr)
        and _rule_sweep_in_or_align_box(r, box_atr=box_atr)
        and _rule_mean_rev_no_trend(r)
    )


def main() -> int:
    data = _load_or_build_cache()
    rows = _extract_features(data)

    for sym in ("XAUUSDc", "BTCUSDc"):
        s_rows = [r for r in rows if r["symbol"] == sym]
        print(f"\n=== OPTIMIZED CONTEXT AUDIT: {sym} (n={len(s_rows)}) ===", flush=True)
        _eval_rule(s_rows, lambda r: True, "Baseline")
        _eval_rule(s_rows, lambda r: _rule_breakout_stretch(r, 2.5), "1.BreakoutStretch(0..2.5)")
        _eval_rule(s_rows, lambda r: _rule_accum_counter_cont(r, 2.2), "2.ContCounterBox(2.2ATR)")
        _eval_rule(s_rows, lambda r: _rule_sweep_in_or_align_box(r, 2.2), "3.SweepBoxAlignOrIn(2.2ATR)")
        _eval_rule(s_rows, _rule_mean_rev_no_trend, "4.MeanRevOnlyLegs0")
        _eval_rule(s_rows, lambda r: _rule_combined(r, 2.5, 2.2), "COMBINED_OPTIMIZED")

        mid = len(s_rows) // 2
        _eval_rule(s_rows[:mid], lambda r: True, "  H1 Baseline")
        _eval_rule(s_rows[:mid], lambda r: _rule_combined(r, 2.5, 2.2), "  H1 COMBINED_OPT")
        _eval_rule(s_rows[mid:], lambda r: True, "  H2 Baseline")
        _eval_rule(s_rows[mid:], lambda r: _rule_combined(r, 2.5, 2.2), "  H2 COMBINED_OPT")

    print("\n=== COMBINED XAU + BTC & PLATEAU CHECK ===", flush=True)
    rows.sort(key=lambda r: r["trade"].entry_utc)
    _eval_rule(rows, lambda r: True, "TOTAL Baseline")
    for st in (2.3, 2.5, 2.7):
        for ba in (1.8, 2.2, 2.6):
            _eval_rule(rows, lambda r, s=st, b=ba: _rule_combined(r, s, b), f"TOTAL OPT(st={st},box={ba})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

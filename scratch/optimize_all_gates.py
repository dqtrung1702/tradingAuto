from __future__ import annotations

import math
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.indicators import atr, rsi
from app.smc_strategy import determine_structure_bias
from scratch.market_context import _detect_accumulation_box_on_frame, _detect_trend_origin
from scratch.optimize_market_context import _eval_rule, _load_or_build_cache
from scratch.verify_market_context import _compute_metrics, _slice_causal


def _extract_rich_features(data: dict[str, Any]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for sym, payload in data["symbols"].items():
        frames = payload["frames"]
        for item in payload["trades"]:
            t = item["trade"]
            trig_tf = item["trigger_tf"]
            setup_tf = item["setup_tf"]
            macro_tf = item["macro_tf"]
            sw_l = int(item["swing_left"])
            m_sw_l = int(item["macro_swing_left"] or sw_l)

            trig_c = _slice_causal(frames.get(trig_tf, pd.DataFrame()), trig_tf, t.entry_utc)
            setup_c = _slice_causal(frames.get(setup_tf, pd.DataFrame()), setup_tf, t.entry_utc)
            macro_c = _slice_causal(frames.get(macro_tf, pd.DataFrame()), macro_tf, t.entry_utc)

            macro_bias = determine_structure_bias(macro_c.tail(80).reset_index(drop=True), left=m_sw_l)
            setup_bias = determine_structure_bias(setup_c.tail(80).reset_index(drop=True), left=sw_l)
            trig_bias = determine_structure_bias(trig_c.tail(80).reset_index(drop=True), left=sw_l)
            origin = _detect_trend_origin(macro_c, macro_bias, swing_left=max(3, m_sw_l))

            closes = macro_c["close"].astype(float)
            e21 = float(closes.ewm(span=21, adjust=False).mean().iloc[-1]) if len(closes) >= 21 else float(closes.iloc[-1])
            atr_val = float(atr(macro_c, period=14).iloc[-1]) if len(macro_c) >= 14 else 1.0
            if not math.isfinite(atr_val) or atr_val <= 0:
                atr_val = 1.0

            stretch_dir = 0.0
            if macro_bias == "buy":
                stretch_dir = (float(closes.iloc[-1]) - e21) / atr_val
            elif macro_bias == "sell":
                stretch_dir = (e21 - float(closes.iloc[-1])) / atr_val

            s_closes = setup_c["close"].astype(float)
            s_e21 = float(s_closes.ewm(span=21, adjust=False).mean().iloc[-1]) if len(s_closes) >= 21 else float(s_closes.iloc[-1])
            s_atr = float(atr(setup_c, period=14).iloc[-1]) if len(setup_c) >= 14 else 1.0
            if not math.isfinite(s_atr) or s_atr <= 0:
                s_atr = 1.0
            setup_stretch_trade = ((float(s_closes.iloc[-1]) - s_e21) / s_atr) if t.side == "buy" else ((s_e21 - float(s_closes.iloc[-1])) / s_atr)

            has_div = False
            if len(macro_c) >= 35 and macro_bias in ("buy", "sell"):
                r_tail = rsi(closes, period=14).to_numpy(dtype=float)[-30:]
                h_arr = macro_c["high"].tail(30).to_numpy(dtype=float)
                l_arr = macro_c["low"].tail(30).to_numpy(dtype=float)
                if np.all(np.isfinite(r_tail)):
                    mid = len(r_tail) // 2
                    if macro_bias == "buy" and np.max(h_arr[mid:]) > np.max(h_arr[:mid]) and np.max(r_tail[mid:]) < np.max(r_tail[:mid]) - 3.0:
                        has_div = True
                    elif macro_bias == "sell" and np.min(l_arr[mid:]) < np.min(l_arr[:mid]) and np.min(r_tail[mid:]) > np.min(r_tail[:mid]) + 3.0:
                        has_div = True

            cur_px = float(trig_c["close"].iloc[-1]) if not trig_c.empty else float(t.entry)
            found = []
            for tf_n, fr in ((macro_tf, macro_c), (setup_tf, setup_c)):
                b = _detect_accumulation_box_on_frame(fr, tf_n, min_bars=14, max_box_atr=2.2)
                if b is not None:
                    found.append(b)
            found.sort(key=lambda x: x.duration_minutes, reverse=True)
            lbox = found[0] if found else None

            rows.append({
                "symbol": sym,
                "flow_id": item["flow_id"],
                "poi_kind": item["poi_kind"],
                "trigger_tf": trig_tf,
                "trade": t,
                "macro_bias": macro_bias,
                "setup_bias": setup_bias,
                "trig_bias": trig_bias,
                "dist_origin_atr": origin.dist_from_origin_atr,
                "origin_price": origin.origin_price,
                "origin_swept": origin.origin_swept,
                "provisional": origin.provisional,
                "leg_count": origin.leg_count,
                "stretch_dir": stretch_dir,
                "setup_stretch_trade": setup_stretch_trade,
                "has_div": has_div,
                "cur_px": cur_px,
                "lbox": lbox,
            })
    return rows


def _base_4_gates(r: dict[str, Any]) -> bool:
    if r["poi_kind"] in ("range_breakout", "liq_breakout"):
        if r["stretch_dir"] >= 2.5 or r["stretch_dir"] < 0.0:
            return False
    if r["poi_kind"] == "range_mean_reversion" and r["leg_count"] >= 1:
        return False
    lbox = r["lbox"]
    if lbox is not None:
        if r["poi_kind"] in ("sfp_sweep", "v_reversal_breakout", "swing_sweep_div"):
            if lbox.status == "ACTIVE" and lbox.box_low <= r["cur_px"] <= lbox.box_high:
                return False
            if lbox.status in ("BROKEN_UP", "BROKEN_DOWN") and lbox.elapsed_since_breakout_mins <= lbox.effect_window_mins:
                brk_side = "buy" if lbox.status == "BROKEN_UP" else "sell"
                if r["trade"].side == brk_side:
                    return False
        elif r["poi_kind"] in ("ema_pullback", "range_breakout", "liq_breakout"):
            if lbox.status in ("BROKEN_UP", "BROKEN_DOWN") and lbox.elapsed_since_breakout_mins <= lbox.effect_window_mins:
                brk_side = "buy" if lbox.status == "BROKEN_UP" else "sell"
                if r["trade"].side != brk_side:
                    return False
    return True


def main() -> int:
    data = _load_or_build_cache()
    rows = _extract_rich_features(data)
    rows.sort(key=lambda r: r["trade"].entry_utc)

    candidates: list[tuple[str, Any]] = [
        ("C1:SweepCounterMacroNearOrigin(<2ATR)", lambda r: not (
            r["poi_kind"] in ("sfp_sweep", "v_reversal_breakout", "swing_sweep_div")
            and r["macro_bias"] in ("buy", "sell")
            and r["trade"].side != r["macro_bias"]
            and r["dist_origin_atr"] < 2.0
        )),
        ("C2:SweepCounterMacroNearOrigin(<1.5ATR)", lambda r: not (
            r["poi_kind"] in ("sfp_sweep", "v_reversal_breakout", "swing_sweep_div")
            and r["macro_bias"] in ("buy", "sell")
            and r["trade"].side != r["macro_bias"]
            and r["dist_origin_atr"] < 1.5
        )),
        ("C3:ContSetupStretchOver(>=2.2ATR)", lambda r: not (
            r["poi_kind"] in ("ema_pullback", "range_breakout", "liq_breakout")
            and r["setup_stretch_trade"] >= 2.2
        )),
        ("C4:ContSetupStretchOver(>=2.5ATR)", lambda r: not (
            r["poi_kind"] in ("ema_pullback", "range_breakout", "liq_breakout")
            and r["setup_stretch_trade"] >= 2.5
        )),
        ("C5:BreakoutOriginSwept", lambda r: not (
            r["poi_kind"] in ("range_breakout", "liq_breakout")
            and r["origin_swept"]
        )),
        ("C6:POIFlipCounterBrokenBox", lambda r: not (
            r["poi_kind"] in ("strong_ob", "composite_poi", "breaker_ob", "liq_flip_retest")
            and r["lbox"] is not None
            and r["lbox"].status in ("BROKEN_UP", "BROKEN_DOWN")
            and r["lbox"].elapsed_since_breakout_mins <= r["lbox"].effect_window_mins
            and r["trade"].side != ("buy" if r["lbox"].status == "BROKEN_UP" else "sell")
        )),
        ("C7:ContProvisionalOrigin", lambda r: not (
            r["poi_kind"] in ("range_breakout", "liq_breakout")
            and r["provisional"]
        )),
        ("C8:SweepHighStretchWithMacro(>2.2)", lambda r: not (
            r["poi_kind"] in ("sfp_sweep", "v_reversal_breakout", "swing_sweep_div")
            and r["macro_bias"] in ("buy", "sell")
            and r["trade"].side == r["macro_bias"]
            and r["stretch_dir"] > 2.2
        )),
    ]

    print("=== MARGINAL VALUE ON TOP OF BASE_4_GATES (TOTAL XAU+BTC, n=384) ===", flush=True)
    _eval_rule(rows, lambda r: True, "0. RAW_BASELINE")
    _eval_rule(rows, _base_4_gates, "1. BASE_4_GATES")
    for name, fn in candidates:
        _eval_rule(rows, lambda r, f=fn: _base_4_gates(r) and f(r), f"   + {name}")

    print("\n=== PER-SYMBOL CHECK FOR PROMISING CANDIDATES ===", flush=True)
    for sym in ("XAUUSDc", "BTCUSDc"):
        sr = [r for r in rows if r["symbol"] == sym]
        print(f"\n--- {sym} ---", flush=True)
        _eval_rule(sr, _base_4_gates, "BASE_4_GATES")
        for name, fn in candidates[:4]:
            _eval_rule(sr, lambda r, f=fn: _base_4_gates(r) and f(r), f"+ {name}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

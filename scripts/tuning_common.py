
from __future__ import annotations

import json
import math
import os
import sys
import threading
import time
from decimal import Decimal
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = (
    Path(os.getenv("RADAR_WORKSPACE_DIR")).resolve()
    if os.getenv("RADAR_WORKSPACE_DIR")
    else Path(__file__).resolve().parent.parent
)
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.configs import (
    BE_TRIGGER_RR,
    BUILDER_VERSION as _APP_BUILDER_VERSION,
    DEFAULT_MIN_POOL_SCORE as DEFAULT_MIN_POOL_SCORE,
    DEFAULT_TUNING_WINDOW_DAYS as DEFAULT_WINDOW_DAYS,
    EFFECTIVE_BUFFER_CAP_ATR,
    HIGH_CONVICTION_L2_SCORE as HIGH_CONVICTION_L2_SCORE,
    L1_ALLOW_SFP_WITHOUT_MSS as L1_ALLOW_SFP_WITHOUT_MSS,
    L1_EXPIRE_RUNAWAY_ATR as L1_EXPIRE_RUNAWAY_ATR,
    L1_MAX_CHASE_ATR as L1_MAX_CHASE_ATR,
    L1_MAX_MSS_BODY_ATR as L1_MAX_MSS_BODY_ATR,
    LIVE_SFP_TRIGGER as LIVE_SFP_TRIGGER,
    LIVE_SYMBOLS as LIVE_SYMBOLS,
    MAX_COUNTER_EXT_POOL_SCORE as MAX_COUNTER_EXT_POOL_SCORE,
    MAX_HOLD_BARS_15M as MAX_HOLD_BARS,
    MAX_OPPOSING_RR,
    MAX_SL_ATR_L1,
    MAX_SL_ATR_L2,
    MAX_SL_CHASE_ATR_L1,
    MAX_SL_CHASE_ATR_L2,
    MIN_OPPOSING_RR,
    MIN_SWEEP_PENETRATION_ATR as MIN_SWEEP_PENETRATION_ATR,
    PRIMARY_RR,
    RR_LEVELS as RR_LEVELS,
    SPECIALIZED_15M_TUNING_WINDOW_DAYS,
    THICK_ZONE_CE_THRESHOLD_ATR,
    TUNING_RULES as RULES,
    core_slot_flow_id,
    get_risk_profile,
    get_symbol_profile,
    is_crypto_24_7 as is_crypto_24_7,
    is_forex_l2_only_symbol as is_forex_l2_only_symbol,
    resolve_dynamic_sl_tp_bounds,
)
from app.lifecycle_contract import (
    ACTION_DEFENSIVE_LOCK,
    ACTION_EXTEND,
    EVENT_BE_ARMED,
    EVENT_DEFENSIVE_LOCK,
    EVENT_ENTRY,
    EVENT_EXIT_SL,
    EVENT_EXIT_TP,
    EVENT_OPEN,
    EVENT_PARTIAL_CLOSE,
    EVENT_TP_EXTEND,
    decide_near_tp_action,
    is_sl_not_widened,
)
from app.smc_risk import MAX_TP_EXTENSIONS, NEAR_TP_TRIGGER_FRACTION

BUILDER_VERSION: int = max(int(_APP_BUILDER_VERSION), 33)

TUNING_DIR = ROOT / "data" / "tuning"
OHLCV_DIR = TUNING_DIR / "ohlcv"
DATASET_DIR = TUNING_DIR / "datasets"
JOURNAL_PATH = TUNING_DIR / "live_journal.jsonl"
PARAM_CHANGES_PATH = TUNING_DIR / "param_changes.jsonl"
RECOMMENDATIONS_PATH = TUNING_DIR / "recommendations.json"
REPORTS_DIR = ROOT / "reports"


def clean_symbol(symbol: str) -> str:
    return symbol.strip().upper()


def asset_spec(symbol: str) -> dict[str, float]:
    return get_risk_profile(symbol).to_float_dict()


def timeframe_minutes(tf: str) -> int:
    raw = tf.strip()
    if raw == "1M":
        return 30 * 1440
    if raw.endswith("M") and raw[:-1].isdigit():
        val = int(raw[:-1])
        if val > 0:
            return val * 30 * 1440
        raise ValueError(f"Không nhận diện được timeframe: {tf}")
    t = raw.lower()
    if t in ("month", "monthly", "1mo", "1mon", "1month"):
        return 30 * 1440
    if t in ("w", "1w", "w1", "week", "weekly", "1week"):
        return 7 * 1440
    if t.endswith("w") and t[:-1].isdigit():
        val = int(t[:-1])
        if val > 0:
            return val * 7 * 1440
        raise ValueError(f"Không nhận diện được timeframe: {tf}")
    if t.endswith("min") and t[:-3].isdigit():
        val = int(t[:-3])
        if val > 0:
            return val
        raise ValueError(f"Không nhận diện được timeframe: {tf}")
    if t.endswith("h") and t[:-1].isdigit():
        val = int(t[:-1])
        if val > 0:
            return val * 60
        raise ValueError(f"Không nhận diện được timeframe: {tf}")
    if t.endswith("d") and t[:-1].isdigit():
        val = int(t[:-1])
        if val > 0:
            return val * 1440
        raise ValueError(f"Không nhận diện được timeframe: {tf}")
    if t.endswith("m") and t[:-1].isdigit():
        val = int(t[:-1])
        if val > 0:
            return val
        raise ValueError(f"Không nhận diện được timeframe: {tf}")
    raise ValueError(f"Không nhận diện được timeframe: {tf}")


def session_of(hour_utc: int) -> str:
    if hour_utc >= 23 or hour_utc < 7:
        return "asia"
    if hour_utc < 12:
        return "europe"
    return "us"


def sl_distance(
    symbol: str,
    side: str,
    entry: float,
    struct_extreme: float,
    atr_value: float,
    buffer_mult: float,
    hour_utc: int,
    trig_min: int | None = None,
    zone_edge: float | None = None,
    flow: str | None = None,
    regime_atr_15m: float | None = None,
    sl_min_override: float | None = None,
    sl_max_override: float | None = None,
    max_sl_atr_override: float | None = None,
) -> tuple[float, str]:
    spec = asset_spec(symbol)
    is_l1 = (flow == "L1") if flow in ("L1", "L2") else (zone_edge is not None and math.isfinite(zone_edge))
    sprof = get_symbol_profile(symbol) if trig_min is not None else None
    pfx = "l1_" if is_l1 else "l2_"
    ov_buf_cap = getattr(sprof, f"{pfx}buffer_cap_atr", None) if sprof is not None else None
    ov_sl_min = sl_min_override if sl_min_override is not None else (getattr(sprof, f"{pfx}sl_min_dist", None) if sprof is not None else None)
    ov_sl_max = sl_max_override if sl_max_override is not None else (getattr(sprof, f"{pfx}sl_max_dist", None) if sprof is not None else None)
    ov_max_atr = max_sl_atr_override if max_sl_atr_override is not None else (getattr(sprof, f"{pfx}max_sl_atr", None) if sprof is not None else None)

    eff_atr = float(atr_value) if (math.isfinite(atr_value) and atr_value >= 0.0) else 0.0
    eff_buf_mult = float(buffer_mult) if (math.isfinite(buffer_mult) and buffer_mult >= 0.0) else 0.0
    eff_buf_cap = float(ov_buf_cap) if ov_buf_cap is not None else EFFECTIVE_BUFFER_CAP_ATR
    local_buffer = min(eff_atr * eff_buf_mult, eff_atr * eff_buf_cap)
    stop = struct_extreme - local_buffer if side == "buy" else struct_extreme + local_buffer
    if zone_edge is not None and math.isfinite(zone_edge):
        zone_prot = zone_edge - local_buffer if side == "buy" else zone_edge + local_buffer
        stop = min(stop, zone_prot) if side == "buy" else max(stop, zone_prot)

    if trig_min is not None:
        max_tf_scale = round(min(1.15, max(0.75, math.sqrt(max(trig_min, 1) / 15.0))), 3)
        dyn_b = resolve_dynamic_sl_tp_bounds(
            symbol,
            sl_min_override=ov_sl_min,
            sl_max_override=ov_sl_max,
            max_tf_scale=max_tf_scale,
            regime_atr_15m=regime_atr_15m,
            current_price=entry if math.isfinite(entry) else None,
        )
        if dyn_b["sl_min_override"] is not None:
            min_dist = max(float(dyn_b["sl_min_override"]), eff_atr * spec["atr_floor_mult"])
        else:
            min_dist = max(float(dyn_b["abs_min_dist"]), min(float(dyn_b["min_dist"]), eff_atr * spec["atr_floor_mult"]))
        max_dist = float(dyn_b["sl_max_dist"])
        if 14 <= hour_utc <= 21:
            max_dist *= 1.25
            min_dist = max(min_dist, min(max_dist * 0.35, eff_atr * 0.95))
        eff_max_atr = float(ov_max_atr) if ov_max_atr is not None else (MAX_SL_ATR_L1 if is_l1 else MAX_SL_ATR_L2)
        atr_cap = eff_atr * eff_max_atr
        max_dist = max(min_dist, min(max_dist, atr_cap))
    else:
        factor = 1.25 if 14 <= hour_utc <= 21 else 1.0
        min_dist = spec["min_dist"] * factor
        max_dist = spec["max_dist"] * factor

    if not math.isfinite(entry) or not math.isfinite(struct_extreme) or not math.isfinite(stop):
        return min_dist, "floor"
    if side == "buy":
        if stop >= entry:
            return min_dist, "floor"
        dist = entry - stop
    else:
        if stop <= entry:
            return min_dist, "floor"
        dist = stop - entry
    if not math.isfinite(dist) or dist < min_dist:
        return min_dist, "floor"
    if dist > max_dist:
        return max_dist, "cap"
    return dist, "structure"


def simulate_trade(
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    idx: int,
    side: str,
    entry: float,
    sl_dist: float,
    rr: float,
    symbol: str,
    opposing_target: float | None = None,
    max_hold: int = MAX_HOLD_BARS,
    trig_min: int | None = None,
    spread: float = 0.0,
    slippage: float = 0.0,
    flow: str | None = None,
    tp_floor_override: float | None = None,
    tp_ceiling_override: float | None = None,
    regime_atr_15m: float | None = None,
    *,
    opens: np.ndarray | None = None,
    opposing_levels: Any = (),
) -> dict[str, Any]:
    if not math.isfinite(entry) or not math.isfinite(sl_dist) or sl_dist <= 0.0:
        raise ValueError(f"simulate_trade requires finite entry and positive sl_dist (entry={entry}, sl_dist={sl_dist})")
    if not math.isfinite(rr) or rr <= 0.0:
        raise ValueError(f"simulate_trade requires finite positive rr (rr={rr})")
    spec = asset_spec(symbol)
    tf_scale = (
        round(min(1.15, max(0.55, math.sqrt(max(trig_min, 1) / 15.0))), 3)
        if trig_min is not None
        else 1.0
    )
    sprof = get_symbol_profile(symbol) if (trig_min is not None and flow in ("L1", "L2")) else None
    pfx = "l1_" if flow == "L1" else "l2_"
    if tp_floor_override is not None and tp_ceiling_override is not None:
        tp_floor = float(tp_floor_override)
        tp_ceiling = max(tp_floor, float(tp_ceiling_override))
    else:
        ov_tpf = tp_floor_override if tp_floor_override is not None else (getattr(sprof, f"{pfx}tp_floor", None) if sprof is not None else None)
        ov_tpc = tp_ceiling_override if tp_ceiling_override is not None else (getattr(sprof, f"{pfx}tp_ceiling", None) if sprof is not None else None)
        dyn_tp = resolve_dynamic_sl_tp_bounds(
            symbol,
            tp_floor_override=ov_tpf,
            tp_ceiling_override=ov_tpc,
            tp_tf_scale=tf_scale,
            regime_atr_15m=regime_atr_15m,
            current_price=entry,
        )
        tp_floor = float(dyn_tp["tp_floor"])
        tp_ceiling = float(dyn_tp["tp_ceiling"])
    direction = 1.0 if side == "buy" else -1.0
    is_buy = direction > 0
    eff_spread = max(0.0, float(spread))
    eff_slip = max(0.0, float(slippage))
    fill_entry = (entry + eff_spread + eff_slip) if is_buy else (entry - eff_slip)
    exit_ask_shift = 0.0 if is_buy else eff_spread

    raw_tp_dist = sl_dist * rr
    if rr == PRIMARY_RR and opposing_target is not None and np.isfinite(opposing_target) and opposing_target > 0:
        opp_dist = direction * (float(opposing_target) - fill_entry)
        if opp_dist >= MIN_OPPOSING_RR * sl_dist:
            raw_tp_dist = min(opp_dist, MAX_OPPOSING_RR * sl_dist)
    tp_dist = min(max(raw_tp_dist, tp_floor), tp_ceiling)
    active_tp = fill_entry + direction * tp_dist
    active_sl = fill_entry - direction * sl_dist

    init_vol = Decimal("0.02")
    cur_vol = Decimal("0.02")
    vol_min = Decimal("0.01")
    vol_step = Decimal("0.01")
    entry_dec = Decimal(str(round(fill_entry, 6)))
    init_risk_dec = Decimal(str(round(sl_dist, 6)))
    near_frac_f = float(NEAR_TP_TRIGGER_FRACTION)
    eff_opp_levels = list(opposing_levels) if opposing_levels else (
        [float(opposing_target)]
        if (opposing_target is not None and np.isfinite(opposing_target) and opposing_target > 0)
        else []
    )

    realized_r_weighted = 0.0
    be_active = False
    partial_done = False
    defensive_locked = False
    ext_count = 0
    lifecycle_events: list[str] = [EVENT_ENTRY]
    mfe = 0.0
    mae = 0.0
    n = len(closes)
    last = min(n - 1, idx + max_hold)

    def _build_mom_slice(end_exclusive: int) -> pd.DataFrame:
        if end_exclusive < 14:
            return pd.DataFrame()
        s0 = max(0, end_exclusive - 60)
        c_sl = closes[s0:end_exclusive].astype(np.float64) + exit_ask_shift
        h_sl = highs[s0:end_exclusive].astype(np.float64) + exit_ask_shift
        l_sl = lows[s0:end_exclusive].astype(np.float64) + exit_ask_shift
        if opens is not None and len(opens) >= end_exclusive:
            o_sl = opens[s0:end_exclusive].astype(np.float64) + exit_ask_shift
        else:
            o_sl = np.empty_like(c_sl)
            o_sl[0] = float(closes[s0 - 1]) + exit_ask_shift if s0 > 0 else c_sl[0]
            if len(c_sl) > 1:
                o_sl[1:] = c_sl[:-1]
        return pd.DataFrame({"open": o_sl, "high": h_sl, "low": l_sl, "close": c_sl})

    for j in range(idx + 1, last + 1):
        hi = float(highs[j]) + exit_ask_shift
        lo = float(lows[j]) + exit_ask_shift
        close_j = float(closes[j]) + exit_ask_shift
        fav = (hi - fill_entry) if is_buy else (fill_entry - lo)
        adv = (fill_entry - lo) if is_buy else (hi - fill_entry)
        sl_hit = (lo <= active_sl) if is_buy else (hi >= active_sl)
        if sl_hit:
            mae = max(mae, adv)
            leg_r = -1.0 if (not be_active and not partial_done and ext_count == 0 and not defensive_locked) else (
                (direction * (active_sl - fill_entry)) / sl_dist
            )
            rem_frac = float(cur_vol / init_vol)
            total_r = realized_r_weighted + rem_frac * leg_r
            if partial_done or ext_count > 0 or defensive_locked:
                out_lbl = "WIN" if total_r > 0.0 else "LOSS"
                lc_lbl = "TRAIL" if total_r > 0.0 else "SL"
            elif be_active:
                out_lbl = "BE"
                lc_lbl = "BE"
            else:
                out_lbl = "LOSS"
                lc_lbl = "SL"
            return {
                "outcome": out_lbl,
                "lifecycle_outcome": lc_lbl,
                "lifecycle_events": [*lifecycle_events, EVENT_EXIT_SL],
                "r": total_r,
                "exit_idx": j,
                "hold_bars": j - idx,
                "mfe_r": mfe / sl_dist,
                "mae_r": mae / sl_dist,
            }

        mfe = max(mfe, fav)
        mae = max(mae, adv)
        sl_raised_this_bar = False

        if not be_active and fav >= BE_TRIGGER_RR * sl_dist:
            cand_be_sl = fill_entry + direction * spec["be_offset"]
            be_valid_vs_peak = (cand_be_sl < hi) if is_buy else (cand_be_sl > lo)
            if be_valid_vs_peak and is_sl_not_widened(side, active_sl, cand_be_sl):
                active_sl = cand_be_sl
                be_active = True
                sl_raised_this_bar = True
                lifecycle_events.append(EVENT_BE_ARMED)

        tp_span = direction * (active_tp - fill_entry)
        if tp_span > 0.0 and ext_count < MAX_TP_EXTENSIONS and fav >= near_frac_f * tp_span:
            near_eval_px = fill_entry + direction * (min(0.92, near_frac_f + 0.02) * tp_span)
            mom_df = _build_mom_slice(j)
            cur_sl_dec = Decimal(str(round(active_sl, 6)))
            cur_tp_dec = Decimal(str(round(active_tp, 6)))
            cur_px_dec = Decimal(str(round(near_eval_px, 6)))
            decision = decide_near_tp_action(
                side=side,
                entry=entry_dec,
                current_sl=cur_sl_dec,
                current_tp=cur_tp_dec,
                current_price=cur_px_dec,
                frame_15m=mom_df,
                extension_count=ext_count,
                initial_risk=init_risk_dec,
                opposing_levels=eff_opp_levels,
                partial_done=partial_done,
                defensive_locked=defensive_locked,
                current_volume=cur_vol,
                volume_spec_provider=lambda: (vol_min, vol_step),
            )
            if decision.action == ACTION_EXTEND:
                if decision.wants_partial:
                    partial_done = True
                    part_r = (direction * (near_eval_px - fill_entry)) / sl_dist
                    realized_r_weighted += float(decision.partial_volume / init_vol) * part_r
                    cur_vol = decision.remaining_volume
                    lifecycle_events.append(EVENT_PARTIAL_CLOSE)
                ext_sl, ext_tp, _ = decision.extension_levels(decision.wants_partial)
                cand_ext_sl = float(ext_sl)
                if is_sl_not_widened(side, active_sl, cand_ext_sl) and (
                    (cand_ext_sl < near_eval_px) if is_buy else (cand_ext_sl > near_eval_px)
                ):
                    if abs(cand_ext_sl - active_sl) > 1e-12:
                        active_sl = cand_ext_sl
                        sl_raised_this_bar = True
                active_tp = float(ext_tp)
                ext_count += 1
                be_active = True
                lifecycle_events.append(EVENT_TP_EXTEND)
            elif decision.action == ACTION_DEFENSIVE_LOCK and decision.new_sl is not None:
                cand_def_sl = float(decision.new_sl)
                if (
                    is_sl_not_widened(side, active_sl, cand_def_sl)
                    and ((cand_def_sl < near_eval_px) if is_buy else (cand_def_sl > near_eval_px))
                    and abs(cand_def_sl - active_sl) > 1e-12
                ):
                    active_sl = cand_def_sl
                    defensive_locked = True
                    be_active = True
                    sl_raised_this_bar = True
                    lifecycle_events.append(EVENT_DEFENSIVE_LOCK)

        tp_hit = (hi >= active_tp) if is_buy else (lo <= active_tp)
        if tp_hit:
            leg_r = (direction * (active_tp - fill_entry)) / sl_dist
            rem_frac = float(cur_vol / init_vol)
            total_r = realized_r_weighted + rem_frac * leg_r
            return {
                "outcome": "WIN",
                "lifecycle_outcome": "TP",
                "lifecycle_events": [*lifecycle_events, EVENT_EXIT_TP],
                "r": total_r,
                "exit_idx": j,
                "hold_bars": j - idx,
                "mfe_r": mfe / sl_dist,
                "mae_r": mae / sl_dist,
            }

        if sl_raised_this_bar:
            hit_same_bar = (close_j <= active_sl) if is_buy else (close_j >= active_sl)
            if hit_same_bar:
                leg_r = (direction * (active_sl - fill_entry)) / sl_dist
                rem_frac = float(cur_vol / init_vol)
                total_r = realized_r_weighted + rem_frac * leg_r
                if partial_done or ext_count > 0 or defensive_locked:
                    out_lbl = "WIN" if total_r > 0.0 else "LOSS"
                    lc_lbl = "TRAIL" if total_r > 0.0 else "SL"
                else:
                    out_lbl = "BE"
                    lc_lbl = "BE"
                return {
                    "outcome": out_lbl,
                    "lifecycle_outcome": lc_lbl,
                    "lifecycle_events": [*lifecycle_events, EVENT_EXIT_SL],
                    "r": total_r,
                    "exit_idx": j,
                    "hold_bars": j - idx,
                    "mfe_r": mfe / sl_dist,
                    "mae_r": mae / sl_dist,
                }

    if idx + max_hold <= n - 1:
        close_exit = float(closes[last]) + exit_ask_shift
        leg_r = direction * (close_exit - fill_entry) / sl_dist
        rem_frac = float(cur_vol / init_vol)
        total_r = realized_r_weighted + rem_frac * leg_r
        return {
            "outcome": "TIMEOUT",
            "lifecycle_outcome": "TIMEOUT",
            "lifecycle_events": [*lifecycle_events, EVENT_OPEN],
            "r": total_r,
            "exit_idx": last,
            "hold_bars": last - idx,
            "mfe_r": mfe / sl_dist,
            "mae_r": mae / sl_dist,
        }
    return {
        "outcome": "OPEN",
        "lifecycle_outcome": "OPEN",
        "lifecycle_events": [*lifecycle_events, EVENT_OPEN],
        "r": realized_r_weighted,
        "exit_idx": -1,
        "hold_bars": 0,
        "mfe_r": mfe / sl_dist,
        "mae_r": mae / sl_dist,
    }


def load_live_params(symbol: str) -> dict[str, Any]:
    from app.config import get_settings
    from app.paper_store import PaperStore

    settings = get_settings()
    db_p = Path(settings.paper_db_path)
    if not db_p.is_absolute():
        db_p = ROOT / db_p
    store = PaperStore(db_p)
    store.initialize()
    sprof = get_symbol_profile(symbol)
    if sprof is not None and not store.has_symbol_auto_state(symbol):
        l2_trig = sprof.l2_trigger_tf or sprof.trigger_tf
        l2_setup = sprof.l2_setup_tf or sprof.setup_tf
        l2_macro = sprof.l2_macro_tf or sprof.macro_tf
        return {
            "trigger_tf": str(sprof.trigger_tf),
            "setup_tf": str(sprof.setup_tf),
            "macro_tf": str(sprof.macro_tf),
            "displacement_mult": float(sprof.default_displacement_mult),
            "buffer_atr_mult": float(sprof.default_buffer_atr_mult),
            "swing_left": int(sprof.default_swing_left),
            "max_penetration_atr": float(sprof.default_max_penetration_atr),
            "min_wick_body_ratio": float(sprof.default_min_wick_body_ratio),
            "eqh_tolerance_atr": float(sprof.default_eqh_tolerance_atr),
            "l2_enabled": bool(sprof.enable_luong_2),
            "l2_trigger_tf": str(l2_trig),
            "l2_setup_tf": str(l2_setup),
            "l2_macro_tf": str(l2_macro),
            "l2_buffer_atr_mult": float(sprof.l2_default_buffer_atr_mult or sprof.default_buffer_atr_mult),
            "l2_swing_left": int(sprof.l2_default_swing_left or sprof.default_swing_left),
            "l2_min_penetration_atr": float(
                0.025
                if sprof.l2_default_min_penetration_atr is None
                else sprof.l2_default_min_penetration_atr
            ),
            "l2_primary_rr": float(getattr(sprof, "l2_default_primary_rr", None) or PRIMARY_RR),
            "l2_min_opposing_rr": float(getattr(sprof, "l2_default_min_opposing_rr", None) or MIN_OPPOSING_RR),
            "l2_max_opposing_rr": float(getattr(sprof, "l2_default_max_opposing_rr", None) or MAX_OPPOSING_RR),
            "l2_min_pool_score": sprof.l2_default_min_pool_score,
            "l2_allow_counter_setup": bool(sprof.allow_l2_counter_setup),
            "primary_rr": None,
            "max_chase_atr": None,
            "max_mss_body_atr": None,
            "l1_sl_min_dist": None,
            "l1_sl_max_dist": None,
            "l1_tp_floor": None,
            "l1_tp_ceiling": None,
            "l1_max_sl_atr": None,
            "l1_max_sl_chase_atr": None,
            "l1_ob_only": None,
            "l1_align_setup": None,
            "l1_london_ny_only": None,
            "l2_sl_min_dist": None,
            "l2_sl_max_dist": None,
            "l2_tp_floor": None,
            "l2_tp_ceiling": None,
            "l2_max_sl_atr": None,
            "l2_max_sl_chase_atr": None,
            "l2_exclude_htf_swing": None,
        }
    st = store.get_auto_state(symbol)
    return {
        "trigger_tf": str(st.trigger_tf),
        "setup_tf": str(st.setup_tf),
        "macro_tf": str(st.macro_tf),
        "displacement_mult": float(st.displacement_mult),
        "buffer_atr_mult": float(st.buffer_atr_mult),
        "swing_left": int(st.swing_left),
        "max_penetration_atr": float(getattr(st, "max_penetration_atr", 1.0)),
        "min_wick_body_ratio": float(getattr(st, "min_wick_body_ratio", 1.2)),
        "eqh_tolerance_atr": float(getattr(st, "eqh_tolerance_atr", 0.12)),
        "l2_enabled": bool(getattr(st, "l2_enabled", True)),
        "l2_trigger_tf": str(getattr(st, "l2_trigger_tf", st.trigger_tf)),
        "l2_setup_tf": str(getattr(st, "l2_setup_tf", st.setup_tf)),
        "l2_macro_tf": str(getattr(st, "l2_macro_tf", st.macro_tf)),
        "l2_buffer_atr_mult": float(getattr(st, "l2_buffer_atr_mult", st.buffer_atr_mult)),
        "l2_swing_left": int(getattr(st, "l2_swing_left", st.swing_left)),
        "l2_min_penetration_atr": float(getattr(st, "l2_min_penetration_atr", 0.025)),
        "l2_primary_rr": float(getattr(st, "l2_primary_rr", PRIMARY_RR)),
        "l2_min_opposing_rr": float(getattr(st, "l2_min_opposing_rr", MIN_OPPOSING_RR)),
        "l2_max_opposing_rr": float(getattr(st, "l2_max_opposing_rr", MAX_OPPOSING_RR)),
        "l2_min_pool_score": getattr(st, "l2_min_pool_score", None),
        "l2_allow_counter_setup": getattr(st, "l2_allow_counter_setup", None),
        "primary_rr": getattr(st, "primary_rr", None),
        "max_chase_atr": getattr(st, "max_chase_atr", None),
        "max_mss_body_atr": getattr(st, "max_mss_body_atr", None),
        "l1_sl_min_dist": getattr(st, "l1_sl_min_dist", None),
        "l1_sl_max_dist": getattr(st, "l1_sl_max_dist", None),
        "l1_tp_floor": getattr(st, "l1_tp_floor", None),
        "l1_tp_ceiling": getattr(st, "l1_tp_ceiling", None),
        "l1_max_sl_atr": getattr(st, "l1_max_sl_atr", None),
        "l1_max_sl_chase_atr": getattr(st, "l1_max_sl_chase_atr", None),
        "l1_ob_only": getattr(st, "l1_ob_only", None),
        "l1_align_setup": getattr(st, "l1_align_setup", None),
        "l1_london_ny_only": getattr(st, "l1_london_ny_only", None),
        "l2_sl_min_dist": getattr(st, "l2_sl_min_dist", None),
        "l2_sl_max_dist": getattr(st, "l2_sl_max_dist", None),
        "l2_tp_floor": getattr(st, "l2_tp_floor", None),
        "l2_tp_ceiling": getattr(st, "l2_tp_ceiling", None),
        "l2_max_sl_atr": getattr(st, "l2_max_sl_atr", None),
        "l2_max_sl_chase_atr": getattr(st, "l2_max_sl_chase_atr", None),
        "l2_exclude_htf_swing": getattr(st, "l2_exclude_htf_swing", None),
    }


def to_utc(df: pd.DataFrame) -> pd.DataFrame:
    out = df.assign(datetime=pd.to_datetime(df["datetime"], utc=True))
    return out.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)


def dataset_path(symbol: str) -> Path:
    return DATASET_DIR / f"{clean_symbol(symbol)}_signals.parquet"


def meta_path(symbol: str) -> Path:
    return DATASET_DIR / f"{clean_symbol(symbol)}_meta.json"


FLOW_TUNABLE_PARAMS_BY_POI: dict[str, tuple[str, ...]] = {
    "smc_poi_stack": ("displacement_mult", "swing_left"),
    "order_block": ("displacement_mult", "swing_left"),
    "displacement_ob": ("displacement_mult", "swing_left"),
    "fvg": ("displacement_mult", "swing_left"),
    "bpr_fvg": ("displacement_mult", "swing_left"),
    "breaker_ob": ("displacement_mult", "swing_left"),
    "unicorn": ("displacement_mult", "swing_left"),
    "ifvg": ("displacement_mult", "swing_left"),
    "displacement_fvg": ("displacement_mult", "swing_left"),
    "ict_2022": ("swing_left",),
    "silver_bullet": ("displacement_mult", "swing_left"),
    "ote_confluence": ("displacement_mult", "swing_left"),
    "ema_pullback": ("displacement_mult", "swing_left"),
    "range_breakout": ("displacement_mult", "swing_left"),
    "v_reversal_breakout": ("displacement_mult", "swing_left"),
    "liq_breakout": ("displacement_mult", "swing_left"),
    "liq_flip_retest": ("displacement_mult", "max_penetration_atr", "swing_left"),
    "sfp_sweep": ("max_penetration_atr", "min_wick_body_ratio", "eqh_tolerance_atr", "swing_left"),
    "key_liquidity_sfp": ("max_penetration_atr", "min_wick_body_ratio", "eqh_tolerance_atr", "swing_left"),
    "swing_sweep_div": ("max_penetration_atr", "min_wick_body_ratio", "swing_left"),
    "range_mean_reversion": ("swing_left",),
}


def flow_dataset_path(flow_id: str) -> Path:
    return DATASET_DIR / f"FLOW_{flow_id.strip().upper()}_signals.parquet"


def flow_meta_path(flow_id: str) -> Path:
    return DATASET_DIR / f"FLOW_{flow_id.strip().upper()}_meta.json"


def specialized_flow_window_days(trigger_tf: str, base_days: int = DEFAULT_WINDOW_DAYS) -> int:
    if base_days == DEFAULT_WINDOW_DAYS and timeframe_minutes(trigger_tf) >= 15:
        return int(SPECIALIZED_15M_TUNING_WINDOW_DAYS)
    return int(base_days)


def min_trading_days_for_window(window_days: int) -> float:
    base_min = float(RULES["min_trading_days"])
    if window_days <= DEFAULT_WINDOW_DAYS:
        return base_min
    return round(base_min * (float(window_days) / float(DEFAULT_WINDOW_DAYS)) * 0.95, 1)


def load_specialized_flow_configs(symbol: str | None = None) -> list[Any]:
    from app.experimental_flows import (
        ExperimentalFlowConfig,
        resolve_effective_flow_configs,
    )

    target_cf = symbol.strip().casefold() if symbol else None
    out: list[ExperimentalFlowConfig] = []
    for cfg in resolve_effective_flow_configs():
        if target_cf is None or cfg.symbol.strip().casefold() == target_cf:
            out.append(cfg)
    return out


def undelegated_legacy_core_slots(
    symbol: str,
    specialized_cfgs: list[Any] | None = None,
) -> tuple[bool, bool, list[str]]:
    spec_list = specialized_cfgs if specialized_cfgs is not None else load_specialized_flow_configs(symbol)
    unified_ids = {str(c.flow_id).strip().upper() for c in spec_list}
    sprof = get_symbol_profile(symbol)
    l1_prof_on = bool(sprof.enable_luong_1) if sprof is not None else (not is_forex_l2_only_symbol(symbol))
    l2_prof_on = bool(sprof.enable_luong_2) if sprof is not None else True
    fid1 = core_slot_flow_id(symbol, 1).upper() if (l1_prof_on and not is_forex_l2_only_symbol(symbol)) else ""
    fid2 = core_slot_flow_id(symbol, 2).upper() if l2_prof_on else ""
    delegated: list[str] = []
    if fid1 and fid1 in unified_ids:
        delegated.append(fid1)
        legacy_l1 = False
    else:
        legacy_l1 = bool(l1_prof_on and not is_forex_l2_only_symbol(symbol))
    if fid2 and fid2 in unified_ids:
        delegated.append(fid2)
        legacy_l2 = False
    else:
        legacy_l2 = bool(l2_prof_on)
    return legacy_l1, legacy_l2, delegated


def flow_sl_tp_spec(
    cfg: Any,
    side: str,
    quote_entry: float,
    zone_lower: float,
    zone_upper: float,
    recent_low: float,
    recent_high: float,
    atr_value: float,
    hour_utc: int,
    *,
    is_sfp: bool = False,
    regime_atr_15m: float | None = None,
) -> tuple[float, str, float, float] | None:
    if not math.isfinite(atr_value) or atr_value <= 0:
        return None
    eff_buf_cap = float(cfg.buffer_cap_atr) if cfg.buffer_cap_atr is not None else EFFECTIVE_BUFFER_CAP_ATR
    local_buffer = min(atr_value * float(cfg.buffer_atr_mult), atr_value * eff_buf_cap)
    zone_w = float(zone_upper) - float(zone_lower)
    if (not is_sfp) and zone_w > THICK_ZONE_CE_THRESHOLD_ATR * atr_value:
        zone_anchor = 0.5 * (float(zone_lower) + float(zone_upper))
    else:
        zone_anchor = float(zone_lower) if side == "buy" else float(zone_upper)
    zone_prot = (zone_anchor - local_buffer) if side == "buy" else (zone_anchor + local_buffer)

    if side == "buy":
        stop = (recent_low - local_buffer) if is_sfp else min(recent_low - local_buffer, zone_prot)
        raw_dist = quote_entry - stop
    else:
        stop = (recent_high + local_buffer) if is_sfp else max(recent_high + local_buffer, zone_prot)
        raw_dist = stop - quote_entry

    chase_sl_cap = (
        float(cfg.max_sl_chase_atr)
        if cfg.max_sl_chase_atr is not None
        else (MAX_SL_CHASE_ATR_L2 if is_sfp else MAX_SL_CHASE_ATR_L1)
    )
    if raw_dist > chase_sl_cap * atr_value:
        return None

    tf_mins = timeframe_minutes(cfg.trigger_tf)
    max_tf_scale = round(min(1.15, max(0.75, math.sqrt(max(tf_mins, 1) / 15.0))), 3)
    tp_tf_scale = round(min(1.15, max(0.55, math.sqrt(max(tf_mins, 1) / 15.0))), 3)
    eff_max_sl_atr = (
        float(cfg.max_sl_atr)
        if cfg.max_sl_atr is not None
        else (MAX_SL_ATR_L2 if is_sfp else MAX_SL_ATR_L1)
    )
    atr_sl_cap = atr_value * eff_max_sl_atr
    spec = asset_spec(cfg.symbol)
    dyn_b = resolve_dynamic_sl_tp_bounds(
        cfg.symbol,
        sl_min_override=cfg.sl_min_dist,
        sl_max_override=cfg.sl_max_dist,
        tp_floor_override=cfg.tp_floor,
        tp_ceiling_override=cfg.tp_ceiling,
        max_tf_scale=max_tf_scale,
        tp_tf_scale=tp_tf_scale,
        regime_atr_15m=regime_atr_15m,
        current_price=quote_entry,
    )
    if dyn_b["sl_min_override"] is not None:
        min_dist = max(float(dyn_b["sl_min_override"]), atr_value * spec["atr_floor_mult"])
    else:
        min_dist = max(float(dyn_b["abs_min_dist"]), min(float(dyn_b["min_dist"]), atr_value * spec["atr_floor_mult"]))
    max_dist = float(dyn_b["sl_max_dist"])
    if 14 <= hour_utc <= 21:
        max_dist *= 1.25
        min_dist = max(min_dist, min(max_dist * 0.35, atr_value * 0.95))
    max_dist = max(min_dist, min(max_dist, atr_sl_cap))

    if raw_dist <= 0 or raw_dist < min_dist:
        dist, bound = min_dist, "floor"
    elif raw_dist > max_dist:
        dist, bound = max_dist, "cap"
    else:
        dist, bound = raw_dist, "structure"

    tp_floor = float(dyn_b["tp_floor"])
    tp_ceiling = float(dyn_b["tp_ceiling"])
    return dist, bound, tp_floor, tp_ceiling


def read_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
        return obj if isinstance(obj, dict) else {}
    except Exception:
        return {}


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    try:
        with path.open("r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                    if isinstance(obj, dict):
                        rows.append(obj)
                except json.JSONDecodeError:
                    continue
    except Exception:
        return []
    return rows


def _replace_with_retry(src: Path, dst: Path, retries: int = 8) -> None:
    last_err: OSError | None = None
    for attempt in range(retries):
        try:
            os.replace(src, dst)
            return
        except OSError as exc:
            last_err = exc
            time.sleep(0.015 * (attempt + 1))
    if last_err is not None:
        raise last_err


def atomic_write_text(path: Path, text: str, *, encoding: str = "utf-8") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}.tmp"
    try:
        tmp.write_text(text, encoding=encoding)
        _replace_with_retry(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


def atomic_write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}.tmp"
    try:
        df.to_parquet(tmp, index=False)
        _replace_with_retry(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass

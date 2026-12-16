from __future__ import annotations

from dataclasses import asdict, fields, replace
from datetime import datetime, timezone
from decimal import Decimal
import json
import math
import os
from pathlib import Path
import time
from typing import Any

import pandas as pd

from app.configs import (
    FLOW_PAPER_INITIAL_BALANCE,
    MAX_OPPOSING_RR,
    MAX_SL_ATR_L1,
    MAX_SL_ATR_L2,
    MAX_SL_CHASE_ATR_L1,
    MAX_SL_CHASE_ATR_L2,
    MIN_OPPOSING_RR,
    MIN_SWEEP_PENETRATION_ATR,
    PRIMARY_RR,
    get_risk_profile,
)
from app.experimental_flows import (
    BTC_FLOW_IDS,
    TIMEFRAMES,
    XAU_FLOW_IDS,
    ExperimentalFlowConfig,
)
from app.paper_store import PaperAutoState, PaperStore
from app.sl_drift import compute_rolling_sl_drift, format_sl_drift_badge

from .roster_ssot import (
    _connect_readonly,
    _table_names,
    check_open_positions_for_flow,
    get_flow_catalog_descriptors,
    get_flows_roster_ssot,
    resolve_root_dir,
)

OPEN_POSITION_LOCKED_KEYS: frozenset[str] = frozenset(
    {
        "live_mode",
        "execution_mode",
        "requested_mode",
        "l1_live_mode",
        "l2_live_mode",
        "trigger_tf",
        "setup_tf",
        "macro_tf",
        "htf_bias_tf",
        "clear_htf_bias_tf",
        "l2_trigger_tf",
        "l2_setup_tf",
        "l2_macro_tf",
        "symbol",
    }
)

NON_STRATEGY_TOGGLE_KEYS: frozenset[str] = frozenset(
    {
        "enabled",
        "l2_enabled",
        "live_mode",
        "execution_mode",
        "requested_mode",
        "l1_live_mode",
        "l2_live_mode",
    }
)


def _load_closed_manifest_df(path: Path, wanted_flows: set[str] | None) -> tuple[dict[str, Any], pd.DataFrame]:
    p = Path(path).resolve()
    if not p.exists():
        raise FileNotFoundError(f"Manifest not found: {p}")
    payload = json.loads(p.read_text(encoding="utf-8"))
    raw = payload.get("trades") or []
    if not raw:
        return payload, pd.DataFrame()
    df = pd.DataFrame(raw)
    if wanted_flows:
        df = df[df["flow_id"].astype(str).str.strip().str.upper().isin(wanted_flows)].reset_index(drop=True)
    if df.empty:
        return payload, df
    df = df[df["outcome"].astype(str).str.strip().str.upper() != "OPEN"].reset_index(drop=True)
    if df.empty:
        return payload, df
    df["entry_utc"] = pd.to_datetime(df["entry_utc"], format="ISO8601", utc=True)
    if "exit_utc" in df.columns:
        df["exit_utc"] = pd.to_datetime(df["exit_utc"], format="ISO8601", utc=True)
    else:
        df["exit_utc"] = df["entry_utc"]
    df["r_mult"] = df["r_mult"].astype(float)
    df = df.sort_values(["entry_utc", "symbol", "flow_id"], kind="mergesort").reset_index(drop=True)
    return payload, df


def _ab_metrics(df: pd.DataFrame) -> dict[str, Any]:
    if df.empty:
        return {
            "n": 0,
            "net_r": 0.0,
            "pf": 0.0,
            "wr_pct": 0.0,
            "tp_pct": 0.0,
            "sl_pct": 0.0,
            "exp_r": 0.0,
            "mdd_r": 0.0,
        }
    r = df["r_mult"].astype(float)
    gw = float(r[r > 0.0].sum())
    gl = float(-r[r < 0.0].sum())
    pf = round(gw / gl, 2) if gl > 1e-9 else (99.0 if gw > 0.0 else 0.0)
    eq = r.cumsum()
    mdd = float((eq.cummax() - eq).max())
    oc = df["outcome"].astype(str).str.strip().str.upper()
    return {
        "n": int(len(df)),
        "net_r": round(float(r.sum()), 2),
        "pf": pf,
        "wr_pct": round(float(oc.isin(["TP", "TRAIL"]).mean() * 100.0), 1),
        "tp_pct": round(float((oc == "TP").mean() * 100.0), 1),
        "sl_pct": round(float((oc == "SL").mean() * 100.0), 1),
        "exp_r": round(float(r.mean()), 3),
        "mdd_r": round(mdd, 2),
    }


def _match_ab_trades(
    base_df: pd.DataFrame,
    cand_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, list[tuple[float, float]]]:
    used_cand: set[int] = set()
    matched_pairs: list[tuple[float, float]] = []
    removed_idx: list[int] = []

    cand_by_group: dict[tuple[str, str, str], list[tuple[int, pd.Timestamp, float]]] = {}
    for idx, row in cand_df.iterrows():
        key = (
            str(row["symbol"]).strip().upper(),
            str(row["flow_id"]).strip().upper(),
            str(row["side"]).strip().lower(),
        )
        cand_by_group.setdefault(key, []).append((int(idx), row["entry_utc"], float(row["r_mult"])))

    for b_idx, row in base_df.iterrows():
        key = (
            str(row["symbol"]).strip().upper(),
            str(row["flow_id"]).strip().upper(),
            str(row["side"]).strip().lower(),
        )
        b_ts = row["entry_utc"]
        b_r = float(row["r_mult"])
        best_c: int | None = None
        best_r = 0.0
        best_diff = pd.Timedelta(minutes=16)
        for c_idx, c_ts, c_r in cand_by_group.get(key, ()):
            if c_idx in used_cand:
                continue
            diff = abs(c_ts - b_ts)
            if diff <= pd.Timedelta(minutes=15) and diff < best_diff:
                best_diff = diff
                best_c = c_idx
                best_r = c_r
                if diff == pd.Timedelta(0):
                    break
        if best_c is not None:
            used_cand.add(best_c)
            matched_pairs.append((b_r, best_r))
        else:
            removed_idx.append(int(b_idx))

    added_idx = [int(i) for i in range(len(cand_df)) if int(i) not in used_cand]
    removed_df = base_df.iloc[removed_idx].reset_index(drop=True) if removed_idx else base_df.iloc[0:0]
    added_df = cand_df.iloc[added_idx].reset_index(drop=True) if added_idx else cand_df.iloc[0:0]
    return removed_df, added_df, matched_pairs


def compare_manifests_programmatic(
    baseline_path: Path,
    candidate_path: Path,
    flows: set[str] | None = None,
) -> dict[str, Any]:
    wanted = {str(f).strip().upper() for f in flows if str(f).strip()} if flows else None
    base_meta, base_df = _load_closed_manifest_df(Path(baseline_path), wanted)
    cand_meta, cand_df = _load_closed_manifest_df(Path(candidate_path), wanted)

    bm = _ab_metrics(base_df)
    cm = _ab_metrics(cand_df)
    b_drift = compute_rolling_sl_drift(
        base_df,
        time_key="entry_utc",
        outcome_key="outcome",
        include_daily_series=False,
    )
    b_drift["badge"] = format_sl_drift_badge(b_drift)
    c_drift = compute_rolling_sl_drift(
        cand_df,
        time_key="entry_utc",
        outcome_key="outcome",
        include_daily_series=False,
    )
    c_drift["badge"] = format_sl_drift_badge(c_drift)
    no_new_tail_sl_creep = bool(
        (not c_drift["alert"])
        or (
            b_drift["alert"]
            and (
                c_drift["daily_sl_slope_pct_per_day"] <= b_drift["daily_sl_slope_pct_per_day"]
                or c_drift["tail_sl_pct"] <= b_drift["tail_sl_pct"] - 10.0
            )
        )
    )

    ref_df = base_df if not base_df.empty else cand_df
    h1_ok = False
    h2_ok = False
    mid_ts: pd.Timestamp | None = None
    empty_m = _ab_metrics(pd.DataFrame())
    bh1, bh2, ch1, ch2 = empty_m, empty_m, empty_m, empty_m

    if not ref_df.empty:
        mid_ts = ref_df["entry_utc"].min() + (ref_df["entry_utc"].max() - ref_df["entry_utc"].min()) / 2
        bh1 = _ab_metrics(base_df[base_df["entry_utc"] < mid_ts]) if not base_df.empty else empty_m
        bh2 = _ab_metrics(base_df[base_df["entry_utc"] >= mid_ts]) if not base_df.empty else empty_m
        ch1 = _ab_metrics(cand_df[cand_df["entry_utc"] < mid_ts]) if not cand_df.empty else empty_m
        ch2 = _ab_metrics(cand_df[cand_df["entry_utc"] >= mid_ts]) if not cand_df.empty else empty_m
        h1_ok = (ch1["net_r"] >= bh1["net_r"] - 0.5) and (ch1["n"] == 0 or ch1["pf"] >= min(1.0, bh1["pf"]))
        h2_ok = (ch2["net_r"] >= bh2["net_r"] - 0.5) and (ch2["n"] == 0 or ch2["pf"] >= min(1.0, bh2["pf"]))

    removed_df, added_df, matched_pairs = _match_ab_trades(base_df, cand_df)
    rem_oc = removed_df["outcome"].astype(str).str.strip().str.upper() if not removed_df.empty else pd.Series(dtype=str)
    saved_sl = int((rem_oc == "SL").sum()) if not removed_df.empty else 0
    clipped_win = int(rem_oc.isin(["TP", "TRAIL"]).sum()) if not removed_df.empty else 0
    clipped_be = int((rem_oc == "BE").sum()) if not removed_df.empty else 0
    rej_net_r = float(removed_df["r_mult"].sum()) if not removed_df.empty else 0.0
    rej_exp_r = float(removed_df["r_mult"].mean()) if not removed_df.empty else 0.0

    add_oc = added_df["outcome"].astype(str).str.strip().str.upper() if not added_df.empty else pd.Series(dtype=str)
    add_win = int(add_oc.isin(["TP", "TRAIL"]).sum()) if not added_df.empty else 0
    add_sl = int((add_oc == "SL").sum()) if not added_df.empty else 0
    add_net_r = float(added_df["r_mult"].sum()) if not added_df.empty else 0.0
    add_exp_r = float(added_df["r_mult"].mean()) if not added_df.empty else 0.0

    changed_matched = [(b, c) for b, c in matched_pairs if abs(c - b) > 1e-4]
    matched_delta_r = float(sum(c - b for b, c in changed_matched))

    net_r_improved = bool(cm["net_r"] > bm["net_r"])
    max_dd_ok = bool(cm["mdd_r"] <= bm["mdd_r"] + 0.25)
    rejected_expectancy_negative = bool((len(removed_df) == 0) or (rej_exp_r < 0.0))
    walk_forward_stable = bool(h1_ok and h2_ok)
    all_gates_passed = bool(
        net_r_improved
        and max_dd_ok
        and rejected_expectancy_negative
        and walk_forward_stable
        and no_new_tail_sl_creep
    )

    return {
        "baseline_path": str(Path(baseline_path).resolve()),
        "candidate_path": str(Path(candidate_path).resolve()),
        "flows": sorted(wanted) if wanted else None,
        "start_utc_match": bool(base_meta.get("start_utc") == cand_meta.get("start_utc")),
        "baseline_start_utc": base_meta.get("start_utc"),
        "candidate_start_utc": cand_meta.get("start_utc"),
        "net_r_improved": net_r_improved,
        "max_dd_ok": max_dd_ok,
        "rejected_expectancy_negative": rejected_expectancy_negative,
        "walk_forward_stable": walk_forward_stable,
        "no_new_tail_sl_creep": no_new_tail_sl_creep,
        "all_gates_passed": all_gates_passed,
        "delta_net_r": round(cm["net_r"] - bm["net_r"], 2),
        "delta_mdd_r": round(cm["mdd_r"] - bm["mdd_r"], 2),
        "baseline": bm,
        "candidate": cm,
        "walk_forward": {
            "mid_utc": mid_ts.isoformat() if mid_ts is not None else None,
            "h1_ok": bool(h1_ok),
            "h2_ok": bool(h2_ok),
            "baseline_h1": bh1,
            "baseline_h2": bh2,
            "candidate_h1": ch1,
            "candidate_h2": ch2,
        },
        "removed": {
            "n": int(len(removed_df)),
            "saved_sl": saved_sl,
            "clipped_win": clipped_win,
            "clipped_be": clipped_be,
            "net_r": round(rej_net_r, 2),
            "exp_r": round(rej_exp_r, 3),
            "expectancy_r": round(rej_exp_r, 3),
        },
        "added": {
            "n": int(len(added_df)),
            "added_win": add_win,
            "added_sl": add_sl,
            "net_r": round(add_net_r, 2),
            "exp_r": round(add_exp_r, 3),
            "expectancy_r": round(add_exp_r, 3),
        },
        "matched": {
            "n": int(len(matched_pairs)),
            "modified_count": int(len(changed_matched)),
            "delta_r": round(matched_delta_r, 2),
        },
        "sl_drift": {
            "no_new_tail_sl_creep": no_new_tail_sl_creep,
            "baseline": b_drift,
            "candidate": c_drift,
        },
    }


def _parse_mode_to_live_bool(raw: Any, key_name: str) -> bool:
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, int) and raw in (0, 1):
        return bool(raw)
    txt = str(raw or "").strip().lower()
    if txt in ("live", "true", "1"):
        return True
    if txt in ("paper", "false", "0"):
        return False
    raise ValueError(f"Invalid {key_name}: {raw!r} (expected 'live'/'paper' or bool).")


def _require_pos_float(fid: str, key: str, raw: Any, *, digits: int | None = None, allow_zero: bool = False) -> float:
    val = float(raw)
    if not math.isfinite(val) or (val < 0.0 if allow_zero else val <= 0.0):
        op = ">= 0" if allow_zero else "> 0"
        raise ValueError(f"{fid}: {key} must be finite {op} (got {raw!r}).")
    return round(val, digits) if digits is not None else val


def _validate_and_draft_experimental_config(
    cur_cfg: ExperimentalFlowConfig,
    updates: dict[str, Any],
) -> ExperimentalFlowConfig:
    fid = cur_cfg.flow_id.upper()
    draft = replace(cur_cfg)
    valid_fields = {f.name for f in fields(ExperimentalFlowConfig)} - {"flow_id"}
    clearable_fields = {
        "max_macro_e21_overshoot_atr",
        "max_macro_e21_counter_atr",
        "max_setup_e21_stretch_atr",
        "min_opposing_htf_ob_room_r",
        "htf_bias_tf",
        "session_start_utc",
        "session_end_utc",
        "buffer_cap_atr",
        "sl_min_dist",
        "sl_max_dist",
        "max_sl_atr",
        "max_sl_chase_atr",
        "tp_floor",
        "tp_ceiling",
        "macro_swing_left",
    }

    for k in updates:
        if k in ("execution_mode", "requested_mode"):
            continue
        if k.startswith("clear_") and k[6:] in clearable_fields:
            continue
        if k not in valid_fields:
            raise ValueError(f"{fid}: unsupported update field {k!r} for ExperimentalFlowConfig.")

    if "execution_mode" in updates and updates["execution_mode"] is not None:
        draft.live_mode = _parse_mode_to_live_bool(updates["execution_mode"], "execution_mode")
    if "requested_mode" in updates and updates["requested_mode"] is not None:
        draft.live_mode = _parse_mode_to_live_bool(updates["requested_mode"], "requested_mode")
    if "live_mode" in updates and updates["live_mode"] is not None:
        draft.live_mode = _parse_mode_to_live_bool(updates["live_mode"], "live_mode")
    if "enabled" in updates and updates["enabled"] is not None:
        draft.enabled = bool(updates["enabled"])
    if "symbol" in updates and updates["symbol"]:
        draft.symbol = str(updates["symbol"]).strip()
    if "name" in updates and updates["name"]:
        draft.name = str(updates["name"]).strip()
    if "poi_kind" in updates and updates["poi_kind"]:
        draft.poi_kind = str(updates["poi_kind"]).strip()
    if "db_path" in updates and updates["db_path"]:
        draft.db_path = str(updates["db_path"]).strip()
    if "initial_balance" in updates and updates["initial_balance"] is not None:
        draft.initial_balance = _require_pos_float(fid, "initial_balance", updates["initial_balance"], digits=2)

    for tf_fld in ("trigger_tf", "setup_tf", "macro_tf"):
        if tf_fld in updates and updates[tf_fld] is not None:
            tf_val = str(updates[tf_fld]).strip()
            if tf_val not in TIMEFRAMES:
                raise ValueError(f"{fid}: unsupported {tf_fld}={tf_val!r}.")
            setattr(draft, tf_fld, tf_val)

    if updates.get("clear_htf_bias_tf") or ("htf_bias_tf" in updates and updates["htf_bias_tf"] is None):
        draft.htf_bias_tf = None
    elif "htf_bias_tf" in updates and updates["htf_bias_tf"] is not None:
        htf_val = str(updates["htf_bias_tf"]).strip()
        if htf_val not in TIMEFRAMES:
            raise ValueError(f"{fid}: unsupported htf_bias_tf={htf_val!r}.")
        draft.htf_bias_tf = htf_val

    if TIMEFRAMES[draft.trigger_tf] >= TIMEFRAMES[draft.setup_tf]:
        raise ValueError(f"{fid}: trigger_tf ({draft.trigger_tf}) must be < setup_tf ({draft.setup_tf}).")
    if TIMEFRAMES[draft.setup_tf] > TIMEFRAMES[draft.macro_tf]:
        raise ValueError(f"{fid}: setup_tf ({draft.setup_tf}) must be <= macro_tf ({draft.macro_tf}).")
    if draft.htf_bias_tf is not None and TIMEFRAMES[draft.macro_tf] > TIMEFRAMES[draft.htf_bias_tf]:
        raise ValueError(f"{fid}: macro_tf ({draft.macro_tf}) must be <= htf_bias_tf ({draft.htf_bias_tf}).")

    float_specs: tuple[tuple[str, int, bool], ...] = (
        ("displacement_mult", 2, False),
        ("buffer_atr_mult", 2, False),
        ("primary_rr", 2, False),
        ("max_chase_atr", 2, False),
        ("max_mss_body_atr", 2, False),
        ("min_penetration_atr", 3, True),
        ("max_penetration_atr", 2, False),
        ("min_wick_body_ratio", 2, False),
        ("min_body_ratio", 2, False),
        ("retest_tol_atr", 3, True),
        ("eqh_tolerance_atr", 3, False),
        ("min_pool_score", 2, True),
        ("min_stretch_atr", 2, True),
        ("failed_pool_cooldown_hours", 2, True),
        ("min_rsi_diff", 2, True),
        ("rsi_extreme_low", 1, False),
        ("rsi_extreme_high", 1, False),
        ("min_rsi_mid_cool", 1, True),
    )
    for fld_name, digits, allow_z in float_specs:
        if fld_name in updates and updates[fld_name] is not None:
            v = _require_pos_float(fid, fld_name, updates[fld_name], digits=digits, allow_zero=allow_z)
            if fld_name == "min_body_ratio" and v > 1.0:
                raise ValueError(f"{fid}: min_body_ratio ({v}) must be <= 1.0.")
            setattr(draft, fld_name, v)

    if not (0.0 < float(draft.rsi_extreme_low) < float(draft.rsi_extreme_high) < 100.0):
        raise ValueError(
            f"{fid}: require 0 < rsi_extreme_low ({draft.rsi_extreme_low}) < rsi_extreme_high ({draft.rsi_extreme_high}) < 100."
        )

    int_mins: tuple[tuple[str, int], ...] = (
        ("swing_left", 1),
        ("zone_ttl_bars", 1),
        ("retest_window_bars", 1),
        ("breakout_lookback", 5),
        ("rsi_period", 5),
        ("div_lookback_bars", 15),
    )
    for fld_name, min_v in int_mins:
        if fld_name in updates and updates[fld_name] is not None:
            iv = int(updates[fld_name])
            if iv < min_v:
                raise ValueError(f"{fid}: {fld_name} ({iv}) must be >= {min_v}.")
            setattr(draft, fld_name, iv)

    if updates.get("clear_macro_swing_left") or ("macro_swing_left" in updates and updates["macro_swing_left"] is None):
        draft.macro_swing_left = None
    elif "macro_swing_left" in updates and updates["macro_swing_left"] is not None:
        msw = int(updates["macro_swing_left"])
        if msw < 1:
            raise ValueError(f"{fid}: macro_swing_left ({msw}) must be >= 1.")
        draft.macro_swing_left = msw

    for bool_fld in ("allow_counter_setup", "exclude_htf_swing", "allow_double_sweep", "london_ny_only"):
        if bool_fld in updates and updates[bool_fld] is not None:
            setattr(draft, bool_fld, bool(updates[bool_fld]))

    if "align_setup_bias" in updates and updates["align_setup_bias"] is not None:
        next_align = bool(updates["align_setup_bias"])
        if draft.poi_kind == "ema_pullback" and not next_align:
            raise ValueError(f"{fid}: ema_pullback requires align_setup_bias=True.")
        draft.align_setup_bias = next_align

    for sess_fld in ("session_start_utc", "session_end_utc"):
        if updates.get(f"clear_{sess_fld}") or (sess_fld in updates and updates[sess_fld] is None):
            setattr(draft, sess_fld, None)
        elif sess_fld in updates:
            h_val = int(updates[sess_fld])
            if not (0 <= h_val <= 23):
                raise ValueError(f"{fid}: {sess_fld} ({h_val}) must be in [0..23].")
            setattr(draft, sess_fld, h_val)

    opt_float_specs: tuple[tuple[str, int, bool], ...] = (
        ("max_macro_e21_overshoot_atr", 2, True),
        ("max_macro_e21_counter_atr", 2, True),
        ("max_setup_e21_stretch_atr", 2, True),
        ("min_opposing_htf_ob_room_r", 2, True),
        ("buffer_cap_atr", 4, False),
        ("sl_min_dist", 4, False),
        ("sl_max_dist", 4, False),
        ("max_sl_atr", 2, False),
        ("max_sl_chase_atr", 2, False),
        ("tp_floor", 4, False),
        ("tp_ceiling", 4, False),
    )
    for opt_fld, digits, allow_z in opt_float_specs:
        if updates.get(f"clear_{opt_fld}") or (opt_fld in updates and updates[opt_fld] is None):
            setattr(draft, opt_fld, None)
        elif opt_fld in updates:
            v = _require_pos_float(fid, opt_fld, updates[opt_fld], digits=digits, allow_zero=allow_z)
            if opt_fld == "min_opposing_htf_ob_room_r" and v == 0.0:
                setattr(draft, opt_fld, None)
            else:
                setattr(draft, opt_fld, v)

    rprof = get_risk_profile(draft.symbol)
    eff_sl_min = draft.sl_min_dist if draft.sl_min_dist is not None else float(rprof.abs_min_dist)
    eff_sl_max = draft.sl_max_dist if draft.sl_max_dist is not None else float(rprof.max_dist)
    if eff_sl_min > eff_sl_max:
        raise ValueError(f"{fid}: sl_min_dist ({eff_sl_min}) must be <= sl_max_dist ({eff_sl_max}).")

    eff_tp_floor = draft.tp_floor if draft.tp_floor is not None else float(rprof.tp_floor)
    eff_tp_ceil = draft.tp_ceiling if draft.tp_ceiling is not None else float(rprof.tp_ceiling)
    if eff_tp_floor > eff_tp_ceil:
        raise ValueError(f"{fid}: tp_floor ({eff_tp_floor}) must be <= tp_ceiling ({eff_tp_ceil}).")

    is_sfp_like = draft.poi_kind in ("sfp_sweep", "swing_sweep_div")
    eff_sl_atr = draft.max_sl_atr if draft.max_sl_atr is not None else float(MAX_SL_ATR_L2 if is_sfp_like else MAX_SL_ATR_L1)
    eff_chase_atr = (
        draft.max_sl_chase_atr
        if draft.max_sl_chase_atr is not None
        else float(MAX_SL_CHASE_ATR_L2 if is_sfp_like else MAX_SL_CHASE_ATR_L1)
    )
    if eff_sl_atr > eff_chase_atr:
        raise ValueError(f"{fid}: max_sl_atr ({eff_sl_atr}) must be <= max_sl_chase_atr ({eff_chase_atr}).")

    return draft


def _seed_core_auto_state_from_profile(symbol: str, store: PaperStore) -> PaperAutoState:
    if store.has_symbol_auto_state(symbol):
        return store.get_auto_state(symbol)
    from app.configs import get_symbol_profile

    prof = get_symbol_profile(symbol)
    if prof is None:
        return store.get_auto_state(symbol)
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    try:
        bal = store.get_account().balance
    except Exception:
        bal = Decimal(str(FLOW_PAPER_INITIAL_BALANCE))
    return PaperAutoState(
        enabled=bool(prof.enable_luong_1),
        setup_json=None,
        baseline_date=today_str,
        baseline_equity=bal,
        strategy_mode="smc",
        timeframe_preset=prof.timeframe_preset,
        trigger_tf=prof.trigger_tf,
        setup_tf=prof.setup_tf,
        macro_tf=prof.macro_tf,
        displacement_mult=float(prof.default_displacement_mult),
        bypass_daily_loss=False,
        buffer_atr_mult=float(prof.default_buffer_atr_mult),
        swing_left=int(prof.default_swing_left),
        max_penetration_atr=float(prof.default_max_penetration_atr),
        min_wick_body_ratio=float(prof.default_min_wick_body_ratio),
        eqh_tolerance_atr=float(prof.default_eqh_tolerance_atr),
        l2_enabled=bool(prof.enable_luong_2),
        l2_timeframe_preset=str(prof.l2_timeframe_preset or prof.timeframe_preset),
        l2_trigger_tf=str(prof.l2_trigger_tf or prof.trigger_tf),
        l2_setup_tf=str(prof.l2_setup_tf or prof.setup_tf),
        l2_macro_tf=str(prof.l2_macro_tf or prof.macro_tf),
        l2_buffer_atr_mult=float(prof.l2_default_buffer_atr_mult),
        l2_swing_left=int(prof.l2_default_swing_left),
        l2_min_penetration_atr=float(
            prof.l2_default_min_penetration_atr
            if prof.l2_default_min_penetration_atr is not None
            else MIN_SWEEP_PENETRATION_ATR
        ),
        l2_primary_rr=float(prof.l2_default_primary_rr if prof.l2_default_primary_rr is not None else PRIMARY_RR),
        l2_min_opposing_rr=float(
            prof.l2_default_min_opposing_rr if prof.l2_default_min_opposing_rr is not None else MIN_OPPOSING_RR
        ),
        l2_max_opposing_rr=float(
            prof.l2_default_max_opposing_rr if prof.l2_default_max_opposing_rr is not None else MAX_OPPOSING_RR
        ),
        l2_min_pool_score=prof.l2_default_min_pool_score,
        l2_allow_counter_setup=bool(prof.allow_l2_counter_setup),
        l2_live_mode=bool(prof.l2_live_mode),
        l1_live_mode=bool(prof.l1_live_mode),
    )


def _validate_and_draft_core_auto_state(
    fid: str,
    slot: int,
    symbol: str,
    cur_state: PaperAutoState,
    updates: dict[str, Any],
    fallback_equity: Decimal,
) -> PaperAutoState:
    state_dict = {f.name: getattr(cur_state, f.name) for f in fields(PaperAutoState)}

    if slot == 1:
        alias_map = {
            "enabled": "enabled",
            "live_mode": "l1_live_mode",
            "execution_mode": "l1_live_mode",
            "requested_mode": "l1_live_mode",
            "l1_live_mode": "l1_live_mode",
            "trigger_tf": "trigger_tf",
            "setup_tf": "setup_tf",
            "macro_tf": "macro_tf",
            "timeframe_preset": "timeframe_preset",
            "displacement_mult": "displacement_mult",
            "buffer_atr_mult": "buffer_atr_mult",
            "swing_left": "swing_left",
            "max_penetration_atr": "max_penetration_atr",
            "min_wick_body_ratio": "min_wick_body_ratio",
            "eqh_tolerance_atr": "eqh_tolerance_atr",
            "primary_rr": "primary_rr",
            "max_chase_atr": "max_chase_atr",
            "max_mss_body_atr": "max_mss_body_atr",
            "sl_min_dist": "l1_sl_min_dist",
            "l1_sl_min_dist": "l1_sl_min_dist",
            "sl_max_dist": "l1_sl_max_dist",
            "l1_sl_max_dist": "l1_sl_max_dist",
            "tp_floor": "l1_tp_floor",
            "l1_tp_floor": "l1_tp_floor",
            "tp_ceiling": "l1_tp_ceiling",
            "l1_tp_ceiling": "l1_tp_ceiling",
            "max_sl_atr": "l1_max_sl_atr",
            "l1_max_sl_atr": "l1_max_sl_atr",
            "max_sl_chase_atr": "l1_max_sl_chase_atr",
            "l1_max_sl_chase_atr": "l1_max_sl_chase_atr",
            "ob_only": "l1_ob_only",
            "l1_ob_only": "l1_ob_only",
            "align_setup_bias": "l1_align_setup",
            "l1_align_setup": "l1_align_setup",
            "london_ny_only": "l1_london_ny_only",
            "l1_london_ny_only": "l1_london_ny_only",
        }
    else:
        alias_map = {
            "enabled": "l2_enabled",
            "l2_enabled": "l2_enabled",
            "live_mode": "l2_live_mode",
            "execution_mode": "l2_live_mode",
            "requested_mode": "l2_live_mode",
            "l2_live_mode": "l2_live_mode",
            "trigger_tf": "l2_trigger_tf",
            "l2_trigger_tf": "l2_trigger_tf",
            "setup_tf": "l2_setup_tf",
            "l2_setup_tf": "l2_setup_tf",
            "macro_tf": "l2_macro_tf",
            "l2_macro_tf": "l2_macro_tf",
            "timeframe_preset": "l2_timeframe_preset",
            "l2_timeframe_preset": "l2_timeframe_preset",
            "displacement_mult": "displacement_mult",
            "buffer_atr_mult": "l2_buffer_atr_mult",
            "l2_buffer_atr_mult": "l2_buffer_atr_mult",
            "swing_left": "l2_swing_left",
            "l2_swing_left": "l2_swing_left",
            "min_penetration_atr": "l2_min_penetration_atr",
            "l2_min_penetration_atr": "l2_min_penetration_atr",
            "max_penetration_atr": "max_penetration_atr",
            "min_wick_body_ratio": "min_wick_body_ratio",
            "eqh_tolerance_atr": "eqh_tolerance_atr",
            "primary_rr": "l2_primary_rr",
            "l2_primary_rr": "l2_primary_rr",
            "min_opposing_rr": "l2_min_opposing_rr",
            "l2_min_opposing_rr": "l2_min_opposing_rr",
            "max_opposing_rr": "l2_max_opposing_rr",
            "l2_max_opposing_rr": "l2_max_opposing_rr",
            "min_pool_score": "l2_min_pool_score",
            "l2_min_pool_score": "l2_min_pool_score",
            "allow_counter_setup": "l2_allow_counter_setup",
            "l2_allow_counter_setup": "l2_allow_counter_setup",
            "align_setup_bias": "__invert_l2_counter__",
            "exclude_htf_swing": "l2_exclude_htf_swing",
            "l2_exclude_htf_swing": "l2_exclude_htf_swing",
            "sl_min_dist": "l2_sl_min_dist",
            "l2_sl_min_dist": "l2_sl_min_dist",
            "sl_max_dist": "l2_sl_max_dist",
            "l2_sl_max_dist": "l2_sl_max_dist",
            "tp_floor": "l2_tp_floor",
            "l2_tp_floor": "l2_tp_floor",
            "tp_ceiling": "l2_tp_ceiling",
            "l2_tp_ceiling": "l2_tp_ceiling",
            "max_sl_atr": "l2_max_sl_atr",
            "l2_max_sl_atr": "l2_max_sl_atr",
            "max_sl_chase_atr": "l2_max_sl_chase_atr",
            "l2_max_sl_chase_atr": "l2_max_sl_chase_atr",
        }

    for k, raw_v in updates.items():
        if k not in alias_map:
            raise ValueError(f"{fid}: unsupported update field {k!r} for core flow slot {slot}.")
        target = alias_map[k]
        if target == "__invert_l2_counter__":
            state_dict["l2_allow_counter_setup"] = not bool(raw_v)
            continue
        if target in ("l1_live_mode", "l2_live_mode"):
            state_dict[target] = _parse_mode_to_live_bool(raw_v, k)
        elif target in ("enabled", "l2_enabled", "l1_ob_only", "l1_align_setup", "l1_london_ny_only", "l2_allow_counter_setup", "l2_exclude_htf_swing"):
            state_dict[target] = None if raw_v is None and target not in ("enabled", "l2_enabled") else bool(raw_v)
        elif target in ("trigger_tf", "setup_tf", "macro_tf", "l2_trigger_tf", "l2_setup_tf", "l2_macro_tf"):
            tf_s = str(raw_v).strip()
            if tf_s not in TIMEFRAMES:
                raise ValueError(f"{fid}: unsupported timeframe {k}={tf_s!r}.")
            state_dict[target] = tf_s
        elif target in ("timeframe_preset", "l2_timeframe_preset"):
            state_dict[target] = str(raw_v).strip()
        elif target in ("swing_left", "l2_swing_left"):
            iv = int(raw_v)
            if iv < 1:
                raise ValueError(f"{fid}: {k} ({iv}) must be >= 1.")
            state_dict[target] = iv
        elif target in ("l2_min_pool_score", "l2_min_penetration_atr"):
            state_dict[target] = None if raw_v is None and target == "l2_min_pool_score" else _require_pos_float(fid, k, raw_v, digits=4, allow_zero=True)
        else:
            if raw_v is None and target in (
                "primary_rr",
                "max_chase_atr",
                "max_mss_body_atr",
                "l1_sl_min_dist",
                "l1_sl_max_dist",
                "l1_tp_floor",
                "l1_tp_ceiling",
                "l1_max_sl_atr",
                "l1_max_sl_chase_atr",
                "l2_sl_min_dist",
                "l2_sl_max_dist",
                "l2_tp_floor",
                "l2_tp_ceiling",
                "l2_max_sl_atr",
                "l2_max_sl_chase_atr",
            ):
                state_dict[target] = None
            else:
                state_dict[target] = _require_pos_float(fid, k, raw_v, digits=5)

    if slot == 1:
        t_tf, s_tf, m_tf = state_dict["trigger_tf"], state_dict["setup_tf"], state_dict["macro_tf"]
        sl_min_v, sl_max_v = state_dict["l1_sl_min_dist"], state_dict["l1_sl_max_dist"]
        tp_fl_v, tp_ce_v = state_dict["l1_tp_floor"], state_dict["l1_tp_ceiling"]
        sl_atr_v, ch_atr_v = state_dict["l1_max_sl_atr"], state_dict["l1_max_sl_chase_atr"]
    else:
        t_tf, s_tf, m_tf = state_dict["l2_trigger_tf"], state_dict["l2_setup_tf"], state_dict["l2_macro_tf"]
        sl_min_v, sl_max_v = state_dict["l2_sl_min_dist"], state_dict["l2_sl_max_dist"]
        tp_fl_v, tp_ce_v = state_dict["l2_tp_floor"], state_dict["l2_tp_ceiling"]
        sl_atr_v, ch_atr_v = state_dict["l2_max_sl_atr"], state_dict["l2_max_sl_chase_atr"]

    if TIMEFRAMES[t_tf] >= TIMEFRAMES[s_tf]:
        raise ValueError(f"{fid}: trigger_tf ({t_tf}) must be < setup_tf ({s_tf}).")
    if TIMEFRAMES[s_tf] > TIMEFRAMES[m_tf]:
        raise ValueError(f"{fid}: setup_tf ({s_tf}) must be <= macro_tf ({m_tf}).")

    rprof = get_risk_profile(symbol)
    eff_sl_min = sl_min_v if sl_min_v is not None else float(rprof.abs_min_dist)
    eff_sl_max = sl_max_v if sl_max_v is not None else float(rprof.max_dist)
    if eff_sl_min > eff_sl_max:
        raise ValueError(f"{fid}: sl_min_dist ({eff_sl_min}) must be <= sl_max_dist ({eff_sl_max}).")

    eff_tp_floor = tp_fl_v if tp_fl_v is not None else float(rprof.tp_floor)
    eff_tp_ceil = tp_ce_v if tp_ce_v is not None else float(rprof.tp_ceiling)
    if eff_tp_floor > eff_tp_ceil:
        raise ValueError(f"{fid}: tp_floor ({eff_tp_floor}) must be <= tp_ceiling ({eff_tp_ceil}).")

    def_sl_atr = float(MAX_SL_ATR_L2 if slot == 2 else MAX_SL_ATR_L1)
    def_ch_atr = float(MAX_SL_CHASE_ATR_L2 if slot == 2 else MAX_SL_CHASE_ATR_L1)
    if (sl_atr_v if sl_atr_v is not None else def_sl_atr) > (ch_atr_v if ch_atr_v is not None else def_ch_atr):
        raise ValueError(f"{fid}: max_sl_atr must be <= max_sl_chase_atr.")

    if state_dict["enabled"]:
        if not state_dict["baseline_date"] or not str(state_dict["baseline_date"]).strip():
            state_dict["baseline_date"] = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if state_dict["baseline_equity"] is None:
            state_dict["baseline_equity"] = fallback_equity

    return PaperAutoState(**state_dict)


def _write_json_atomic(json_path: Path, payload: dict[str, Any]) -> None:
    json_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = json_path.with_name(f"{json_path.name}.tmp.{os.getpid()}.{time.time_ns()}")
    tmp_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(str(tmp_path), str(json_path))


def _ensure_paper_store_initialized_if_needed(store: PaperStore) -> None:
    conn = _connect_readonly(store.db_path)
    if conn is not None:
        try:
            tables = _table_names(conn)
            if {"paper_account", "paper_symbol_auto_state", "experimental_flow_configs"}.issubset(tables):
                return
        finally:
            conn.close()
    store.initialize(initial_balance=Decimal(str(FLOW_PAPER_INITIAL_BALANCE)), leverage=500)


def apply_verified_flow_update(
    flow_id: str,
    updates: dict[str, Any],
    *,
    baseline_manifest: Path | None = None,
    candidate_manifest: Path | None = None,
    require_ab_pass: bool = True,
    root_dir: Path | None = None,
) -> dict[str, Any]:
    fid = str(flow_id or "").strip().upper()
    if not isinstance(updates, dict) or not updates:
        raise ValueError("updates must be a non-empty dictionary.")

    base_root = resolve_root_dir(root_dir)
    catalog = get_flow_catalog_descriptors(base_root)
    if fid not in catalog:
        raise ValueError(f"Unknown flow_id: {fid!r}")

    if any(k in OPEN_POSITION_LOCKED_KEYS for k in updates.keys()):
        open_positions = check_open_positions_for_flow(fid, root_dir=base_root)
        if open_positions:
            raise RuntimeError(
                f"Open-Position Lock: flow {fid} currently has {len(open_positions)} OPEN position(s) "
                f"({[p['position_id'] for p in open_positions]}); close all open positions before changing mode or timeframes."
            )

    touches_strategy_or_risk = any(k not in NON_STRATEGY_TOGGLE_KEYS for k in updates.keys())
    needs_ab_gate = (touches_strategy_or_risk and bool(require_ab_pass)) or (
        bool(require_ab_pass) and (baseline_manifest is not None or candidate_manifest is not None)
    )

    ab_report: dict[str, Any] | None = None
    if needs_ab_gate:
        if baseline_manifest is None or candidate_manifest is None:
            raise ValueError(
                f"Anti-Overfit Gate: updating strategy/risk parameters on {fid} requires both baseline_manifest and candidate_manifest."
            )
        ab_report = compare_manifests_programmatic(
            Path(baseline_manifest),
            Path(candidate_manifest),
            flows={fid},
        )
        if not ab_report["all_gates_passed"]:
            failed_gates: list[str] = []
            if not ab_report["net_r_improved"]:
                failed_gates.append(
                    f"net_r_improved=FAIL ({ab_report['baseline']['net_r']:+.2f}R -> {ab_report['candidate']['net_r']:+.2f}R)"
                )
            if not ab_report["max_dd_ok"]:
                failed_gates.append(
                    f"max_dd_ok=FAIL ({ab_report['baseline']['mdd_r']:.2f}R -> {ab_report['candidate']['mdd_r']:.2f}R)"
                )
            if not ab_report["rejected_expectancy_negative"]:
                failed_gates.append(
                    f"rejected_expectancy_negative=FAIL (exp={ab_report['removed']['expectancy_r']:+.3f}R)"
                )
            if not ab_report["walk_forward_stable"]:
                failed_gates.append(
                    f"walk_forward_stable=FAIL (h1_ok={ab_report['walk_forward']['h1_ok']}, h2_ok={ab_report['walk_forward']['h2_ok']})"
                )
            if not ab_report["no_new_tail_sl_creep"]:
                c_dr = ab_report["sl_drift"]["candidate"]
                b_dr = ab_report["sl_drift"]["baseline"]
                failed_gates.append(
                    f"no_new_tail_sl_creep=FAIL ({b_dr['drift_status']} -> {c_dr['drift_status']}, "
                    f"tail_sl={c_dr['tail_sl_pct']:.1f}%, slope={c_dr['daily_sl_slope_pct_per_day']:+.2f}%/d)"
                )
            raise ValueError(
                f"Anti-Overfit Gate failed for {fid}: {'; '.join(failed_gates)}"
            )

    desc = catalog[fid]
    main_db = (base_root / "data" / "paper_trading.sqlite3").resolve()
    synced_layers: list[str] = []

    if desc["engine"] == "experimental":
        draft_cfg = _validate_and_draft_experimental_config(desc["effective_config"], updates)
        cfg_dict = asdict(draft_cfg)

        json_target: Path | None = None
        if fid in XAU_FLOW_IDS:
            json_target = base_root / "configs" / "experimental_flows_config.json"
        elif fid in BTC_FLOW_IDS:
            json_target = base_root / "configs" / "btc_flows_config.json"
        else:
            extra_json = base_root / "configs" / "extra_flows_config.json"
            if extra_json.exists():
                json_target = extra_json

        existing_json_payload: dict[str, Any] = {}
        if json_target is not None and json_target.exists():
            parsed = json.loads(json_target.read_text(encoding="utf-8"))
            if not isinstance(parsed, dict):
                raise ValueError(f"Config JSON {json_target} must contain a JSON object.")
            existing_json_payload = dict(parsed)

        store = PaperStore(main_db)
        store.save_experimental_flow_config(fid, cfg_dict)
        synced_layers.append("data/paper_trading.sqlite3:experimental_flow_configs")

        if json_target is not None:
            existing_json_payload[fid] = cfg_dict
            _write_json_atomic(json_target, existing_json_payload)
            synced_layers.append(json_target.resolve().relative_to(base_root).as_posix())
    else:
        store = PaperStore(main_db)
        _ensure_paper_store_initialized_if_needed(store)
        try:
            acct_bal = store.get_account().balance
        except Exception:
            acct_bal = Decimal(str(FLOW_PAPER_INITIAL_BALANCE))
        cur_state = _seed_core_auto_state_from_profile(desc["symbol"], store)
        next_state = _validate_and_draft_core_auto_state(
            fid,
            int(desc["slot"]),
            desc["symbol"],
            cur_state,
            updates,
            acct_bal,
        )
        store.save_auto_state(next_state, symbol=desc["symbol"])
        synced_layers.append("data/paper_trading.sqlite3:paper_symbol_auto_state")

    updated_roster = get_flows_roster_ssot(root_dir=base_root)
    return {
        "ok": True,
        "flow_id": fid,
        "symbol": desc["symbol"],
        "engine": desc["engine"],
        "applied_updates": dict(updates),
        "synced_layers": synced_layers,
        "ab_verification": ab_report,
        "flow_ssot": updated_roster["flows"][fid],
    }

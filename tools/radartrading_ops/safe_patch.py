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
from urllib import error as urllib_error
from urllib import request as urllib_request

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
    DEFAULT_EXPERIMENTAL_FLOWS,
    TIMEFRAMES,
    ExperimentalFlowConfig,
    resolve_effective_flow_configs,
)
from app.paper_store import PaperAutoState, PaperStore
from app.sl_drift import compute_rolling_sl_drift, format_sl_drift_badge

from .file_io import _AtomicFileLock
from .roster_ssot import (
    DEFAULT_WORKSPACE_ROOT,
    _connect_readonly,
    _table_names,
    check_open_positions_for_flow,
    get_flow_catalog_descriptors,
    get_flows_roster_ssot,
    resolve_root_dir,
)

DEFAULT_LOCAL_API_URL = "http://127.0.0.1:8000"

EXPERIMENTAL_CLEARABLE_KEYS: frozenset[str] = frozenset(
    {
        "macro_swing_left",
        "max_box_width_atr",
        "max_macro_e21_overshoot_atr",
        "max_macro_e21_counter_atr",
        "counter_htf_min_macro_stretch_atr",
        "max_setup_e21_stretch_atr",
        "min_opposing_htf_ob_room_r",
        "htf_bias_tf",
        "max_macro_adx",
        "max_setup_adx",
        "d1_trend_align_adx",
        "session_start_utc",
        "session_end_utc",
        "late_session_start_utc",
        "late_session_max_setup_e21_stretch_atr",
        "buffer_cap_atr",
        "sl_min_dist",
        "sl_max_dist",
        "max_sl_atr",
        "max_sl_chase_atr",
        "tp_floor",
        "tp_ceiling",
        "min_opposing_rr",
        "max_opposing_rr",
    }
)

EXPERIMENTAL_API_KEYS: frozenset[str] = frozenset(
    ({f.name for f in fields(ExperimentalFlowConfig)} - {"flow_id", "name", "poi_kind", "db_path", "initial_balance"})
    | {"execution_mode"}
    | {f"clear_{k}" for k in EXPERIMENTAL_CLEARABLE_KEYS}
)

L1_CLEARABLE_KEYS: frozenset[str] = frozenset(
    {
        "primary_rr",
        "max_chase_atr",
        "max_mss_body_atr",
        "l1_sl_min_dist",
        "l1_sl_max_dist",
        "l1_tp_floor",
        "l1_tp_ceiling",
        "l1_max_sl_atr",
        "l1_max_sl_chase_atr",
        "l1_ob_only",
        "l1_align_setup",
        "l1_london_ny_only",
    }
)

L2_CLEARABLE_KEYS: frozenset[str] = frozenset(
    {
        "l2_min_pool_score",
        "l2_allow_counter_setup",
        "l2_sl_min_dist",
        "l2_sl_max_dist",
        "l2_tp_floor",
        "l2_tp_ceiling",
        "l2_max_sl_atr",
        "l2_max_sl_chase_atr",
        "l2_exclude_htf_swing",
    }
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
        "timeframe_preset",
        "l2_timeframe_preset",
        "htf_bias_tf",
        "clear_htf_bias_tf",
        "l2_trigger_tf",
        "l2_setup_tf",
        "l2_macro_tf",
        "symbol",
        "tp_mode",
        "poi_kind",
        "db_path",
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
    df["r_mult"] = pd.to_numeric(df["r_mult"], errors="coerce").astype(float)
    if not bool(df["r_mult"].map(math.isfinite).all()):
        raise ValueError(f"Manifest contains non-finite r_mult in closed trades: {p}")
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
            "tick_n": 0,
            "tick_coverage_pct": 0.0,
        }
    r = df["r_mult"].astype(float)
    gw = float(r[r > 0.0].sum())
    gl = float(-r[r < 0.0].sum())
    pf = round(gw / gl, 2) if gl > 1e-9 else (99.0 if gw > 0.0 else 0.0)
    eq = r.cumsum()
    mdd = float((eq.cummax() - eq).max())
    oc = df["outcome"].astype(str).str.strip().str.upper()
    if "tick_exact" in df.columns:
        tick_n = int(df["tick_exact"].fillna(False).astype(bool).sum())
    else:
        tick_n = 0
    n_total = int(len(df))
    tick_cov_pct = round((tick_n / n_total) * 100.0, 1) if n_total > 0 else 0.0
    return {
        "n": n_total,
        "net_r": round(float(r.sum()), 2),
        "pf": pf,
        "wr_pct": round(float(oc.isin(["TP", "TRAIL"]).mean() * 100.0), 1),
        "tp_pct": round(float((oc == "TP").mean() * 100.0), 1),
        "sl_pct": round(float((oc == "SL").mean() * 100.0), 1),
        "exp_r": round(float(r.mean()), 3),
        "mdd_r": round(mdd, 2),
        "tick_n": tick_n,
        "tick_coverage_pct": tick_cov_pct,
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
    start_utc_match = bool(base_meta.get("start_utc") == cand_meta.get("start_utc"))
    all_gates_passed = bool(
        net_r_improved
        and max_dd_ok
        and rejected_expectancy_negative
        and walk_forward_stable
        and no_new_tail_sl_creep
        and start_utc_match
    )

    return {
        "baseline_path": str(Path(baseline_path).resolve()),
        "candidate_path": str(Path(candidate_path).resolve()),
        "flows": sorted(wanted) if wanted else None,
        "start_utc_match": start_utc_match,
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


def _parse_bool_field(fid: str, key: str, raw: Any) -> bool:
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, int) and raw in (0, 1):
        return bool(raw)
    if isinstance(raw, str):
        s = raw.strip().lower()
        if s in ("true", "1", "yes", "on"):
            return True
        if s in ("false", "0", "no", "off"):
            return False
    raise ValueError(f"{fid}: {key} must be a boolean (got {raw!r}).")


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
    if isinstance(raw, bool):
        raise ValueError(f"{fid}: {key} must be numeric, not bool ({raw!r}).")
    val = float(raw)
    if not math.isfinite(val) or (val < 0.0 if allow_zero else val <= 0.0):
        op = ">= 0" if allow_zero else "> 0"
        raise ValueError(f"{fid}: {key} must be finite {op} (got {raw!r}).")
    return round(val, digits) if digits is not None else val


def _require_int(fid: str, key: str, raw: Any) -> int:
    if isinstance(raw, bool):
        raise ValueError(f"{fid}: {key} must be an integer, not bool ({raw!r}).")
    if isinstance(raw, float) and (not math.isfinite(raw) or not raw.is_integer()):
        raise ValueError(f"{fid}: {key} must be an exact integer (got {raw!r}).")
    return int(raw)


def _validate_and_draft_experimental_config(
    cur_cfg: ExperimentalFlowConfig,
    updates: dict[str, Any],
) -> ExperimentalFlowConfig:
    fid = cur_cfg.flow_id.upper()
    draft = replace(cur_cfg)
    valid_fields = {f.name for f in fields(ExperimentalFlowConfig)} - {"flow_id"}
    clearable_fields = set(EXPERIMENTAL_CLEARABLE_KEYS)

    for k in updates:
        if k in ("execution_mode", "requested_mode"):
            continue
        if k.startswith("clear_") and k[6:] in clearable_fields:
            continue
        if k not in valid_fields:
            raise ValueError(f"{fid}: unsupported update field {k!r} for ExperimentalFlowConfig.")

    handled_fields: set[str] = {
        "flow_id",
        "live_mode",
        "enabled",
        "symbol",
        "name",
        "poi_kind",
        "db_path",
        "initial_balance",
        "trigger_tf",
        "setup_tf",
        "macro_tf",
        "htf_bias_tf",
        "macro_swing_left",
        "align_setup_bias",
        "tp_mode",
    }

    if "execution_mode" in updates and updates["execution_mode"] is not None:
        draft.live_mode = _parse_mode_to_live_bool(updates["execution_mode"], "execution_mode")
    if "requested_mode" in updates and updates["requested_mode"] is not None:
        draft.live_mode = _parse_mode_to_live_bool(updates["requested_mode"], "requested_mode")
    if "live_mode" in updates and updates["live_mode"] is not None:
        draft.live_mode = _parse_mode_to_live_bool(updates["live_mode"], "live_mode")
    if "enabled" in updates and updates["enabled"] is not None:
        draft.enabled = _parse_bool_field(fid, "enabled", updates["enabled"])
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
    if "tp_mode" in updates and updates["tp_mode"] is not None:
        tpm = str(updates["tp_mode"]).strip().lower()
        if tpm not in ("legacy_rr", "tiered_clear_path_dol"):
            raise ValueError(f"{fid}: unsupported tp_mode={tpm!r}.")
        draft.tp_mode = tpm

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
        ("bb_std", 2, False),
        ("min_setup_e21_stretch_atr", 2, True),
        ("same_side_sl_cooldown_hours", 2, True),
        ("min_effective_rr", 2, False),
        ("max_dol_rr_cap", 2, False),
        ("outward_extra_rr", 2, True),
        ("dol_front_run_atr", 3, True),
        ("wall_front_pad_atr", 3, True),
        ("inward_min_score", 2, True),
        ("outward_min_score", 2, True),
        ("hard_wall_min_rr", 2, True),
    )
    for fld_name, digits, allow_z in float_specs:
        handled_fields.add(fld_name)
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
        ("bb_period", 5),
        ("sweep_lookback_bars", 2),
    )
    for fld_name, min_v in int_mins:
        handled_fields.add(fld_name)
        if fld_name in updates and updates[fld_name] is not None:
            iv = _require_int(fid, fld_name, updates[fld_name])
            if iv < min_v:
                raise ValueError(f"{fid}: {fld_name} ({iv}) must be >= {min_v}.")
            setattr(draft, fld_name, iv)

    if updates.get("clear_macro_swing_left") or ("macro_swing_left" in updates and updates["macro_swing_left"] is None):
        draft.macro_swing_left = None
    elif "macro_swing_left" in updates and updates["macro_swing_left"] is not None:
        msw = _require_int(fid, "macro_swing_left", updates["macro_swing_left"])
        if msw < 1:
            raise ValueError(f"{fid}: macro_swing_left ({msw}) must be >= 1.")
        draft.macro_swing_left = msw

    bool_fields = (
        "allow_counter_setup",
        "exclude_htf_swing",
        "allow_double_sweep",
        "london_ny_only",
        "asia_weekend_only",
        "require_sweep_confirm",
        "ob_only",
        "composite_poi",
        "enable_fvg_inducement_shield",
        "weekend_require_mss",
        "trigger_invalidation",
        "block_on_4h_ob_wall",
    )
    for bool_fld in bool_fields:
        handled_fields.add(bool_fld)
        if bool_fld in updates and updates[bool_fld] is not None:
            setattr(draft, bool_fld, _parse_bool_field(fid, bool_fld, updates[bool_fld]))

    if "align_setup_bias" in updates and updates["align_setup_bias"] is not None:
        next_align = _parse_bool_field(fid, "align_setup_bias", updates["align_setup_bias"])
        if draft.poi_kind == "ema_pullback" and not next_align:
            raise ValueError(f"{fid}: ema_pullback requires align_setup_bias=True.")
        draft.align_setup_bias = next_align

    for sess_fld in ("session_start_utc", "session_end_utc", "late_session_start_utc"):
        handled_fields.add(sess_fld)
        if updates.get(f"clear_{sess_fld}") or (sess_fld in updates and updates[sess_fld] is None):
            setattr(draft, sess_fld, None)
        elif sess_fld in updates:
            h_val = _require_int(fid, sess_fld, updates[sess_fld])
            if not (0 <= h_val <= 23):
                raise ValueError(f"{fid}: {sess_fld} ({h_val}) must be in [0..23].")
            setattr(draft, sess_fld, h_val)

    opt_float_specs: tuple[tuple[str, int, bool], ...] = (
        ("max_box_width_atr", 2, True),
        ("max_macro_e21_overshoot_atr", 2, True),
        ("max_macro_e21_counter_atr", 2, True),
        ("counter_htf_min_macro_stretch_atr", 2, True),
        ("max_setup_e21_stretch_atr", 2, True),
        ("min_opposing_htf_ob_room_r", 2, True),
        ("max_macro_adx", 1, False),
        ("max_setup_adx", 1, False),
        ("d1_trend_align_adx", 1, False),
        ("late_session_max_setup_e21_stretch_atr", 2, True),
        ("buffer_cap_atr", 4, False),
        ("sl_min_dist", 4, False),
        ("sl_max_dist", 4, False),
        ("max_sl_atr", 2, False),
        ("max_sl_chase_atr", 2, False),
        ("tp_floor", 4, False),
        ("tp_ceiling", 4, False),
        ("min_opposing_rr", 2, False),
        ("max_opposing_rr", 2, False),
    )
    for opt_fld, digits, allow_z in opt_float_specs:
        handled_fields.add(opt_fld)
        if updates.get(f"clear_{opt_fld}") or (opt_fld in updates and updates[opt_fld] is None):
            setattr(draft, opt_fld, None)
        elif opt_fld in updates:
            v = _require_pos_float(fid, opt_fld, updates[opt_fld], digits=digits, allow_zero=allow_z)
            if opt_fld in ("min_opposing_htf_ob_room_r", "max_box_width_atr") and v == 0.0:
                setattr(draft, opt_fld, None)
            else:
                setattr(draft, opt_fld, v)

    for f_dc in fields(ExperimentalFlowConfig):
        fn = f_dc.name
        if fn in handled_fields or fn not in updates:
            continue
        raw_val = updates[fn]
        cur_val = getattr(cur_cfg, fn)
        if raw_val is None:
            if fn in clearable_fields or cur_val is None:
                setattr(draft, fn, None)
            continue
        if isinstance(cur_val, bool):
            setattr(draft, fn, bool(raw_val))
        elif isinstance(cur_val, int):
            setattr(draft, fn, int(raw_val))
        elif isinstance(cur_val, float):
            setattr(draft, fn, _require_pos_float(fid, fn, raw_val, allow_zero=True))
        elif isinstance(cur_val, str):
            setattr(draft, fn, str(raw_val).strip())
        else:
            setattr(draft, fn, raw_val)

    if draft.min_opposing_rr is not None and draft.max_opposing_rr is not None:
        if draft.min_opposing_rr > draft.max_opposing_rr:
            raise ValueError(
                f"{fid}: min_opposing_rr ({draft.min_opposing_rr}) must be <= max_opposing_rr ({draft.max_opposing_rr})."
            )
    if float(draft.min_effective_rr) > float(draft.max_dol_rr_cap):
        raise ValueError(
            f"{fid}: min_effective_rr ({draft.min_effective_rr}) must be <= max_dol_rr_cap ({draft.max_dol_rr_cap})."
        )

    rprof = get_risk_profile(draft.symbol)
    eff_sl_min = draft.sl_min_dist if draft.sl_min_dist is not None else float(rprof.abs_min_dist)
    eff_sl_max = draft.sl_max_dist if draft.sl_max_dist is not None else float(rprof.max_dist)
    if eff_sl_min > eff_sl_max:
        raise ValueError(f"{fid}: sl_min_dist ({eff_sl_min}) must be <= sl_max_dist ({eff_sl_max}).")

    eff_tp_floor = draft.tp_floor if draft.tp_floor is not None else float(rprof.tp_floor)
    eff_tp_ceil = draft.tp_ceiling if draft.tp_ceiling is not None else float(rprof.tp_ceiling)
    if eff_tp_floor > eff_tp_ceil:
        raise ValueError(f"{fid}: tp_floor ({eff_tp_floor}) must be <= tp_ceiling ({eff_tp_ceil}).")

    is_sfp_like = draft.poi_kind in ("sfp_sweep", "key_liquidity_sfp", "swing_sweep_div")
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

    clearable_targets = L1_CLEARABLE_KEYS if slot == 1 else L2_CLEARABLE_KEYS
    for k, raw_v in updates.items():
        if k.startswith("clear_"):
            raw_target = k[len("clear_") :]
            mapped_clear = alias_map.get(raw_target, raw_target)
            if mapped_clear in clearable_targets:
                if _parse_bool_field(fid, k, raw_v):
                    state_dict[mapped_clear] = None
                continue
            raise ValueError(f"{fid}: unsupported update field {k!r} for core flow slot {slot}.")
        if k not in alias_map:
            raise ValueError(f"{fid}: unsupported update field {k!r} for core flow slot {slot}.")
        target = alias_map[k]
        if target == "__invert_l2_counter__":
            state_dict["l2_allow_counter_setup"] = not _parse_bool_field(fid, k, raw_v)
            continue
        if target in ("l1_live_mode", "l2_live_mode"):
            state_dict[target] = _parse_mode_to_live_bool(raw_v, k)
        elif target in ("enabled", "l2_enabled", "l1_ob_only", "l1_align_setup", "l1_london_ny_only", "l2_allow_counter_setup", "l2_exclude_htf_swing"):
            state_dict[target] = None if raw_v is None and target not in ("enabled", "l2_enabled") else _parse_bool_field(fid, k, raw_v)
        elif target in ("trigger_tf", "setup_tf", "macro_tf", "l2_trigger_tf", "l2_setup_tf", "l2_macro_tf"):
            tf_s = str(raw_v).strip()
            if tf_s not in TIMEFRAMES:
                raise ValueError(f"{fid}: unsupported timeframe {k}={tf_s!r}.")
            state_dict[target] = tf_s
        elif target in ("timeframe_preset", "l2_timeframe_preset"):
            state_dict[target] = str(raw_v).strip()
        elif target in ("swing_left", "l2_swing_left"):
            iv = _require_int(fid, k, raw_v)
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
    from tools.radartrading_ops.file_io import _replace_with_retry

    json_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = json_path.with_name(f"{json_path.name}.tmp.{os.getpid()}.{time.time_ns()}")
    try:
        tmp_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        _replace_with_retry(tmp_path, json_path)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass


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


def _post_json_hot_reload(url: str, payload: dict[str, Any], timeout_sec: float) -> tuple[int, str]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    api_key = (os.getenv("API_KEY") or "").strip()
    if api_key:
        headers["X-Radar-Key"] = api_key
    req = urllib_request.Request(url, data=body, headers=headers, method="POST")
    with urllib_request.urlopen(req, timeout=max(0.2, float(timeout_sec))) as resp:
        raw_txt = resp.read().decode("utf-8", errors="replace")
        return int(getattr(resp, "status", 200)), raw_txt


def _append_delegated_exp_hot_reload(
    reqs: list[tuple[str, dict[str, Any]]],
    *,
    fid: str,
    desc: dict[str, Any],
    updates: dict[str, Any],
    core_handled_keys: set[str],
    base_url: str,
) -> None:
    if desc.get("base_exp_config") is None:
        return
    exp_payload: dict[str, Any] = {}
    for k, v in updates.items():
        if k in core_handled_keys:
            continue
        if k in EXPERIMENTAL_CLEARABLE_KEYS and v is None:
            exp_payload[f"clear_{k}"] = True
            continue
        if k in EXPERIMENTAL_API_KEYS and v is not None:
            exp_payload[k] = v
    if exp_payload:
        reqs.append((f"{base_url}/api/paper/experimental-flows/{fid}/config", exp_payload))


def _build_hot_reload_requests(
    *,
    fid: str,
    desc: dict[str, Any],
    updates: dict[str, Any],
    next_state: PaperAutoState | None,
    base_url: str,
) -> list[tuple[str, dict[str, Any]]]:
    reqs: list[tuple[str, dict[str, Any]]] = []
    if desc["engine"] == "experimental":
        payload: dict[str, Any] = {}
        for k, v in updates.items():
            if k == "requested_mode" and v is not None:
                mode_s = str(v).strip().lower()
                if mode_s in ("live", "paper"):
                    payload["execution_mode"] = mode_s
                continue
            if k in EXPERIMENTAL_CLEARABLE_KEYS and v is None:
                payload[f"clear_{k}"] = True
                continue
            if k in EXPERIMENTAL_API_KEYS and v is not None:
                payload[k] = v
        if payload:
            reqs.append((f"{base_url}/api/paper/experimental-flows/{fid}/config", payload))
        return reqs

    symbol = str(desc["symbol"])
    slot = int(desc["slot"])
    if slot == 1:
        l1_ctrl_payload: dict[str, Any] = {"symbol": symbol}
        if "enabled" in updates and updates["enabled"] is not None:
            l1_ctrl_payload["enabled"] = bool(updates["enabled"])
        for mode_k in ("l1_live_mode", "live_mode", "execution_mode", "requested_mode"):
            if mode_k in updates and updates[mode_k] is not None:
                raw_m = updates[mode_k]
                if isinstance(raw_m, bool):
                    l1_ctrl_payload["l1_live_mode"] = raw_m
                else:
                    l1_ctrl_payload["execution_mode"] = str(raw_m).strip().lower()
        if len(l1_ctrl_payload) > 1:
            reqs.append((f"{base_url}/api/paper/auto/l1-config", l1_ctrl_payload))

        l1_alias = {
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
        tf_updates: dict[str, Any] = {}
        for k, v in updates.items():
            if k.startswith("clear_"):
                raw_target = k[len("clear_") :]
                mapped = l1_alias.get(raw_target, raw_target)
                if mapped in L1_CLEARABLE_KEYS and bool(v):
                    tf_updates[f"clear_{mapped}"] = True
                continue
            mapped = l1_alias.get(k)
            if not mapped:
                continue
            if v is None and mapped in L1_CLEARABLE_KEYS:
                tf_updates[f"clear_{mapped}"] = True
            elif v is not None:
                tf_updates[mapped] = v
        if tf_updates and next_state is not None:
            tf_payload: dict[str, Any] = {
                "symbol": symbol,
                "trigger_tf": next_state.trigger_tf,
                "setup_tf": next_state.setup_tf,
                "macro_tf": next_state.macro_tf,
                "timeframe_preset": next_state.timeframe_preset,
            }
            tf_payload.update(tf_updates)
            reqs.append((f"{base_url}/api/paper/auto/timeframes", tf_payload))
        core_l1_handled = (
            set(l1_alias.keys())
            | {"enabled", "l1_live_mode", "live_mode", "execution_mode", "requested_mode"}
            | {f"clear_{k}" for k in L1_CLEARABLE_KEYS}
            | {f"clear_{k}" for k in l1_alias}
        )
        _append_delegated_exp_hot_reload(
            reqs, fid=fid, desc=desc, updates=updates, core_handled_keys=core_l1_handled, base_url=base_url
        )
        return reqs

    l2_alias = {
        "enabled": "l2_enabled",
        "l2_enabled": "l2_enabled",
        "trigger_tf": "l2_trigger_tf",
        "l2_trigger_tf": "l2_trigger_tf",
        "setup_tf": "l2_setup_tf",
        "l2_setup_tf": "l2_setup_tf",
        "macro_tf": "l2_macro_tf",
        "l2_macro_tf": "l2_macro_tf",
        "timeframe_preset": "l2_timeframe_preset",
        "l2_timeframe_preset": "l2_timeframe_preset",
        "buffer_atr_mult": "l2_buffer_atr_mult",
        "l2_buffer_atr_mult": "l2_buffer_atr_mult",
        "swing_left": "l2_swing_left",
        "l2_swing_left": "l2_swing_left",
        "max_penetration_atr": "max_penetration_atr",
        "min_wick_body_ratio": "min_wick_body_ratio",
        "eqh_tolerance_atr": "eqh_tolerance_atr",
        "min_penetration_atr": "l2_min_penetration_atr",
        "l2_min_penetration_atr": "l2_min_penetration_atr",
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
    l2_payload: dict[str, Any] = {"symbol": symbol}
    for k, v in updates.items():
        if k in ("l2_live_mode", "live_mode", "execution_mode", "requested_mode") and v is not None:
            if isinstance(v, bool):
                l2_payload["l2_live_mode"] = v
            else:
                l2_payload["execution_mode"] = str(v).strip().lower()
            continue
        if k == "align_setup_bias" and v is not None:
            l2_payload["l2_allow_counter_setup"] = not bool(v)
            continue
        if k.startswith("clear_"):
            raw_target = k[len("clear_") :]
            mapped = l2_alias.get(raw_target, raw_target)
            if mapped in L2_CLEARABLE_KEYS and bool(v):
                l2_payload[f"clear_{mapped}"] = True
            continue
        mapped = l2_alias.get(k)
        if not mapped:
            continue
        if v is None and mapped in L2_CLEARABLE_KEYS:
            l2_payload[f"clear_{mapped}"] = True
        elif v is not None:
            l2_payload[mapped] = v
    if len(l2_payload) > 1:
        reqs.append((f"{base_url}/api/paper/auto/l2-config", l2_payload))
    core_l2_handled = (
        set(l2_alias.keys())
        | {"align_setup_bias", "l2_live_mode", "live_mode", "execution_mode", "requested_mode"}
        | {f"clear_{k}" for k in L2_CLEARABLE_KEYS}
        | {f"clear_{k}" for k in l2_alias}
    )
    _append_delegated_exp_hot_reload(
        reqs, fid=fid, desc=desc, updates=updates, core_handled_keys=core_l2_handled, base_url=base_url
    )
    return reqs


def _sync_live_engine_hot_reload(
    *,
    fid: str,
    desc: dict[str, Any],
    updates: dict[str, Any],
    next_state: PaperAutoState | None,
    base_root: Path,
    hot_reload: bool,
    api_url: str | None,
    timeout_sec: float,
) -> dict[str, Any]:
    if not hot_reload:
        return {
            "attempted": False,
            "synced": False,
            "status": "disabled",
            "endpoints": [],
            "message": "Hot-reload disabled by caller.",
        }
    if api_url is None and base_root.resolve() != DEFAULT_WORKSPACE_ROOT.resolve():
        return {
            "attempted": False,
            "synced": False,
            "status": "skipped_isolated_root",
            "endpoints": [],
            "message": "Skipped localhost hot-reload for isolated root_dir.",
        }
    base_url = (api_url or os.getenv("RADAR_API_URL") or DEFAULT_LOCAL_API_URL).strip().rstrip("/")
    reqs = _build_hot_reload_requests(
        fid=fid,
        desc=desc,
        updates=updates,
        next_state=next_state,
        base_url=base_url,
    )
    if not reqs:
        return {
            "attempted": False,
            "synced": False,
            "status": "no_mappable_fields",
            "endpoints": [],
            "message": "No hot-reload API fields mapped; SQLite/JSON saved.",
        }

    endpoints_called: list[str] = []
    for url, payload in reqs:
        endpoints_called.append(url)
        try:
            _post_json_hot_reload(url, payload, timeout_sec)
        except urllib_error.HTTPError as exc:
            err_body = ""
            try:
                err_body = exc.read().decode("utf-8", errors="replace")[:240]
            except Exception:
                pass
            return {
                "attempted": True,
                "synced": False,
                "status": "http_error",
                "http_status": int(exc.code),
                "endpoints": endpoints_called,
                "message": f"HTTP {exc.code} from {url}: {err_body or exc.reason}",
            }
        except (urllib_error.URLError, TimeoutError, OSError) as exc:
            return {
                "attempted": True,
                "synced": False,
                "status": "server_offline",
                "endpoints": endpoints_called,
                "message": f"Local API unreachable at {url} ({exc}); SQLite/JSON saved, restart or wait for server startup.",
            }

    return {
        "attempted": True,
        "synced": True,
        "status": "synced",
        "endpoints": endpoints_called,
        "message": f"Hot-reloaded {fid} in live FastAPI server ({len(endpoints_called)} endpoint(s)).",
    }


def apply_verified_flow_update(
    flow_id: str,
    updates: dict[str, Any],
    *,
    baseline_manifest: Path | None = None,
    candidate_manifest: Path | None = None,
    require_ab_pass: bool = True,
    root_dir: Path | None = None,
    hot_reload: bool = True,
    api_url: str | None = None,
    hot_reload_timeout_sec: float = 3.0,
    override_parity_lock_reason: str | None = None,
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
    if touches_strategy_or_risk:
        from tools import agent_bus

        try:
            blocking_locks = agent_bus.find_blocking_locks(base_root, flow=fid)
        except Exception as lock_exc:
            raise RuntimeError(
                f"Parity Lock check failed (fail-closed) for {fid}: {type(lock_exc).__name__}: {lock_exc}"
            ) from lock_exc
        if blocking_locks:
            names = ", ".join(f"{lk.get('flow')}({lk.get('reason')} since {lk.get('since_utc')})" for lk in blocking_locks)
            if not (override_parity_lock_reason and override_parity_lock_reason.strip()):
                raise RuntimeError(
                    f"Parity Lock: flow {fid} is locked due to {names}; resolve parity drift first or provide override_parity_lock_reason."
                )
            agent_bus.append_event(
                agent_bus.BusPaths(base_root),
                {
                    "type": "PARITY_LOCK_OVERRIDE",
                    "flow": fid,
                    "symbol": catalog[fid]["symbol"],
                    "severity": "critical",
                    "source": "apply_verified_flow_update",
                    "reason": override_parity_lock_reason.strip(),
                    "locks": [lk.get("flow") for lk in blocking_locks],
                    "dedupe_key": f"PARITY_LOCK_OVERRIDE:{fid}:{datetime.now(timezone.utc).isoformat()}",
                },
            )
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
            if not ab_report.get("start_utc_match", True):
                failed_gates.append(
                    f"start_utc_match=FAIL ({ab_report.get('baseline_start_utc')} != {ab_report.get('candidate_start_utc')})"
                )
            raise ValueError(
                f"Anti-Overfit Gate failed for {fid}: {'; '.join(failed_gates)}"
            )

    desc = catalog[fid]
    main_db = (base_root / "data" / "paper_trading.sqlite3").resolve()
    synced_layers: list[str] = []
    next_core_state: PaperAutoState | None = None
    prev_exp_dict: dict[str, Any] | None = None
    next_exp_dict: dict[str, Any] | None = None

    if desc["engine"] == "experimental":
        prev_exp_dict = asdict(desc["effective_config"])
        draft_cfg = _validate_and_draft_experimental_config(desc["effective_config"], updates)
        cfg_dict = asdict(draft_cfg)
        next_exp_dict = cfg_dict

        json_target: Path | None = base_root / "configs" / "flows_seed.json"
        seed_lock_path = (base_root / "configs" / ".flows_seed.lock").resolve()
        with _AtomicFileLock(seed_lock_path):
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
                try:
                    _write_json_atomic(json_target, existing_json_payload)
                except BaseException:
                    try:
                        store.save_experimental_flow_config(fid, prev_exp_dict)
                    except Exception:
                        pass
                    raise
                synced_layers.append(json_target.resolve().relative_to(base_root).as_posix())
    else:
        store = PaperStore(main_db)
        _ensure_paper_store_initialized_if_needed(store)
        try:
            acct_bal = store.get_account().balance
        except Exception:
            acct_bal = Decimal(str(FLOW_PAPER_INITIAL_BALANCE))
        cur_state = _seed_core_auto_state_from_profile(desc["symbol"], store)
        exp_base_ids = {c.flow_id.upper() for c in DEFAULT_EXPERIMENTAL_FLOWS}
        slot_num = int(desc["slot"])
        draft_core_exp: ExperimentalFlowConfig | None = None
        if fid in exp_base_ids:
            eff_exp_map = {
                c.flow_id.upper(): c
                for c in resolve_effective_flow_configs(db_path=main_db, root_dir=base_root)
            }
            cur_exp_cfg = eff_exp_map.get(fid)
            if cur_exp_cfg is not None:
                prev_exp_dict = asdict(cur_exp_cfg)
                core_to_exp_key = {
                    "l1_live_mode": "live_mode",
                    "l2_live_mode": "live_mode",
                    "l2_enabled": "enabled",
                    "l2_trigger_tf": "trigger_tf",
                    "l2_setup_tf": "setup_tf",
                    "l2_macro_tf": "macro_tf",
                    "l2_buffer_atr_mult": "buffer_atr_mult",
                    "l2_swing_left": "swing_left",
                    "l2_min_penetration_atr": "min_penetration_atr",
                    "l2_primary_rr": "primary_rr",
                    "l2_min_opposing_rr": "min_opposing_rr",
                    "l2_max_opposing_rr": "max_opposing_rr",
                    "l2_min_pool_score": "min_pool_score",
                    "l2_allow_counter_setup": "allow_counter_setup",
                    "l2_exclude_htf_swing": "exclude_htf_swing",
                    "l1_sl_min_dist": "sl_min_dist",
                    "l2_sl_min_dist": "sl_min_dist",
                    "l1_sl_max_dist": "sl_max_dist",
                    "l2_sl_max_dist": "sl_max_dist",
                    "l1_tp_floor": "tp_floor",
                    "l2_tp_floor": "tp_floor",
                    "l1_tp_ceiling": "tp_ceiling",
                    "l2_tp_ceiling": "tp_ceiling",
                    "l1_max_sl_atr": "max_sl_atr",
                    "l2_max_sl_atr": "max_sl_atr",
                    "l1_max_sl_chase_atr": "max_sl_chase_atr",
                    "l2_max_sl_chase_atr": "max_sl_chase_atr",
                    "l1_ob_only": "ob_only",
                    "l1_align_setup": "align_setup_bias",
                    "l1_london_ny_only": "london_ny_only",
                }
                exp_valid = {f.name for f in fields(ExperimentalFlowConfig)} - {"flow_id"}
                mapped_exp_updates: dict[str, Any] = {}
                for uk, uv in updates.items():
                    if uk in ("timeframe_preset", "l2_timeframe_preset"):
                        continue
                    if uk.startswith("clear_"):
                        raw_t = uk[6:]
                        mapped_t = core_to_exp_key.get(raw_t, raw_t)
                        if mapped_t in EXPERIMENTAL_CLEARABLE_KEYS and bool(uv):
                            mapped_exp_updates[f"clear_{mapped_t}"] = True
                        elif mapped_t in ("ob_only", "align_setup_bias", "london_ny_only", "allow_counter_setup", "exclude_htf_swing") and bool(uv):
                            mapped_exp_updates[mapped_t] = getattr(
                                next(c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id.upper() == fid),
                                mapped_t,
                            )
                        continue
                    mapped_k = core_to_exp_key.get(uk, uk)
                    if mapped_k in exp_valid or mapped_k in ("execution_mode", "requested_mode"):
                        if uv is None and mapped_k not in EXPERIMENTAL_CLEARABLE_KEYS:
                            def_base = next(c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id.upper() == fid)
                            mapped_exp_updates[mapped_k] = getattr(def_base, mapped_k)
                        else:
                            mapped_exp_updates[mapped_k] = uv
                if mapped_exp_updates:
                    draft_core_exp = _validate_and_draft_experimental_config(cur_exp_cfg, mapped_exp_updates)

        core_slot_allowed = (
            {
                "enabled", "live_mode", "execution_mode", "requested_mode", "l1_live_mode",
                "trigger_tf", "setup_tf", "macro_tf", "timeframe_preset",
                "displacement_mult", "buffer_atr_mult", "swing_left",
                "max_penetration_atr", "min_wick_body_ratio", "eqh_tolerance_atr",
                "primary_rr", "max_chase_atr", "max_mss_body_atr",
                "sl_min_dist", "l1_sl_min_dist", "sl_max_dist", "l1_sl_max_dist",
                "tp_floor", "l1_tp_floor", "tp_ceiling", "l1_tp_ceiling",
                "max_sl_atr", "l1_max_sl_atr", "max_sl_chase_atr", "l1_max_sl_chase_atr",
                "ob_only", "l1_ob_only", "align_setup_bias", "l1_align_setup",
                "london_ny_only", "l1_london_ny_only",
                *(f"clear_{k}" for k in L1_CLEARABLE_KEYS),
                "clear_sl_min_dist", "clear_sl_max_dist", "clear_tp_floor", "clear_tp_ceiling",
                "clear_max_sl_atr", "clear_max_sl_chase_atr", "clear_ob_only",
                "clear_align_setup_bias", "clear_london_ny_only",
            }
            if slot_num == 1
            else {
                "enabled", "l2_enabled", "live_mode", "execution_mode", "requested_mode", "l2_live_mode",
                "trigger_tf", "l2_trigger_tf", "setup_tf", "l2_setup_tf", "macro_tf", "l2_macro_tf",
                "timeframe_preset", "l2_timeframe_preset", "displacement_mult",
                "buffer_atr_mult", "l2_buffer_atr_mult", "swing_left", "l2_swing_left",
                "min_penetration_atr", "l2_min_penetration_atr",
                "max_penetration_atr", "min_wick_body_ratio", "eqh_tolerance_atr",
                "primary_rr", "l2_primary_rr", "min_opposing_rr", "l2_min_opposing_rr",
                "max_opposing_rr", "l2_max_opposing_rr", "min_pool_score", "l2_min_pool_score",
                "allow_counter_setup", "l2_allow_counter_setup", "align_setup_bias",
                "exclude_htf_swing", "l2_exclude_htf_swing",
                "sl_min_dist", "l2_sl_min_dist", "sl_max_dist", "l2_sl_max_dist",
                "tp_floor", "l2_tp_floor", "tp_ceiling", "l2_tp_ceiling",
                "max_sl_atr", "l2_max_sl_atr", "max_sl_chase_atr", "l2_max_sl_chase_atr",
                *(f"clear_{k}" for k in L2_CLEARABLE_KEYS),
                "clear_min_pool_score", "clear_allow_counter_setup", "clear_exclude_htf_swing",
                "clear_sl_min_dist", "clear_sl_max_dist", "clear_tp_floor", "clear_tp_ceiling",
                "clear_max_sl_atr", "clear_max_sl_chase_atr",
            }
        )
        if fid in exp_base_ids:
            for uk in updates:
                if uk not in core_slot_allowed and uk not in EXPERIMENTAL_API_KEYS:
                    raise ValueError(f"{fid}: unsupported update field {uk!r} for core flow slot {slot_num}.")
            core_updates = {uk: uv for uk, uv in updates.items() if uk in core_slot_allowed}
        else:
            core_updates = updates

        saved_core_auto = False
        if core_updates:
            next_core_state = _validate_and_draft_core_auto_state(
                fid,
                slot_num,
                desc["symbol"],
                cur_state,
                core_updates,
                acct_bal,
            )
            store.save_auto_state(next_core_state, symbol=desc["symbol"])
            saved_core_auto = True
            synced_layers.append("data/paper_trading.sqlite3:paper_symbol_auto_state")
        else:
            next_core_state = cur_state

        if draft_core_exp is not None:
            core_exp_dict = asdict(draft_core_exp)
            next_exp_dict = core_exp_dict
            saved_core_exp = False
            try:
                store.save_experimental_flow_config(fid, core_exp_dict)
                saved_core_exp = True
                synced_layers.append("data/paper_trading.sqlite3:experimental_flow_configs")
                json_target_core = base_root / "configs" / "flows_seed.json"
                seed_lock_core = (base_root / "configs" / ".flows_seed.lock").resolve()
                with _AtomicFileLock(seed_lock_core):
                    if json_target_core.exists():
                        parsed_core_json = json.loads(json_target_core.read_text(encoding="utf-8"))
                        if isinstance(parsed_core_json, dict):
                            next_core_json = dict(parsed_core_json)
                            next_core_json[fid] = core_exp_dict
                            _write_json_atomic(json_target_core, next_core_json)
                            synced_layers.append(json_target_core.resolve().relative_to(base_root).as_posix())
            except BaseException:
                if saved_core_exp and prev_exp_dict is not None:
                    try:
                        store.save_experimental_flow_config(fid, prev_exp_dict)
                    except Exception:
                        pass
                if saved_core_auto:
                    try:
                        store.save_auto_state(cur_state, symbol=desc["symbol"])
                    except Exception:
                        pass
                raise

    hot_reload_info = _sync_live_engine_hot_reload(
        fid=fid,
        desc=desc,
        updates=updates,
        next_state=next_core_state,
        base_root=base_root,
        hot_reload=bool(hot_reload),
        api_url=api_url,
        timeout_sec=float(hot_reload_timeout_sec),
    )
    if hot_reload_info.get("synced"):
        synced_layers.append("live_api:hot_reload")

    if prev_exp_dict is not None and next_exp_dict is not None:
        changed_rows: list[str] = []
        logged_iso = datetime.now(timezone.utc).isoformat()
        sym_val = str(next_exp_dict.get("symbol") or desc["symbol"])
        api_ok = bool(hot_reload_info.get("synced"))
        for k_field, new_v in next_exp_dict.items():
            if k_field in ("flow_id", "name", "db_path", "initial_balance"):
                continue
            old_v = prev_exp_dict.get(k_field)
            if old_v != new_v:
                changed_rows.append(
                    json.dumps(
                        {
                            "logged_at": logged_iso,
                            "symbol": sym_val,
                            "flow": fid,
                            "param": k_field,
                            "old": old_v,
                            "new": new_v,
                            "api_synced": api_ok,
                        },
                        ensure_ascii=False,
                    )
                )
        if changed_rows:
            changes_file = base_root / "data" / "tuning" / "param_changes.jsonl"
            try:
                from tools.radartrading_ops.file_io import append_jsonl_lines_locked

                append_jsonl_lines_locked(
                    changes_file,
                    changed_rows,
                    lock_path=changes_file.with_suffix(".jsonl.lock"),
                )
                synced_layers.append("data/tuning/param_changes.jsonl")
            except OSError:
                pass
        try:
            from app.config_ledger import append_config_ledger_entry

            ledger_rec = append_config_ledger_entry(
                flow_id=fid,
                symbol=sym_val,
                old_cfg=prev_exp_dict,
                new_cfg=next_exp_dict,
                actor="mcp_verified_update",
                api_synced=api_ok,
                data_dir_or_db=base_root / "data",
            )
            if ledger_rec is not None:
                synced_layers.append("data/tuning/config_ledger.jsonl")
        except Exception:
            pass

    if (base_root / "data" / "agent_bus" / "digest_latest.json").is_file() and (
        base_root / "configs" / "flows_seed.json"
    ).is_file():
        try:
            from tools import agent_bus

            agent_bus.build(base_root, route=False)
            synced_layers.append("data/agent_bus/digest_latest.json")
        except Exception:
            pass

    updated_roster = get_flows_roster_ssot(root_dir=base_root)
    return {
        "ok": True,
        "flow_id": fid,
        "symbol": desc["symbol"],
        "engine": desc["engine"],
        "applied_updates": dict(updates),
        "synced_layers": synced_layers,
        "hot_reload": hot_reload_info,
        "ab_verification": ab_report,
        "flow_ssot": updated_roster["flows"][fid],
    }

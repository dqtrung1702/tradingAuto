from __future__ import annotations

import argparse
import bisect
from dataclasses import asdict
import json
import math
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8")
    except (AttributeError, ValueError):
        pass

sys.path.insert(0, str(Path(__file__).resolve().parent))
from tuning_common import (
    BUILDER_VERSION, DATASET_DIR, DEFAULT_WINDOW_DAYS, EFFECTIVE_BUFFER_CAP_ATR,
    FLOW_TUNABLE_PARAMS_BY_POI, L1_ALLOW_SFP_WITHOUT_MSS, L1_EXPIRE_RUNAWAY_ATR,
    L1_MAX_CHASE_ATR, L1_MAX_MSS_BODY_ATR, LIVE_SFP_TRIGGER, MAX_COUNTER_EXT_POOL_SCORE,
    MAX_SL_CHASE_ATR_L1, MAX_SL_CHASE_ATR_L2, MIN_SWEEP_PENETRATION_ATR, OHLCV_DIR, PRIMARY_RR, ROOT, RR_LEVELS,
    THICK_ZONE_CE_THRESHOLD_ATR, asset_spec, atomic_write_parquet, atomic_write_text, clean_symbol, dataset_path, flow_dataset_path,
    flow_meta_path, flow_sl_tp_spec, get_symbol_profile, is_forex_l2_only_symbol,
    load_live_params, load_specialized_flow_configs, meta_path, read_json, session_of,
    simulate_trade, sl_distance, specialized_flow_window_days, timeframe_minutes, to_utc,
    undelegated_legacy_core_slots,
)

from app import liquidity_context
from app.config_ledger import NON_STRATEGY_KEYS, strategy_hash_for_dict
from app.experimental_flows import (
    check_late_session_setup_e21_exhaustion,
    evaluate_range_mean_reversion_signal,
    in_session_window,
)
from app.configs import (
    DEAD_ROLLOVER_END_HOUR_UTC,
    DEAD_ROLLOVER_END_MINUTE_UTC,
    DEAD_ROLLOVER_START_HOUR_UTC,
    L1_DISCOUNT_PULLBACK_CAP,
    L1_MAX_PRIOR_TOUCHES,
    L1_POI_STACK_SIZE,
    L1_REJECT_DEEP_MITIGATED,
    L1_RETEST_BREATHING_ATR,
    LONDON_NY_SESSION_END_HOUR_UTC,
    LONDON_NY_SESSION_START_HOUR_UTC,
    REGIME_ATR_WINDOW_BARS_15M,
)
from app.indicators import adx, atr, wilder_rsi
from app.ohlcv_store import ParquetOHLCVStore
from app.vector_core import vector_atr, vector_ema
from app.smc_strategy import (
    _select_opposing_pool_target, allowed_l1_zone_kinds, analyze_market_context,
    check_sfp_sweep_trigger, check_smart_antitrap_shield,
    confirmed_swings, detect_poi_zones_by_kind, determine_structure_bias,
    evaluate_flow_context_gate, find_ict_2022_zones,
    find_institutional_pois, find_liquidity_pools, find_order_blocks, find_silver_bullet_zones,
    find_unbroken_order_blocks, has_mss_displacement,
)

WARMUP_REPLAY_BARS = 400
RECOMPUTE_TAIL = pd.Timedelta(hours=36)
PREFILTER_WICK_RANGE = 0.25
PREFILTER_WICK_BODY = 0.75
MAX_PEN_CAPTURE = 1.5
TAG = {rr: str(rr).replace(".", "") for rr in RR_LEVELS}
_TUNING_MAP_ARCHIVE_CACHE: dict[Any, Any] = {}
_ORIG_TUNING_GET_EXT_POOLS = liquidity_context.get_external_liquidity_pools


def _tuning_live_map_generated_at_utc() -> pd.Timestamp | None:
    try:
        mdata = liquidity_context.load_liquidity_map() or {}
        raw_gen = mdata.get("updated_at") or mdata.get("generated_at")
        if raw_gen:
            gts = pd.to_datetime(raw_gen, utc=True, errors="coerce")
            if not pd.isna(gts):
                return pd.Timestamp(gts)
    except Exception:
        return None
    return None


def _build_tuning_f15_atr_lookup(frame_15m: pd.DataFrame | None) -> tuple[np.ndarray, np.ndarray]:
    if frame_15m is None or len(frame_15m) < 20:
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64)
    f15_sorted = frame_15m.assign(datetime=pd.to_datetime(frame_15m["datetime"], utc=True)).sort_values("datetime").reset_index(drop=True)
    f15_cls = f15_sorted["datetime"] + pd.Timedelta(minutes=15)
    f15_msc = (f15_cls.dt.as_unit("ns").astype("int64").to_numpy(dtype=np.int64)) // 1_000_000
    atr15 = atr(f15_sorted, period=14).to_numpy(dtype=np.float64)
    return f15_msc, atr15


def _lookup_tuning_causal_regime_atr15(
    confirm_close: pd.Timestamp,
    f15_atr_msc: np.ndarray,
    f15_atr_arr: np.ndarray,
) -> float | None:
    if len(f15_atr_msc) >= 64:
        bc_msc = int(pd.to_datetime(confirm_close, utc=True).timestamp() * 1000)
        k = int(bisect.bisect_right(f15_atr_msc, bc_msc))
        if k >= 64:
            slc = f15_atr_arr[max(0, k - REGIME_ATR_WINDOW_BARS_15M) : k]
            fin = slc[np.isfinite(slc) & (slc > 0)]
            if len(fin) >= 48:
                return float(np.median(fin))
    return None


def _filter_pit_tuning_pools(pools: list, at_ts: pd.Timestamp) -> list:
    out = []
    for ep in pools:
        fa = getattr(ep, "formed_at", None)
        if fa is None:
            continue
        if (pd.to_datetime(fa, utc=True) + _source_tf_delta(getattr(ep, "source_tf", ""))) <= at_ts:
            out.append(ep)
    return out


def _get_pit_tuning_external_pools(
    symbol: str,
    at_utc: pd.Timestamp,
    htf_frame: pd.DataFrame,
) -> list:
    at_ts = pd.to_datetime(at_utc, utc=True)
    if liquidity_context.get_external_liquidity_pools is not _ORIG_TUNING_GET_EXT_POOLS:
        raw_mock = liquidity_context.get_external_liquidity_pools(symbol, htf_frame=htf_frame)
        return _filter_pit_tuning_pools(raw_mock, at_ts)
    cache_path = getattr(liquidity_context, "_CACHE_PATH", None)
    default_path = getattr(liquidity_context, "DEFAULT_MAP_PATH", None)
    use_archive = (
        default_path is not None
        and (cache_path is None or Path(cache_path).resolve() == Path(default_path).resolve())
    )
    if use_archive and default_path is not None:
        arch_dir = Path(default_path).resolve().parent / "map_plan_history"
        cache_k = (str(arch_dir), symbol.strip().upper())
        if cache_k not in _TUNING_MAP_ARCHIVE_CACHE:
            try:
                from app.map_plan_archive import MapPlanArchiveIndex

                _TUNING_MAP_ARCHIVE_CACHE[cache_k] = MapPlanArchiveIndex(symbol, archive_dir=arch_dir)
            except Exception:
                _TUNING_MAP_ARCHIVE_CACHE[cache_k] = None
        idx = _TUNING_MAP_ARCHIVE_CACHE.get(cache_k)
        if idx is not None and idx.snapshot_count > 0:
            pit_pools = idx.get_pools_at(at_ts, htf_frame=htf_frame)
            if pit_pools is not None:
                return _filter_pit_tuning_pools(pit_pools, at_ts)
        live_gen = _tuning_live_map_generated_at_utc()
        if live_gen is None or at_ts < live_gen:
            return []
    raw_live = liquidity_context.get_external_liquidity_pools(symbol, htf_frame=htf_frame)
    return _filter_pit_tuning_pools(raw_live, at_ts)


def _source_tf_delta(source_tf: str) -> pd.Timedelta:
    raw = (source_tf or "").strip()
    if not raw:
        return pd.Timedelta(hours=1)
    if raw == "1M":
        return pd.Timedelta(days=30)
    if raw.endswith("M") and raw[:-1].isdigit():
        return pd.Timedelta(days=30 * int(raw[:-1]))
    s = raw.lower()
    if s in ("1month", "1mo", "1mon", "month", "monthly", "mn1"):
        return pd.Timedelta(days=30)
    if s in ("1w", "w1", "weekly"):
        return pd.Timedelta(days=7)
    if s in ("1d", "d1", "daily"):
        return pd.Timedelta(days=1)
    try:
        return pd.Timedelta(minutes=timeframe_minutes(raw))
    except Exception:
        return pd.Timedelta(hours=1)


def _opposing_pool_price(pools: list, bias: str, close_price: float, current_atr: float, sweep_extreme: float) -> float | None:
    est_sl = max(abs(close_price - sweep_extreme) + 0.45 * current_atr, 0.8 * current_atr)
    sw = _select_opposing_pool_target(pools, bias, close_price, est_sl)
    return float(sw.price) if sw is not None else None


def replay(
    symbol: str,
    params: dict,
    frames: tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame],
    swing_left: int,
    tols: list[float],
    emit_from: pd.Timestamp,
    *,
    flow_mode: str = "BOTH",
    frame_15m: pd.DataFrame | None = None,
) -> tuple[list[dict], dict]:
    df_trig, df_setup, df_macro = frames
    trig_min = timeframe_minutes(params["trigger_tf"])
    setup_min = timeframe_minutes(params["setup_tf"])
    macro_min = timeframe_minutes(params["macro_tf"])
    trig_len = pd.Timedelta(minutes=trig_min)
    setup_len = pd.Timedelta(minutes=setup_min)
    macro_len = pd.Timedelta(minutes=macro_min)

    times = df_trig["datetime"]
    o = df_trig["open"].to_numpy(float)
    h = df_trig["high"].to_numpy(float)
    l = df_trig["low"].to_numpy(float)
    c = df_trig["close"].to_numpy(float)
    atr_arr = vector_atr(df_trig["high"], df_trig["low"], df_trig["close"], 14)
    setup_atr_arr = vector_atr(df_setup["high"], df_setup["low"], df_setup["close"], 14)
    macro_e21_l1 = vector_ema(df_macro["close"], 21)
    macro_atr_l1 = vector_atr(df_macro["high"], df_macro["low"], df_macro["close"], 14)
    macro_close_l1 = df_macro["close"].astype(float).to_numpy(float)

    setup_close = list(df_setup["datetime"] + setup_len)
    macro_close = list(df_macro["datetime"] + macro_len)
    eff_buf = params["buffer_atr_mult"]
    tol_max = max(tols)
    hold_hours = 16 if trig_min <= 5 else (24 if trig_min < 15 else 36)
    max_hold = max(24, int(hold_hours * 60 / max(trig_min, 1)))
    pool_trig_bars = max(550, int(5 * 1440 / max(trig_min, 1)))
    pool_setup_bars = max(200, int(10 * 1440 / max(setup_min, 1)))
    pool_macro_bars = max(80, int(12 * 1440 / max(macro_min, 1)))

    n = len(df_trig)
    start = max(30, swing_left * 6)
    i_emit = max(start, int(times.searchsorted(emit_from)))
    i0 = max(start, i_emit - WARMUP_REPLAY_BARS)

    rows: list[dict] = []
    cached_macro = (-1, None)
    cached_setup_bias = (-1, None)
    cached_ext_pools = (-1, [])
    cached_zones_key = (-1, None)
    cached_zones: list = []
    cached_obs: list = []
    active_stack: list[dict] = []
    forex_l2_only = is_forex_l2_only_symbol(symbol)
    sym_prof = get_symbol_profile(symbol)
    run_l1 = (flow_mode in ("BOTH", "L1")) and bool(sym_prof.enable_luong_1 if sym_prof is not None else (not forex_l2_only))
    run_l2 = (flow_mode in ("BOTH", "L2")) and bool(sym_prof.enable_luong_2 if sym_prof is not None else True)
    l1_ob_only = (
        bool(params["l1_ob_only"])
        if params.get("l1_ob_only") is not None
        else bool(sym_prof and sym_prof.l1_ob_only)
    )
    l1_composite_poi = bool(sym_prof and getattr(sym_prof, "l1_composite_poi", False))
    allowed_kinds = allowed_l1_zone_kinds(ob_only=l1_ob_only, composite_poi=l1_composite_poi)
    l1_align_setup = (
        bool(params["l1_align_setup"])
        if params.get("l1_align_setup") is not None
        else bool(sym_prof and getattr(sym_prof, "l1_align_setup", False))
    )
    l1_london_ny_only = (
        bool(params["l1_london_ny_only"])
        if params.get("l1_london_ny_only") is not None
        else bool(sym_prof and getattr(sym_prof, "l1_london_ny_only", False))
    )
    eff_l1_max_chase = (
        float(params["max_chase_atr"])
        if params.get("max_chase_atr") is not None
        else float(getattr(sym_prof, "l1_default_max_chase_atr", None) or L1_MAX_CHASE_ATR)
    )
    eff_l1_max_mss_body = (
        float(params["max_mss_body_atr"])
        if params.get("max_mss_body_atr") is not None
        else float(getattr(sym_prof, "l1_default_max_mss_body_atr", None) or L1_MAX_MSS_BODY_ATR)
    )
    l2_exclude_htf_swing = (
        bool(params["l2_exclude_htf_swing"])
        if params.get("l2_exclude_htf_swing") is not None
        else bool(sym_prof and getattr(sym_prof, "l2_exclude_htf_swing", False))
    )
    allow_l2_counter = (
        bool(params["l2_allow_counter_setup"])
        if params.get("l2_allow_counter_setup") is not None
        else (bool(sym_prof.allow_l2_counter_setup) if sym_prof is not None else True)
    )
    spec = asset_spec(symbol)
    spread_cost = float(spec.get("spread_cost", 0.0))
    slippage_cost = float(spec.get("slippage_cost", 0.0))
    src_f15 = frame_15m
    if src_f15 is None:
        if params.get("trigger_tf") == "15min":
            src_f15 = df_trig
        elif params.get("setup_tf") == "15min":
            src_f15 = df_setup
        elif params.get("macro_tf") == "15min":
            src_f15 = df_macro
    f15_atr_msc, f15_atr_arr = _build_tuning_f15_atr_lookup(src_f15)

    zones_seen: dict[str, str] = {}
    zones_retested: set[str] = set()
    zones_triggered: set[str] = set()
    antitrap_stats = {"blocked": 0, "saved_sl": 0, "missed_win": 0, "net_r_saved": 0.0}

    def make_row(
        i: int,
        side: str,
        flow: str,
        extra: dict,
        opposing_tp: float | None = None,
        zone_edge: float | None = None,
        active_zone: object | None = None,
        has_mss: bool = False,
        setup_sub_ref: pd.DataFrame | None = None,
        s_atr_val: float = 0.0,
    ) -> dict | None:
        a = float(atr_arr[i])
        if not np.isfinite(a) or a <= 0:
            return None
        bid_close = float(c[i])
        quote_entry = (bid_close + spread_cost) if side == "buy" else bid_close
        w = min(i + 1, max(6, swing_left * 3))
        extreme = float(l[i - w + 1 : i + 1].min()) if side == "buy" else float(h[i - w + 1 : i + 1].max())
        hour = int(times.iloc[i].hour)
        is_l1_flow = flow == "L1"
        pfx_ov = "l1_" if is_l1_flow else "l2_"
        buf_cap_ov = getattr(sym_prof, f"{pfx_ov}buffer_cap_atr", None) if sym_prof is not None else None
        eff_buf_cap_row = float(buf_cap_ov) if buf_cap_ov is not None else EFFECTIVE_BUFFER_CAP_ATR
        loc_buf_row = min(a * float(eff_buf), a * eff_buf_cap_row)
        raw_stop_row = (extreme - loc_buf_row) if side == "buy" else (extreme + loc_buf_row)
        if zone_edge is not None and np.isfinite(zone_edge):
            z_prot_row = (zone_edge - loc_buf_row) if side == "buy" else (zone_edge + loc_buf_row)
            raw_stop_row = min(raw_stop_row, z_prot_row) if side == "buy" else max(raw_stop_row, z_prot_row)
        raw_dist_row = (quote_entry - raw_stop_row) if side == "buy" else (raw_stop_row - quote_entry)
        chase_ov_val = params.get(f"{pfx_ov}max_sl_chase_atr")
        if chase_ov_val is None and sym_prof is not None:
            chase_ov_val = getattr(sym_prof, f"{pfx_ov}max_sl_chase_atr", None)
        eff_chase_sl_mult = (
            float(chase_ov_val)
            if chase_ov_val is not None
            else (MAX_SL_CHASE_ATR_L1 if is_l1_flow else MAX_SL_CHASE_ATR_L2)
        )
        if raw_dist_row > eff_chase_sl_mult * a:
            return None
        sl_min_ov = params.get(f"{pfx_ov}sl_min_dist")
        sl_max_ov = params.get(f"{pfx_ov}sl_max_dist")
        max_sl_atr_ov = params.get(f"{pfx_ov}max_sl_atr")
        tp_fl_ov = params.get(f"{pfx_ov}tp_floor")
        tp_ce_ov = params.get(f"{pfx_ov}tp_ceiling")
        reg_atr_15m = _lookup_tuning_causal_regime_atr15(times.iloc[i] + trig_len, f15_atr_msc, f15_atr_arr)
        sl_dist, bound = sl_distance(
            symbol, side, quote_entry, extreme, a, eff_buf, hour,
            trig_min=trig_min, zone_edge=zone_edge, flow=flow, regime_atr_15m=reg_atr_15m,
            sl_min_override=sl_min_ov, sl_max_override=sl_max_ov, max_sl_atr_override=max_sl_atr_ov,
        )
        if is_l1_flow and sl_dist > 0:
            opp_wall_side = "sell" if side == "buy" else "buy"
            for ep_w in cached_ext_pools[1]:
                if ep_w.side == opp_wall_side and str(ep_w.kind).lower() in liquidity_context.MACRO_WALL_KINDS:
                    w_px = float(ep_w.price)
                    w_room = (w_px - quote_entry) if side == "buy" else (quote_entry - w_px)
                    if 0.0 < w_room < 0.6 * sl_dist:
                        return None
        planned_stop = quote_entry - sl_dist if side == "buy" else quote_entry + sl_dist
        win4 = df_trig.iloc[max(0, i - 4) : i + 1]
        trap_code, _ = check_smart_antitrap_shield(
            symbol,
            side,
            flow,
            win4,
            atr_val=a,
            confirm_time=times.iloc[i] + trig_len,
            has_mss=has_mss,
            active_zone=active_zone if flow == "L1" else None,
            setup_frame=setup_sub_ref,
            planned_stop=planned_stop,
            swing_left=swing_left,
            intact_obs=cached_obs if flow == "L1" else None,
            setup_atr=s_atr_val,
        )
        if trap_code is not None:
            if flow == "L1" or extra.get("tol", -1.0) < 0:
                sim_cf = simulate_trade(
                    h, l, c, i, side, bid_close, sl_dist, PRIMARY_RR, symbol,
                    opposing_target=(opposing_tp if flow == "L2" else None),
                    max_hold=max_hold,
                    trig_min=trig_min,
                    spread=spread_cost,
                    slippage=slippage_cost,
                    flow=flow,
                    tp_floor_override=tp_fl_ov,
                    tp_ceiling_override=tp_ce_ov,
                    regime_atr_15m=reg_atr_15m,
                )
                r_cf = float(sim_cf["r"])
                antitrap_stats["blocked"] += 1
                if r_cf < -0.15:
                    antitrap_stats["saved_sl"] += 1
                elif r_cf > 0.15:
                    antitrap_stats["missed_win"] += 1
                antitrap_stats["net_r_saved"] = round(antitrap_stats["net_r_saved"] - r_cf, 3)
            return None
        row = {
            "symbol": symbol,
            "swing_left": swing_left,
            "flow": flow,
            "side": side,
            "entry_time": times.iloc[i],
            "entry": quote_entry,
            "atr": a,
            "hour_utc": hour,
            "session": session_of(hour),
            "sl_dist": sl_dist,
            "sl_atr": sl_dist / a,
            "sl_bound": bound,
            "opposing_tp": float(opposing_tp) if opposing_tp is not None else np.nan,
        }
        for rr in RR_LEVELS:
            sim = simulate_trade(
                h, l, c, i, side, bid_close, sl_dist, rr, symbol,
                opposing_target=(opposing_tp if flow == "L2" else None),
                max_hold=max_hold,
                trig_min=trig_min,
                spread=spread_cost,
                slippage=slippage_cost,
                flow=flow,
                tp_floor_override=tp_fl_ov,
                tp_ceiling_override=tp_ce_ov,
                regime_atr_15m=reg_atr_15m,
            )
            t = TAG[rr]
            row[f"out_{t}"] = sim["outcome"]
            row[f"r_{t}"] = sim["r"]
            row[f"exit_{t}"] = times.iloc[sim["exit_idx"]] if sim["exit_idx"] >= 0 else pd.NaT
            if rr == PRIMARY_RR:
                row["hold_bars"] = sim["hold_bars"]
                row["mfe_r"] = sim["mfe_r"]
                row["mae_r"] = sim["mae_r"]
        row.update(extra)
        return row

    for i in range(i0, n):
        bar_time = times.iloc[i]
        confirm_close = bar_time + trig_len
        idx_macro = bisect.bisect_right(macro_close, confirm_close)
        idx_setup = bisect.bisect_right(setup_close, confirm_close)
        if idx_macro < 5 or idx_setup < 5:
            continue
        macro_sub = df_macro.iloc[:idx_macro].tail(pool_macro_bars)
        setup_sub = df_setup.iloc[:idx_setup].tail(pool_setup_bars)
        setup_zone_sub = setup_sub.tail(80)

        if cached_macro[0] != idx_macro:
            cached_macro = (idx_macro, determine_structure_bias(macro_sub.tail(80).reset_index(drop=True), left=swing_left))
        bias = cached_macro[1]
        if bias is None:
            active_stack.clear()
            continue

        if cached_setup_bias[0] != idx_setup:
            cached_setup_bias = (idx_setup, determine_structure_bias(setup_zone_sub.reset_index(drop=True), left=swing_left))
            raw_ext = _get_pit_tuning_external_pools(symbol, confirm_close, setup_sub)
            cached_ext_pools = (idx_setup, raw_ext)
        setup_bias = cached_setup_bias[1]

        l1_cnt_e21_cap = getattr(sym_prof, "l1_max_macro_e21_counter_atr", None) if sym_prof is not None else None
        l1_cnt_e21_blocked = False
        if l1_cnt_e21_cap is not None and idx_macro >= 21 and bias in ("buy", "sell"):
            ma_l1 = float(macro_atr_l1[idx_macro - 1])
            if math.isfinite(ma_l1) and ma_l1 > 0:
                mc_l1 = float(macro_close_l1[idx_macro - 1])
                me_l1 = float(macro_e21_l1[idx_macro - 1])
                cnt_l1 = ((mc_l1 - me_l1) / ma_l1) if bias == "sell" else ((me_l1 - mc_l1) / ma_l1)
                l1_cnt_e21_blocked = cnt_l1 > float(l1_cnt_e21_cap)

        if run_l1 and not l1_cnt_e21_blocked:
            if cached_zones_key != (idx_setup, bias):
                cached_obs = find_order_blocks(setup_zone_sub, bias, left=swing_left)
                is_counter_local = bool(setup_bias is not None and setup_bias != bias)
                cached_zones = [
                    ep for ep in find_institutional_pois(
                        setup_zone_sub,
                        bias,
                        left=swing_left,
                        strong_ob_only=True,
                        max_prior_touches=2,
                        reject_deep_mitigated=False,
                        is_counter_local=is_counter_local,
                        discount_pullback_cap=0.55,
                        composite_poi=l1_composite_poi,
                    )
                    if (allowed_kinds is None or ep.zone.kind in allowed_kinds)
                ]
                cached_zones_key = (idx_setup, bias)

                existing_map = {(it["ep"].zone.kind, pd.Timestamp(it["ep"].zone.formed_at)): it for it in active_stack}
                valid_eps = [ep for ep in cached_zones if pd.Timestamp(ep.zone.formed_at) < bar_time]
                valid_sorted = sorted(valid_eps, key=lambda ep: pd.Timestamp(ep.zone.formed_at), reverse=True)
                picked = valid_sorted[:3]
                if len(valid_sorted) > 3:
                    ext_ep = min(valid_sorted, key=lambda ep: ep.zone.lower if bias == "buy" else -ep.zone.upper)
                    if ext_ep not in picked:
                        picked[-1] = ext_ep

                new_st: list[dict] = []
                seen_k: set = set()
                for it in active_stack:
                    if it["retested"]:
                        z_it = it["ep"].zone
                        if is_counter_local and (
                            (z_it.side == "buy" and it["ep"].dr_pos > 0.55)
                            or (z_it.side == "sell" and it["ep"].dr_pos < 0.45)
                        ):
                            continue
                        k_it = (z_it.kind, pd.Timestamp(z_it.formed_at))
                        new_st.append(it)
                        seen_k.add(k_it)
                for ep in picked:
                    k_ep = (ep.zone.kind, pd.Timestamp(ep.zone.formed_at))
                    if k_ep in seen_k:
                        continue
                    if k_ep in existing_map:
                        new_st.append(existing_map[k_ep])
                    else:
                        new_st.append({"ep": ep, "retested": False, "retest_at": None, "retest_idx": -1})
                        if i >= i_emit:
                            zones_seen[f"{ep.zone.kind}:{ep.zone.formed_at}"] = ep.zone.kind
                    seen_k.add(k_ep)
                    if len(new_st) >= 3:
                        break
                active_stack = new_st[:3]

            a_bar = float(atr_arr[i])
            tol_inv = 0.35 * a_bar if (np.isfinite(a_bar) and a_bar > 0) else 0.0
            surviving: list[dict] = []
            for it in active_stack:
                z = it["ep"].zone
                if (z.side == "buy" and c[i] < z.lower - tol_inv) or (z.side == "sell" and c[i] > z.upper + tol_inv):
                    continue
                if (
                    it["retested"]
                    and it["retest_at"] is not None
                    and confirm_close > it["retest_at"]
                    and np.isfinite(a_bar)
                    and a_bar > 0
                ):
                    run_atr = (c[i] - z.upper) / a_bar if z.side == "buy" else (z.lower - c[i]) / a_bar
                    if run_atr > L1_EXPIRE_RUNAWAY_ATR:
                        continue
                if not it["retested"] and bar_time > pd.Timestamp(z.formed_at) and l[i] <= z.upper and h[i] >= z.lower:
                    it["retested"], it["retest_at"], it["retest_idx"] = True, bar_time, i
                    if i >= i_emit:
                        zid_cur = f"{z.kind}:{z.formed_at}"
                        zones_seen.setdefault(zid_cur, z.kind)
                        zones_retested.add(zid_cur)
                surviving.append(it)
            active_stack = surviving

        if i < i_emit:
            continue

        a_l1 = float(atr_arr[i])
        retested_items = []
        l1_sess_ok = (
            not l1_london_ny_only
            or (LONDON_NY_SESSION_START_HOUR_UTC <= int(confirm_close.hour) < LONDON_NY_SESSION_END_HOUR_UTC)
        )
        if run_l1 and (not l1_align_setup or setup_bias == bias) and l1_sess_ok:
            for it in active_stack:
                z_chk = it["ep"].zone
                if not (it["retested"] and it["retest_at"] is not None and confirm_close > it["retest_at"]):
                    continue
                if (z_chk.side == "buy" and c[i] < z_chk.lower) or (z_chk.side == "sell" and c[i] > z_chk.upper):
                    continue
                if np.isfinite(a_l1) and a_l1 > 0:
                    chase_chk = (c[i] - z_chk.upper) / a_l1 if z_chk.side == "buy" else (z_chk.lower - c[i]) / a_l1
                    if chase_chk > eff_l1_max_chase:
                        continue
                retested_items.append(it)
        if retested_items:
            retested_items.sort(
                key=lambda it: (
                    not it["ep"].has_ob_fvg_overlap,
                    it["ep"].dr_pos if bias == "buy" else -it["ep"].dr_pos,
                )
            )
            chosen_it = retested_items[0]
            pending = chosen_it["ep"].zone
            retest_idx = chosen_it["retest_idx"]
            win60 = df_trig.iloc[max(0, i - 59) : i + 1]
            a = float(atr_arr[i])
            mss_ratio = np.nan
            if np.isfinite(a) and a > 0:
                kind = "high" if pending.side == "buy" else "low"
                last_idx = len(win60) - 1
                swings = [
                    s for s in confirmed_swings(win60, left=swing_left, right=swing_left)
                    if s.kind == kind and s.index < last_idx
                ]
                if swings:
                    broke = c[i] > swings[-1].price if pending.side == "buy" else c[i] < swings[-1].price
                    direction_ok = c[i] > o[i] if pending.side == "buy" else c[i] < o[i]
                    if broke and direction_ok:
                        mss_ratio = abs(c[i] - o[i]) / a
            sfp = check_sfp_sweep_trigger(
                win60, swing_left=swing_left,
                max_penetration_atr=LIVE_SFP_TRIGGER[0],
                min_wick_body_ratio=LIVE_SFP_TRIGGER[1],
            )
            sfp_dir_ok = (c[i] >= o[i]) if pending.side == "buy" else (c[i] <= o[i])
            sfp_near_poi = (
                (l[i] <= pending.upper + 0.6 * a if pending.side == "buy" else h[i] >= pending.lower - 0.6 * a)
                if (np.isfinite(a) and a > 0)
                else True
            )
            sfp_flag = bool(
                L1_ALLOW_SFP_WITHOUT_MSS
                and sfp.is_sweep
                and sfp.side == pending.side
                and sfp_dir_ok
                and sfp_near_poi
            )
            mss_valid = bool(np.isfinite(mss_ratio) and mss_ratio <= eff_l1_max_mss_body)
            if mss_valid or sfp_flag:
                zid = f"{pending.kind}:{pending.formed_at}"
                zones_seen.setdefault(zid, pending.kind)
                zones_retested.add(zid)
                zones_triggered.add(zid)
                z_w = float(pending.upper - pending.lower)
                if a > 0 and z_w > THICK_ZONE_CE_THRESHOLD_ATR * a:
                    z_edge = 0.5 * float(pending.lower + pending.upper)
                else:
                    z_edge = float(pending.lower) if pending.side == "buy" else float(pending.upper)
                s_atr_now = float(setup_atr_arr[idx_setup - 1]) if idx_setup - 1 < len(setup_atr_arr) and np.isfinite(setup_atr_arr[idx_setup - 1]) else a * 2.0
                has_mss_live = bool(mss_valid and mss_ratio >= float(params.get("displacement_mult", 1.0)))
                row = make_row(
                    i, pending.side, "L1", {
                        "tol": -1.0,
                        "zone_id": zid,
                        "zone_kind": pending.kind,
                        "zone_width_atr": (pending.upper - pending.lower) / a if a > 0 else np.nan,
                        "latency_bars": max(0, i - retest_idx) if retest_idx >= 0 else 0,
                        "mss_ratio": mss_ratio,
                        "sfp_flag": sfp_flag,
                    },
                    zone_edge=z_edge,
                    active_zone=pending,
                    has_mss=has_mss_live,
                    setup_sub_ref=setup_zone_sub,
                    s_atr_val=s_atr_now,
                )
                if row:
                    rows.append(row)
                    active_stack = [it for it in active_stack if it is not chosen_it]

        if run_l2 and bias in ("buy", "sell"):
            a = float(atr_arr[i])
            body = max(abs(c[i] - o[i]), 1e-9)
            rng = max(h[i] - l[i], 1e-9)
            wick = (min(o[i], c[i]) - l[i]) if bias == "buy" else (h[i] - max(o[i], c[i]))
            can_sweep = (c[i] > l[i]) if bias == "buy" else (h[i] > c[i])
            is_counter_setup = bool(setup_bias is not None and setup_bias != bias)
            dir_ok = (c[i] > o[i]) if bias == "buy" else (c[i] < o[i])
            counter_blocked = is_counter_setup and ((not allow_l2_counter) or (not dir_ok))
            if (not counter_blocked) and can_sweep and np.isfinite(a) and a > 0 and wick > 0 and (
                wick / rng >= PREFILTER_WICK_RANGE or wick / body >= PREFILTER_WICK_BODY
            ):
                pit_ext_pools = [
                    ep for ep in cached_ext_pools[1]
                    if ep.formed_at is not None and (pd.Timestamp(ep.formed_at) + _source_tf_delta(ep.source_tf)) <= confirm_close
                ]
                win_pool = df_trig.iloc[max(0, i - pool_trig_bars + 1) : i + 1]
                pools_max = find_liquidity_pools(
                    win_pool, setup_sub, macro_sub, swing_left, tol_max, external_pools=pit_ext_pools
                )
                sweep_extreme = float(l[i]) if bias == "buy" else float(h[i])
                opp_tp = _opposing_pool_price(pools_max, bias, float(c[i]), a, sweep_extreme)

                ctx_bonus = 0.0
                if setup_bias == bias:
                    ctx_bonus += 1.0
                elif is_counter_setup:
                    ctx_bonus -= 1.0
                if dir_ok:
                    ctx_bonus += 0.5
                dr_sub = macro_sub.tail(30)
                dr_eq = float((dr_sub["high"].max() + dr_sub["low"].min()) / 2.0)
                in_pd = (c[i] <= dr_eq) if bias == "buy" else (c[i] >= dr_eq)
                if in_pd:
                    ctx_bonus += 0.3

                def _check_swept(
                    price: float,
                    _bias: str = bias,
                    _lo: float = float(l[i]),
                    _hi: float = float(h[i]),
                    _cl: float = float(c[i]),
                ) -> tuple[bool, float]:
                    if _bias == "buy":
                        return (_lo < price < _cl), (price - _lo)
                    return (_hi > price > _cl), (_hi - price)

                def _eff_pool_score(
                    pool_obj,
                    _is_cnt: bool = is_counter_setup,
                    _ctx: float = ctx_bonus,
                ) -> float:
                    is_ext = any(str(t).startswith("ext:") for t in pool_obj.confluence_tags)
                    base_sc = min(pool_obj.score, MAX_COUNTER_EXT_POOL_SCORE) if (_is_cnt and is_ext) else pool_obj.score
                    return round(base_sc + _ctx, 2)

                has_eq_sweep_at_max = False
                for p in pools_max:
                    if p.side != bias or p.tier != "major":
                        continue
                    if l2_exclude_htf_swing and "HTF Swing" in (p.name or ""):
                        continue
                    swept, pen = _check_swept(p.price)
                    if not swept or pen / a < MIN_SWEEP_PENETRATION_ATR or pen / a > MAX_PEN_CAPTURE:
                        continue
                    if p.kind in ("eqh", "eql"):
                        has_eq_sweep_at_max = True
                    else:
                        row = make_row(i, bias, "L2", {
                            "tol": -1.0,
                            "pool_kind": p.kind,
                            "source_tf": p.source_tf,
                            "tier": p.tier,
                            "priority": p.priority,
                            "pool_score": _eff_pool_score(p),
                            "setup_aligned": bool(setup_bias == bias),
                            "dir_body": bool(dir_ok),
                            "touch_count": p.touch_count,
                            "pool_price": p.price,
                            "pen_atr": pen / a,
                            "wick_abs": wick,
                            "wick_ratio": wick / body,
                            "wick_range": wick / rng,
                        }, opposing_tp=opp_tp)
                        if row:
                            rows.append(row)

                if has_eq_sweep_at_max:
                    for tol in tols:
                        pools_t = pools_max if np.isclose(tol, tol_max) else find_liquidity_pools(
                            win_pool, setup_sub, macro_sub, swing_left, tol, external_pools=pit_ext_pools
                        )
                        opp_t = opp_tp if np.isclose(tol, tol_max) else _opposing_pool_price(
                            pools_t, bias, float(c[i]), a, sweep_extreme
                        )
                        for p in pools_t:
                            if p.side != bias or p.tier != "major" or p.kind not in ("eqh", "eql"):
                                continue
                            swept, pen = _check_swept(p.price)
                            if not swept or pen / a < MIN_SWEEP_PENETRATION_ATR or pen / a > MAX_PEN_CAPTURE:
                                continue
                            row = make_row(i, bias, "L2", {
                                "tol": tol,
                                "pool_kind": f"{p.kind}_{p.source_tf}" if p.source_tf else p.kind,
                                "source_tf": p.source_tf,
                                "tier": p.tier,
                                "priority": p.priority,
                                "pool_score": _eff_pool_score(p),
                                "setup_aligned": bool(setup_bias == bias),
                                "dir_body": bool(dir_ok),
                                "touch_count": p.touch_count,
                                "pool_price": p.price,
                                "pen_atr": pen / a,
                                "wick_abs": wick,
                                "wick_ratio": wick / body,
                                "wick_range": wick / rng,
                            }, opposing_tp=opp_t)
                            if row:
                                rows.append(row)

        if (i - i_emit) > 0 and (i - i_emit) % 800 == 0:
            print(f"    [{symbol} sl={swing_left}] {i - i_emit}/{n - i_emit} nến cửa sổ, {len(rows)} ứng viên", flush=True)

    funnel = {
        "zones_total": len(zones_seen),
        "zones_ob": sum(1 for v in zones_seen.values() if v in ("ob", "order_block")),
        "zones_fvg": sum(1 for v in zones_seen.values() if v == "fvg"),
        "zones_retested": len(zones_retested),
        "zones_triggered": len(zones_triggered),
        "antitrap": antitrap_stats,
    }
    return rows, funnel


def _market_impulse_stats(df_trig: pd.DataFrame, cutoff: pd.Timestamp) -> dict:
    atr_s = atr(df_trig, 14)
    sub = df_trig[df_trig["datetime"] >= cutoff]
    if sub.empty:
        return {"bars": 0, "dist": {}}
    sub_atr = atr_s.loc[sub.index]
    valid = sub_atr > 0
    sub = sub[valid]
    sub_atr = sub_atr[valid]
    if sub.empty:
        return {"bars": 0, "dist": {}}
    ratio = (sub["close"] - sub["open"]).abs() / sub_atr
    dist = {
        f">={m:.1f}x": round(float((ratio >= m).mean() * 100), 1)
        for m in (0.6, 0.8, 1.0, 1.2, 1.4, 1.6)
    }
    return {
        "bars": int(len(sub)),
        "atr_mean": float(sub_atr.mean()),
        "atr_last": float(sub_atr.iloc[-1]),
        "dist": dist,
    }


def _load_merged_tf(store: ParquetOHLCVStore, live_store: ParquetOHLCVStore, tf: str, key: str, symbol: str) -> pd.DataFrame:
    d_tune = store.load_frame(tf, key)
    d_live = live_store.load_frame(tf, key)
    parts = [to_utc(x) for x in (d_tune, d_live) if x is not None and not x.empty]
    if not parts:
        raise RuntimeError(f"Thiếu nến {tf} của {symbol}: hãy chạy scripts/tuning_backfill.py trước.")
    return to_utc(pd.concat(parts, ignore_index=True))


def build_symbol(symbol: str, swing_lefts: list[int], tols: list[float], days: int, full: bool) -> None:
    started = time.time()
    params = load_live_params(symbol)
    l2_sw = int(params.get("l2_swing_left", params["swing_left"]))
    swing_lefts = sorted(set(swing_lefts) | {params["swing_left"], l2_sw})
    tols = sorted(set(round(t, 3) for t in tols) | {round(params["eqh_tolerance_atr"], 3)})
    from app.config import get_settings
    store = ParquetOHLCVStore(str(OHLCV_DIR))
    live_ohlcv_p = Path(get_settings().ohlcv_dir)
    if not live_ohlcv_p.is_absolute():
        live_ohlcv_p = ROOT / live_ohlcv_p
    live_store = ParquetOHLCVStore(str(live_ohlcv_p))
    key = clean_symbol(symbol)
    spec_all = load_specialized_flow_configs(symbol)
    legacy_l1_on, legacy_l2_on, delegated_core_fids = undelegated_legacy_core_slots(symbol, spec_all)
    specialized_only = (not legacy_l1_on) and (not legacy_l2_on)
    if specialized_only:
        spec_cfgs = [f_cfg for f_cfg in spec_all if f_cfg.enabled]
        for f_cfg in spec_cfgs:
            build_specialized_flow(f_cfg, swing_lefts, tols, days, full, store, live_store)
        ref_tf = spec_cfgs[0].trigger_tf if spec_cfgs else params["trigger_tf"]
        df_ref = _load_merged_tf(store, live_store, ref_tf, key, symbol)
        ref_min = timeframe_minutes(ref_tf)
        last_bar_ref = df_ref["datetime"].iloc[-1]
        win_ref = df_ref[df_ref["datetime"] >= (last_bar_ref - pd.Timedelta(days=days))]
        eval_first_ref = win_ref["datetime"].iloc[0] if not win_ref.empty else last_bar_ref
        td_ref = round(len(win_ref) * ref_min / 1440.0, 2)
        DATASET_DIR.mkdir(parents=True, exist_ok=True)
        legacy_ds_p = dataset_path(symbol)
        if legacy_ds_p.exists():
            try:
                legacy_ds_p.unlink()
            except OSError:
                pass
        mode_tag = "unified_delegated" if delegated_core_fids else "specialized_only"
        meta_spec = {
            "symbol": symbol,
            "signature": {
                "builder": BUILDER_VERSION,
                "specialized_only": True,
                "delegated_core_flows": delegated_core_fids,
                "trigger_tf": ref_tf,
            },
            "built_at": datetime.now(timezone.utc).isoformat(),
            "mode": mode_tag,
            "delegated_core_flows": delegated_core_fids,
            "rows": 0,
            "window_days": days,
            "bars_trigger_total": int(len(df_ref)),
            "bars_trigger_window": int(len(win_ref)),
            "trading_days": td_ref,
            "eval_first": str(eval_first_ref),
            "eval_last": str(last_bar_ref),
            "eval_span_days": round((last_bar_ref - eval_first_ref).total_seconds() / 86400, 2),
            "tols_evaluated": tols,
            "l1_funnel": {},
            "live_params": params,
            "elapsed_s": round(time.time() - started, 1),
        }
        atomic_write_text(meta_path(symbol), json.dumps(meta_spec, indent=2, ensure_ascii=False))
        print(f"[{symbol}] xong ({mode_tag}): ~{td_ref}d giao dịch, {meta_spec['elapsed_s']}s", flush=True)
        return
    l1_tfs = [params["trigger_tf"], params["setup_tf"], params["macro_tf"]]
    l2_tfs = [
        params.get("l2_trigger_tf", params["trigger_tf"]),
        params.get("l2_setup_tf", params["setup_tf"]),
        params.get("l2_macro_tf", params["macro_tf"]),
    ]
    frames = [_load_merged_tf(store, live_store, tf, key, symbol) for tf in l1_tfs]
    l2_frames = frames if l2_tfs == l1_tfs else [_load_merged_tf(store, live_store, tf, key, symbol) for tf in l2_tfs]
    if "15min" in l1_tfs:
        f15_regime_df = frames[l1_tfs.index("15min")]
    elif "15min" in l2_tfs:
        f15_regime_df = l2_frames[l2_tfs.index("15min")]
    else:
        try:
            f15_regime_df = _load_merged_tf(store, live_store, "15min", key, symbol)
        except RuntimeError:
            f15_regime_df = pd.DataFrame()
    df_trig = frames[0]
    trig_min = timeframe_minutes(params["trigger_tf"])

    last_bar = max(df_trig["datetime"].iloc[-1], l2_frames[0]["datetime"].iloc[-1])
    window_cutoff = last_bar - pd.Timedelta(days=days)

    sym_prof_sig = get_symbol_profile(symbol)
    l1_cap_sig = float(getattr(sym_prof_sig, "l1_buffer_cap_atr", None) or EFFECTIVE_BUFFER_CAP_ATR)
    l2_cap_sig = float(getattr(sym_prof_sig, "l2_buffer_cap_atr", None) or EFFECTIVE_BUFFER_CAP_ATR)
    reg_vol_sig = liquidity_context.get_symbol_regime_volatility(symbol)
    signature = {
        "builder": BUILDER_VERSION,
        "tfs": l1_tfs,
        "l2_tfs": l2_tfs,
        "swing_lefts": swing_lefts,
        "tols": tols,
        "composite_poi": bool(getattr(sym_prof_sig, "l1_composite_poi", False)),
        "regime_scale": round(float(reg_vol_sig.get("regime_scale", 1.0)), 3),
        "effective_buffer": round(min(params["buffer_atr_mult"], l1_cap_sig), 3),
        "l2_effective_buffer": round(min(float(params.get("l2_buffer_atr_mult", params["buffer_atr_mult"])), l2_cap_sig), 3),
        "sqlite_overrides": [
            params.get("max_chase_atr") if params.get("max_chase_atr") is not None else getattr(sym_prof_sig, "l1_default_max_chase_atr", None),
            params.get("max_mss_body_atr"),
            params.get("l1_sl_min_dist"), params.get("l1_sl_max_dist"),
            params.get("l1_tp_floor"), params.get("l1_tp_ceiling"),
            params.get("l1_max_sl_atr"), params.get("l1_max_sl_chase_atr"),
            params.get("l1_ob_only"), params.get("l1_align_setup"), params.get("l1_london_ny_only"),
            params.get("l2_sl_min_dist"), params.get("l2_sl_max_dist"),
            params.get("l2_tp_floor"), params.get("l2_tp_ceiling"),
            params.get("l2_max_sl_atr"), params.get("l2_max_sl_chase_atr"),
            params.get("l2_exclude_htf_swing"),
        ],
    }
    meta = read_json(meta_path(symbol))
    path = dataset_path(symbol)
    old = pd.DataFrame()
    emit_from = window_cutoff
    mode = "full"
    if not full and path.exists() and meta.get("signature") == signature:
        old = pd.read_parquet(path)
        if not old.empty and "entry_time" in old.columns:
            old = old.assign(entry_time=pd.to_datetime(old["entry_time"], utc=True, errors="coerce"))
            old = old[old["entry_time"].notna()]
            old_max = old["entry_time"].max() if not old.empty else pd.NaT
            if pd.notna(old_max):
                inc_from = max(window_cutoff, old_max - RECOMPUTE_TAIL)
                old = old[(old["entry_time"] >= window_cutoff) & (old["entry_time"] < inc_from)]
                emit_from = inc_from
                mode = "incremental"
            else:
                old = pd.DataFrame()

    win_bars = df_trig[df_trig["datetime"] >= window_cutoff]
    tf_desc = f"{'/'.join(l1_tfs)}" if l2_tfs == l1_tfs else f"L1:{'/'.join(l1_tfs)} | L2:{'/'.join(l2_tfs)}"
    print(
        f"[{symbol}] build {mode} (window={days}d, {len(win_bars)} nến {params['trigger_tf']}, {tf_desc}, "
        f"swing_left={swing_lefts}, tol={tols})",
        flush=True,
    )

    new_rows: list[dict] = []
    funnels: dict[str, dict] = dict(meta.get("l1_funnel", {})) if mode == "incremental" else {}
    l2_params = {
        **params,
        "trigger_tf": l2_tfs[0],
        "setup_tf": l2_tfs[1],
        "macro_tf": l2_tfs[2],
        "buffer_atr_mult": float(params.get("l2_buffer_atr_mult", params["buffer_atr_mult"])),
    }
    for sl in swing_lefts:
        if l2_tfs == l1_tfs and abs(l2_params["buffer_atr_mult"] - params["buffer_atr_mult"]) < 1e-6:
            r_sl, f_sl = replay(symbol, params, tuple(frames), sl, tols, emit_from, flow_mode="BOTH", frame_15m=f15_regime_df)
            new_rows.extend(r_sl)
        else:
            r_l1, f_sl = replay(symbol, params, tuple(frames), sl, tols, emit_from, flow_mode="L1", frame_15m=f15_regime_df)
            r_l2, _ = replay(symbol, l2_params, tuple(l2_frames), sl, tols, emit_from, flow_mode="L2", frame_15m=f15_regime_df)
            new_rows.extend(r_l1)
            new_rows.extend(r_l2)
        if mode == "full":
            funnels[str(sl)] = f_sl

    new_df = pd.DataFrame(new_rows)
    out = pd.concat([old, new_df], ignore_index=True) if not new_df.empty else old
    if not out.empty:
        out = out[out["entry_time"] >= window_cutoff].reset_index(drop=True)
    DATASET_DIR.mkdir(parents=True, exist_ok=True)
    if not out.empty:
        atomic_write_parquet(out, path)
    elif path.exists():
        path.unlink()

    eval_first = win_bars["datetime"].iloc[0] if not win_bars.empty else last_bar
    trading_days = round(len(win_bars) * trig_min / 1440.0, 2)
    meta_out = {
        "symbol": symbol,
        "signature": signature,
        "built_at": datetime.now(timezone.utc).isoformat(),
        "mode": mode,
        "rows": int(len(out)),
        "window_days": days,
        "bars_trigger_total": int(len(df_trig)),
        "bars_trigger_window": int(len(win_bars)),
        "trading_days": trading_days,
        "eval_first": str(eval_first),
        "eval_last": str(last_bar),
        "eval_span_days": round((last_bar - eval_first).total_seconds() / 86400, 2),
        "tols_evaluated": tols,
        "l1_funnel": funnels,
        "market_impulse": _market_impulse_stats(df_trig, window_cutoff),
        "live_params": params,
        "elapsed_s": round(time.time() - started, 1),
    }
    atomic_write_text(meta_path(symbol), json.dumps(meta_out, indent=2, ensure_ascii=False))
    print(f"[{symbol}] xong: {len(out)} ứng viên trong {days}d (~{trading_days}d giao dịch), {meta_out['elapsed_s']}s", flush=True)

    for f_cfg in load_specialized_flow_configs(symbol):
        if not f_cfg.enabled:
            continue
        build_specialized_flow(f_cfg, swing_lefts, tols, days, full, store, live_store)


def _in_dead_rollover(dt_utc: pd.Timestamp) -> bool:
    hr_u = int(dt_utc.hour)
    mn_u = int(dt_utc.minute)
    return hr_u >= DEAD_ROLLOVER_START_HOUR_UTC or (
        hr_u == DEAD_ROLLOVER_END_HOUR_UTC and mn_u < DEAD_ROLLOVER_END_MINUTE_UTC
    )


def _adjust_tp_dist_for_barriers(
    side: str,
    fill_entry: float,
    sl_dist: float,
    planned_tp_dist: float,
    atr_val: float,
    barriers_opp: list[float],
) -> float:
    if not barriers_opp or atr_val <= 0 or sl_dist <= 0 or planned_tp_dist <= 0:
        return planned_tp_dist
    front_pad = 0.15 * atr_val
    magnet_pad = 0.25 * atr_val
    min_rew = 1.2 * sl_dist
    if side == "buy":
        planned_tp = fill_entry + planned_tp_dist
        rel = [b for b in barriers_opp if fill_entry < b <= planned_tp + magnet_pad]
        if not rel:
            return planned_tp_dist
        cand_tp = min(rel) - front_pad
        rew = cand_tp - fill_entry
        return rew if rew >= min_rew else planned_tp_dist
    planned_tp = fill_entry - planned_tp_dist
    rel = [b for b in barriers_opp if planned_tp - magnet_pad <= b < fill_entry]
    if not rel:
        return planned_tp_dist
    cand_tp = max(rel) + front_pad
    rew = fill_entry - cand_tp
    return rew if rew >= min_rew else planned_tp_dist


def replay_specialized_flow(
    cfg,
    frames: tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame],
    swing_left: int,
    tols: list[float],
    emit_from: pd.Timestamp,
    *,
    extra_htf: dict[str, pd.DataFrame] | None = None,
) -> list[dict]:
    df_trig, df_setup, df_macro = frames
    symbol = cfg.symbol
    fid = cfg.flow_id.upper()
    poi_kind = cfg.poi_kind
    trig_min = timeframe_minutes(cfg.trigger_tf)
    setup_min = timeframe_minutes(cfg.setup_tf)
    macro_min = timeframe_minutes(cfg.macro_tf)
    trig_len = pd.Timedelta(minutes=trig_min)
    setup_len = pd.Timedelta(minutes=setup_min)
    macro_len = pd.Timedelta(minutes=macro_min)

    times = df_trig["datetime"]
    o = df_trig["open"].to_numpy(float)
    h = df_trig["high"].to_numpy(float)
    l = df_trig["low"].to_numpy(float)
    c = df_trig["close"].to_numpy(float)
    atr_arr = atr(df_trig, 14).to_numpy(float)

    setup_ts_full = pd.to_datetime(df_setup["datetime"], utc=True)
    setup_close = list(setup_ts_full + setup_len)
    macro_close = list(pd.to_datetime(df_macro["datetime"], utc=True) + macro_len)

    hold_hours = 16 if trig_min <= 5 else (24 if trig_min < 15 else 36)
    max_hold = max(24, int(hold_hours * 60 / max(trig_min, 1)))
    pool_trig_bars = max(550, int(5 * 1440 / max(trig_min, 1)))
    pool_setup_bars = max(200, int(10 * 1440 / max(setup_min, 1)))
    pool_macro_bars = max(80, int(12 * 1440 / max(macro_min, 1)))

    spec = asset_spec(symbol)
    spread_cost = float(spec.get("spread_cost", 0.0))
    slippage_cost = float(spec.get("slippage_cost", 0.0))
    src_f15_spec = (extra_htf or {}).get("15min")
    if src_f15_spec is None or src_f15_spec.empty:
        if cfg.trigger_tf == "15min":
            src_f15_spec = df_trig
        elif cfg.setup_tf == "15min":
            src_f15_spec = df_setup
        elif cfg.macro_tf == "15min":
            src_f15_spec = df_macro
    f15_atr_msc_spec, f15_atr_arr_spec = _build_tuning_f15_atr_lookup(src_f15_spec)
    flow_rr = float(cfg.primary_rr)
    tol_max = max(tols) if tols else float(cfg.eqh_tolerance_atr)

    n = len(df_trig)
    start = max(35, swing_left * 6)
    if poi_kind == "ema_pullback":
        start = max(start, 55)
    elif poi_kind in ("range_breakout", "v_reversal_breakout"):
        start = max(start, int(cfg.breakout_lookback) + 10)
    elif poi_kind == "swing_sweep_div":
        start = max(start, int(cfg.div_lookback_bars) + 5, int(cfg.rsi_period) + 10, 2 * swing_left + 10)
    elif poi_kind in ("liq_breakout", "liq_flip_retest"):
        start = max(start, 45)
    i_emit = max(start, int(times.searchsorted(emit_from)))
    if i_emit >= n:
        return []
    i_loop_start = (
        max(start, i_emit - max(24, int(cfg.retest_window_bars) + 4))
        if poi_kind == "liq_flip_retest"
        else i_emit
    )

    ema21_arr = pd.Series(c).ewm(span=21, adjust=False).mean().to_numpy(float) if poi_kind == "ema_pullback" else np.empty(0)
    ema50_arr = pd.Series(c).ewm(span=50, adjust=False).mean().to_numpy(float) if poi_kind == "ema_pullback" else np.empty(0)
    s_close_arr = df_setup["close"].to_numpy(float)
    s_high_arr = df_setup["high"].to_numpy(float)
    s_low_arr = df_setup["low"].to_numpy(float)
    need_s_e21 = poi_kind == "v_reversal_breakout" or getattr(cfg, "max_setup_e21_stretch_atr", None) is not None
    need_m_e21 = (
        poi_kind == "v_reversal_breakout"
        or getattr(cfg, "max_macro_e21_counter_atr", None) is not None
        or getattr(cfg, "counter_htf_min_macro_stretch_atr", None) is not None
    )
    s_e21_arr = df_setup["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(float) if need_s_e21 else np.empty(0)
    s_atr_spec = atr(df_setup, 14).to_numpy(float) if getattr(cfg, "max_setup_e21_stretch_atr", None) is not None else np.empty(0)
    m_e21_arr = df_macro["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(float) if need_m_e21 else np.empty(0)
    m_atr_arr = atr(df_macro, 14).to_numpy(float) if need_m_e21 else np.empty(0)
    m_close_spec = df_macro["close"].astype(float).to_numpy(float) if getattr(cfg, "max_macro_e21_counter_atr", None) is not None else np.empty(0)
    m_adx_spec = adx(df_macro, 14).to_numpy(float) if (poi_kind in ("sfp_sweep", "key_liquidity_sfp") and getattr(cfg, "max_macro_adx", None) is not None) else np.empty(0)
    s_adx_spec = adx(df_setup, 14).to_numpy(float) if (poi_kind in ("sfp_sweep", "key_liquidity_sfp") and getattr(cfg, "max_setup_adx", None) is not None) else np.empty(0)

    min_ob_room_cfg = getattr(cfg, "min_opposing_htf_ob_room_r", None)
    need_ob_room = min_ob_room_cfg is not None and float(min_ob_room_cfg) > 0
    use_tiered_dol = str(getattr(cfg, "tp_mode", "legacy_rr") or "legacy_rr") == "tiered_clear_path_dol"
    dol_params_cfg = (
        liquidity_context.TieredDOLParams(
            min_effective_rr=float(getattr(cfg, "min_effective_rr", 1.22)),
            max_dol_rr_cap=float(getattr(cfg, "max_dol_rr_cap", 1.90)),
            outward_extra_rr=float(getattr(cfg, "outward_extra_rr", 0.28)),
            dol_front_run_atr=float(getattr(cfg, "dol_front_run_atr", 0.11)),
            wall_front_pad_atr=float(getattr(cfg, "wall_front_pad_atr", 0.15)),
            inward_min_score=float(getattr(cfg, "inward_min_score", 2.50)),
            outward_min_score=float(getattr(cfg, "outward_min_score", 2.00)),
            hard_wall_min_rr=float(getattr(cfg, "hard_wall_min_rr", 0.85)),
            block_on_4h_ob_wall=bool(getattr(cfg, "block_on_4h_ob_wall", True)),
        )
        if use_tiered_dol
        else None
    )
    h1_gate_df = pd.DataFrame()
    h1_gate_cls: list[pd.Timestamp] = []
    h4_gate_df = pd.DataFrame()
    h4_gate_cls: list[pd.Timestamp] = []
    if (need_ob_room or use_tiered_dol) and extra_htf:
        if not extra_htf.get("1h", pd.DataFrame()).empty:
            h1_gate_df = extra_htf["1h"].sort_values("datetime").reset_index(drop=True)
            h1_gate_cls = list(pd.to_datetime(h1_gate_df["datetime"], utc=True) + pd.Timedelta(hours=1))
        if not extra_htf.get("4h", pd.DataFrame()).empty:
            h4_gate_df = extra_htf["4h"].sort_values("datetime").reset_index(drop=True)
            h4_gate_cls = list(pd.to_datetime(h4_gate_df["datetime"], utc=True) + pd.Timedelta(hours=4))

    htf_bias_tf_cfg = getattr(cfg, "htf_bias_tf", None) if poi_kind in ("liq_breakout", "sfp_sweep", "key_liquidity_sfp") else None
    htf_bias_df = pd.DataFrame()
    htf_bias_cls: list[pd.Timestamp] = []
    htf_bias_cache: dict[int, str | None] = {}
    if htf_bias_tf_cfg:
        htf_src = (extra_htf or {}).get(htf_bias_tf_cfg, pd.DataFrame())
        if htf_src is None or htf_src.empty:
            return []
        htf_bias_df = htf_src.assign(datetime=pd.to_datetime(htf_src["datetime"], utc=True)).sort_values("datetime").reset_index(drop=True)
        htf_bias_cls = list(htf_bias_df["datetime"] + pd.Timedelta(minutes=timeframe_minutes(htf_bias_tf_cfg)))

    rsi_arr = np.empty(0)
    sw_lo_mask = np.zeros(n, dtype=bool)
    sw_hi_mask = np.zeros(n, dtype=bool)
    if poi_kind == "swing_sweep_div":
        rsi_p = max(5, int(cfg.rsi_period))
        rsi_arr = wilder_rsi(df_trig["close"].astype(float), period=rsi_p).to_numpy(float)
        w_piv = 2 * swing_left + 1
        if n >= w_piv:
            sw_lo_mask[swing_left : n - swing_left] = (
                l[swing_left : n - swing_left] <= np.lib.stride_tricks.sliding_window_view(l, w_piv).min(axis=1)
            )
            sw_hi_mask[swing_left : n - swing_left] = (
                h[swing_left : n - swing_left] >= np.lib.stride_tricks.sliding_window_view(h, w_piv).max(axis=1)
            )

    d1_mr_df = pd.DataFrame()
    d1_mr_cls: list[pd.Timestamp] = []
    if poi_kind == "range_mean_reversion" and extra_htf and not extra_htf.get("1d", pd.DataFrame()).empty:
        d1_mr_df = extra_htf["1d"].assign(datetime=pd.to_datetime(extra_htf["1d"]["datetime"], utc=True)).sort_values("datetime").reset_index(drop=True)
        d1_mr_cls = list(d1_mr_df["datetime"] + pd.Timedelta(days=1))

    rows: list[dict] = []
    cached_macro: tuple[int, str | None] = (-1, None)
    cached_setup: tuple[int, str | None] = (-1, None)
    cached_ext_pools: tuple[int, list, list[float], list[float]] = (-1, [], [], [])
    cached_poi_zones: tuple[int, str | None, str | None, list, list] = (-1, None, None, [], [])
    cached_mkt_ctx: tuple[int, Any] = (-1, None)
    seen_ict_zones: set[tuple[str, pd.Timestamp]] = set()
    seen_sb_zone_max_disp: dict[tuple[str, pd.Timestamp], float] = {}
    used_sb_window_max_disp: dict[tuple[int, str], float] = {}
    seen_ote_zone_max_disp: dict[tuple[str, pd.Timestamp], float] = {}

    def _passes_context_gate(i_bar: int, ix_s: int, ix_m: int, cand_side: str) -> bool:
        nonlocal cached_mkt_ctx
        if cached_mkt_ctx[0] != i_bar:
            t_ctx = df_trig.iloc[max(0, i_bar - 299) : i_bar + 1].reset_index(drop=True)
            s_ctx = df_setup.iloc[max(0, ix_s - 300) : ix_s].reset_index(drop=True)
            m_ctx = df_macro.iloc[max(0, ix_m - 320) : ix_m].reset_index(drop=True)
            snap = analyze_market_context(
                t_ctx,
                s_ctx,
                m_ctx,
                trigger_tf=cfg.trigger_tf,
                setup_tf=cfg.setup_tf,
                macro_tf=cfg.macro_tf,
                swing_left=swing_left,
                macro_swing_left=getattr(cfg, "macro_swing_left", None),
            )
            cached_mkt_ctx = (i_bar, snap)
        return bool(
            evaluate_flow_context_gate(
                cached_mkt_ctx[1],
                poi_kind=poi_kind,
                side=cand_side,
                trigger_tf=cfg.trigger_tf,
            ).allowed
        )

    def emit_row(
        i: int,
        side: str,
        z_lower: float,
        z_upper: float,
        extra: dict,
        *,
        is_sfp: bool = False,
        barriers_opp: list[float] | None = None,
        active_zone: Any = None,
        intact_obs: list | None = None,
    ) -> bool:
        a = float(atr_arr[i])
        if not np.isfinite(a) or a <= 0:
            return False
        bc_row = times.iloc[i] + trig_len
        ix_s_cur = bisect.bisect_right(setup_close, bc_row)
        ix_m_cur = bisect.bisect_right(macro_close, bc_row)
        bid_close = float(c[i])
        quote_entry = (bid_close + spread_cost) if side == "buy" else bid_close
        w = min(i + 1, max(6, swing_left * 3))
        rec_lo = float(l[i - w + 1 : i + 1].min())
        rec_hi = float(h[i - w + 1 : i + 1].max())
        hour = int(times.iloc[i].hour)
        reg_atr_15m = _lookup_tuning_causal_regime_atr15(bc_row, f15_atr_msc_spec, f15_atr_arr_spec)
        spec_sl_tp = flow_sl_tp_spec(
            cfg, side, quote_entry, z_lower, z_upper, rec_lo, rec_hi, a, hour,
            is_sfp=is_sfp, regime_atr_15m=reg_atr_15m,
        )
        if spec_sl_tp is None:
            return False
        sl_dist, bound, tp_fl, tp_ce = spec_sl_tp
        if poi_kind == "smc_poi_stack":
            planned_sl = (quote_entry - sl_dist) if side == "buy" else (quote_entry + sl_dist)
            t_sub_sh = df_trig.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
            s_sub_sh = df_setup.iloc[max(0, ix_s_cur - 120) : ix_s_cur].reset_index(drop=True)
            trap_code, trap_reason = check_smart_antitrap_shield(
                symbol,
                side,
                "L1",
                t_sub_sh,
                confirm_time=bc_row,
                has_mss=True,
                active_zone=active_zone,
                setup_frame=s_sub_sh,
                planned_stop=float(planned_sl),
                swing_left=swing_left,
                intact_obs=intact_obs or None,
                enable_fvg_inducement_shield=bool(getattr(cfg, "enable_fvg_inducement_shield", False)),
                weekend_require_mss=bool(getattr(cfg, "weekend_require_mss", False)),
            )
            if trap_code and trap_reason:
                return False
        if not _passes_context_gate(i, ix_s_cur, ix_m_cur, side):
            return False
        if poi_kind in ("liq_breakout", "liq_flip_retest") and sl_dist > 0:
            opp_wall_side = "sell" if side == "buy" else "buy"
            for ep_w in cached_ext_pools[1]:
                if ep_w.side == opp_wall_side and str(ep_w.kind).lower() in liquidity_context.MACRO_WALL_KINDS:
                    w_px = float(ep_w.price)
                    w_room = (w_px - quote_entry) if side == "buy" else (quote_entry - w_px)
                    if 0.0 < w_room < 0.8 * sl_dist:
                        return False
        if sl_dist > 0 and need_ob_room:
            opp_ob_s = "buy" if side == "sell" else "sell"
            for df_gh, cls_gh in ((h1_gate_df, h1_gate_cls), (h4_gate_df, h4_gate_cls)):
                if df_gh.empty:
                    continue
                count_gh = bisect.bisect_right(cls_gh, bc_row)
                if count_gh < 25:
                    continue
                sub_gh = df_gh.iloc[max(0, count_gh - 61) : count_gh].reset_index(drop=True)
                for ob_z in find_unbroken_order_blocks(sub_gh, opp_ob_s, left=2):
                    edge_px = float(ob_z.upper) if side == "sell" else float(ob_z.lower)
                    dist_px = (quote_entry - edge_px) if side == "sell" else (edge_px - quote_entry)
                    if 0.0 < dist_px < float(min_ob_room_cfg) * sl_dist:
                        return False
        eff_slip = max(0.0, slippage_cost)
        fill_entry = (bid_close + spread_cost + eff_slip) if side == "buy" else (bid_close - eff_slip)
        sim_by_rr: dict[float, dict[str, Any]] = {}
        if use_tiered_dol and sl_dist > 0:
            bc_dol = bc_row
            ix_s_dol = ix_s_cur
            ix_m_dol = ix_m_cur
            t_sub_dol = df_trig.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
            s_sub_dol = df_setup.iloc[max(0, ix_s_dol - 120) : ix_s_dol].reset_index(drop=True)
            m_sub_dol = df_macro.iloc[max(0, ix_m_dol - 80) : ix_m_dol].reset_index(drop=True)
            h1_sub_dol: pd.DataFrame | None = None
            h4_sub_dol: pd.DataFrame | None = None
            if not h1_gate_df.empty:
                ix_h1_d = bisect.bisect_right(h1_gate_cls, bc_dol)
                if ix_h1_d >= 25:
                    h1_sub_dol = h1_gate_df.iloc[max(0, ix_h1_d - 70) : ix_h1_d].reset_index(drop=True)
            if not h4_gate_df.empty:
                ix_h4_d = bisect.bisect_right(h4_gate_cls, bc_dol)
                if ix_h4_d >= 25:
                    h4_sub_dol = h4_gate_df.iloc[max(0, ix_h4_d - 70) : ix_h4_d].reset_index(drop=True)
            pit_ext_dol = [
                ep for ep in cached_ext_pools[1]
                if ep.formed_at is None or (pd.Timestamp(ep.formed_at) + _source_tf_delta(ep.source_tf)) <= bc_dol
            ]
            active_pools_dol = find_liquidity_pools(
                frame_trigger=t_sub_dol,
                setup_frame=s_sub_dol,
                macro_frame=m_sub_dol,
                swing_left=swing_left,
                eqh_tolerance_atr=float(cfg.eqh_tolerance_atr),
                external_pools=pit_ext_dol,
            )

            def _eval_dol_rr(target_rr: float) -> dict[str, Any]:
                dol_res = liquidity_context.select_tiered_clear_path_dol_target(
                    symbol=symbol,
                    poi_kind=poi_kind,
                    side=side,
                    entry=quote_entry,
                    risk=sl_dist,
                    primary_rr=target_rr,
                    trig_df=t_sub_dol,
                    setup_df=s_sub_dol,
                    macro_df=m_sub_dol,
                    htf_1h_df=h1_sub_dol,
                    htf_4h_df=h4_sub_dol,
                    active_pools=active_pools_dol,
                    cur_atr=a,
                    tp_floor_px=tp_fl,
                    tp_ceiling_px=tp_ce,
                    params=dol_params_cfg,
                )
                if dol_res.target is None or dol_res.rejected_gate is not None:
                    return {
                        "outcome": "SKIP",
                        "r": np.nan,
                        "exit_idx": -1,
                        "hold_bars": 0,
                        "mfe_r": np.nan,
                        "mae_r": np.nan,
                    }
                tgt_px = float(dol_res.target)
                tp_d_fill = (tgt_px - fill_entry) if side == "buy" else (fill_entry - tgt_px)
                if not math.isfinite(tp_d_fill) or tp_d_fill <= 0.0:
                    return {
                        "outcome": "SKIP",
                        "r": np.nan,
                        "exit_idx": -1,
                        "hold_bars": 0,
                        "mfe_r": np.nan,
                        "mae_r": np.nan,
                    }
                return simulate_trade(
                    h, l, c, i, side, bid_close, sl_dist, tp_d_fill / sl_dist, symbol,
                    max_hold=max_hold, trig_min=trig_min, spread=spread_cost, slippage=slippage_cost,
                    tp_floor_override=min(tp_fl, tp_d_fill), tp_ceiling_override=max(tp_ce, tp_d_fill),
                    opens=o, opposing_levels=barriers_opp or (),
                )

            sim_flow = _eval_dol_rr(flow_rr)
            for rr in RR_LEVELS:
                if abs(rr - flow_rr) < 1e-6:
                    sim_by_rr[rr] = sim_flow
                else:
                    sim_by_rr[rr] = _eval_dol_rr(rr)
            if sim_flow["outcome"] == "SKIP" and all(v["outcome"] == "SKIP" for v in sim_by_rr.values()):
                return False
        else:
            raw_tp_d = min(max(sl_dist * flow_rr, tp_fl), tp_ce)
            adj_tp_d = _adjust_tp_dist_for_barriers(side, fill_entry, sl_dist, raw_tp_d, a, barriers_opp or [])
            sim_flow = simulate_trade(
                h, l, c, i, side, bid_close, sl_dist, flow_rr, symbol,
                max_hold=max_hold, trig_min=trig_min, spread=spread_cost, slippage=slippage_cost,
                tp_floor_override=min(tp_fl, adj_tp_d), tp_ceiling_override=adj_tp_d,
                opens=o, opposing_levels=barriers_opp or (),
            )
            for rr in RR_LEVELS:
                if abs(rr - flow_rr) < 1e-6:
                    sim_by_rr[rr] = sim_flow
                else:
                    sim_by_rr[rr] = simulate_trade(
                        h, l, c, i, side, bid_close, sl_dist, rr, symbol,
                        max_hold=max_hold, trig_min=trig_min, spread=spread_cost, slippage=slippage_cost,
                        tp_floor_override=tp_fl, tp_ceiling_override=tp_ce,
                        opens=o, opposing_levels=barriers_opp or (),
                    )
        ref_sim = sim_flow
        if ref_sim["outcome"] == "SKIP":
            ref_sim = next((v for v in sim_by_rr.values() if v["outcome"] != "SKIP"), sim_flow)
        row = {
            "symbol": symbol,
            "flow": fid,
            "poi_kind": poi_kind,
            "swing_left": swing_left,
            "side": side,
            "entry_time": times.iloc[i],
            "entry": quote_entry,
            "atr": a,
            "hour_utc": hour,
            "session": session_of(hour),
            "sl_dist": sl_dist,
            "sl_atr": sl_dist / a,
            "sl_bound": bound,
            "out_flow": sim_flow["outcome"],
            "r_flow": sim_flow["r"],
            "exit_flow": times.iloc[sim_flow["exit_idx"]] if sim_flow["exit_idx"] >= 0 else pd.NaT,
            "hold_bars": ref_sim["hold_bars"],
            "mfe_r": ref_sim["mfe_r"],
            "mae_r": ref_sim["mae_r"],
        }
        for rr in RR_LEVELS:
            t_tag = TAG[rr]
            sim_r = sim_by_rr[rr]
            row[f"out_{t_tag}"] = sim_r["outcome"]
            row[f"r_{t_tag}"] = sim_r["r"]
            row[f"exit_{t_tag}"] = times.iloc[sim_r["exit_idx"]] if sim_r["exit_idx"] >= 0 else pd.NaT
        row.update(extra)
        rows.append(row)
        return True

    eff_macro_left = int(cfg.macro_swing_left or swing_left) if poi_kind == "v_reversal_breakout" else swing_left
    broken_liq_hist: dict[int, list[tuple[float, str, float, str, float]]] = {}

    for i in range(i_loop_start, n):
        bar_time = times.iloc[i]
        confirm_close = bar_time + trig_len
        a = float(atr_arr[i])
        if not np.isfinite(a) or a <= 0:
            continue

        idx_macro = bisect.bisect_right(macro_close, confirm_close)
        idx_setup = bisect.bisect_right(setup_close, confirm_close)
        min_htf_bars = 30 if poi_kind == "range_mean_reversion" else (25 if poi_kind == "v_reversal_breakout" else 12)
        if idx_macro < min_htf_bars or idx_setup < min_htf_bars:
            continue

        if cached_macro[0] != idx_macro:
            m_sub_b = df_macro.iloc[max(0, idx_macro - 80) : idx_macro].reset_index(drop=True)
            cached_macro = (idx_macro, determine_structure_bias(m_sub_b, left=eff_macro_left))
        if cached_setup[0] != idx_setup:
            s_sub_b = df_setup.iloc[max(0, idx_setup - 80) : idx_setup].reset_index(drop=True)
            cached_setup = (idx_setup, determine_structure_bias(s_sub_b, left=swing_left))
            s_pool_sub = df_setup.iloc[max(0, idx_setup - pool_setup_bars) : idx_setup]
            ext_p = _get_pit_tuning_external_pools(symbol, confirm_close, s_pool_sub)
            b_buy = [float(p.price) for p in ext_p if p.side == "buy" and str(p.kind).lower() in liquidity_context.MAJOR_BARRIER_KINDS]
            b_sell = [float(p.price) for p in ext_p if p.side == "sell" and str(p.kind).lower() in liquidity_context.MAJOR_BARRIER_KINDS]
            cached_ext_pools = (idx_setup, ext_p, b_buy, b_sell)

        macro_bias = cached_macro[1]
        setup_bias = cached_setup[1]

        if poi_kind in ("liq_breakout", "liq_flip_retest"):
            prev_c_b = float(c[i - 1])
            body_b = abs(float(c[i]) - float(o[i]))
            is_up_b = c[i] > o[i] and c[i] > prev_c_b
            is_dn_b = c[i] < o[i] and c[i] < prev_c_b
            if body_b >= 0.30 * a and (is_up_b or is_dn_b):
                setup_sub_lq = df_setup.iloc[max(0, idx_setup - 120) : idx_setup].reset_index(drop=True)
                macro_sub_lq = df_macro.iloc[max(0, idx_macro - 80) : idx_macro].reset_index(drop=True)
                pit_ext_lq = [
                    ep for ep in cached_ext_pools[1]
                    if ep.formed_at is None or (pd.Timestamp(ep.formed_at) + _source_tf_delta(ep.source_tf)) <= confirm_close
                ]
                win_lq = df_trig.iloc[max(0, i - 140) : i + 1].reset_index(drop=True)
                pools_lq = find_liquidity_pools(
                    win_lq, setup_sub_lq, macro_sub_lq, swing_left, float(cfg.eqh_tolerance_atr), external_pools=pit_ext_lq
                )
                min_sc_lq = float(cfg.min_pool_score or 0.0)
                min_pen_lq = float(cfg.min_penetration_atr)
                br_list: list[tuple[float, str, float, str, float]] = []
                for p_lq in pools_lq:
                    if p_lq.tier != "major" or float(p_lq.score) < min_sc_lq:
                        continue
                    if cfg.exclude_htf_swing and "HTF Swing" in (p_lq.name or ""):
                        continue
                    px_lq = float(p_lq.price)
                    if p_lq.side == "sell" and is_up_b and prev_c_b <= px_lq < c[i]:
                        pen_lq = (float(c[i]) - px_lq) / a
                        if pen_lq >= min_pen_lq:
                            br_list.append((px_lq, "buy", float(p_lq.score), str(p_lq.name or p_lq.kind), body_b / a))
                    elif p_lq.side == "buy" and is_dn_b and c[i] < px_lq <= prev_c_b:
                        pen_lq = (px_lq - float(c[i])) / a
                        if pen_lq >= min_pen_lq:
                            br_list.append((px_lq, "sell", float(p_lq.score), str(p_lq.name or p_lq.kind), body_b / a))
                if br_list:
                    broken_liq_hist[i] = br_list

        if i < i_emit:
            continue
        if _in_dead_rollover(confirm_close):
            continue
        if not in_session_window(
            int(confirm_close.hour),
            london_ny_only=cfg.london_ny_only,
            asia_weekend_only=bool(getattr(cfg, "asia_weekend_only", False)),
            weekday_utc=int(confirm_close.weekday()),
            session_start_utc=getattr(cfg, "session_start_utc", None),
            session_end_utc=getattr(cfg, "session_end_utc", None),
        ):
            continue
        if (
            getattr(cfg, "max_macro_e21_counter_atr", None) is not None
            and poi_kind not in ("v_reversal_breakout", "swing_sweep_div", "range_mean_reversion")
            and macro_bias in ("buy", "sell")
            and idx_macro >= 21
        ):
            ma_cnt = float(m_atr_arr[idx_macro - 1])
            if math.isfinite(ma_cnt) and ma_cnt > 0:
                mc_cnt = float(m_close_spec[idx_macro - 1])
                me_cnt = float(m_e21_arr[idx_macro - 1])
                cnt_val = ((mc_cnt - me_cnt) / ma_cnt) if macro_bias == "sell" else ((me_cnt - mc_cnt) / ma_cnt)
                if cnt_val > float(cfg.max_macro_e21_counter_atr):
                    continue

        if poi_kind == "swing_sweep_div":
            rng = max(h[i] - l[i], 1e-9)
            body = max(abs(c[i] - o[i]), 1e-9)
            bw = min(o[i], c[i]) - l[i]
            sw_w = h[i] - max(o[i], c[i])
            p_end = i - (swing_left + 1)
            p_start = max(int(cfg.rsi_period) + 1, i - int(cfg.div_lookback_bars))
            if p_end <= p_start:
                continue
            min_pen_b7 = float(cfg.min_penetration_atr)
            rsi_cur = float(rsi_arr[i])
            min_rsi_diff = float(cfg.min_rsi_diff)
            ext_lo, ext_hi = float(cfg.rsi_extreme_low), float(cfg.rsi_extreme_high)
            min_mid_cool = float(cfg.min_rsi_mid_cool)
            allow_dbl = bool(getattr(cfg, "allow_double_sweep", False))
            min_cnt_stretch = getattr(cfg, "counter_htf_min_macro_stretch_atr", None)

            for cand_side, w_val, mask_arr in (("buy", bw, sw_lo_mask), ("sell", sw_w, sw_hi_mask)):
                if (
                    min_cnt_stretch is not None
                    and macro_bias in ("buy", "sell")
                    and setup_bias == macro_bias
                    and cand_side != macro_bias
                ):
                    if idx_macro < 21:
                        continue
                    ma_cnt = float(m_atr_arr[idx_macro - 1])
                    me_cnt = float(m_e21_arr[idx_macro - 1])
                    if not math.isfinite(ma_cnt) or ma_cnt <= 0 or not math.isfinite(me_cnt):
                        continue
                    stretch_atr = ((c[i] - me_cnt) / ma_cnt) if cand_side == "sell" else ((me_cnt - c[i]) / ma_cnt)
                    if stretch_atr < float(min_cnt_stretch):
                        continue
                if w_val <= 0 or (w_val / body < PREFILTER_WICK_BODY and w_val / rng < 0.35):
                    continue
                pivs = np.nonzero(mask_arr[p_start:p_end])[0] + p_start
                cand_pivs: list[tuple[int, float, float, bool, float]] = []
                for rank_idx, p1 in enumerate(pivs[::-1][:3]):
                    px = float(l[p1]) if cand_side == "buy" else float(h[p1])
                    if cand_side == "buy":
                        mid_l = l[p1 + 1 : i]
                        if allow_dbl:
                            mid_c = c[p1 + 1 : i]
                            eff_px = min(px, float(mid_l.min())) if len(mid_l) > 0 else px
                            intact_ok = len(mid_c) == 0 or float(mid_c.min()) >= px
                        else:
                            eff_px = px
                            intact_ok = len(mid_l) == 0 or float(mid_l.min()) >= px
                        intact = intact_ok and l[i] < eff_px - min_pen_b7 * a and c[i] > px
                        pen = (px - l[i]) / a
                    else:
                        mid_h = h[p1 + 1 : i]
                        if allow_dbl:
                            mid_c = c[p1 + 1 : i]
                            eff_px = max(px, float(mid_h.max())) if len(mid_h) > 0 else px
                            intact_ok = len(mid_c) == 0 or float(mid_c.max()) <= px
                        else:
                            eff_px = px
                            intact_ok = len(mid_h) == 0 or float(mid_h.max()) <= px
                        intact = intact_ok and h[i] > eff_px + min_pen_b7 * a and c[i] < px
                        pen = (h[i] - px) / a
                    if not intact or pen > MAX_PEN_CAPTURE:
                        continue
                    rsi_p1 = float(rsi_arr[p1])
                    if cand_side == "buy":
                        div_ok = (rsi_cur > rsi_p1 + min_rsi_diff) and (rsi_p1 <= ext_lo)
                    else:
                        div_ok = (rsi_cur < rsi_p1 - min_rsi_diff) and (rsi_p1 >= ext_hi)
                    cool_ok = True
                    if div_ok and min_mid_cool > 0.0:
                        mid_sl = rsi_arr[p1 + 1 : i]
                        if len(mid_sl) == 0:
                            cool_ok = False
                        else:
                            mc = (float(np.nanmax(mid_sl)) - rsi_p1) if cand_side == "buy" else (rsi_p1 - float(np.nanmin(mid_sl)))
                            cool_ok = bool(math.isfinite(mc) and mc >= min_mid_cool)
                    cand_pivs.append((rank_idx, px, pen, bool(div_ok and cool_ok), abs(rsi_cur - rsi_p1)))
                if any(cp[3] for cp in cand_pivs):
                    opp_b = cached_ext_pools[3] if cand_side == "buy" else cached_ext_pools[2]
                    for rank_idx, px, pen, is_valid, rsi_diff_abs in cand_pivs:
                        zl = l[i] if cand_side == "buy" else px
                        zu = px if cand_side == "buy" else h[i]
                        emit_row(
                            i, cand_side, zl, zu,
                            {
                                "tol": -1.0,
                                "pivot_rank": rank_idx,
                                "div_valid": is_valid,
                                "rsi_diff_abs": rsi_diff_abs,
                                "pool_kind": "intact_swing_rsi_div",
                                "pool_score": 3.5,
                                "priority": rank_idx + 1,
                                "pen_atr": pen,
                                "wick_abs": w_val,
                                "wick_ratio": w_val / body,
                                "wick_range": w_val / rng,
                            },
                            is_sfp=True,
                            barriers_opp=opp_b,
                        )
            continue

        if poi_kind in ("range_breakout", "v_reversal_breakout"):
            if poi_kind == "v_reversal_breakout":
                if setup_bias is None or macro_bias == setup_bias:
                    continue
                side = setup_bias
                sc_last = float(s_close_arr[idx_setup - 1])
                se_last = float(s_e21_arr[idx_setup - 1])
                if (side == "buy" and sc_last <= se_last) or (side == "sell" and sc_last >= se_last):
                    continue
                min_st = float(cfg.min_stretch_atr or 0.0)
                max_ov_e21 = cfg.max_macro_e21_overshoot_atr
                if min_st > 0.0 or max_ov_e21 is not None:
                    ma_v = float(m_atr_arr[idx_macro - 1])
                    me_v = float(m_e21_arr[idx_macro - 1])
                    if not math.isfinite(ma_v) or ma_v <= 0:
                        continue
                    if min_st > 0.0:
                        if side == "buy":
                            st_v = (me_v - float(np.min(s_low_arr[max(0, idx_setup - 24) : idx_setup]))) / ma_v
                        else:
                            st_v = (float(np.max(s_high_arr[max(0, idx_setup - 24) : idx_setup])) - me_v) / ma_v
                        if st_v < min_st:
                            continue
                    if max_ov_e21 is not None:
                        ov_v = ((float(c[i]) - me_v) / ma_v) if side == "buy" else ((me_v - float(c[i])) / ma_v)
                        if ov_v > float(max_ov_e21):
                            continue
            else:
                if macro_bias is None or (cfg.align_setup_bias and setup_bias != macro_bias):
                    continue
                side = macro_bias

            lb = max(5, int(cfg.breakout_lookback))
            hi_box = float(h[i - lb : i].max())
            lo_box = float(l[i - lb : i].min())
            if poi_kind == "range_breakout":
                max_bw = getattr(cfg, "max_box_width_atr", None)
                if max_bw is not None and float(max_bw) > 0 and (hi_box - lo_box) > float(max_bw) * a:
                    continue
                if getattr(cfg, "max_setup_e21_stretch_atr", None) is not None and idx_setup >= 21:
                    sa_v = float(s_atr_spec[idx_setup - 1])
                    if math.isfinite(sa_v) and sa_v > 0:
                        se_v = float(s_e21_arr[idx_setup - 1])
                        st_v = ((float(c[i]) - se_v) / sa_v) if side == "buy" else ((se_v - float(c[i])) / sa_v)
                        if st_v > float(cfg.max_setup_e21_stretch_atr):
                            continue
            prev_c = float(c[i - 1])
            body_atr = abs(c[i] - o[i]) / a
            if body_atr < 0.30:
                continue
            bo_ok = (
                (side == "buy" and prev_c <= hi_box and c[i] > hi_box and c[i] > o[i] and (c[i] - hi_box) <= float(cfg.max_chase_atr) * a)
                or (side == "sell" and prev_c >= lo_box and c[i] < lo_box and c[i] < o[i] and (lo_box - c[i]) <= float(cfg.max_chase_atr) * a)
            )
            if not bo_ok:
                continue
            opp_b = cached_ext_pools[3] if side == "buy" else cached_ext_pools[2]
            emit_row(
                i, side, float(l[i]), float(h[i]),
                {"zone_id": f"{poi_kind}:{times.iloc[i]}", "zone_kind": poi_kind, "mss_ratio": body_atr, "tol": -1.0},
                is_sfp=False,
                barriers_opp=opp_b,
            )
            continue

        if poi_kind == "range_mean_reversion":
            t_sub_mr = df_trig.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
            s_sub_mr = df_setup.iloc[max(0, idx_setup - 120) : idx_setup].reset_index(drop=True)
            m_sub_mr = df_macro.iloc[max(0, idx_macro - 120) : idx_macro].reset_index(drop=True)
            d1_sub_mr = None
            if not d1_mr_df.empty:
                ix_d1 = bisect.bisect_right(d1_mr_cls, confirm_close)
                if ix_d1 > 0:
                    d1_sub_mr = d1_mr_df.iloc[:ix_d1].tail(80).reset_index(drop=True)
            side_mr, z_mr, _ = evaluate_range_mean_reversion_signal(
                trig_df=t_sub_mr,
                setup_df=s_sub_mr,
                macro_df=m_sub_mr,
                d1_df=d1_sub_mr,
                max_macro_adx=float(cfg.max_macro_adx if getattr(cfg, "max_macro_adx", None) is not None else 25.0),
                max_setup_adx=float(cfg.max_setup_adx if getattr(cfg, "max_setup_adx", None) is not None else 32.0),
                bb_period=int(getattr(cfg, "bb_period", 20)),
                bb_std=float(getattr(cfg, "bb_std", 2.0)),
                min_setup_e21_stretch_atr=float(getattr(cfg, "min_setup_e21_stretch_atr", 1.2)),
                d1_trend_align_adx=getattr(cfg, "d1_trend_align_adx", None),
                rsi_period=int(getattr(cfg, "rsi_period", 14)),
                require_sweep_confirm=bool(getattr(cfg, "require_sweep_confirm", False)),
                sweep_lookback_bars=int(getattr(cfg, "sweep_lookback_bars", 4)),
            )
            if side_mr in ("buy", "sell") and z_mr is not None:
                opp_b = cached_ext_pools[3] if side_mr == "buy" else cached_ext_pools[2]
                emit_row(
                    i,
                    side_mr,
                    float(z_mr.lower),
                    float(z_mr.upper),
                    {
                        "zone_id": f"mean_rev:{times.iloc[i]}",
                        "zone_kind": "range_mean_reversion",
                        "mss_ratio": abs(c[i] - o[i]) / a,
                        "tol": -1.0,
                    },
                    is_sfp=False,
                    barriers_opp=opp_b,
                )
            continue

        if macro_bias is None:
            continue

        if poi_kind == "ema_pullback":
            if setup_bias != macro_bias:
                continue
            body_atr = abs(c[i] - o[i]) / a
            if body_atr < 0.30 or body_atr > float(cfg.max_mss_body_atr):
                continue
            e21, e50, prev_e21 = float(ema21_arr[i]), float(ema50_arr[i]), float(ema21_arr[i - 1])
            if macro_bias == "buy":
                touched = (l[i] <= e21 + 0.15 * a) or (l[i - 1] <= prev_e21 + 0.15 * a)
                ok_ema = e21 > e50 and touched and c[i] > o[i] and c[i] > e21
            else:
                touched = (h[i] >= e21 - 0.15 * a) or (h[i - 1] >= prev_e21 - 0.15 * a)
                ok_ema = e21 < e50 and touched and c[i] < o[i] and c[i] < e21
            if not ok_ema:
                continue
            if (
                getattr(cfg, "late_session_start_utc", None) is not None
                and getattr(cfg, "late_session_max_setup_e21_stretch_atr", None) is not None
            ):
                s_sub_ema = df_setup.iloc[max(0, idx_setup - 120) : idx_setup].reset_index(drop=True)
                late_blocked, _ = check_late_session_setup_e21_exhaustion(
                    s_sub_ema,
                    float(c[i]),
                    macro_bias,
                    confirm_close,
                    getattr(cfg, "late_session_start_utc", None),
                    getattr(cfg, "late_session_max_setup_e21_stretch_atr", None),
                )
                if late_blocked:
                    continue
            opp_b = cached_ext_pools[3] if macro_bias == "buy" else cached_ext_pools[2]
            emit_row(
                i, macro_bias, float(l[i]), float(h[i]),
                {"zone_id": f"ema21:{times.iloc[i]}", "zone_kind": "ema_pullback", "mss_ratio": body_atr, "tol": -1.0},
                is_sfp=False,
                barriers_opp=opp_b,
            )
            continue

        if poi_kind in ("sfp_sweep", "key_liquidity_sfp"):
            if getattr(cfg, "max_macro_adx", None) is not None:
                if idx_macro < 28:
                    continue
                m_adx_v = float(m_adx_spec[idx_macro - 1])
                if not math.isfinite(m_adx_v) or m_adx_v > float(cfg.max_macro_adx):
                    continue
            if getattr(cfg, "max_setup_adx", None) is not None:
                if idx_setup < 28:
                    continue
                s_adx_v = float(s_adx_spec[idx_setup - 1])
                if not math.isfinite(s_adx_v) or s_adx_v > float(cfg.max_setup_adx):
                    continue
            if htf_bias_tf_cfg:
                idx_hb = bisect.bisect_right(htf_bias_cls, confirm_close)
                if idx_hb < 12:
                    continue
                if idx_hb not in htf_bias_cache:
                    htf_bias_cache[idx_hb] = determine_structure_bias(
                        htf_bias_df.iloc[max(0, idx_hb - 80) : idx_hb].reset_index(drop=True), left=swing_left
                    )
                hb_val = htf_bias_cache[idx_hb]
                if hb_val in ("buy", "sell") and hb_val != macro_bias:
                    continue
            body = max(abs(c[i] - o[i]), 1e-9)
            rng = max(h[i] - l[i], 1e-9)
            wick = (min(o[i], c[i]) - l[i]) if macro_bias == "buy" else (h[i] - max(o[i], c[i]))
            can_sweep = (c[i] > l[i]) if macro_bias == "buy" else (h[i] > c[i])
            is_counter_setup = bool(setup_bias is not None and setup_bias != macro_bias)
            dir_ok = (c[i] > o[i]) if macro_bias == "buy" else (c[i] < o[i])
            counter_blocked = is_counter_setup and ((not cfg.allow_counter_setup) or (not dir_ok))
            if counter_blocked or (not can_sweep) or wick <= 0 or (
                wick / rng < PREFILTER_WICK_RANGE and wick / body < PREFILTER_WICK_BODY
            ):
                continue
            setup_sub = df_setup.iloc[:idx_setup].tail(pool_setup_bars)
            macro_sub = df_macro.iloc[:idx_macro].tail(pool_macro_bars)
            pit_ext = [
                ep for ep in cached_ext_pools[1]
                if ep.formed_at is not None and (pd.Timestamp(ep.formed_at) + _source_tf_delta(ep.source_tf)) <= confirm_close
            ]
            win_pool = df_trig.iloc[max(0, i - pool_trig_bars + 1) : i + 1]
            pools_max = find_liquidity_pools(win_pool, setup_sub, macro_sub, swing_left, tol_max, external_pools=pit_ext)

            ctx_bonus = (1.0 if setup_bias == macro_bias else (-1.0 if is_counter_setup else 0.0)) + (0.5 if dir_ok else 0.0)
            dr_sub = macro_sub.tail(30)
            dr_eq = float((dr_sub["high"].max() + dr_sub["low"].min()) / 2.0)
            if (c[i] <= dr_eq) if macro_bias == "buy" else (c[i] >= dr_eq):
                ctx_bonus += 0.3

            min_pen_sfp = max(MIN_SWEEP_PENETRATION_ATR, float(cfg.min_penetration_atr))
            opp_b = cached_ext_pools[3] if macro_bias == "buy" else cached_ext_pools[2]

            def _eff_sc_sfp(
                p_obj,
                _is_cnt: bool = is_counter_setup,
                _ctx: float = ctx_bonus,
            ) -> float:
                is_ext = any(str(t).startswith("ext:") for t in p_obj.confluence_tags)
                bsc = min(p_obj.score, MAX_COUNTER_EXT_POOL_SCORE) if (_is_cnt and is_ext) else p_obj.score
                return round(bsc + _ctx, 2)

            has_eq_max = False
            for p in pools_max:
                if p.side != macro_bias or p.tier != "major":
                    continue
                if cfg.exclude_htf_swing and "HTF Swing" in (p.name or ""):
                    continue
                swept = (l[i] < p.price < c[i]) if macro_bias == "buy" else (h[i] > p.price > c[i])
                pen = (p.price - l[i]) if macro_bias == "buy" else (h[i] - p.price)
                if not swept or pen / a < min_pen_sfp or pen / a > MAX_PEN_CAPTURE:
                    continue
                if p.kind in ("eqh", "eql"):
                    has_eq_max = True
                else:
                    zl = float(l[i]) if macro_bias == "buy" else float(p.price)
                    zu = float(p.price) if macro_bias == "buy" else float(h[i])
                    emit_row(
                        i, macro_bias, zl, zu,
                        {
                            "tol": -1.0,
                            "pool_kind": p.kind,
                            "source_tf": p.source_tf,
                            "tier": p.tier,
                            "priority": p.priority,
                            "pool_score": _eff_sc_sfp(p),
                            "pool_price": p.price,
                            "pen_atr": pen / a,
                            "wick_abs": wick,
                            "wick_ratio": wick / body,
                            "wick_range": wick / rng,
                        },
                        is_sfp=True,
                        barriers_opp=opp_b,
                    )
            if has_eq_max:
                for tol in tols:
                    pools_t = pools_max if np.isclose(tol, tol_max) else find_liquidity_pools(
                        win_pool, setup_sub, macro_sub, swing_left, tol, external_pools=pit_ext
                    )
                    for p in pools_t:
                        if p.side != macro_bias or p.tier != "major" or p.kind not in ("eqh", "eql"):
                            continue
                        swept = (l[i] < p.price < c[i]) if macro_bias == "buy" else (h[i] > p.price > c[i])
                        pen = (p.price - l[i]) if macro_bias == "buy" else (h[i] - p.price)
                        if not swept or pen / a < min_pen_sfp or pen / a > MAX_PEN_CAPTURE:
                            continue
                        zl = float(l[i]) if macro_bias == "buy" else float(p.price)
                        zu = float(p.price) if macro_bias == "buy" else float(h[i])
                        emit_row(
                            i, macro_bias, zl, zu,
                            {
                                "tol": tol,
                                "pool_kind": f"{p.kind}_{p.source_tf}" if p.source_tf else p.kind,
                                "source_tf": p.source_tf,
                                "tier": p.tier,
                                "priority": p.priority,
                                "pool_score": _eff_sc_sfp(p),
                                "pool_price": p.price,
                                "pen_atr": pen / a,
                                "wick_abs": wick,
                                "wick_ratio": wick / body,
                                "wick_range": wick / rng,
                            },
                            is_sfp=True,
                            barriers_opp=opp_b,
                        )
            continue

        if poi_kind == "liq_breakout":
            if cfg.align_setup_bias and setup_bias != macro_bias:
                continue
            if htf_bias_tf_cfg:
                idx_hb = bisect.bisect_right(htf_bias_cls, confirm_close)
                if idx_hb < 12:
                    continue
                if idx_hb not in htf_bias_cache:
                    htf_bias_cache[idx_hb] = determine_structure_bias(
                        htf_bias_df.iloc[max(0, idx_hb - 80) : idx_hb].reset_index(drop=True), left=swing_left
                    )
                if htf_bias_cache[idx_hb] != macro_bias:
                    continue
            if getattr(cfg, "max_setup_e21_stretch_atr", None) is not None and macro_bias in ("buy", "sell") and idx_setup >= 21:
                sa_st = float(s_atr_spec[idx_setup - 1])
                if math.isfinite(sa_st) and sa_st > 0:
                    se_st = float(s_e21_arr[idx_setup - 1])
                    st_v = ((float(c[i]) - se_st) / sa_st) if macro_bias == "buy" else ((se_st - float(c[i])) / sa_st)
                    if st_v > float(cfg.max_setup_e21_stretch_atr):
                        continue
            br_cur = broken_liq_hist.get(i)
            if not br_cur:
                continue
            rng_bo = max(float(h[i] - l[i]), 1e-9)
            body_bo = abs(float(c[i] - o[i]))
            if (body_bo / rng_bo) < float(getattr(cfg, "min_body_ratio", 0.55)):
                continue
            max_ch_bo = float(cfg.max_chase_atr)
            cands_bo: list[tuple[float, float, float, str, float]] = []
            for px_lq, b_side, sc_lq, nm_lq, b_ratio in br_cur:
                if b_side != macro_bias:
                    continue
                pen_bo = (float(c[i]) - px_lq) / a if macro_bias == "buy" else (px_lq - float(c[i])) / a
                if pen_bo <= max_ch_bo:
                    cands_bo.append((sc_lq, -pen_bo, px_lq, nm_lq, b_ratio))
            if not cands_bo:
                continue
            cands_bo.sort(reverse=True)
            best_sc_bo, _, lvl_px_bo, lvl_nm_bo, b_rat_bo = cands_bo[0]
            zl_bo = min(float(l[i]), lvl_px_bo) if macro_bias == "buy" else lvl_px_bo
            zu_bo = lvl_px_bo if macro_bias == "buy" else max(float(h[i]), lvl_px_bo)
            opp_b = cached_ext_pools[3] if macro_bias == "buy" else cached_ext_pools[2]
            emit_row(
                i, macro_bias, zl_bo, zu_bo,
                {
                    "zone_id": f"liq_bo:{lvl_nm_bo}:{times.iloc[i]}",
                    "zone_kind": "liq_breakout",
                    "mss_ratio": b_rat_bo,
                    "pool_score": best_sc_bo,
                    "tol": -1.0,
                },
                is_sfp=False,
                barriers_opp=opp_b,
            )
            continue

        if poi_kind == "liq_flip_retest":
            if cfg.align_setup_bias and setup_bias != macro_bias:
                continue
            if (macro_bias == "buy" and c[i] <= o[i]) or (macro_bias == "sell" and c[i] >= o[i]):
                continue
            if abs(float(c[i] - o[i])) < 0.25 * a:
                continue
            retest_ttl_f = max(2, int(cfg.retest_window_bars))
            ret_tol_f = float(getattr(cfg, "retest_tol_atr", 0.25))
            max_ch_f = float(cfg.max_chase_atr)
            max_pen_cap_f = 1.15
            live_max_pen_f = float(cfg.max_penetration_atr)
            b_min_f = max(start, i - retest_ttl_f)

            def _prev_bounced(
                k_p: int,
                b_idx_p: int,
                px_p: float,
                _mb: str = macro_bias,
                _lmp: float = live_max_pen_f,
                _rt: float = ret_tol_f,
                _mc: float = max_ch_f,
            ) -> bool:
                ak_p = float(atr_arr[k_p])
                if not np.isfinite(ak_p) or ak_p <= 0:
                    return False
                if (_mb == "buy" and c[k_p] <= o[k_p]) or (_mb == "sell" and c[k_p] >= o[k_p]):
                    return False
                if abs(float(c[k_p] - o[k_p])) < 0.25 * ak_p:
                    return False
                mid_cp = c[b_idx_p + 1 : k_p + 1]
                if _mb == "buy":
                    if float(np.min(mid_cp)) < px_p - _lmp * ak_p:
                        return False
                    d_lo = min(float(l[k_p]), float(l[k_p - 1])) if k_p - 1 > b_idx_p else float(l[k_p])
                    return (px_p - _lmp * ak_p <= d_lo <= px_p + _rt * ak_p) and (px_p < float(c[k_p]) <= px_p + _mc * ak_p)
                if float(np.max(mid_cp)) > px_p + _lmp * ak_p:
                    return False
                s_hi = max(float(h[k_p]), float(h[k_p - 1])) if k_p - 1 > b_idx_p else float(h[k_p])
                return (px_p - _rt * ak_p <= s_hi <= px_p + _lmp * ak_p) and (px_p - _mc * ak_p <= float(c[k_p]) < px_p)

            best_fl_cand: tuple[float, float, str, float, float, float] | None = None
            for b_f in range(i - 2, b_min_f - 1, -1):
                br_b = broken_liq_hist.get(b_f)
                if not br_b:
                    continue
                cands_fl = sorted([x for x in br_b if x[1] == macro_bias], key=lambda x: x[2], reverse=True)
                for px_f, _, sc_f, nm_f, b_rat_f in cands_fl:
                    mid_cf = c[b_f + 1 : i + 1]
                    if macro_bias == "buy":
                        mid_deep = max(0.0, (px_f - float(np.min(mid_cf))) / a)
                        dip_lo = min(float(l[i]), float(l[i - 1])) if i - 1 > b_f else float(l[i])
                        if dip_lo > px_f + ret_tol_f * a or not (px_f < float(c[i]) <= px_f + max_ch_f * a):
                            continue
                        pen_deep = max(0.0, (px_f - dip_lo) / a)
                    else:
                        mid_deep = max(0.0, (float(np.max(mid_cf)) - px_f) / a)
                        spike_hi = max(float(h[i]), float(h[i - 1])) if i - 1 > b_f else float(h[i])
                        if spike_hi < px_f - ret_tol_f * a or not (px_f - max_ch_f * a <= float(c[i]) < px_f):
                            continue
                        pen_deep = max(0.0, (spike_hi - px_f) / a)
                    if mid_deep > max_pen_cap_f or pen_deep > max_pen_cap_f:
                        continue
                    if any(_prev_bounced(kp, b_f, px_f) for kp in range(b_f + 2, i)):
                        continue
                    best_fl_cand = (px_f, sc_f, nm_f, b_rat_f, pen_deep, mid_deep)
                    break
                if best_fl_cand is not None:
                    break

            if best_fl_cand is None:
                continue
            lvl_px_fl, sc_fl, nm_fl, b_rat_fl, pen_fl, mid_fl = best_fl_cand
            zl_fl = min(float(l[i]), lvl_px_fl) if macro_bias == "buy" else lvl_px_fl
            zu_fl = lvl_px_fl if macro_bias == "buy" else max(float(h[i]), lvl_px_fl)
            opp_b = cached_ext_pools[3] if macro_bias == "buy" else cached_ext_pools[2]
            emit_row(
                i, macro_bias, zl_fl, zu_fl,
                {
                    "zone_id": f"liq_flip:{nm_fl}:{times.iloc[i]}",
                    "zone_kind": "liq_flip_retest",
                    "mss_ratio": b_rat_fl,
                    "pen_atr": pen_fl,
                    "mid_deep_atr": mid_fl,
                    "pool_score": sc_fl,
                    "tol": -1.0,
                },
                is_sfp=False,
                barriers_opp=opp_b,
            )
            continue

        if poi_kind == "ict_2022":
            if cfg.align_setup_bias and setup_bias != macro_bias:
                continue
            t_sub_ict = df_trig.iloc[max(0, i - 79) : i + 1].reset_index(drop=True)
            s_sub_ict = df_setup.iloc[max(0, idx_setup - 80) : idx_setup].reset_index(drop=True)
            ict_zones = find_ict_2022_zones(t_sub_ict, s_sub_ict, macro_bias, swing_left=swing_left)
            if not ict_zones:
                continue
            z_ict = ict_zones[-1]
            z_key_ict = (z_ict.side, pd.Timestamp(z_ict.formed_at))
            if z_key_ict in seen_ict_zones:
                continue
            chase_ict = (c[i] - z_ict.upper) / a if z_ict.side == "buy" else (z_ict.lower - c[i]) / a
            body_ict = abs(c[i] - o[i]) / a
            if chase_ict > float(cfg.max_chase_atr) or body_ict > float(cfg.max_mss_body_atr):
                continue
            opp_b = cached_ext_pools[3] if z_ict.side == "buy" else cached_ext_pools[2]
            emitted_ict = emit_row(
                i,
                z_ict.side,
                float(z_ict.lower),
                float(z_ict.upper),
                {
                    "zone_id": f"ict_2022:{z_ict.formed_at}",
                    "zone_kind": "ict_2022",
                    "mss_ratio": body_ict,
                    "tol": -1.0,
                },
                is_sfp=False,
                barriers_opp=opp_b,
            )
            if emitted_ict and rows[-1]["out_flow"] != "SKIP":
                seen_ict_zones.add(z_key_ict)
            continue

        if poi_kind == "silver_bullet":
            if cfg.align_setup_bias and setup_bias != macro_bias:
                continue
            body_sb = abs(c[i] - o[i]) / a
            if body_sb < 0.30 or body_sb > float(cfg.max_mss_body_atr):
                continue
            t_sub_sb = df_trig.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
            s_sub_sb = df_setup.iloc[max(0, idx_setup - 80) : idx_setup].reset_index(drop=True)
            sb_zones, kz_sb, day_sb = find_silver_bullet_zones(
                t_sub_sb,
                s_sub_sb,
                macro_bias,
                bar_close_utc=confirm_close,
                trigger_delta=trig_len,
                swing_left=swing_left,
                disp_mult=0.30,
            )
            if kz_sb is None or not sb_zones:
                continue
            z_sb = sb_zones[-1]
            z_key_sb = (z_sb.side, pd.Timestamp(z_sb.formed_at))
            chase_sb = (c[i] - z_sb.upper) / a if z_sb.side == "buy" else (z_sb.lower - c[i]) / a
            if chase_sb > float(cfg.max_chase_atr):
                continue
            t_atr_sb = float(atr(t_sub_sb, 14).iloc[-1])
            win45_sb = t_sub_sb.tail(45).reset_index(drop=True)
            w45_atr_sb = float(atr(win45_sb, 14).iloc[-1])
            if not (math.isfinite(t_atr_sb) and t_atr_sb > 0 and math.isfinite(w45_atr_sb) and w45_atr_sb > 0):
                continue
            mss_ratio_sb = min(abs(c[i] - o[i]) / t_atr_sb, abs(c[i] - o[i]) / w45_atr_sb)
            win_key_sb = (day_sb, kz_sb)
            prev_win_disp = used_sb_window_max_disp.get(win_key_sb, -1.0)
            prev_zone_disp = seen_sb_zone_max_disp.get(z_key_sb, -1.0)
            if mss_ratio_sb <= prev_win_disp + 1e-9 or mss_ratio_sb <= prev_zone_disp + 1e-9:
                continue
            opp_b = cached_ext_pools[3] if z_sb.side == "buy" else cached_ext_pools[2]
            emitted_sb = emit_row(
                i,
                z_sb.side,
                float(z_sb.lower),
                float(z_sb.upper),
                {
                    "zone_id": f"silver_bullet:{z_sb.formed_at}",
                    "sb_window_id": f"{day_sb}:{kz_sb}",
                    "zone_kind": "silver_bullet",
                    "mss_ratio": mss_ratio_sb,
                    "tol": -1.0,
                },
                is_sfp=False,
                barriers_opp=opp_b,
            )
            if emitted_sb and rows[-1]["out_flow"] != "SKIP":
                used_sb_window_max_disp[win_key_sb] = max(prev_win_disp, mss_ratio_sb)
                seen_sb_zone_max_disp[z_key_sb] = max(prev_zone_disp, mss_ratio_sb)
            continue

        if cfg.align_setup_bias and setup_bias != macro_bias:
            continue
        dir_ok_z = (c[i] > o[i]) if macro_bias == "buy" else (c[i] < o[i])
        body_atr_z = abs(c[i] - o[i]) / a
        if (not dir_ok_z) or body_atr_z < 0.30 or body_atr_z > float(cfg.max_mss_body_atr):
            continue

        if cached_poi_zones[0] != idx_setup or cached_poi_zones[1] != macro_bias or cached_poi_zones[2] != setup_bias:
            s_sub_z = df_setup.iloc[max(0, idx_setup - 120) : idx_setup].reset_index(drop=True)
            if poi_kind == "smc_poi_stack":
                is_cnt_z = bool(setup_bias is not None and setup_bias != macro_bias)
                s_win_80 = s_sub_z.tail(80).reset_index(drop=True)
                enriched_stack = [
                    ep
                    for ep in find_institutional_pois(
                        s_win_80,
                        macro_bias,
                        left=swing_left,
                        strong_ob_only=True,
                        composite_poi=bool(getattr(cfg, "composite_poi", False)),
                        max_prior_touches=L1_MAX_PRIOR_TOUCHES,
                        reject_deep_mitigated=L1_REJECT_DEEP_MITIGATED,
                        is_counter_local=is_cnt_z,
                        discount_pullback_cap=L1_DISCOUNT_PULLBACK_CAP,
                    )
                    if (not getattr(cfg, "ob_only", False) or ep.zone.kind == "order_block")
                    and (
                        not getattr(cfg, "enable_fvg_inducement_shield", False)
                        or ep.zone.kind != "fvg"
                        or ep.has_ob_fvg_overlap
                    )
                ]
                enriched_sorted = sorted(enriched_stack, key=lambda ep: pd.Timestamp(ep.zone.formed_at), reverse=True)
                picked_eps = enriched_sorted[:L1_POI_STACK_SIZE]
                if len(enriched_sorted) > L1_POI_STACK_SIZE:
                    extreme_ep = min(
                        enriched_sorted,
                        key=lambda ep: ep.zone.lower if macro_bias == "buy" else -ep.zone.upper,
                    )
                    if extreme_ep not in picked_eps:
                        picked_eps[-1] = extreme_ep
                z_detected = [ep.zone for ep in picked_eps]
                intact_obs_z = find_order_blocks(s_win_80, macro_bias, left=swing_left) if not s_win_80.empty else []
            else:
                z_detected = detect_poi_zones_by_kind(s_sub_z, macro_bias, poi_kind, left=swing_left)
                intact_obs_z = []
            cached_poi_zones = (idx_setup, macro_bias, setup_bias, z_detected, intact_obs_z)
        zones_all = cached_poi_zones[3]
        intact_obs_cur = cached_poi_zones[4]
        if not zones_all:
            continue

        s_start_idx = max(0, idx_setup - 120)
        s_ts_slice = setup_ts_full.iloc[s_start_idx:idx_setup]
        s_cl_slice = s_close_arr[s_start_idx:idx_setup]
        t_start_idx = max(0, i - 299)
        t_ts_slice = pd.to_datetime(times.iloc[t_start_idx : i + 1], utc=True)
        t_cl_slice = c[t_start_idx : i + 1]

        if poi_kind == "smc_poi_stack":
            tol_inv = L1_RETEST_BREATHING_ATR * a
            check_trig_inv = bool(getattr(cfg, "trigger_invalidation", False))
            alive_z = []
            for cz in zones_all:
                z_ready = pd.to_datetime(cz.effective_confirmed_at, utc=True) + setup_len
                sm = (s_ts_slice >= z_ready).to_numpy()
                if sm.any():
                    sc_sub = s_cl_slice[sm]
                    if (cz.side == "buy" and (sc_sub < cz.lower - tol_inv).any()) or (
                        cz.side == "sell" and (sc_sub > cz.upper + tol_inv).any()
                    ):
                        continue
                if check_trig_inv:
                    tm = (t_ts_slice >= z_ready).to_numpy()
                    if tm.any():
                        tc_sub = t_cl_slice[tm]
                        if (cz.side == "buy" and (tc_sub < cz.lower - tol_inv).any()) or (
                            cz.side == "sell" and (tc_sub > cz.upper + tol_inv).any()
                        ):
                            continue
                alive_z.append(cz)
            if not alive_z:
                continue
            rw = max(1, int(cfg.retest_window_bars))
            r_i0 = max(0, i - rw + 1)
            z = None
            for cz in alive_z:
                z_start_ts = pd.to_datetime(cz.effective_confirmed_at, utc=True) + setup_len
                for k_r in range(r_i0, i + 1):
                    if times.iloc[k_r] >= z_start_ts and l[k_r] <= cz.upper and h[k_r] >= cz.lower:
                        z = cz
                        break
                if z is not None:
                    break
            if z is None:
                continue
        else:
            zone_ttl = setup_len * max(1, int(cfg.zone_ttl_bars))
            valid_zones = [
                cz_v
                for cz_v in zones_all
                if pd.to_datetime(cz_v.effective_confirmed_at, utc=True) + setup_len <= bar_time
                and (bar_time - (pd.to_datetime(cz_v.effective_confirmed_at, utc=True) + setup_len)) <= zone_ttl
            ]
            if not valid_zones:
                continue
            alive_z = []
            for cz in valid_zones:
                z_ready = pd.to_datetime(cz.effective_confirmed_at, utc=True) + setup_len
                sm = (s_ts_slice >= z_ready).to_numpy()
                if sm.any():
                    sc_sub = s_cl_slice[sm]
                    if (cz.side == "buy" and (sc_sub < cz.lower).any()) or (cz.side == "sell" and (sc_sub > cz.upper).any()):
                        continue
                tm = (t_ts_slice >= z_ready).to_numpy()
                if tm.any():
                    tc_sub = t_cl_slice[tm]
                    if (cz.side == "buy" and (tc_sub < cz.lower).any()) or (cz.side == "sell" and (tc_sub > cz.upper).any()):
                        continue
                alive_z.append(cz)
            if not alive_z:
                continue
            z = alive_z[-1]
            z_start_ts = pd.to_datetime(z.effective_confirmed_at, utc=True) + setup_len
            rw = max(1, int(cfg.retest_window_bars))
            r_i0 = max(0, i - rw + 1)
            retested = False
            for k_r in range(r_i0, i + 1):
                if times.iloc[k_r] >= z_start_ts and l[k_r] <= z.upper and h[k_r] >= z.lower:
                    retested = True
                    break
            if not retested:
                continue

        chase_z = (c[i] - z.upper) / a if z.side == "buy" else (z.lower - c[i]) / a
        if chase_z > float(cfg.max_chase_atr):
            continue

        win45 = df_trig.iloc[max(0, i - 44) : i + 1].reset_index(drop=True)
        if not has_mss_displacement(win45, z.side, displacement_atr=0.30, swing_window=swing_left):
            continue
        w45_atr = float(atr(win45, 14).iloc[-1])
        if not math.isfinite(w45_atr) or w45_atr <= 0:
            continue
        mss_ratio_z = abs(c[i] - o[i]) / w45_atr
        ote_key = (z.side, pd.Timestamp(z.formed_at))
        prev_ote_disp = seen_ote_zone_max_disp.get(ote_key, -1.0)
        if poi_kind == "ote_confluence" and mss_ratio_z <= prev_ote_disp + 1e-9:
            continue
        opp_b = cached_ext_pools[3] if z.side == "buy" else cached_ext_pools[2]
        emitted_z = emit_row(
            i, z.side, float(z.lower), float(z.upper),
            {"zone_id": f"{z.kind}:{z.formed_at}", "zone_kind": z.kind, "mss_ratio": mss_ratio_z, "tol": -1.0},
            is_sfp=False,
            barriers_opp=opp_b,
            active_zone=z if poi_kind == "smc_poi_stack" else None,
            intact_obs=intact_obs_cur if poi_kind == "smc_poi_stack" else None,
        )
        if poi_kind == "ote_confluence" and emitted_z and rows[-1]["out_flow"] != "SKIP":
            seen_ote_zone_max_disp[ote_key] = max(prev_ote_disp, mss_ratio_z)

    return rows


def _resample_htf_from_frames(target_tf: str, tfs: list[str], frames: list[pd.DataFrame]) -> pd.DataFrame:
    tgt_min = timeframe_minutes(target_tf)
    for b_tf, b_df in reversed(list(zip(tfs, frames))):
        b_min = timeframe_minutes(b_tf)
        if not b_df.empty and tgt_min > b_min and (tgt_min % b_min == 0):
            agg_map: dict[str, str] = {"open": "first", "high": "max", "low": "min", "close": "last"}
            if "volume" in b_df.columns:
                agg_map["volume"] = "sum"
            b_sorted = b_df.assign(datetime=pd.to_datetime(b_df["datetime"], utc=True)).sort_values("datetime")
            b_first = pd.Timestamp(b_sorted["datetime"].iloc[0])
            b_last = pd.Timestamp(b_sorted["datetime"].iloc[-1])
            resampled_df = (
                b_sorted.set_index("datetime")
                .resample(target_tf)
                .agg(agg_map)
                .dropna(subset=["close"])
                .reset_index()
            )
            if not resampled_df.empty:
                min_c = b_first.ceil(target_tf)
                max_c = b_last + pd.Timedelta(minutes=b_min)
                resampled_df = resampled_df[
                    (resampled_df["datetime"] >= min_c)
                    & (resampled_df["datetime"] + pd.Timedelta(minutes=tgt_min) <= max_c)
                ].reset_index(drop=True)
            if not resampled_df.empty:
                return resampled_df
    return pd.DataFrame()


def build_specialized_flow(
    cfg,
    base_swing_lefts: list[int],
    base_tols: list[float],
    base_days: int,
    full: bool,
    store: ParquetOHLCVStore,
    live_store: ParquetOHLCVStore,
) -> None:
    started = time.time()
    fid = cfg.flow_id.upper()
    symbol = cfg.symbol
    flow_days = specialized_flow_window_days(cfg.trigger_tf, base_days)
    live_sw = int(cfg.swing_left)
    tunable = FLOW_TUNABLE_PARAMS_BY_POI.get(cfg.poi_kind, ("displacement_mult",))
    if "swing_left" in tunable:
        flow_sls = sorted(set(base_swing_lefts) | {max(2, live_sw - 1), live_sw, min(4, live_sw + 1)})
    else:
        flow_sls = [live_sw]
    flow_tols = (
        sorted(set(round(t, 3) for t in base_tols) | {round(float(cfg.eqh_tolerance_atr), 3)})
        if "eqh_tolerance_atr" in tunable
        else [round(float(cfg.eqh_tolerance_atr), 3)]
    )

    key = clean_symbol(symbol)
    tfs = [cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf]
    frames = [_load_merged_tf(store, live_store, tf, key, symbol) for tf in tfs]
    extra_htf: dict[str, pd.DataFrame] = {}
    if "15min" in tfs:
        extra_htf["15min"] = frames[tfs.index("15min")]
    else:
        try:
            extra_htf["15min"] = _load_merged_tf(store, live_store, "15min", key, symbol)
        except RuntimeError:
            pass
    has_ob_room_req = bool(getattr(cfg, "min_opposing_htf_ob_room_r", None))
    has_dol_htf_req = getattr(cfg, "tp_mode", "legacy_rr") != "legacy_rr"
    if has_ob_room_req or has_dol_htf_req:
        for tf_x in ("1h", "4h"):
            if tf_x in tfs:
                extra_htf[tf_x] = frames[tfs.index(tf_x)]
                continue
            try:
                extra_htf[tf_x] = _load_merged_tf(store, live_store, tf_x, key, symbol)
            except RuntimeError:
                if has_ob_room_req:
                    raise
                res_x = _resample_htf_from_frames(tf_x, tfs, frames)
                if not res_x.empty:
                    extra_htf[tf_x] = res_x
    if cfg.poi_kind == "range_mean_reversion" and getattr(cfg, "d1_trend_align_adx", None) is not None and "1d" not in extra_htf:
        if "1d" in tfs:
            extra_htf["1d"] = frames[tfs.index("1d")]
        else:
            try:
                extra_htf["1d"] = _load_merged_tf(store, live_store, "1d", key, symbol)
            except RuntimeError:
                pass
    htf_bias_x = getattr(cfg, "htf_bias_tf", None) if cfg.poi_kind in ("liq_breakout", "sfp_sweep", "key_liquidity_sfp") else None
    if htf_bias_x and htf_bias_x not in extra_htf:
        if htf_bias_x in tfs:
            extra_htf[htf_bias_x] = frames[tfs.index(htf_bias_x)]
        else:
            try:
                extra_htf[htf_bias_x] = _load_merged_tf(store, live_store, htf_bias_x, key, symbol)
            except RuntimeError:
                resampled_df = _resample_htf_from_frames(htf_bias_x, tfs, frames)
                if resampled_df.empty:
                    raise
                extra_htf[htf_bias_x] = resampled_df
    df_trig = frames[0]
    trig_min = timeframe_minutes(cfg.trigger_tf)
    last_bar = df_trig["datetime"].iloc[-1]
    window_cutoff = last_bar - pd.Timedelta(days=flow_days)

    eff_cap = float(cfg.buffer_cap_atr) if cfg.buffer_cap_atr is not None else EFFECTIVE_BUFFER_CAP_ATR
    reg_vol_f = liquidity_context.get_symbol_regime_volatility(symbol)
    cfg_dict = asdict(cfg)
    strat_fields = {k: v for k, v in sorted(cfg_dict.items()) if k not in NON_STRATEGY_KEYS}
    signature = {
        "builder": BUILDER_VERSION,
        "flow_id": fid,
        "poi_kind": cfg.poi_kind,
        "tfs": tfs,
        "window_days": flow_days,
        "swing_lefts": flow_sls,
        "tols": flow_tols,
        "strategy_config_hash": strategy_hash_for_dict(cfg_dict),
        "strategy_fields": strat_fields,
        "primary_rr": round(float(cfg.primary_rr), 3),
        "regime_scale": round(float(reg_vol_f.get("regime_scale", 1.0)), 3),
        "effective_buffer": round(min(float(cfg.buffer_atr_mult), eff_cap), 3),
        "sl_bounds": [cfg.sl_min_dist, cfg.sl_max_dist, cfg.max_sl_atr, cfg.max_sl_chase_atr, cfg.tp_floor, cfg.tp_ceiling],
        "filters": [
            cfg.london_ny_only, getattr(cfg, "session_start_utc", None), getattr(cfg, "session_end_utc", None),
            cfg.align_setup_bias, cfg.min_pool_score, cfg.exclude_htf_swing,
            cfg.breakout_lookback, getattr(cfg, "max_box_width_atr", None), cfg.min_stretch_atr, getattr(cfg, "max_macro_e21_overshoot_atr", None),
            cfg.rsi_period, cfg.div_lookback_bars,
            cfg.min_rsi_diff, cfg.rsi_extreme_low, cfg.rsi_extreme_high, cfg.min_rsi_mid_cool,
            bool(getattr(cfg, "allow_double_sweep", False)),
            getattr(cfg, "min_body_ratio", 0.55), getattr(cfg, "retest_tol_atr", 0.25),
            getattr(cfg, "retest_window_bars", 12), getattr(cfg, "min_penetration_atr", 0.04),
            getattr(cfg, "max_macro_e21_counter_atr", None), getattr(cfg, "max_setup_e21_stretch_atr", None),
            getattr(cfg, "min_opposing_htf_ob_room_r", None),
            getattr(cfg, "htf_bias_tf", None),
            getattr(cfg, "max_macro_adx", None),
            getattr(cfg, "max_setup_adx", None),
            cfg.max_chase_atr, cfg.max_mss_body_atr,
            getattr(cfg, "tp_mode", "legacy_rr"),
            getattr(cfg, "min_effective_rr", 1.22),
            getattr(cfg, "max_dol_rr_cap", 1.90),
            getattr(cfg, "outward_extra_rr", 0.28),
            getattr(cfg, "dol_front_run_atr", 0.11),
            getattr(cfg, "wall_front_pad_atr", 0.15),
            getattr(cfg, "inward_min_score", 2.50),
            getattr(cfg, "outward_min_score", 2.00),
            getattr(cfg, "hard_wall_min_rr", 0.85),
            bool(getattr(cfg, "block_on_4h_ob_wall", True)),
        ],
    }

    m_path = flow_meta_path(fid)
    d_path = flow_dataset_path(fid)
    meta = read_json(m_path)
    old = pd.DataFrame()
    emit_from = window_cutoff
    mode = "full"
    if not full and d_path.exists() and meta.get("signature") == signature:
        old = pd.read_parquet(d_path)
        if not old.empty and "entry_time" in old.columns:
            old = old.assign(entry_time=pd.to_datetime(old["entry_time"], utc=True, errors="coerce"))
            old = old[old["entry_time"].notna()]
            old_max = old["entry_time"].max() if not old.empty else pd.NaT
            if pd.notna(old_max):
                inc_from = max(window_cutoff, old_max - RECOMPUTE_TAIL)
                old = old[(old["entry_time"] >= window_cutoff) & (old["entry_time"] < inc_from)]
                emit_from = inc_from
                mode = "incremental"
            else:
                old = pd.DataFrame()

    win_bars = df_trig[df_trig["datetime"] >= window_cutoff]
    new_rows: list[dict] = []
    for sl in flow_sls:
        new_rows.extend(replay_specialized_flow(cfg, tuple(frames), sl, flow_tols, emit_from, extra_htf=extra_htf))

    new_df = pd.DataFrame(new_rows)
    out = pd.concat([old, new_df], ignore_index=True) if not new_df.empty else old
    if not out.empty:
        out = out[out["entry_time"] >= window_cutoff].reset_index(drop=True)
    DATASET_DIR.mkdir(parents=True, exist_ok=True)
    if not out.empty:
        atomic_write_parquet(out, d_path)
    elif d_path.exists():
        d_path.unlink()

    eval_first = win_bars["datetime"].iloc[0] if not win_bars.empty else last_bar
    trading_days = round(len(win_bars) * trig_min / 1440.0, 2)
    live_flow_params = {
        "flow_id": fid,
        "symbol": symbol,
        "poi_kind": cfg.poi_kind,
        "enabled": bool(cfg.enabled),
        "live_mode": bool(cfg.live_mode),
        "trigger_tf": cfg.trigger_tf,
        "setup_tf": cfg.setup_tf,
        "macro_tf": cfg.macro_tf,
        "displacement_mult": float(cfg.displacement_mult),
        "buffer_atr_mult": float(cfg.buffer_atr_mult),
        "swing_left": int(cfg.swing_left),
        "primary_rr": float(cfg.primary_rr),
        "max_penetration_atr": float(cfg.max_penetration_atr),
        "min_wick_body_ratio": float(cfg.min_wick_body_ratio),
        "eqh_tolerance_atr": float(cfg.eqh_tolerance_atr),
        "min_pool_score": float(cfg.min_pool_score),
        "exclude_htf_swing": bool(cfg.exclude_htf_swing),
    }
    meta_out = {
        "flow_id": fid,
        "symbol": symbol,
        "name": cfg.name,
        "poi_kind": cfg.poi_kind,
        "signature": signature,
        "built_at": datetime.now(timezone.utc).isoformat(),
        "mode": mode,
        "rows": int(len(out)),
        "window_days": flow_days,
        "bars_trigger_total": int(len(df_trig)),
        "bars_trigger_window": int(len(win_bars)),
        "trading_days": trading_days,
        "eval_first": str(eval_first),
        "eval_last": str(last_bar),
        "eval_span_days": round((last_bar - eval_first).total_seconds() / 86400, 2),
        "tols_evaluated": flow_tols,
        "tunable_params": list(tunable),
        "live_params": live_flow_params,
        "elapsed_s": round(time.time() - started, 1),
    }
    atomic_write_text(m_path, json.dumps(meta_out, indent=2, ensure_ascii=False))
    print(
        f"  [{symbol}:{fid}] build {mode} ({cfg.poi_kind} {'/'.join(tfs)}, window={flow_days}d): "
        f"{len(out)} ứng viên (~{trading_days}d giao dịch), {meta_out['elapsed_s']}s",
        flush=True,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build dataset ứng viên tín hiệu 1 tuần cho tinh chỉnh tham số.")
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--swing-lefts", default="2,3")
    parser.add_argument("--eqh-tols", default="0.06,0.08,0.10,0.12,0.14,0.16")
    parser.add_argument("--days", type=int, default=DEFAULT_WINDOW_DAYS)
    parser.add_argument("--full", action="store_true", help="Bỏ incremental, build lại toàn bộ cửa sổ.")
    args = parser.parse_args(argv)
    if int(args.days) <= 0:
        print(f"[!] --days phải > 0 (nhận {args.days}).", file=sys.stderr)
        return 1
    try:
        swing_lefts = [int(x) for x in args.swing_lefts.split(",") if x.strip()]
        eqh_tols = [float(x) for x in args.eqh_tols.split(",") if x.strip()]
    except ValueError as exc:
        print(f"[!] --swing-lefts hoặc --eqh-tols không hợp lệ: {exc}", file=sys.stderr)
        return 1
    if not swing_lefts or not eqh_tols:
        print("[!] --swing-lefts và --eqh-tols không được rỗng.", file=sys.stderr)
        return 1
    if any(x <= 0 for x in swing_lefts):
        print(f"[!] --swing-lefts phải gồm các số nguyên > 0 (nhận {swing_lefts}).", file=sys.stderr)
        return 1
    if any((not math.isfinite(x)) or x <= 0.0 for x in eqh_tols):
        print(f"[!] --eqh-tols phải gồm các số thực hữu hạn > 0 (nhận {eqh_tols}).", file=sys.stderr)
        return 1
    build_symbol(
        args.symbol,
        swing_lefts,
        eqh_tols,
        args.days,
        args.full,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

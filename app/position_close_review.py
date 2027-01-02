from __future__ import annotations

import json
import math
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
from typing import Any

import numpy as np
import pandas as pd

from .boss_flow import (
    DEFAULT_BOSS_EFFORT,
    DEFAULT_BOSS_MODEL,
    DEFAULT_BOSS_TIMEOUT_SECONDS,
    ROOT_DIR,
    SUBPROCESS_TIMEOUT_GRACE_SECONDS,
    _build_tf_snapshot,
    _collect_causal_news,
    _collect_dealing_range_and_regime,
    _collect_intermarket_context,
    _collect_liquidity_context,
    _collect_macro_schedule,
    _collect_market_context,
    _collect_poi_zones,
    _collect_positioning_context,
    _collect_session_context,
    _detect_micro_structure,
    _extract_stream_json_response,
    _filter_closed_df,
    _frame_matches_tf_step,
    _infer_market_type,
    _normalize_boss_effort,
    _resolve_tf_delta,
    _to_utc_timestamp,
    resolve_micro_tf,
)

DEFAULT_CLOSE_PROMPT_PATH = ROOT_DIR / "prompts" / "AI_Position_Close_Review.md"
DEFAULT_MIN_CLOSE_SCORE = 70

VALID_CLOSE_REASON_CODES = frozenset(
    {
        "STRUCTURE_INVALIDATED",
        "OPPOSING_SWEEP_REJECTION",
        "PROFIT_PROTECTION",
        "MOMENTUM_EXHAUSTION_STALL",
        "MACRO_EVENT_RISK",
        "THESIS_INTACT",
        "DATA_GATE_BLOCKED",
    }
)


def _extract_close_review_json(raw_text: str) -> dict[str, Any]:
    text = (raw_text or "").strip()
    if not text:
        raise ValueError("agy trả về chuỗi rỗng.")

    try:
        outer = json.loads(text)
        if isinstance(outer, dict):
            if "decision" in outer and ("close_confidence_score" in outer or "close_reason" in outer):
                return outer
            for key in ("response", "text", "content", "result", "output", "message"):
                val = outer.get(key)
                if isinstance(val, str) and val.strip():
                    text = val.strip()
                    break
            else:
                if "decision" in outer:
                    return outer
    except Exception:
        pass

    candidates: list[str] = []
    for block in re.findall(r"```(?:json)?\s*(.*?)\s*```", text, re.DOTALL | re.IGNORECASE):
        if block and block.strip():
            candidates.append(block.strip())
    candidates.append(text)

    decoder = json.JSONDecoder()
    fallback_dict: dict[str, Any] | None = None
    for cand in candidates:
        try:
            direct = json.loads(cand)
            if isinstance(direct, dict):
                if "decision" in direct:
                    return direct
                if fallback_dict is None:
                    fallback_dict = direct
        except Exception:
            pass
        pos = cand.find("{")
        while pos != -1:
            try:
                obj, _end = decoder.raw_decode(cand, pos)
                if isinstance(obj, dict):
                    if "decision" in obj:
                        return obj
                    if fallback_dict is None:
                        fallback_dict = obj
            except Exception:
                pass
            pos = cand.find("{", pos + 1)

    if fallback_dict is not None:
        return fallback_dict
    raise ValueError("Kết quả đánh giá đóng lệnh từ agy không phải JSON object hợp lệ.")


def _compute_post_entry_excursion(
    *,
    side: str,
    entry_price: float,
    executable_exit_price: float,
    initial_risk_points: float,
    opened_ts: pd.Timestamp,
    ltf_closed: pd.DataFrame,
    micro_closed: pd.DataFrame,
) -> dict[str, Any]:
    eff_risk = initial_risk_points if initial_risk_points > 1e-9 else max(1e-6, abs(entry_price) * 0.002)
    is_buy = side == "buy"

    source_df = pd.DataFrame()
    if not micro_closed.empty and "_close_utc" in micro_closed.columns:
        post_micro = micro_closed[micro_closed["_close_utc"] > opened_ts].reset_index(drop=True)
        if not post_micro.empty:
            first_open = pd.Timestamp(post_micro.iloc[0]["_open_utc"])
            if first_open <= opened_ts + pd.Timedelta(minutes=15) or ltf_closed.empty:
                source_df = post_micro
    if source_df.empty and not ltf_closed.empty and "_close_utc" in ltf_closed.columns:
        source_df = ltf_closed[ltf_closed["_close_utc"] > opened_ts].reset_index(drop=True)

    current_fav_pts = (executable_exit_price - entry_price) if is_buy else (entry_price - executable_exit_price)
    current_r = current_fav_pts / eff_risk

    if source_df.empty:
        mfe_px = max(entry_price, executable_exit_price) if is_buy else min(entry_price, executable_exit_price)
        mae_px = min(entry_price, executable_exit_price) if is_buy else max(entry_price, executable_exit_price)
        mfe_pts = (mfe_px - entry_price) if is_buy else (entry_price - mfe_px)
        mae_pts = (mae_px - entry_price) if is_buy else (entry_price - mae_px)
        mfe_r_val = max(0.0, mfe_pts / eff_risk)
        mae_r_val = min(0.0, mae_pts / eff_risk)
        giveback = max(0.0, mfe_r_val - current_r)
        return {
            "bars_analyzed": 0,
            "mfe_price": round(mfe_px, 6),
            "mfe_r": round(mfe_r_val, 3),
            "mae_price": round(mae_px, 6),
            "mae_r": round(mae_r_val, 3),
            "giveback_from_peak_r": round(giveback, 3),
            "bars_since_peak": 0,
        }

    highs = source_df["high"].to_numpy(dtype=float)
    lows = source_df["low"].to_numpy(dtype=float)
    finite_mask = np.isfinite(highs) & np.isfinite(lows)
    if not bool(finite_mask.any()):
        mfe_px = max(entry_price, executable_exit_price) if is_buy else min(entry_price, executable_exit_price)
        mae_px = min(entry_price, executable_exit_price) if is_buy else max(entry_price, executable_exit_price)
        mfe_pts = (mfe_px - entry_price) if is_buy else (entry_price - mfe_px)
        mae_pts = (mae_px - entry_price) if is_buy else (entry_price - mae_px)
        mfe_r_val = max(0.0, mfe_pts / eff_risk)
        mae_r_val = min(0.0, mae_pts / eff_risk)
        giveback = max(0.0, mfe_r_val - current_r)
        return {
            "bars_analyzed": 0,
            "mfe_price": round(mfe_px, 6),
            "mfe_r": round(mfe_r_val, 3),
            "mae_price": round(mae_px, 6),
            "mae_r": round(mae_r_val, 3),
            "giveback_from_peak_r": round(giveback, 3),
            "bars_since_peak": 0,
        }
    highs = highs[finite_mask]
    lows = lows[finite_mask]
    n_bars = int(highs.size)

    if is_buy:
        peak_idx = int(highs.argmax())
        bar_peak_px = float(highs[peak_idx])
        bar_trough_px = float(lows.min())
        if executable_exit_price >= bar_peak_px:
            mfe_px = max(entry_price, executable_exit_price)
            bars_since_peak = 0
        else:
            mfe_px = max(entry_price, bar_peak_px)
            bars_since_peak = max(0, (n_bars - 1) - peak_idx)
        mae_px = min(entry_price, bar_trough_px, executable_exit_price)
        mfe_pts = mfe_px - entry_price
        mae_pts = mae_px - entry_price
    else:
        peak_idx = int(lows.argmin())
        bar_peak_px = float(lows[peak_idx])
        bar_trough_px = float(highs.max())
        if executable_exit_price <= bar_peak_px:
            mfe_px = min(entry_price, executable_exit_price)
            bars_since_peak = 0
        else:
            mfe_px = min(entry_price, bar_peak_px)
            bars_since_peak = max(0, (n_bars - 1) - peak_idx)
        mae_px = max(entry_price, bar_trough_px, executable_exit_price)
        mfe_pts = entry_price - mfe_px
        mae_pts = entry_price - mae_px

    mfe_r_val = max(0.0, mfe_pts / eff_risk)
    mae_r_val = min(0.0, mae_pts / eff_risk)
    giveback = max(0.0, mfe_r_val - current_r)
    return {
        "bars_analyzed": n_bars,
        "mfe_price": round(mfe_px, 6),
        "mfe_r": round(mfe_r_val, 3),
        "mae_price": round(mae_px, 6),
        "mae_r": round(mae_r_val, 3),
        "giveback_from_peak_r": round(giveback, 3),
        "bars_since_peak": bars_since_peak,
    }


def _detect_opposing_wall_ahead(
    *,
    side: str,
    executable_exit_price: float,
    take_profit: float,
    ltf_atr: float,
    poi_zones: list[dict[str, Any]],
    liquidity: dict[str, Any],
) -> dict[str, Any]:
    eff_atr = ltf_atr if ltf_atr > 1e-9 else max(1e-6, abs(executable_exit_price) * 0.002)
    is_buy = side == "buy"
    opp_side = "sell" if is_buy else "buy"
    has_valid_tp = take_profit > 0 and (
        (is_buy and take_profit > executable_exit_price)
        or (not is_buy and take_profit < executable_exit_price)
    )

    candidates: list[dict[str, Any]] = []
    touch_tol = 0.35 * eff_atr

    for z in poi_zones:
        if str(z.get("side") or "").lower() != opp_side:
            continue
        try:
            z_lo = float(z["lower"])
            z_hi = float(z["upper"])
        except (KeyError, TypeError, ValueError):
            continue
        near_edge = z_lo if is_buy else z_hi
        signed_ahead = (near_edge - executable_exit_price) if is_buy else (executable_exit_price - near_edge)
        in_z = bool(z_lo <= executable_exit_price <= z_hi)
        if not in_z and signed_ahead < -touch_tol:
            continue
        dist_pts = 0.0 if in_z else max(0.0, signed_ahead)
        dist_atr = dist_pts / eff_atr
        if dist_atr > 5.0:
            continue
        blocks_tp = True
        if has_valid_tp:
            tp_gap = abs(take_profit - executable_exit_price)
            blocks_tp = bool(in_z or signed_ahead <= max(0.0, tp_gap - 0.15 * eff_atr))
        candidates.append(
            {
                "detected": True,
                "source": "poi_zone",
                "label": f"{z.get('tf', '')} {opp_side} {z.get('kind', 'poi')} [{z_lo} - {z_hi}]".strip(),
                "price": round(near_edge, 6),
                "dist_atr": round(dist_atr, 2),
                "blocks_tp_path": blocks_tp,
                "_rank_key": (0 if blocks_tp else 1, 0 if in_z else 1, dist_atr),
            }
        )

    for p in liquidity.get("pools") or []:
        if str(p.get("side") or "").lower() != opp_side:
            continue
        if str(p.get("tier") or "") != "major" and float(p.get("score") or 0.0) < 2.8:
            continue
        try:
            p_px = float(p["price"])
        except (KeyError, TypeError, ValueError):
            continue
        signed_ahead = (p_px - executable_exit_price) if is_buy else (executable_exit_price - p_px)
        if signed_ahead < -touch_tol:
            continue
        dist_atr = max(0.0, signed_ahead) / eff_atr
        if dist_atr > 5.0:
            continue
        blocks_tp = True
        if has_valid_tp:
            tp_gap = abs(take_profit - executable_exit_price)
            blocks_tp = bool(signed_ahead <= max(0.0, tp_gap - 0.2 * eff_atr))
        if not blocks_tp:
            continue
        candidates.append(
            {
                "detected": True,
                "source": "liquidity_pool",
                "label": f"{p.get('name') or p.get('kind') or 'pool'} ({p_px})",
                "price": round(p_px, 6),
                "dist_atr": round(dist_atr, 2),
                "blocks_tp_path": blocks_tp,
                "_rank_key": (0 if blocks_tp else 1, 1, dist_atr),
            }
        )

    if not candidates:
        return {
            "detected": False,
            "source": None,
            "label": "",
            "price": None,
            "dist_atr": None,
            "blocks_tp_path": False,
        }

    candidates.sort(key=lambda item: item["_rank_key"])
    best = dict(candidates[0])
    best.pop("_rank_key", None)
    return best


def _summarize_sibling_open_positions(
    *,
    position_id: str,
    flow_id: str,
    mode: str,
    side: str,
    ltf_tf: str,
    bid: float,
    ask: float,
    ltf_atr: float,
    sibling_open_positions: list[dict[str, Any]] | None,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    empty_summary = {
        "has_opposing_open": False,
        "opposing_same_tier_count": 0,
        "opposing_multi_tf_count": 0,
        "same_side_open_count": 0,
        "conflict_type": "NONE",
    }
    if not sibling_open_positions:
        return empty_summary, []

    cur_pid = str(position_id or "").strip()
    cur_fid = str(flow_id or "").strip().upper()
    cur_mode = str(mode or "paper").strip().lower()
    cur_delta = _resolve_tf_delta(ltf_tf)
    cur_mins = cur_delta.total_seconds() / 60.0 if cur_delta is not None and cur_delta.total_seconds() > 0 else 15.0
    eff_atr = ltf_atr if ltf_atr > 1e-9 else max(1e-6, abs((bid + ask) / 2.0) * 0.002)

    items: list[dict[str, Any]] = []
    opp_same_tier = 0
    opp_multi_tf = 0
    same_side_cnt = 0

    for raw in sibling_open_positions:
        if not isinstance(raw, dict):
            continue
        s_pid = str(raw.get("position_id") or "").strip()
        s_fid = str(raw.get("flow_id") or "").strip().upper()
        s_mode = str(raw.get("mode") or "paper").strip().lower()
        if not s_pid or (s_pid == cur_pid and s_fid == cur_fid and s_mode == cur_mode):
            continue
        s_side_raw = str(raw.get("side") or "").strip().lower()
        s_side = "buy" if s_side_raw in ("buy", "long") else "sell"
        relation = "same_side" if s_side == side else "opposing"

        s_ltf = str(raw.get("ltf_tf") or ltf_tf or "15min")
        s_delta = _resolve_tf_delta(s_ltf)
        s_mins = s_delta.total_seconds() / 60.0 if s_delta is not None and s_delta.total_seconds() > 0 else cur_mins
        ratio = max(cur_mins, s_mins) / max(1e-6, min(cur_mins, s_mins))
        if ratio <= 1.67:
            tf_rel = "same_tier"
        elif s_mins < cur_mins:
            tf_rel = "sibling_faster_scalp"
        else:
            tf_rel = "sibling_slower_swing"

        if relation == "opposing":
            if tf_rel == "same_tier":
                opp_same_tier += 1
            else:
                opp_multi_tf += 1
        else:
            same_side_cnt += 1

        try:
            s_entry = float(raw.get("entry_price") or 0.0)
        except (TypeError, ValueError):
            s_entry = 0.0
        try:
            s_sl = float(raw.get("stop_loss") or 0.0)
        except (TypeError, ValueError):
            s_sl = 0.0
        try:
            s_tp = float(raw.get("take_profit") or 0.0)
        except (TypeError, ValueError):
            s_tp = 0.0

        est_r: float | None = None
        if s_entry > 0:
            s_exit = bid if s_side == "buy" else ask
            s_is_buy = s_side == "buy"
            if s_sl > 0 and ((s_is_buy and s_sl < s_entry) or (not s_is_buy and s_sl > s_entry)):
                s_risk = abs(s_entry - s_sl)
            else:
                s_risk = eff_atr
            if s_risk > 1e-9:
                s_fav = (s_exit - s_entry) if s_is_buy else (s_entry - s_exit)
                est_r = round(s_fav / s_risk, 3)

        s_upnl: float | None = None
        if raw.get("unrealized_pnl") is not None:
            try:
                u_val = float(raw["unrealized_pnl"])
                if math.isfinite(u_val):
                    s_upnl = round(u_val, 2)
            except (TypeError, ValueError):
                s_upnl = None

        items.append(
            {
                "position_id": s_pid,
                "flow_id": s_fid or "MANUAL",
                "mode": s_mode,
                "strategy_kind": str(raw.get("strategy_kind") or ""),
                "side": s_side,
                "relation": relation,
                "timeframe_relation": tf_rel,
                "ltf_tf": s_ltf,
                "mtf_tf": str(raw.get("mtf_tf") or ""),
                "htf_tf": str(raw.get("htf_tf") or ""),
                "entry_price": round(s_entry, 6),
                "stop_loss": round(s_sl, 6),
                "take_profit": round(s_tp, 6),
                "estimated_current_r": est_r,
                "unrealized_pnl": s_upnl,
            }
        )

    if opp_same_tier > 0:
        conflict_type = "OPPOSING_SAME_TIER"
    elif opp_multi_tf > 0:
        conflict_type = "OPPOSING_MULTI_TF_HEDGE"
    elif same_side_cnt > 0:
        conflict_type = "SAME_SIDE_STACK"
    else:
        conflict_type = "NONE"

    items.sort(
        key=lambda x: (
            0 if x["relation"] == "opposing" else 1,
            0 if x["timeframe_relation"] == "same_tier" else 1,
            x["flow_id"],
        )
    )
    summary = {
        "has_opposing_open": (opp_same_tier + opp_multi_tf) > 0,
        "opposing_same_tier_count": opp_same_tier,
        "opposing_multi_tf_count": opp_multi_tf,
        "same_side_open_count": same_side_cnt,
        "conflict_type": conflict_type,
    }
    return summary, items[:10]


def build_position_close_review_payload(
    *,
    review_id: str,
    mode: str,
    as_of: Any,
    symbol: str,
    bid: float,
    ask: float,
    position_id: str,
    side: str,
    volume: float,
    entry_price: float,
    stop_loss: float,
    take_profit: float,
    opened_at: Any,
    flow_id: str = "MANUAL",
    origin: str = "manual",
    strategy_kind: str = "",
    unrealized_pnl: float | None = None,
    initial_risk_points: float | None = None,
    lifecycle_state: dict[str, Any] | None = None,
    sibling_open_positions: list[dict[str, Any]] | None = None,
    round_trip_cost: float | None = None,
    htf_tf: str = "4h",
    mtf_tf: str = "1h",
    ltf_tf: str = "15m",
    micro_tf: str | None = None,
    htf_df: pd.DataFrame | None = None,
    mtf_df: pd.DataFrame | None = None,
    ltf_df: pd.DataFrame | None = None,
    micro_df: pd.DataFrame | None = None,
    peer_frames: dict[str, pd.DataFrame] | None = None,
    enable_external_positioning: bool = False,
    data_dir: Path | None = None,
    gates: dict[str, bool] | None = None,
    min_close_score: int = DEFAULT_MIN_CLOSE_SCORE,
    notes: str = "",
) -> dict[str, Any]:
    as_of_ts = _to_utc_timestamp(as_of)
    opened_ts = _to_utc_timestamp(opened_at) if opened_at is not None else as_of_ts
    if opened_ts > as_of_ts:
        opened_ts = as_of_ts

    raw_mode = str(mode).strip().lower()
    norm_mode = "live" if raw_mode == "live" else "paper"
    side_low = str(side or "").strip().lower()
    norm_side = "buy" if side_low in ("buy", "long") else "sell"
    is_buy = norm_side == "buy"

    bid_f = float(bid)
    ask_f = float(ask)
    mid_f = round((bid_f + ask_f) / 2.0, 6)
    exec_exit_f = bid_f if is_buy else ask_f
    spread_f = abs(ask_f - bid_f)
    cost_f = spread_f if round_trip_cost is None else max(0.0, float(round_trip_cost))

    entry_f = float(entry_price)
    sl_f = float(stop_loss or 0.0)
    tp_f = float(take_profit or 0.0)
    vol_f = float(volume or 0.0)

    eff_gates = {
        "data_fresh": True,
        "spread_ok": True,
    }
    if isinstance(gates, dict):
        for k in eff_gates:
            if k in gates:
                eff_gates[k] = bool(gates[k])

    eff_micro_tf = micro_tf if micro_tf is not None else resolve_micro_tf(ltf_tf)
    htf_closed = _filter_closed_df(htf_df, htf_tf, as_of_ts)
    mtf_closed = _filter_closed_df(mtf_df, mtf_tf, as_of_ts)
    ltf_closed = _filter_closed_df(ltf_df, ltf_tf, as_of_ts)
    micro_closed = (
        _filter_closed_df(micro_df, eff_micro_tf, as_of_ts)
        if (eff_micro_tf and micro_df is not None)
        else pd.DataFrame()
    )
    if not micro_closed.empty and not _frame_matches_tf_step(micro_closed, _resolve_tf_delta(eff_micro_tf or "")):
        micro_closed = pd.DataFrame()

    ltf_snap = _build_tf_snapshot(ltf_df, ltf_tf, as_of_ts, max_candles=45)
    ltf_atr_f = float(ltf_snap.get("atr") or 0.0)
    eff_atr = ltf_atr_f if ltf_atr_f > 1e-9 else max(1e-6, abs(entry_f) * 0.002)

    tfs_dict: dict[str, Any] = {
        "htf": _build_tf_snapshot(htf_df, htf_tf, as_of_ts, max_candles=35),
        "mtf": _build_tf_snapshot(mtf_df, mtf_tf, as_of_ts, max_candles=35),
        "ltf": ltf_snap,
    }
    if eff_micro_tf and not micro_closed.empty:
        micro_snap = _build_tf_snapshot(micro_df, eff_micro_tf, as_of_ts, max_candles=25)
        micro_snap["structure"] = _detect_micro_structure(micro_closed)
        tfs_dict["micro"] = micro_snap

    if initial_risk_points is not None and math.isfinite(float(initial_risk_points)) and float(initial_risk_points) > 1e-9:
        init_risk = float(initial_risk_points)
    elif sl_f > 0 and ((is_buy and sl_f < entry_f) or (not is_buy and sl_f > entry_f)):
        init_risk = abs(entry_f - sl_f)
    else:
        init_risk = eff_atr

    sl_at_be_or_profit = bool(
        (is_buy and sl_f >= entry_f and entry_f > 0)
        or (not is_buy and 0 < sl_f <= entry_f)
    )

    fav_move_pts = (exec_exit_f - entry_f) if is_buy else (entry_f - exec_exit_f)
    current_r = round(fav_move_pts / init_risk, 3) if init_risk > 1e-9 else 0.0

    progress_tp_pct: float | None = None
    if tp_f > 0:
        tp_span = (tp_f - entry_f) if is_buy else (entry_f - tp_f)
        if tp_span > 1e-9:
            progress_tp_pct = round((fav_move_pts / tp_span) * 100.0, 2)

    dist_sl_pts: float | None = None
    dist_sl_atr: float | None = None
    if sl_f > 0:
        dist_sl_pts = round((exec_exit_f - sl_f) if is_buy else (sl_f - exec_exit_f), 6)
        dist_sl_atr = round(dist_sl_pts / eff_atr, 3)

    dist_tp_pts: float | None = None
    dist_tp_atr: float | None = None
    if tp_f > 0:
        dist_tp_pts = round((tp_f - exec_exit_f) if is_buy else (exec_exit_f - tp_f), 6)
        dist_tp_atr = round(dist_tp_pts / eff_atr, 3)

    holding_mins = round(max(0.0, (as_of_ts - opened_ts).total_seconds() / 60.0), 1)
    ltf_delta = _resolve_tf_delta(ltf_tf)
    if not ltf_closed.empty and "_close_utc" in ltf_closed.columns:
        holding_ltf_bars = int((ltf_closed["_close_utc"] > opened_ts).sum())
    elif ltf_delta is not None and ltf_delta.total_seconds() > 0:
        holding_ltf_bars = int(max(0.0, (as_of_ts - opened_ts).total_seconds()) // ltf_delta.total_seconds())
    else:
        holding_ltf_bars = 0

    ltf_elapsed_ratio: float | None = None
    if not ltf_closed.empty and ltf_delta is not None and ltf_delta.total_seconds() > 0:
        last_ltf_close = pd.Timestamp(ltf_closed.iloc[-1]["_close_utc"])
        elapsed_s = max(0.0, (as_of_ts - last_ltf_close).total_seconds())
        ltf_elapsed_ratio = round(min(1.0, elapsed_s / ltf_delta.total_seconds()), 3)

    spread_atr_pct = round((spread_f / ltf_atr_f) * 100.0, 2) if ltf_atr_f > 0 else None
    if spread_atr_pct is not None and spread_atr_pct > 45.0 and "spread_ok" not in (gates or {}):
        eff_gates["spread_ok"] = False

    poi_zones = _collect_poi_zones(
        mtf_closed,
        ltf_closed,
        mtf_tf,
        ltf_tf,
        mid_f,
        ltf_atr_f,
    )
    liquidity = _collect_liquidity_context(
        symbol,
        htf_closed,
        mtf_closed,
        ltf_closed,
        mid_f,
        ltf_atr_f,
        as_of_ts=as_of_ts,
    )
    excursion = _compute_post_entry_excursion(
        side=norm_side,
        entry_price=entry_f,
        executable_exit_price=exec_exit_f,
        initial_risk_points=init_risk,
        opened_ts=opened_ts,
        ltf_closed=ltf_closed,
        micro_closed=micro_closed,
    )
    opposing_wall = _detect_opposing_wall_ahead(
        side=norm_side,
        executable_exit_price=exec_exit_f,
        take_profit=tp_f,
        ltf_atr=ltf_atr_f,
        poi_zones=poi_zones,
        liquidity=liquidity,
    )
    same_sym_exposure, sibling_items = _summarize_sibling_open_positions(
        position_id=str(position_id),
        flow_id=str(flow_id or "MANUAL"),
        mode=norm_mode,
        side=norm_side,
        ltf_tf=ltf_tf,
        bid=bid_f,
        ask=ask_f,
        ltf_atr=ltf_atr_f,
        sibling_open_positions=sibling_open_positions,
    )

    lc_raw = lifecycle_state if isinstance(lifecycle_state, dict) else {}
    lc_clean = {
        "partial_tp_done": bool(lc_raw.get("partial_tp_done", False)),
        "tp_extensions": int(lc_raw.get("tp_extensions", 0) or 0),
        "defensive_locked": bool(lc_raw.get("defensive_locked", False)),
    }

    return {
        "review_id": str(review_id),
        "mode": norm_mode,
        "as_of": as_of_ts.isoformat(),
        "symbol": str(symbol),
        "market_type": _infer_market_type(symbol),
        "current_price": {
            "bid": bid_f,
            "ask": ask_f,
            "mid": mid_f,
            "executable_exit_price": round(exec_exit_f, 6),
            "spread": round(spread_f, 6),
            "round_trip_cost": round(cost_f, 6),
        },
        "position_context": {
            "position_id": str(position_id),
            "flow_id": str(flow_id or "MANUAL"),
            "origin": str(origin or "manual"),
            "strategy_kind": str(strategy_kind or ""),
            "side": norm_side,
            "volume": round(vol_f, 4),
            "entry_price": round(entry_f, 6),
            "current_stop_loss": round(sl_f, 6),
            "current_take_profit": round(tp_f, 6),
            "opened_at": opened_ts.isoformat(),
            "holding_minutes": holding_mins,
            "holding_ltf_bars": holding_ltf_bars,
            "initial_risk_points": round(init_risk, 6),
            "sl_is_at_be_or_profit": sl_at_be_or_profit,
            "lifecycle_state": lc_clean,
            "unrealized_pnl": round(float(unrealized_pnl), 2) if unrealized_pnl is not None and math.isfinite(float(unrealized_pnl)) else None,
            "current_r": current_r,
            "progress_to_tp_pct": progress_tp_pct,
            "distance_to_sl_points": dist_sl_pts,
            "distance_to_sl_atr": dist_sl_atr,
            "distance_to_tp_points": dist_tp_pts,
            "distance_to_tp_atr": dist_tp_atr,
            "post_entry_excursion": excursion,
            "opposing_wall_ahead": opposing_wall,
            "same_symbol_exposure": same_sym_exposure,
            "sibling_open_positions_same_symbol": sibling_items,
        },
        "timeframes": tfs_dict,
        "market_context": _collect_market_context(
            htf_closed,
            mtf_closed,
            ltf_closed,
            htf_tf,
            mtf_tf,
            ltf_tf,
        ),
        "dealing_range": _collect_dealing_range_and_regime(
            symbol,
            htf_closed,
            mtf_closed,
            mid_f,
            as_of_ts,
        ),
        "poi_zones": poi_zones,
        "liquidity": liquidity,
        "session_context": _collect_session_context(
            ltf_closed,
            micro_closed if not micro_closed.empty else None,
            as_of_ts,
        ),
        "intermarket": _collect_intermarket_context(
            symbol,
            as_of_ts,
            mtf_closed if not mtf_closed.empty else ltf_closed,
            mtf_tf if not mtf_closed.empty else ltf_tf,
            peer_frames,
        ),
        "volume_type": "tick",
        "positioning": _collect_positioning_context(
            symbol,
            as_of_ts,
            enable_external=bool(enable_external_positioning),
            data_dir=data_dir,
        ),
        "news": _collect_causal_news(symbol, as_of_ts),
        "macro_schedule": _collect_macro_schedule(symbol, as_of_ts),
        "execution_context": {
            "spread": round(spread_f, 6),
            "spread_to_ltf_atr_pct": spread_atr_pct,
            "ltf_bar_elapsed_ratio": ltf_elapsed_ratio,
        },
        "gates": eff_gates,
        "min_close_score": max(0, min(100, int(min_close_score))),
        "notes": str(notes or ""),
    }


def run_position_close_review_with_agy(
    close_payload: dict[str, Any],
    *,
    prompt_path: Path | None = None,
    model: str = DEFAULT_BOSS_MODEL,
    effort: str | None = DEFAULT_BOSS_EFFORT,
    timeout_seconds: int = DEFAULT_BOSS_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    p_path = prompt_path or DEFAULT_CLOSE_PROMPT_PATH
    if not p_path.exists():
        raise FileNotFoundError(f"Không tìm thấy prompt file đánh giá đóng lệnh: {p_path}")

    agy_bin = shutil.which("agy") or shutil.which("agy.cmd") or shutil.which("agy.exe")
    if not agy_bin:
        raise ValueError("Không tìm thấy lệnh 'agy' trong PATH.")

    system_prompt = p_path.read_text(encoding="utf-8")
    user_json = json.dumps(close_payload, ensure_ascii=False)
    prompt_text = (
        f"{system_prompt}\n\n"
        f"### INPUT JSON (Mục 2)\n```json\n{user_json}\n```\n\n"
        "Trả về duy nhất một JSON hợp lệ theo Mục 7, không thêm chữ bên ngoài."
    )
    stdin_payload = (
        json.dumps(
            {
                "event": "user",
                "message": {"role": "user", "content": prompt_text},
            },
            ensure_ascii=False,
        )
        + "\n"
    )

    eff_timeout = max(30, int(timeout_seconds))
    cmd = [
        agy_bin,
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--print-timeout",
        f"{eff_timeout}s",
    ]
    model_name = (model or "").strip()
    if model_name:
        cmd.extend(["--model", model_name])
    eff_effort = _normalize_boss_effort(effort, default="") if effort is not None else ""
    if eff_effort:
        cmd.extend(["--effort", eff_effort])

    try:
        with tempfile.TemporaryDirectory(prefix="close_agy_") as isolated_cwd:
            proc = subprocess.run(
                cmd,
                input=stdin_payload,
                capture_output=True,
                text=True,
                encoding="utf-8",
                timeout=eff_timeout + SUBPROCESS_TIMEOUT_GRACE_SECONDS,
                cwd=isolated_cwd,
            )
    except FileNotFoundError as exc:
        raise ValueError("Không tìm thấy lệnh 'agy' trong PATH.") from exc
    except subprocess.TimeoutExpired as exc:
        raise ValueError(f"Lệnh 'agy' chạy quá thời gian (timeout {eff_timeout}s).") from exc
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip()
        raise ValueError(f"agy lỗi (exit {proc.returncode}): {err[:400]}")

    raw_out = proc.stdout or ""
    stream_response = _extract_stream_json_response(raw_out)
    return _extract_close_review_json(stream_response if stream_response is not None else raw_out)


def pre_llm_close_payload_failures(payload: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    pos = payload.get("position_context")
    if not isinstance(pos, dict) or not str(pos.get("position_id") or "").strip():
        failures.append("MISSING_POSITION_CONTEXT")
    else:
        try:
            ep = float(pos.get("entry_price") or 0.0)
            if not math.isfinite(ep) or ep <= 0.0:
                failures.append("INVALID_ENTRY_PRICE")
        except (TypeError, ValueError):
            failures.append("INVALID_ENTRY_PRICE")

    cur = payload.get("current_price")
    if not isinstance(cur, dict):
        failures.append("INVALID_CURRENT_PRICE")
    else:
        try:
            bid_v = float(cur.get("bid") or 0.0)
            ask_v = float(cur.get("ask") or 0.0)
            if not (math.isfinite(bid_v) and math.isfinite(ask_v) and bid_v > 0.0 and ask_v >= bid_v):
                failures.append("INVALID_CURRENT_PRICE")
        except (TypeError, ValueError):
            failures.append("INVALID_CURRENT_PRICE")

    tfs = payload.get("timeframes")
    if not isinstance(tfs, dict):
        failures.append("MISSING_TIMEFRAMES")
    else:
        for slot in ("htf", "mtf", "ltf"):
            blk = tfs.get(slot)
            candles = blk.get("candles") if isinstance(blk, dict) else None
            if not isinstance(candles, list) or len(candles) == 0:
                failures.append(f"MISSING_{slot.upper()}_CANDLES")

    return failures


def should_execute_position_close(
    review: dict[str, Any],
    min_close_score: int = DEFAULT_MIN_CLOSE_SCORE,
) -> tuple[bool, str]:
    if not isinstance(review, dict):
        return False, "invalid_review_payload"
    decision = str(review.get("decision") or "").strip().upper()
    if decision != "CLOSE_NOW":
        return False, f"decision={decision or 'UNKNOWN'}"
    score_raw = review.get("close_confidence_score")
    if isinstance(score_raw, bool):
        return False, "invalid_close_confidence_score"
    try:
        score = float(score_raw)
    except (TypeError, ValueError):
        return False, "invalid_close_confidence_score"
    if not math.isfinite(score):
        return False, "invalid_close_confidence_score"
    if score < float(min_close_score):
        return False, f"score {score} < min_close_score {min_close_score}"
    gate_failures = review.get("gate_failures")
    if isinstance(gate_failures, list) and len(gate_failures) > 0:
        return False, f"gate_failures={gate_failures}"
    la = review.get("lookahead_check")
    if isinstance(la, dict) and bool(la.get("future_data_found")):
        return False, "future_data_found"
    return True, "ok"


def extract_close_reason_summary(review: dict[str, Any]) -> tuple[str, str, float | None]:
    if not isinstance(review, dict):
        return "AI khuyến nghị đóng lệnh (PROFIT_PROTECTION).", "PROFIT_PROTECTION", None
    raw_code = str(review.get("close_reason_code") or "").strip().upper()
    code = raw_code if raw_code in VALID_CLOSE_REASON_CODES else "PROFIT_PROTECTION"
    score_val: float | None = None
    score_raw = review.get("close_confidence_score")
    if not isinstance(score_raw, bool) and score_raw is not None:
        try:
            sc = float(score_raw)
            if math.isfinite(sc):
                score_val = round(sc, 1)
        except (TypeError, ValueError):
            score_val = None

    raw_note = str(review.get("close_reason") or "").strip()
    if not raw_note:
        diag = review.get("position_diagnosis")
        if isinstance(diag, dict) and diag.get("giveback_assessment"):
            raw_note = str(diag.get("giveback_assessment") or "").strip()
    if not raw_note:
        raw_note = f"AI khuyến nghị đóng lệnh ({code})."
    return raw_note[:500], code, score_val

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import html
import inspect
import json
import logging
import math
import os
from pathlib import Path
import queue
import re
import shutil
import subprocess
import tempfile
import threading
import time
from typing import Any
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from .config import Settings
from .configs import FLOW_PAPER_INITIAL_BALANCE, MAX_QUOTE_AGE_SECONDS
from .indicators import atr, wilder_rsi
from .smc_strategy import (
    analyze_market_context,
    confirmed_swings,
    determine_structure_bias,
    find_bpr_fvgs,
    find_institutional_pois,
    find_liquidity_pools,
    find_unicorn_zones,
)

logger = logging.getLogger(__name__)

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_PROMPT_PATH = ROOT_DIR / "prompts" / "AI_Signal_Review.md"
DEFAULT_BOSS_MODEL = "gemini-4-neon"
DEFAULT_BOSS_EFFORT = "medium"
ALLOWED_BOSS_EFFORTS = frozenset({"low", "medium", "high", "xhigh"})
DEFAULT_BOSS_TIMEOUT_SECONDS = 240
SUBPROCESS_TIMEOUT_GRACE_SECONDS = 15


def _normalize_boss_effort(value: Any, *, default: str = DEFAULT_BOSS_EFFORT) -> str:
    if value is None:
        return default
    raw = str(value).strip().lower()
    if raw in ("", "default", "none"):
        return ""
    if raw in ALLOWED_BOSS_EFFORTS:
        return raw
    return default

_FX_CURRENCIES = {"EUR", "GBP", "AUD", "NZD", "USD", "CAD", "CHF", "JPY"}
_TF_DELTAS: dict[str, pd.Timedelta] = {
    "1m": pd.Timedelta(minutes=1),
    "1min": pd.Timedelta(minutes=1),
    "2m": pd.Timedelta(minutes=2),
    "2min": pd.Timedelta(minutes=2),
    "3m": pd.Timedelta(minutes=3),
    "3min": pd.Timedelta(minutes=3),
    "4m": pd.Timedelta(minutes=4),
    "4min": pd.Timedelta(minutes=4),
    "5m": pd.Timedelta(minutes=5),
    "5min": pd.Timedelta(minutes=5),
    "6m": pd.Timedelta(minutes=6),
    "6min": pd.Timedelta(minutes=6),
    "9m": pd.Timedelta(minutes=9),
    "9min": pd.Timedelta(minutes=9),
    "10m": pd.Timedelta(minutes=10),
    "10min": pd.Timedelta(minutes=10),
    "12m": pd.Timedelta(minutes=12),
    "12min": pd.Timedelta(minutes=12),
    "15m": pd.Timedelta(minutes=15),
    "15min": pd.Timedelta(minutes=15),
    "20m": pd.Timedelta(minutes=20),
    "20min": pd.Timedelta(minutes=20),
    "30m": pd.Timedelta(minutes=30),
    "30min": pd.Timedelta(minutes=30),
    "45m": pd.Timedelta(minutes=45),
    "45min": pd.Timedelta(minutes=45),
    "1h": pd.Timedelta(hours=1),
    "2h": pd.Timedelta(hours=2),
    "3h": pd.Timedelta(hours=3),
    "4h": pd.Timedelta(hours=4),
    "6h": pd.Timedelta(hours=6),
    "8h": pd.Timedelta(hours=8),
    "12h": pd.Timedelta(hours=12),
    "1d": pd.Timedelta(days=1),
    "1w": pd.Timedelta(weeks=1),
    "1M": pd.Timedelta(days=30),
    "1mo": pd.Timedelta(days=30),
    "mn1": pd.Timedelta(days=30),
}


def _resolve_tf_delta(tf: str) -> pd.Timedelta | None:
    raw = (tf or "").strip()
    if not raw:
        return None
    if raw in _TF_DELTAS:
        return _TF_DELTAS[raw]
    if raw.endswith("M") and raw[:-1].isdigit():
        months = int(raw[:-1])
        return pd.Timedelta(days=30 * months) if months > 0 else None
    low = raw.lower()
    if low in _TF_DELTAS:
        return _TF_DELTAS[low]
    if low.endswith("min") and low[:-3].isdigit():
        mins = int(low[:-3])
        return pd.Timedelta(minutes=mins) if mins > 0 else None
    if low.endswith("m") and low[:-1].isdigit():
        mins = int(low[:-1])
        return pd.Timedelta(minutes=mins) if mins > 0 else None
    if low.endswith("h") and low[:-1].isdigit():
        hrs = int(low[:-1])
        return pd.Timedelta(hours=hrs) if hrs > 0 else None
    if low.endswith("d") and low[:-1].isdigit():
        days = int(low[:-1])
        return pd.Timedelta(days=days) if days > 0 else None
    if low.endswith("w") and low[:-1].isdigit():
        wks = int(low[:-1])
        return pd.Timedelta(weeks=wks) if wks > 0 else None
    return None


def _infer_market_type(symbol: str) -> str:
    clean = re.sub(r"[^A-Za-z]", "", (symbol or "").upper())
    if len(clean) >= 6 and clean[:3] in _FX_CURRENCIES and clean[3:6] in _FX_CURRENCIES:
        return "forex"
    return "cfd"


def _to_utc_timestamp(value: Any) -> pd.Timestamp:
    if isinstance(value, pd.Timestamp):
        ts = value
    elif isinstance(value, datetime):
        ts = pd.Timestamp(value)
    elif isinstance(value, (int, float)):
        ts = pd.to_datetime(int(value), unit="ms", utc=True)
    elif isinstance(value, str) and value.strip():
        ts = pd.Timestamp(value.strip())
    else:
        ts = pd.Timestamp.now(tz="UTC")
    if ts.tzinfo is None:
        return ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def _filter_closed_df(
    frame: pd.DataFrame | None,
    tf: str,
    as_of_ts: pd.Timestamp,
) -> pd.DataFrame:
    if frame is None or frame.empty or "datetime" not in frame.columns:
        return pd.DataFrame()
    tf_delta = _resolve_tf_delta(tf)
    if tf_delta is None:
        return pd.DataFrame()
    df = frame.copy()
    dt_col = pd.to_datetime(df["datetime"], utc=True, errors="coerce")
    df = df[dt_col.notna()].copy()
    df["_open_utc"] = dt_col[dt_col.notna()]
    df["_close_utc"] = df["_open_utc"] + tf_delta
    return df[df["_close_utc"] <= as_of_ts].sort_values("_close_utc").reset_index(drop=True)


def _frame_matches_tf_step(closed_df: pd.DataFrame, tf_delta: pd.Timedelta | None) -> bool:
    if tf_delta is None or closed_df is None or len(closed_df) < 3 or "_open_utc" not in closed_df.columns:
        return True
    diffs = closed_df["_open_utc"].tail(20).diff().dropna()
    diffs = diffs[diffs > pd.Timedelta(0)]
    if diffs.empty:
        return True
    med = diffs.median()
    lo_bound = tf_delta * 0.5
    hi_bound = max(tf_delta * 4.0, pd.Timedelta(minutes=10)) if tf_delta < pd.Timedelta(days=1) else (tf_delta * 3.0)
    return bool(lo_bound <= med <= hi_bound)


def _is_frame_fresh(
    closed_df: pd.DataFrame,
    tf_delta: pd.Timedelta | None,
    as_of_ts: pd.Timestamp,
) -> bool:
    if tf_delta is None or closed_df is None or closed_df.empty or "_close_utc" not in closed_df.columns:
        return False
    last_close = pd.Timestamp(closed_df.iloc[-1]["_close_utc"])
    age = as_of_ts - last_close
    if age < pd.Timedelta(0):
        return False
    max_age = max(tf_delta * 5, pd.Timedelta(minutes=15)) if tf_delta < pd.Timedelta(days=1) else (tf_delta * 4)
    return bool(age <= max_age)


def _is_micro_frame_usable(
    closed_df: pd.DataFrame,
    tf_delta: pd.Timedelta | None,
    as_of_ts: pd.Timestamp,
) -> bool:
    if tf_delta is None or closed_df is None or closed_df.empty or "_close_utc" not in closed_df.columns:
        return False
    if not _frame_matches_tf_step(closed_df, tf_delta):
        return False
    last_close = pd.Timestamp(closed_df.iloc[-1]["_close_utc"])
    age = as_of_ts - last_close
    if age < pd.Timedelta(0):
        return False
    max_age = max(tf_delta * 10, pd.Timedelta(minutes=30))
    return bool(age <= max_age)


def _build_tf_snapshot(
    frame: pd.DataFrame | None,
    tf: str,
    as_of_ts: pd.Timestamp,
    *,
    max_candles: int = 60,
) -> dict[str, Any]:
    raw_tf = (tf or "").strip()
    tf_key = "1M" if raw_tf == "1M" else raw_tf.lower()
    df = _filter_closed_df(frame, raw_tf, as_of_ts)
    if df.empty:
        return {
            "tf": tf_key,
            "candles": [],
            "atr": 0.0,
            "rsi": 0.0,
            "swing_highs": [],
            "swing_lows": [],
        }

    atr_val = 0.0
    if len(df) >= 14:
        try:
            raw_atr = float(atr(df, period=14).iloc[-1])
            if math.isfinite(raw_atr):
                atr_val = round(raw_atr, 6)
        except Exception:
            atr_val = 0.0

    rsi_val = 0.0
    if len(df) >= 15 and "close" in df.columns:
        try:
            raw_rsi = float(wilder_rsi(df["close"].astype(float), period=14).iloc[-1])
            if math.isfinite(raw_rsi):
                rsi_val = round(raw_rsi, 2)
        except Exception:
            rsi_val = 0.0

    tail_df = df.tail(max(1, max_candles)).reset_index(drop=True)
    swings = confirmed_swings(tail_df, left=2, right=2)
    swing_highs = [
        {
            "time": tail_df.iloc[s.index]["_close_utc"].isoformat(),
            "price": round(float(s.price), 6),
        }
        for s in swings
        if s.kind == "high"
    ][-5:]
    swing_lows = [
        {
            "time": tail_df.iloc[s.index]["_close_utc"].isoformat(),
            "price": round(float(s.price), 6),
        }
        for s in swings
        if s.kind == "low"
    ][-5:]

    vol_col = "tick_volume" if "tick_volume" in tail_df.columns else ("volume" if "volume" in tail_df.columns else None)
    candles: list[list[Any]] = []
    for _, row in tail_df.iterrows():
        vol = float(row[vol_col]) if vol_col is not None and pd.notna(row[vol_col]) else 0.0
        candles.append(
            [
                row["_close_utc"].isoformat(),
                round(float(row["open"]), 6),
                round(float(row["high"]), 6),
                round(float(row["low"]), 6),
                round(float(row["close"]), 6),
                round(vol, 2),
            ]
        )

    return {
        "tf": tf_key,
        "candles": candles,
        "atr": atr_val,
        "rsi": rsi_val,
        "swing_highs": swing_highs,
        "swing_lows": swing_lows,
    }


def _collect_liquidity_context(
    symbol: str,
    htf_closed: pd.DataFrame,
    mtf_closed: pd.DataFrame,
    ltf_closed: pd.DataFrame,
    mid_price: float,
    ltf_atr: float,
    *,
    as_of_ts: pd.Timestamp | None = None,
) -> dict[str, Any]:
    ext_pools = []
    try:
        from . import liquidity_context

        raw_ext = liquidity_context.get_external_liquidity_pools(
            symbol,
            htf_frame=htf_closed if not htf_closed.empty else None,
        )
        if as_of_ts is not None:
            filtered_ext = []
            for ep in raw_ext:
                f_at = getattr(ep, "formed_at", None)
                if f_at is not None:
                    try:
                        if _to_utc_timestamp(f_at) >= as_of_ts:
                            continue
                    except Exception:
                        continue
                filtered_ext.append(ep)
            ext_pools = filtered_ext
        else:
            ext_pools = list(raw_ext)
    except Exception:
        ext_pools = []

    pools = []
    if len(ltf_closed) >= 10:
        try:
            pools = find_liquidity_pools(
                ltf_closed,
                setup_frame=mtf_closed if not mtf_closed.empty else None,
                macro_frame=htf_closed if not htf_closed.empty else None,
                external_pools=ext_pools or None,
            )
        except Exception:
            pools = list(ext_pools)
    else:
        pools = list(ext_pools)

    if not pools:
        return {"pools": [], "recent_reactions": []}

    eff_atr = ltf_atr if ltf_atr > 0 else max(1e-6, abs(mid_price) * 0.002)
    ranked = sorted(
        pools,
        key=lambda p: (
            0 if getattr(p, "tier", "internal") == "major" else 1,
            abs(float(p.price) - mid_price) / eff_atr,
            -float(getattr(p, "score", 0.0)),
        ),
    )
    selected = ranked[:12]

    pool_items: list[dict[str, Any]] = []
    for p in selected:
        p_price = float(p.price)
        pool_items.append(
            {
                "name": str(getattr(p, "name", "") or f"{p.kind}_{p_price:g}"),
                "kind": str(p.kind),
                "side": str(p.side),
                "tier": str(getattr(p, "tier", "internal")),
                "price": round(p_price, 6),
                "score": round(float(getattr(p, "score", 0.0)), 2),
                "source_tf": str(getattr(p, "source_tf", "")),
                "dist_atr": round(abs(p_price - mid_price) / eff_atr, 2),
            }
        )

    reactions: list[dict[str, Any]] = []
    if not ltf_closed.empty:
        recent = ltf_closed.tail(5).reset_index(drop=True)
        n_bars = len(recent)
        for idx in range(n_bars - 1, -1, -1):
            row = recent.iloc[idx]
            hi = float(row["high"])
            lo = float(row["low"])
            cl = float(row["close"])
            close_iso = row["_close_utc"].isoformat()
            bars_ago = (n_bars - 1) - idx
            for p in selected:
                p_price = float(p.price)
                p_name = str(getattr(p, "name", "") or f"{p.kind}_{p_price:g}")
                reaction_kind: str | None = None
                if p.side == "sell":
                    if hi > p_price and cl <= p_price:
                        reaction_kind = "sweep_reject"
                    elif cl > p_price:
                        reaction_kind = "body_break"
                    elif abs(hi - p_price) <= 0.5 * eff_atr:
                        reaction_kind = "near_touch"
                else:
                    if lo < p_price and cl >= p_price:
                        reaction_kind = "sweep_reject"
                    elif cl < p_price:
                        reaction_kind = "body_break"
                    elif abs(lo - p_price) <= 0.5 * eff_atr:
                        reaction_kind = "near_touch"
                if reaction_kind is not None:
                    reactions.append(
                        {
                            "pool_name": p_name,
                            "pool_side": str(p.side),
                            "pool_price": round(p_price, 6),
                            "reaction": reaction_kind,
                            "bar_close_time": close_iso,
                            "bars_ago": bars_ago,
                        }
                    )
                    if len(reactions) >= 12:
                        break
            if len(reactions) >= 12:
                break

    return {"pools": pool_items, "recent_reactions": reactions}


def _collect_market_context(
    htf_closed: pd.DataFrame,
    mtf_closed: pd.DataFrame,
    ltf_closed: pd.DataFrame,
    htf_tf: str,
    mtf_tf: str,
    ltf_tf: str,
) -> dict[str, Any]:
    bar_stats = _compute_bar_anatomy_and_rvol(ltf_closed)
    if htf_closed.empty or mtf_closed.empty or ltf_closed.empty:
        return {
            "phase": "UNKNOWN",
            "macro_bias": None,
            "setup_bias": None,
            "trigger_bias": None,
            "ema21_stretch_atr": 0.0,
            "has_exhaustion_div": False,
            "in_accumulation_box": False,
            "trend_origin": None,
            "accumulation_box": None,
            "ltf_rvol_20": bar_stats["rvol_20"],
            "ltf_last_bar_anatomy": bar_stats["last_bar"],
        }
    try:
        snap = analyze_market_context(
            ltf_closed,
            mtf_closed,
            htf_closed,
            trigger_tf=ltf_tf,
            setup_tf=mtf_tf,
            macro_tf=htf_tf,
        )
        orig = snap.origin
        origin_dict = {
            "bias": orig.bias,
            "origin_price": round(float(orig.origin_price), 6) if orig.origin_price is not None else None,
            "leg_count": int(orig.leg_count),
            "dist_from_origin_atr": round(float(orig.dist_from_origin_atr), 3),
            "origin_swept": bool(orig.origin_swept),
            "provisional": bool(orig.provisional),
        }
        lbox = snap.accumulation.largest_box
        box_dict = (
            {
                "tf": str(lbox.tf),
                "box_low": round(float(lbox.box_low), 6),
                "box_high": round(float(lbox.box_high), 6),
                "box_width_atr": round(float(lbox.box_width_atr), 3),
                "bar_count": int(lbox.bar_count),
                "status": str(lbox.status),
                "in_effect_window": bool(snap.accumulation.in_effect_window),
                "elapsed_since_breakout_mins": round(float(lbox.elapsed_since_breakout_mins), 1),
            }
            if lbox is not None
            else None
        )
        return {
            "phase": str(snap.phase),
            "macro_bias": snap.macro_bias,
            "setup_bias": snap.setup_bias,
            "trigger_bias": snap.trigger_bias,
            "ema21_stretch_atr": round(float(snap.ema21_stretch_atr), 3),
            "has_exhaustion_div": bool(snap.has_exhaustion_div),
            "in_accumulation_box": bool(snap.accumulation.price_inside_largest),
            "trend_origin": origin_dict,
            "accumulation_box": box_dict,
            "ltf_rvol_20": bar_stats["rvol_20"],
            "ltf_last_bar_anatomy": bar_stats["last_bar"],
        }
    except Exception:
        return {
            "phase": "UNKNOWN",
            "macro_bias": None,
            "setup_bias": None,
            "trigger_bias": None,
            "ema21_stretch_atr": 0.0,
            "has_exhaustion_div": False,
            "in_accumulation_box": False,
            "trend_origin": None,
            "accumulation_box": None,
            "ltf_rvol_20": bar_stats["rvol_20"],
            "ltf_last_bar_anatomy": bar_stats["last_bar"],
        }


_BINANCE_FUTURES_SYMBOL_MAP: dict[str, str] = {
    "BTCUSD": "BTCUSDT",
    "BTCUSDT": "BTCUSDT",
    "ETHUSD": "ETHUSDT",
    "ETHUSDT": "ETHUSDT",
    "SOLUSD": "SOLUSDT",
    "SOLUSDT": "SOLUSDT",
    "BNBUSD": "BNBUSDT",
    "BNBUSDT": "BNBUSDT",
}
_BINANCE_POS_CACHE: dict[tuple[str, int], tuple[float, dict[str, Any]]] = {}
_BINANCE_POS_LOCK = threading.Lock()

_CFTC_COT_CONTRACT_FILTERS: dict[str, tuple[str, str]] = {
    "XAU": ("GOLD", "COMMODITY EXCHANGE INC."),
    "XAG": ("SILVER", "COMMODITY EXCHANGE INC."),
    "USOIL": ("CRUDE OIL, LIGHT SWEET", "NEW YORK MERCANTILE EXCHANGE"),
    "UKOIL": ("CRUDE OIL, LIGHT SWEET", "NEW YORK MERCANTILE EXCHANGE"),
    "EUR": ("EURO FX", "CHICAGO MERCANTILE EXCHANGE"),
    "GBP": ("BRITISH POUND", "CHICAGO MERCANTILE EXCHANGE"),
    "JPY": ("JAPANESE YEN", "CHICAGO MERCANTILE EXCHANGE"),
    "AUD": ("AUSTRALIAN DOLLAR", "CHICAGO MERCANTILE EXCHANGE"),
    "CAD": ("CANADIAN DOLLAR", "CHICAGO MERCANTILE EXCHANGE"),
    "CHF": ("SWISS FRANC", "CHICAGO MERCANTILE EXCHANGE"),
    "BTC": ("BITCOIN", "CHICAGO MERCANTILE EXCHANGE"),
}

_INTERMARKET_SMT_PEERS: dict[str, tuple[tuple[str, int], ...]] = {
    "EURUSD": (("GBPUSDc", 1), ("XAUUSDc", 1), ("DXY", -1), ("USDX", -1)),
    "GBPUSD": (("EURUSDc", 1), ("XAUUSDc", 1), ("DXY", -1), ("USDX", -1)),
    "XAUUSD": (("EURUSDc", 1), ("GBPUSDc", 1), ("DXY", -1), ("USDX", -1)),
    "BTCUSD": (("ETHUSDc", 1), ("USTECc", 1), ("US500c", 1)),
    "USTEC": (("US500c", 1), ("NAS100c", 1)),
    "NAS100": (("US500c", 1), ("USTECc", 1)),
    "US500": (("USTECc", 1), ("NAS100c", 1)),
}


def resolve_micro_tf(ltf_tf: str) -> str | None:
    delta = _resolve_tf_delta(ltf_tf)
    if delta is None:
        return None
    mins = delta.total_seconds() / 60.0
    if mins <= 1.0:
        return None
    if mins <= 12.0:
        return "1m"
    if mins <= 45.0:
        return "5m"
    return "15m"


def _normalize_symbol_stem(symbol: str) -> str:
    s = re.sub(r"[^A-Za-z0-9]", "", (symbol or "").strip())
    if len(s) >= 7 and s.endswith(("c", "C", "m", "M")):
        s = s[:-1]
    return s.upper()


def _compute_bar_anatomy_and_rvol(closed_df: pd.DataFrame) -> dict[str, Any]:
    if closed_df is None or closed_df.empty:
        return {"rvol_20": None, "last_bar": None}
    vol_col = (
        "tick_volume"
        if "tick_volume" in closed_df.columns
        else ("volume" if "volume" in closed_df.columns else None)
    )
    rvol_val: float | None = None
    if vol_col is not None and len(closed_df) >= 5:
        vols = pd.to_numeric(closed_df[vol_col].tail(21), errors="coerce").dropna().to_numpy(dtype=float)
        if vols.size >= 4 and vols[-1] > 0:
            hist = vols[:-1]
            pos_hist = hist[hist > 0]
            if pos_hist.size >= 3:
                med = float(np.median(pos_hist))
                if med > 0:
                    rvol_val = round(float(vols[-1]) / med, 2)

    last = closed_df.iloc[-1]
    try:
        o = float(last["open"])
        h = float(last["high"])
        lo = float(last["low"])
        c = float(last["close"])
    except Exception:
        return {"rvol_20": rvol_val, "last_bar": None}
    if not (math.isfinite(o) and math.isfinite(h) and math.isfinite(lo) and math.isfinite(c)):
        return {"rvol_20": rvol_val, "last_bar": None}
    span = max(h - lo, 1e-9)
    direction = "bullish" if c > o else ("bearish" if c < o else "doji")
    return {
        "rvol_20": rvol_val,
        "last_bar": {
            "direction": direction,
            "body_to_range_ratio": round(abs(c - o) / span, 3),
            "upper_wick_ratio": round((h - max(o, c)) / span, 3),
            "lower_wick_ratio": round((min(o, c) - lo) / span, 3),
            "close_position_in_range": round((c - lo) / span, 3),
        },
    }


def _detect_micro_structure(micro_closed: pd.DataFrame) -> dict[str, Any]:
    if micro_closed is None or micro_closed.empty:
        return {
            "bias": None,
            "last_body_break": None,
            "broken_level": None,
            "bars_ago": None,
            "rvol_20": None,
            "last_bar": None,
        }
    stats = _compute_bar_anatomy_and_rvol(micro_closed)
    tail = micro_closed.tail(45).reset_index(drop=True)
    m_bias = determine_structure_bias(tail, left=2) if len(tail) >= 10 else None
    swings = confirmed_swings(tail, left=2, right=2)
    closes = tail["close"].to_numpy(dtype=float)
    n = len(tail)
    last_break_kind: str | None = None
    broken_lvl: float | None = None
    break_idx = -1

    high_swings = [s for s in swings if s.kind == "high"]
    low_swings = [s for s in swings if s.kind == "low"]
    if high_swings:
        sh = high_swings[-1]
        after_c = closes[sh.index + 1 :]
        hits = np.flatnonzero(after_c > sh.price)
        if hits.size > 0:
            b_i = sh.index + 1 + int(hits[-1])
            if (n - 1 - b_i) <= 8:
                break_idx = b_i
                last_break_kind = "bullish_bos_choch"
                broken_lvl = round(float(sh.price), 6)
    if low_swings:
        sl = low_swings[-1]
        after_c = closes[sl.index + 1 :]
        hits = np.flatnonzero(after_c < sl.price)
        if hits.size > 0:
            b_i = sl.index + 1 + int(hits[-1])
            if (n - 1 - b_i) <= 8 and b_i > break_idx:
                break_idx = b_i
                last_break_kind = "bearish_bos_choch"
                broken_lvl = round(float(sl.price), 6)

    return {
        "bias": m_bias,
        "last_body_break": last_break_kind,
        "broken_level": broken_lvl,
        "bars_ago": int(n - 1 - break_idx) if break_idx >= 0 else None,
        "rvol_20": stats["rvol_20"],
        "last_bar": stats["last_bar"],
    }


def _zone_is_unbroken(closed_df: pd.DataFrame, side: str, lower: float, upper: float, formed_at: Any) -> bool:
    if closed_df.empty or "datetime" not in closed_df.columns:
        return True
    try:
        f_ts = _to_utc_timestamp(formed_at)
    except Exception:
        return True
    dt_series = pd.to_datetime(closed_df["datetime"], utc=True, errors="coerce")
    after_df = closed_df[dt_series > f_ts]
    if after_df.empty:
        return True
    closes = after_df["close"].to_numpy(dtype=float)
    if side == "buy":
        return not bool((closes < lower).any())
    return not bool((closes > upper).any())


def _collect_poi_zones(
    mtf_closed: pd.DataFrame,
    ltf_closed: pd.DataFrame,
    mtf_tf: str,
    ltf_tf: str,
    mid_price: float,
    ltf_atr: float,
) -> list[dict[str, Any]]:
    eff_atr = ltf_atr if ltf_atr > 0 else max(1e-6, abs(mid_price) * 0.002)
    mtf_lbl = "1M" if mtf_tf.strip() == "1M" else mtf_tf.strip().lower()
    ltf_lbl = "1M" if ltf_tf.strip() == "1M" else ltf_tf.strip().lower()

    by_side: dict[str, list[dict[str, Any]]] = {"buy": [], "sell": []}
    seen_keys: set[tuple[str, str, str, float, float]] = set()

    for tf_lbl, df in ((mtf_lbl, mtf_closed), (ltf_lbl, ltf_closed)):
        if df is None or len(df) < 12:
            continue
        dr_win = df.tail(45)
        dr_hi = float(dr_win["high"].max())
        dr_lo = float(dr_win["low"].min())
        dr_span = max(dr_hi - dr_lo, 1e-9)

        for side in ("buy", "sell"):
            try:
                inst_pois = find_institutional_pois(
                    df,
                    side,
                    left=2,
                    strong_ob_only=False,
                    composite_poi=True,
                    max_prior_touches=3,
                    reject_deep_mitigated=False,
                )
            except Exception:
                inst_pois = []

            for ep in inst_pois:
                z = ep.zone
                z_lo = round(float(z.lower), 6)
                z_hi = round(float(z.upper), 6)
                if z_hi < z_lo:
                    continue
                dedup_k = (tf_lbl, side, str(z.kind), round(z_lo, 4), round(z_hi, 4))
                if dedup_k in seen_keys:
                    continue
                seen_keys.add(dedup_k)
                in_z = bool(z_lo <= mid_price <= z_hi)
                dist = 0.0 if in_z else min(abs(mid_price - z_lo), abs(mid_price - z_hi)) / eff_atr
                if dist > 8.0:
                    continue
                if side == "buy" and z_lo > mid_price + 1.5 * eff_atr:
                    continue
                if side == "sell" and z_hi < mid_price - 1.5 * eff_atr:
                    continue
                dr_zone = "discount" if ep.dr_pos <= 0.45 else ("premium" if ep.dr_pos >= 0.55 else "equilibrium")
                by_side[side].append(
                    {
                        "tf": tf_lbl,
                        "side": side,
                        "kind": str(z.kind),
                        "lower": z_lo,
                        "upper": z_hi,
                        "ce_midpoint": round(0.5 * (z_lo + z_hi), 6),
                        "width_atr": round((z_hi - z_lo) / eff_atr, 2),
                        "in_zone": in_z,
                        "dist_atr": round(dist, 2),
                        "dr_zone": dr_zone,
                        "has_ob_fvg_overlap": bool(ep.has_ob_fvg_overlap),
                        "has_imbalance_or_disp": bool(ep.has_imbalance_or_disp),
                        "prior_touches": int(ep.prior_touches),
                        "deep_mitigated": bool(ep.deep_mitigated),
                    }
                )

            extra_zones = []
            try:
                extra_zones.extend(find_unicorn_zones(df.tail(65).reset_index(drop=True), side, left=2))
            except Exception:
                pass
            try:
                extra_zones.extend(find_bpr_fvgs(df.tail(65).reset_index(drop=True), side))
            except Exception:
                pass
            for ez in extra_zones[-4:]:
                z_lo = round(float(ez.lower), 6)
                z_hi = round(float(ez.upper), 6)
                if z_hi < z_lo or not _zone_is_unbroken(df, side, z_lo, z_hi, ez.formed_at):
                    continue
                dedup_k = (tf_lbl, side, str(ez.kind), round(z_lo, 4), round(z_hi, 4))
                if dedup_k in seen_keys:
                    continue
                seen_keys.add(dedup_k)
                in_z = bool(z_lo <= mid_price <= z_hi)
                dist = 0.0 if in_z else min(abs(mid_price - z_lo), abs(mid_price - z_hi)) / eff_atr
                if dist > 8.0:
                    continue
                if side == "buy" and z_lo > mid_price + 1.5 * eff_atr:
                    continue
                if side == "sell" and z_hi < mid_price - 1.5 * eff_atr:
                    continue
                edge = z_hi if side == "buy" else z_lo
                dr_pos = (edge - dr_lo) / dr_span
                dr_zone = "discount" if dr_pos <= 0.45 else ("premium" if dr_pos >= 0.55 else "equilibrium")
                by_side[side].append(
                    {
                        "tf": tf_lbl,
                        "side": side,
                        "kind": str(ez.kind),
                        "lower": z_lo,
                        "upper": z_hi,
                        "ce_midpoint": round(0.5 * (z_lo + z_hi), 6),
                        "width_atr": round((z_hi - z_lo) / eff_atr, 2),
                        "in_zone": in_z,
                        "dist_atr": round(dist, 2),
                        "dr_zone": dr_zone,
                        "has_ob_fvg_overlap": True,
                        "has_imbalance_or_disp": True,
                        "prior_touches": 0,
                        "deep_mitigated": False,
                    }
                )

    ranked_out: list[dict[str, Any]] = []
    for side in ("buy", "sell"):
        items = sorted(
            by_side[side],
            key=lambda x: (
                0 if x["in_zone"] else 1,
                float(x["dist_atr"]),
                0 if x["tf"] == mtf_lbl else 1,
                0 if x["has_ob_fvg_overlap"] else 1,
                int(x["prior_touches"]),
            ),
        )
        ranked_out.extend(items[:4])
    ranked_out.sort(key=lambda x: (0 if x["in_zone"] else 1, float(x["dist_atr"])))
    return ranked_out


def _collect_dealing_range_and_regime(
    symbol: str,
    htf_closed: pd.DataFrame,
    mtf_closed: pd.DataFrame,
    mid_price: float,
    as_of_ts: pd.Timestamp,
) -> dict[str, Any]:
    ref_df = htf_closed if not htf_closed.empty else mtf_closed
    dr_info: dict[str, Any] = {
        "high": None,
        "low": None,
        "equilibrium": None,
        "position_pct": None,
        "price_zone": "unknown",
        "avoid_zones": [],
        "regime_volatility": {
            "volatility_state": "normal",
            "atr_current": None,
            "atr_median": None,
            "atr_p85": None,
            "regime_scale": 1.0,
        },
    }
    if ref_df is not None and not ref_df.empty:
        win = ref_df.tail(45)
        hi = float(win["high"].max())
        lo = float(win["low"].min())
        if math.isfinite(hi) and math.isfinite(lo) and hi > lo:
            eq = 0.5 * (hi + lo)
            pos_pct = max(0.0, min(1.0, (mid_price - lo) / (hi - lo)))
            p_zone = "discount" if pos_pct <= 0.45 else ("premium" if pos_pct >= 0.55 else "equilibrium")
            dr_info["high"] = round(hi, 6)
            dr_info["low"] = round(lo, 6)
            dr_info["equilibrium"] = round(eq, 6)
            dr_info["position_pct"] = round(pos_pct, 3)
            dr_info["price_zone"] = p_zone

    vol_df = mtf_closed if (mtf_closed is not None and len(mtf_closed) >= 20) else htf_closed
    if vol_df is not None and len(vol_df) >= 20:
        try:
            atr_arr = atr(vol_df, period=14).dropna().to_numpy(dtype=float)
            atr_arr = atr_arr[np.isfinite(atr_arr) & (atr_arr > 0)]
            if atr_arr.size >= 5:
                cur_a = float(atr_arr[-1])
                med_a = float(np.median(atr_arr))
                p85_a = float(np.percentile(atr_arr, 85))
                scale = round(cur_a / med_a, 3) if med_a > 0 else 1.0
                v_state = "elevated" if cur_a >= p85_a else ("compressed" if cur_a <= 0.75 * med_a else "normal")
                dr_info["regime_volatility"] = {
                    "volatility_state": v_state,
                    "atr_current": round(cur_a, 6),
                    "atr_median": round(med_a, 6),
                    "atr_p85": round(p85_a, 6),
                    "regime_scale": scale,
                }
        except Exception:
            pass

    try:
        from . import liquidity_context

        lmap = liquidity_context.load_liquidity_map()
        if isinstance(lmap, dict):
            gen_raw = lmap.get("updated_at") or lmap.get("generated_at")
            pit_ok = False
            if gen_raw:
                try:
                    pit_ok = _to_utc_timestamp(gen_raw) <= as_of_ts
                except Exception:
                    pit_ok = False
            if pit_ok:
                syms = lmap.get("symbols")
                if isinstance(syms, dict):
                    sym_up = (symbol or "").strip().upper()
                    sym_entry = next(
                        (v for k, v in syms.items() if k.strip().upper() == sym_up and isinstance(v, dict)),
                        None,
                    )
                    if sym_entry is not None:
                        av = sym_entry.get("avoid_zones")
                        if isinstance(av, list):
                            dr_info["avoid_zones"] = [
                                {
                                    "lower": round(float(z["lower"]), 6),
                                    "upper": round(float(z["upper"]), 6),
                                    "reason": str(z.get("reason") or ""),
                                }
                                for z in av[:4]
                                if isinstance(z, dict) and z.get("lower") is not None and z.get("upper") is not None
                            ]
                        rv = sym_entry.get("regime_volatility")
                        if isinstance(rv, dict) and rv.get("regime_scale") is not None:
                            dr_info["regime_volatility"]["regime_scale"] = round(float(rv["regime_scale"]), 3)
    except Exception:
        pass

    return dr_info


def _collect_session_context(
    ltf_closed: pd.DataFrame,
    micro_closed: pd.DataFrame | None,
    as_of_ts: pd.Timestamp,
) -> dict[str, Any]:
    hr = as_of_ts.hour + as_of_ts.minute / 60.0
    if hr < 7.0:
        session_name = "ASIA_RANGE"
    elif hr < 10.0:
        session_name = "LONDON_KILLZONE"
    elif hr < 12.0:
        session_name = "LONDON_MIDDAY"
    elif hr < 16.0:
        session_name = "NY_OPEN_KILLZONE"
    elif hr < 18.0:
        session_name = "LONDON_CLOSE"
    else:
        session_name = "NY_LATE_DEAD_ZONE"

    day_start = as_of_ts.floor("D")
    asia_end = day_start + pd.Timedelta(hours=7)
    london_end = day_start + pd.Timedelta(hours=12)

    ny_tz = ZoneInfo("America/New_York")
    as_of_ny = as_of_ts.to_pydatetime().astimezone(ny_tz)
    ny_midnight_utc = pd.Timestamp(
        as_of_ny.replace(hour=0, minute=0, second=0, microsecond=0)
    ).tz_convert("UTC")

    frames_to_merge = []
    for cand in (ltf_closed, micro_closed):
        if cand is not None and not cand.empty and "_open_utc" in cand.columns and "_close_utc" in cand.columns:
            sub = cand[(cand["_open_utc"] >= day_start) & (cand["_close_utc"] <= as_of_ts)]
            if not sub.empty:
                frames_to_merge.append(sub[["_open_utc", "_close_utc", "open", "high", "low", "close"]])

    out: dict[str, Any] = {
        "active_session": session_name,
        "utc_hour": round(hr, 2),
        "day_open_utc": None,
        "ny_midnight_open": None,
        "asia_high": None,
        "asia_low": None,
        "asia_high_swept": False,
        "asia_low_swept": False,
        "london_high": None,
        "london_low": None,
        "london_high_swept": False,
        "london_low_swept": False,
    }
    if not frames_to_merge:
        return out

    intraday = pd.concat(frames_to_merge, ignore_index=True).sort_values("_open_utc").reset_index(drop=True)
    out["day_open_utc"] = round(float(intraday.iloc[0]["open"]), 6)

    if as_of_ts >= ny_midnight_utc:
        ny_bars = intraday[intraday["_open_utc"] >= ny_midnight_utc]
        if not ny_bars.empty:
            out["ny_midnight_open"] = round(float(ny_bars.iloc[0]["open"]), 6)

    asia_bars = intraday[intraday["_close_utc"] <= asia_end]
    if not asia_bars.empty:
        a_hi = float(asia_bars["high"].max())
        a_lo = float(asia_bars["low"].min())
        out["asia_high"] = round(a_hi, 6)
        out["asia_low"] = round(a_lo, 6)
        if as_of_ts > asia_end:
            post_asia = intraday[intraday["_close_utc"] > asia_end]
            if not post_asia.empty:
                out["asia_high_swept"] = bool(float(post_asia["high"].max()) > a_hi)
                out["asia_low_swept"] = bool(float(post_asia["low"].min()) < a_lo)

    if as_of_ts > asia_end:
        lon_bars = intraday[(intraday["_open_utc"] >= asia_end) & (intraday["_close_utc"] <= london_end)]
        if not lon_bars.empty:
            l_hi = float(lon_bars["high"].max())
            l_lo = float(lon_bars["low"].min())
            out["london_high"] = round(l_hi, 6)
            out["london_low"] = round(l_lo, 6)
            if as_of_ts > london_end:
                post_lon = intraday[intraday["_close_utc"] > london_end]
                if not post_lon.empty:
                    out["london_high_swept"] = bool(float(post_lon["high"].max()) > l_hi)
                    out["london_low_swept"] = bool(float(post_lon["low"].min()) < l_lo)

    return out


def _collect_macro_schedule(symbol: str, as_of_ts: pd.Timestamp) -> dict[str, Any]:
    empty_res: dict[str, Any] = {"upcoming_events": [], "active_thin_liquidity": []}
    try:
        from . import liquidity_context
    except Exception:
        return empty_res

    sym_ccys = {c.upper() for c in liquidity_context.resolve_symbol_currencies(symbol or "")}
    sym_upper = (symbol or "").strip().upper()

    news_items: list[dict[str, Any]] = []
    thin_items: list[dict[str, Any]] = []
    try:
        lmap = liquidity_context.load_liquidity_map()
        if isinstance(lmap, dict):
            news_items.extend(x for x in (lmap.get("news_blackout_windows") or []) if isinstance(x, dict))
            thin_items.extend(x for x in (lmap.get("thin_liquidity_windows") or []) if isinstance(x, dict))
    except Exception:
        pass

    if not news_items and not thin_items:
        today_path = ROOT_DIR / "data" / "today_events.json"
        if today_path.exists():
            try:
                tdata = json.loads(today_path.read_text(encoding="utf-8"))
                if isinstance(tdata, dict):
                    news_items.extend(x for x in (tdata.get("news_blackout_windows") or []) if isinstance(x, dict))
                    thin_items.extend(x for x in (tdata.get("thin_liquidity_windows") or []) if isinstance(x, dict))
            except Exception:
                pass

    def _matches_sym(ev: dict[str, Any]) -> tuple[bool, str]:
        ev_ccys = {str(c).strip().upper() for c in (ev.get("currencies") or []) if str(c).strip()}
        single_cur = str(ev.get("currency") or "").strip().upper()
        if single_cur:
            ev_ccys.add(single_cur)
        ev_syms = {str(s).strip().upper() for s in (ev.get("symbols") or []) if str(s).strip()}
        if ev_ccys or ev_syms:
            matched = (
                "ALL" in ev_ccys
                or (sym_upper in ev_syms)
                or bool(ev_ccys & sym_ccys)
                or any(c in sym_upper for c in ev_ccys)
            )
            if not matched:
                return False, ""
        cur_label = single_cur or (",".join(sorted(ev_ccys)) if ev_ccys else "")
        return True, cur_label

    upcoming: list[dict[str, Any]] = []
    for ev in news_items:
        if ev.get("enabled", True) is False:
            continue
        ev_time = ev.get("event_utc") or ev.get("time_utc") or ev.get("start_utc") or ev.get("time") or ev.get("start")
        if not ev_time:
            continue
        try:
            ev_ts = _to_utc_timestamp(ev_time)
        except Exception:
            continue
        delta_mins = (ev_ts - as_of_ts).total_seconds() / 60.0
        if delta_mins <= 0.0 or delta_mins > 240.0:
            continue
        ok_sym, cur_label = _matches_sym(ev)
        if not ok_sym:
            continue
        upcoming.append(
            {
                "scheduled_time": ev_ts.isoformat(),
                "minutes_until": round(delta_mins, 1),
                "currency": cur_label,
                "impact": str(ev.get("impact") or "high"),
                "title": str(ev.get("title") or ev.get("event") or ""),
            }
        )
    upcoming.sort(key=lambda x: float(x["minutes_until"]))

    active_thin: list[dict[str, Any]] = []
    for tw in thin_items:
        if tw.get("enabled", True) is False:
            continue
        s_raw = tw.get("start_utc") or tw.get("start")
        e_raw = tw.get("end_utc") or tw.get("end")
        if not s_raw or not e_raw:
            continue
        try:
            s_ts = _to_utc_timestamp(s_raw)
            e_ts = _to_utc_timestamp(e_raw)
        except Exception:
            continue
        if not (s_ts <= as_of_ts <= e_ts):
            continue
        ok_sym, cur_label = _matches_sym(tw)
        if not ok_sym:
            continue
        active_thin.append(
            {
                "title": str(tw.get("title") or "Thin Liquidity Window"),
                "currency": cur_label,
                "start_utc": s_ts.isoformat(),
                "end_utc": e_ts.isoformat(),
            }
        )

    return {
        "upcoming_events": upcoming[:6],
        "active_thin_liquidity": active_thin[:4],
    }


def _collect_intermarket_context(
    symbol: str,
    as_of_ts: pd.Timestamp,
    base_closed: pd.DataFrame,
    peer_tf: str,
    peer_frames: dict[str, pd.DataFrame] | None,
) -> dict[str, Any]:
    default_out: dict[str, Any] = {
        "usd_basket_bias": None,
        "usd_impulse_atr": None,
        "peer_count": 0,
        "smt_divergence": {
            "detected": False,
            "kind": None,
            "peer_symbol": None,
            "detail": "",
        },
    }
    if not peer_frames:
        return default_out

    closed_peers: dict[str, pd.DataFrame] = {}
    for p_sym, p_df in peer_frames.items():
        if p_df is None or p_df.empty:
            continue
        c_df = _filter_closed_df(p_df, peer_tf, as_of_ts)
        if len(c_df) >= 15:
            closed_peers[_normalize_symbol_stem(p_sym)] = c_df

    base_stem = _normalize_symbol_stem(symbol)
    if base_closed is not None and len(base_closed) >= 15 and base_stem not in closed_peers:
        closed_peers[base_stem] = base_closed

    usd_impulses: list[float] = []
    for st_sym, df_p in closed_peers.items():
        try:
            a_val = float(atr(df_p, period=14).iloc[-1])
            if not math.isfinite(a_val) or a_val <= 0 or len(df_p) < 5:
                continue
            move_atr = (float(df_p["close"].iloc[-1]) - float(df_p["close"].iloc[-4])) / a_val
            if st_sym in ("EURUSD", "GBPUSD", "AUDUSD", "NZDUSD", "XAUUSD", "XAGUSD"):
                usd_impulses.append(-move_atr)
            elif st_sym in ("DXY", "USDX", "USDJPY", "USDCAD", "USDCHF"):
                usd_impulses.append(move_atr)
        except Exception:
            continue

    usd_bias: str | None = None
    usd_imp_avg: float | None = None
    if len(usd_impulses) >= 2:
        usd_imp_avg = round(float(np.mean(usd_impulses)), 2)
        pos_cnt = sum(1 for v in usd_impulses if v >= 0.25)
        neg_cnt = sum(1 for v in usd_impulses if v <= -0.25)
        if usd_imp_avg >= 0.45 and pos_cnt >= 2:
            usd_bias = "strong_usd"
        elif usd_imp_avg <= -0.45 and neg_cnt >= 2:
            usd_bias = "weak_usd"
        else:
            usd_bias = "neutral_or_mixed"

    smt_info = {
        "detected": False,
        "kind": None,
        "peer_symbol": None,
        "detail": "",
    }
    if base_closed is not None and len(base_closed) >= 12 and base_stem in _INTERMARKET_SMT_PEERS:
        b_win = base_closed.tail(12).reset_index(drop=True)
        b_prev_hi = float(b_win["high"].iloc[:8].max())
        b_rec_hi = float(b_win["high"].iloc[8:].max())
        b_prev_lo = float(b_win["low"].iloc[:8].min())
        b_rec_lo = float(b_win["low"].iloc[8:].min())

        for peer_raw, corr_sign in _INTERMARKET_SMT_PEERS[base_stem]:
            peer_stem = _normalize_symbol_stem(peer_raw)
            if peer_stem == base_stem or peer_stem not in closed_peers:
                continue
            p_win = closed_peers[peer_stem].tail(12).reset_index(drop=True)
            if len(p_win) < 12:
                continue
            p_prev_hi = float(p_win["high"].iloc[:8].max())
            p_rec_hi = float(p_win["high"].iloc[8:].max())
            p_prev_lo = float(p_win["low"].iloc[:8].min())
            p_rec_lo = float(p_win["low"].iloc[8:].min())

            if corr_sign > 0:
                if (b_rec_lo < b_prev_lo and p_rec_lo > p_prev_lo) or (b_rec_lo > b_prev_lo and p_rec_lo < p_prev_lo):
                    smt_info = {
                        "detected": True,
                        "kind": "bullish_smt",
                        "peer_symbol": peer_raw,
                        "detail": f"Phân kỳ đáy SMT dương giữa {symbol} và {peer_raw} trên 12 nến gần nhất.",
                    }
                    break
                if (b_rec_hi > b_prev_hi and p_rec_hi < p_prev_hi) or (b_rec_hi < b_prev_hi and p_rec_hi > p_prev_hi):
                    smt_info = {
                        "detected": True,
                        "kind": "bearish_smt",
                        "peer_symbol": peer_raw,
                        "detail": f"Phân kỳ đỉnh SMT dương giữa {symbol} và {peer_raw} trên 12 nến gần nhất.",
                    }
                    break
            else:
                if (b_rec_lo < b_prev_lo and p_rec_hi < p_prev_hi) or (b_rec_lo > b_prev_lo and p_rec_hi > p_prev_hi):
                    smt_info = {
                        "detected": True,
                        "kind": "bullish_smt",
                        "peer_symbol": peer_raw,
                        "detail": f"Phân kỳ đáy SMT nghịch đảo giữa {symbol} và {peer_raw}.",
                    }
                    break
                if (b_rec_hi > b_prev_hi and p_rec_lo > p_prev_lo) or (b_rec_hi < b_prev_hi and p_rec_lo < p_prev_lo):
                    smt_info = {
                        "detected": True,
                        "kind": "bearish_smt",
                        "peer_symbol": peer_raw,
                        "detail": f"Phân kỳ đỉnh SMT nghịch đảo giữa {symbol} và {peer_raw}.",
                    }
                    break

    return {
        "usd_basket_bias": usd_bias,
        "usd_impulse_atr": usd_imp_avg,
        "peer_count": len(closed_peers),
        "smt_divergence": smt_info,
    }


def _http_get_json(url: str, *, timeout_sec: float = 2.5) -> Any:
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "RadarTrading-BossContext/1.0", "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
    return json.loads(raw)


def fetch_binance_derivatives_positioning(
    symbol: str,
    as_of: Any,
    *,
    timeout_sec: float = 2.5,
) -> dict[str, Any] | None:
    stem = _normalize_symbol_stem(symbol)
    b_sym = _BINANCE_FUTURES_SYMBOL_MAP.get(stem)
    if not b_sym:
        return None

    as_of_ts = _to_utc_timestamp(as_of)
    as_of_ms = int(as_of_ts.timestamp() * 1000)
    bucket_key = (b_sym, as_of_ms // 60_000)
    now_mono = time.monotonic()

    with _BINANCE_POS_LOCK:
        cached = _BINANCE_POS_CACHE.get(bucket_key)
        if cached is not None and (now_mono - cached[0]) <= 60.0:
            return dict(cached[1])

    base = "https://fapi.binance.com"
    oi_val: float | None = None
    oi_chg_pct: float | None = None
    funding_val: float | None = None
    taker_ratio: float | None = None
    ls_ratio: float | None = None

    try:
        q_oi = urllib.parse.urlencode({"symbol": b_sym, "period": "5m", "limit": 14, "endTime": as_of_ms})
        oi_rows = _http_get_json(f"{base}/futures/data/openInterestHist?{q_oi}", timeout_sec=timeout_sec)
        if isinstance(oi_rows, list):
            valid_oi = [
                r
                for r in oi_rows
                if isinstance(r, dict) and int(r.get("timestamp") or 0) <= as_of_ms
            ]
            if valid_oi:
                latest_oi = float(valid_oi[-1].get("sumOpenInterestValue") or valid_oi[-1].get("sumOpenInterest") or 0.0)
                if math.isfinite(latest_oi) and latest_oi > 0:
                    oi_val = round(latest_oi, 2)
                first_oi = float(valid_oi[0].get("sumOpenInterestValue") or valid_oi[0].get("sumOpenInterest") or 0.0)
                if len(valid_oi) >= 3 and first_oi > 0 and oi_val is not None:
                    oi_chg_pct = round(((oi_val - first_oi) / first_oi) * 100.0, 3)
    except Exception:
        pass

    try:
        now_utc_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        if abs(now_utc_ms - as_of_ms) <= 600_000:
            q_pm = urllib.parse.urlencode({"symbol": b_sym})
            pm = _http_get_json(f"{base}/fapi/v1/premiumIndex?{q_pm}", timeout_sec=timeout_sec)
            if isinstance(pm, dict) and pm.get("lastFundingRate") is not None:
                fr = float(pm["lastFundingRate"])
                if math.isfinite(fr):
                    funding_val = round(fr, 6)
        if funding_val is None:
            q_fr = urllib.parse.urlencode({"symbol": b_sym, "limit": 3, "endTime": as_of_ms})
            fr_rows = _http_get_json(f"{base}/fapi/v1/fundingRate?{q_fr}", timeout_sec=timeout_sec)
            if isinstance(fr_rows, list):
                valid_fr = [
                    r
                    for r in fr_rows
                    if isinstance(r, dict) and int(r.get("fundingTime") or 0) <= as_of_ms
                ]
                if valid_fr and valid_fr[-1].get("fundingRate") is not None:
                    fr = float(valid_fr[-1]["fundingRate"])
                    if math.isfinite(fr):
                        funding_val = round(fr, 6)
    except Exception:
        pass

    try:
        q_tk = urllib.parse.urlencode({"symbol": b_sym, "period": "5m", "limit": 3, "endTime": as_of_ms})
        tk_rows = _http_get_json(f"{base}/futures/data/takerlongshortRatio?{q_tk}", timeout_sec=timeout_sec)
        if isinstance(tk_rows, list):
            valid_tk = [
                r
                for r in tk_rows
                if isinstance(r, dict) and int(r.get("timestamp") or 0) <= as_of_ms
            ]
            if valid_tk and valid_tk[-1].get("buySellRatio") is not None:
                tr = float(valid_tk[-1]["buySellRatio"])
                if math.isfinite(tr) and tr > 0:
                    taker_ratio = round(tr, 4)
    except Exception:
        pass

    try:
        q_ls = urllib.parse.urlencode({"symbol": b_sym, "period": "5m", "limit": 3, "endTime": as_of_ms})
        ls_rows = _http_get_json(f"{base}/futures/data/globalLongShortAccountRatio?{q_ls}", timeout_sec=timeout_sec)
        if isinstance(ls_rows, list):
            valid_ls = [
                r
                for r in ls_rows
                if isinstance(r, dict) and int(r.get("timestamp") or 0) <= as_of_ms
            ]
            if valid_ls and valid_ls[-1].get("longShortRatio") is not None:
                lr = float(valid_ls[-1]["longShortRatio"])
                if math.isfinite(lr) and lr > 0:
                    ls_ratio = round(lr, 4)
    except Exception:
        pass

    if all(v is None for v in (oi_val, oi_chg_pct, funding_val, taker_ratio, ls_ratio)):
        return None

    result = {
        "open_interest": oi_val,
        "oi_change_pct": oi_chg_pct,
        "funding_rate": funding_val,
        "liquidations": None,
        "taker_buy_sell_ratio": taker_ratio,
        "long_short_account_ratio": ls_ratio,
        "cot_weekly": None,
        "source": f"binance_futures:{b_sym}",
    }
    with _BINANCE_POS_LOCK:
        if len(_BINANCE_POS_CACHE) > 256:
            _BINANCE_POS_CACHE.clear()
        _BINANCE_POS_CACHE[bucket_key] = (now_mono, dict(result))
    return result


def _resolve_cot_key(symbol: str) -> str | None:
    stem = _normalize_symbol_stem(symbol)
    for prefix in ("XAU", "XAG", "USOIL", "UKOIL", "BTC"):
        if stem.startswith(prefix):
            return prefix
    if len(stem) >= 6:
        base_ccy = stem[:3]
        quote_ccy = stem[3:6]
        if base_ccy in _CFTC_COT_CONTRACT_FILTERS and quote_ccy == "USD":
            return base_ccy
        if base_ccy == "USD" and quote_ccy in _CFTC_COT_CONTRACT_FILTERS:
            return quote_ccy
    return None


def _load_pit_cot_positioning(
    symbol: str,
    as_of_ts: pd.Timestamp,
    data_dir: Path | None = None,
) -> dict[str, Any] | None:
    cot_key = _resolve_cot_key(symbol)
    if not cot_key:
        return None
    d_dir = data_dir if data_dir is not None else (ROOT_DIR / "data")
    cot_file = d_dir / "cot_positioning.json"
    if not cot_file.exists():
        return None
    try:
        raw = json.loads(cot_file.read_text(encoding="utf-8"))
    except Exception:
        return None
    if not isinstance(raw, dict):
        return None
    records = (raw.get("contracts") or {}).get(cot_key)
    if not isinstance(records, list) or not records:
        return None

    stem = _normalize_symbol_stem(symbol)
    invert_sign = len(stem) >= 6 and stem[:3] == "USD" and stem[3:6] == cot_key

    best_rec: dict[str, Any] | None = None
    best_rel_ts: pd.Timestamp | None = None
    for item in records:
        if not isinstance(item, dict):
            continue
        rel_raw = item.get("release_time_utc")
        if not rel_raw:
            continue
        try:
            rel_ts = _to_utc_timestamp(rel_raw)
        except Exception:
            continue
        if rel_ts > as_of_ts:
            continue
        if best_rel_ts is None or rel_ts > best_rel_ts:
            best_rel_ts = rel_ts
            best_rec = item

    if best_rec is None:
        return None
    net_pos = float(best_rec.get("noncomm_net") or 0.0)
    net_pct = float(best_rec.get("noncomm_net_pct_oi") or 0.0)
    if invert_sign:
        net_pos = -net_pos
        net_pct = -net_pct
    crowded = (
        "crowded_long"
        if net_pct >= 25.0
        else ("crowded_short" if net_pct <= -25.0 else "balanced")
    )
    return {
        "contract": cot_key,
        "report_date": str(best_rec.get("report_date") or ""),
        "release_time_utc": best_rel_ts.isoformat() if best_rel_ts is not None else "",
        "noncomm_net": round(net_pos, 1),
        "noncomm_net_pct_oi": round(net_pct, 2),
        "open_interest": best_rec.get("open_interest"),
        "crowded_state": crowded,
    }


def refresh_cftc_cot_cache(
    data_dir: Path | None = None,
    *,
    limit_per_contract: int = 16,
    timeout_sec: float = 8.0,
) -> dict[str, Any]:
    d_dir = data_dir if data_dir is not None else (ROOT_DIR / "data")
    d_dir.mkdir(parents=True, exist_ok=True)
    target = d_dir / "cot_positioning.json"
    endpoint = "https://publicreporting.cftc.gov/resource/6dca-aqww.json"
    contracts_out: dict[str, list[dict[str, Any]]] = {}
    errors: dict[str, str] = {}

    for cot_key, (commodity_prefix, exchange_name) in _CFTC_COT_CONTRACT_FILTERS.items():
        where_clause = (
            f"upper(contract_market_name) like '{commodity_prefix}%' "
            f"AND upper(market_and_exchange_names) like '%{exchange_name}%'"
        )
        query = urllib.parse.urlencode(
            {
                "$where": where_clause,
                "$order": "report_date_as_yyyy_mm_dd DESC",
                "$limit": int(max(2, limit_per_contract)),
            }
        )
        try:
            rows = _http_get_json(f"{endpoint}?{query}", timeout_sec=timeout_sec)
            parsed_rows: list[dict[str, Any]] = []
            if isinstance(rows, list):
                for r in rows:
                    if not isinstance(r, dict):
                        continue
                    rep_raw = str(r.get("report_date_as_yyyy_mm_dd") or "").strip()[:10]
                    if not rep_raw:
                        continue
                    rep_ts = pd.Timestamp(rep_raw, tz="UTC")
                    days_to_friday = (4 - rep_ts.weekday()) % 7
                    if days_to_friday == 0:
                        days_to_friday = 3
                    rel_ts = rep_ts + pd.Timedelta(days=days_to_friday, hours=19, minutes=30)
                    oi = float(r.get("open_interest_all") or 0.0)
                    nc_long = float(r.get("noncomm_positions_long_all") or 0.0)
                    nc_short = float(r.get("noncomm_positions_short_all") or 0.0)
                    net = nc_long - nc_short
                    net_pct = (net / oi * 100.0) if oi > 0 else 0.0
                    parsed_rows.append(
                        {
                            "report_date": rep_raw,
                            "release_time_utc": rel_ts.isoformat(),
                            "open_interest": round(oi, 1),
                            "noncomm_long": round(nc_long, 1),
                            "noncomm_short": round(nc_short, 1),
                            "noncomm_net": round(net, 1),
                            "noncomm_net_pct_oi": round(net_pct, 2),
                        }
                    )
            if parsed_rows:
                parsed_rows.sort(key=lambda x: x["release_time_utc"])
                contracts_out[cot_key] = parsed_rows
        except Exception as exc:
            errors[cot_key] = str(exc)

    payload = {
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": "cftc_legacy_futures_only_6dca_aqww",
        "contracts": contracts_out,
    }
    if contracts_out:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=str(d_dir),
            prefix=".cot_positioning.",
            suffix=".tmp",
            delete=False,
        ) as fh:
            tmp_p = Path(fh.name)
            json.dump(payload, fh, indent=2, ensure_ascii=False)
        try:
            last_err: OSError | None = None
            for attempt in range(3):
                try:
                    os.replace(tmp_p, target)
                    last_err = None
                    break
                except PermissionError as exc:
                    last_err = exc
                    if attempt < 2:
                        time.sleep(0.03 * (attempt + 1))
            if last_err is not None:
                raise last_err
        finally:
            if tmp_p.exists():
                try:
                    tmp_p.unlink()
                except OSError:
                    pass
    return {
        "ok": len(contracts_out) > 0,
        "path": str(target),
        "updated_contracts": sorted(contracts_out.keys()),
        "errors": errors,
    }


def refresh_cftc_cot_cache_if_stale(
    data_dir: Path | None = None,
    *,
    max_age_hours: float = 12.0,
    limit_per_contract: int = 16,
    timeout_sec: float = 8.0,
) -> dict[str, Any]:
    d_dir = data_dir if data_dir is not None else (ROOT_DIR / "data")
    target = d_dir / "cot_positioning.json"
    if target.exists():
        try:
            raw = json.loads(target.read_text(encoding="utf-8"))
            contracts = raw.get("contracts") if isinstance(raw, dict) else None
            if isinstance(contracts, dict) and len(contracts) > 0:
                updated_raw = raw.get("updated_at_utc")
                if updated_raw:
                    updated_ts = _to_utc_timestamp(updated_raw)
                else:
                    updated_ts = pd.Timestamp(target.stat().st_mtime, unit="s", tz="UTC")
                age_hours = max(0.0, (pd.Timestamp.now(tz="UTC") - updated_ts).total_seconds() / 3600.0)
                if age_hours < float(max_age_hours):
                    return {
                        "ok": True,
                        "skipped": True,
                        "reason": "fresh",
                        "age_hours": round(age_hours, 2),
                        "path": str(target),
                        "updated_contracts": sorted(contracts.keys()),
                        "errors": {},
                    }
        except Exception:
            pass
    return refresh_cftc_cot_cache(
        data_dir=d_dir,
        limit_per_contract=limit_per_contract,
        timeout_sec=timeout_sec,
    )


def _collect_positioning_context(
    symbol: str,
    as_of_ts: pd.Timestamp,
    *,
    enable_external: bool = False,
    data_dir: Path | None = None,
) -> dict[str, Any]:
    base_pos: dict[str, Any] = {
        "open_interest": None,
        "oi_change_pct": None,
        "funding_rate": None,
        "liquidations": None,
        "taker_buy_sell_ratio": None,
        "long_short_account_ratio": None,
        "cot_weekly": None,
        "source": None,
    }
    cot_info = _load_pit_cot_positioning(symbol, as_of_ts, data_dir=data_dir)
    if cot_info is not None:
        base_pos["cot_weekly"] = cot_info
        base_pos["source"] = "cftc_cot_pit"

    if enable_external:
        b_pos = fetch_binance_derivatives_positioning(symbol, as_of_ts)
        if b_pos is not None:
            for k in (
                "open_interest",
                "oi_change_pct",
                "funding_rate",
                "liquidations",
                "taker_buy_sell_ratio",
                "long_short_account_ratio",
                "source",
            ):
                if b_pos.get(k) is not None:
                    base_pos[k] = b_pos[k]
    return base_pos


def _extract_watch_plan(review: dict[str, Any]) -> dict[str, Any] | None:
    raw = review.get("watch_plan")
    if not isinstance(raw, dict):
        return None
    side_raw = str(raw.get("expected_side") or "").strip().lower()
    side_norm = "long" if side_raw in ("long", "buy") else ("short" if side_raw in ("short", "sell") else None)

    zone_norm: list[float] | None = None
    raw_z = raw.get("ideal_entry_zone")
    if isinstance(raw_z, (list, tuple)) and len(raw_z) == 2:
        try:
            z0 = float(raw_z[0])
            z1 = float(raw_z[1])
            if math.isfinite(z0) and math.isfinite(z1) and z0 > 0 and z1 > 0:
                zone_norm = [round(min(z0, z1), 6), round(max(z0, z1), 6)]
        except (TypeError, ValueError):
            zone_norm = None

    def _opt_pos_float(val: Any) -> float | None:
        if val is None:
            return None
        try:
            f_val = float(val)
            return round(f_val, 6) if math.isfinite(f_val) and f_val > 0 else None
        except (TypeError, ValueError):
            return None

    inv_px = _opt_pos_float(raw.get("invalidation_price"))
    tgt_px = _opt_pos_float(raw.get("target_price"))
    arch = str(raw.get("archetype") or "").strip().upper() or None
    cond = str(raw.get("trigger_condition") or "").strip()[:240]

    if side_norm is None and zone_norm is None and not cond:
        return None
    return {
        "archetype": arch,
        "expected_side": side_norm,
        "ideal_entry_zone": zone_norm,
        "invalidation_price": inv_px,
        "target_price": tgt_px,
        "trigger_condition": cond,
    }


def _collect_causal_news(symbol: str, as_of_ts: pd.Timestamp) -> list[dict[str, Any]]:
    try:
        from . import liquidity_context
    except Exception:
        return []

    sym_ccys = {c.upper() for c in liquidity_context.resolve_symbol_currencies(symbol or "")}
    sym_upper = (symbol or "").strip().upper()
    raw_items: list[dict[str, Any]] = []

    legacy_fn = getattr(liquidity_context, "load_today_events", None)
    if callable(legacy_fn):
        try:
            loaded = legacy_fn()
            if isinstance(loaded, list):
                raw_items.extend(x for x in loaded if isinstance(x, dict))
            elif isinstance(loaded, dict):
                raw_items.extend(x for x in (loaded.get("news_blackout_windows") or []) if isinstance(x, dict))
        except Exception:
            pass

    if not raw_items:
        try:
            lmap = liquidity_context.load_liquidity_map()
            if isinstance(lmap, dict):
                raw_items.extend(x for x in (lmap.get("news_blackout_windows") or []) if isinstance(x, dict))
        except Exception:
            pass

    if not raw_items:
        today_path = ROOT_DIR / "data" / "today_events.json"
        if today_path.exists():
            try:
                tdata = json.loads(today_path.read_text(encoding="utf-8"))
                if isinstance(tdata, dict):
                    raw_items.extend(x for x in (tdata.get("news_blackout_windows") or []) if isinstance(x, dict))
            except Exception:
                pass

    out: list[dict[str, Any]] = []
    for ev in raw_items:
        if ev.get("enabled", True) is False:
            continue
        ev_time = ev.get("time_utc") or ev.get("time") or ev.get("datetime") or ev.get("start_utc") or ev.get("start")
        if not ev_time:
            continue
        try:
            ev_ts = _to_utc_timestamp(ev_time)
        except Exception:
            continue
        if ev_ts > as_of_ts:
            continue
        ev_ccys = {str(c).strip().upper() for c in (ev.get("currencies") or []) if str(c).strip()}
        single_cur = str(ev.get("currency") or "").strip().upper()
        if single_cur:
            ev_ccys.add(single_cur)
        ev_syms = {str(s).strip().upper() for s in (ev.get("symbols") or []) if str(s).strip()}
        if ev_ccys or ev_syms:
            matched = (
                "ALL" in ev_ccys
                or (sym_upper in ev_syms)
                or bool(ev_ccys & sym_ccys)
                or any(c in sym_upper for c in ev_ccys)
            )
            if not matched:
                continue
        cur_label = single_cur or (",".join(sorted(ev_ccys)) if ev_ccys else "")
        out.append(
            {
                "time": ev_ts.isoformat(),
                "currency": cur_label,
                "impact": str(ev.get("impact") or "high"),
                "title": str(ev.get("title") or ev.get("event") or ""),
            }
        )
    return out[-10:]


def build_signal_review_payload(
    *,
    signal_id: str,
    mode: str,
    as_of: Any,
    symbol: str,
    bid: float,
    ask: float,
    round_trip_cost: float | None = None,
    htf_tf: str = "4h",
    mtf_tf: str = "1h",
    ltf_tf: str = "5m",
    micro_tf: str | None = None,
    htf_df: pd.DataFrame | None = None,
    mtf_df: pd.DataFrame | None = None,
    ltf_df: pd.DataFrame | None = None,
    micro_df: pd.DataFrame | None = None,
    peer_frames: dict[str, pd.DataFrame] | None = None,
    previous_watch_plan: dict[str, Any] | None = None,
    open_boss_positions: list[dict[str, Any]] | None = None,
    enable_external_positioning: bool = False,
    data_dir: Path | None = None,
    gates: dict[str, bool] | None = None,
    min_net_rr: float = 1.5,
    min_score: int = 75,
    notes: str = "",
) -> dict[str, Any]:
    as_of_ts = _to_utc_timestamp(as_of)
    raw_mode = str(mode).strip().lower()
    norm_mode = "live" if raw_mode == "live" else ("backtest" if raw_mode == "backtest" else "paper")
    bid_f = float(bid)
    ask_f = float(ask)
    mid_f = round((bid_f + ask_f) / 2.0, 6)
    spread_f = abs(ask_f - bid_f)
    cost_f = spread_f if round_trip_cost is None else max(0.0, float(round_trip_cost))
    eff_gates = {
        "data_fresh": True,
        "spread_ok": True,
        "daily_loss_ok": True,
        "news_window_clear": True,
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

    tfs_dict: dict[str, Any] = {
        "htf": _build_tf_snapshot(htf_df, htf_tf, as_of_ts, max_candles=35),
        "mtf": _build_tf_snapshot(mtf_df, mtf_tf, as_of_ts, max_candles=35),
        "ltf": ltf_snap,
    }
    if eff_micro_tf and not micro_closed.empty:
        micro_snap = _build_tf_snapshot(micro_df, eff_micro_tf, as_of_ts, max_candles=25)
        micro_snap["structure"] = _detect_micro_structure(micro_closed)
        tfs_dict["micro"] = micro_snap

    ltf_elapsed_ratio: float | None = None
    ltf_delta = _resolve_tf_delta(ltf_tf)
    if not ltf_closed.empty and ltf_delta is not None and ltf_delta.total_seconds() > 0:
        last_ltf_close = pd.Timestamp(ltf_closed.iloc[-1]["_close_utc"])
        elapsed_s = max(0.0, (as_of_ts - last_ltf_close).total_seconds())
        ltf_elapsed_ratio = round(min(1.0, elapsed_s / ltf_delta.total_seconds()), 3)

    spread_atr_pct = round((spread_f / ltf_atr_f) * 100.0, 2) if ltf_atr_f > 0 else None

    return {
        "signal_id": str(signal_id),
        "mode": norm_mode,
        "as_of": as_of_ts.isoformat(),
        "symbol": str(symbol),
        "market_type": _infer_market_type(symbol),
        "current_price": {
            "bid": bid_f,
            "ask": ask_f,
            "mid": mid_f,
            "round_trip_cost": round(cost_f, 6),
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
        "poi_zones": _collect_poi_zones(
            mtf_closed,
            ltf_closed,
            mtf_tf,
            ltf_tf,
            mid_f,
            ltf_atr_f,
        ),
        "liquidity": _collect_liquidity_context(
            symbol,
            htf_closed,
            mtf_closed,
            ltf_closed,
            mid_f,
            ltf_atr_f,
            as_of_ts=as_of_ts,
        ),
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
            "open_boss_positions": list(open_boss_positions or []),
            "previous_watch_plan": dict(previous_watch_plan) if isinstance(previous_watch_plan, dict) else None,
        },
        "gates": eff_gates,
        "min_net_rr": float(min_net_rr),
        "min_score": max(0, min(100, int(min_score))),
        "notes": str(notes or ""),
    }


def _extract_json_object(raw_text: str) -> dict[str, Any]:
    text = (raw_text or "").strip()
    if not text:
        raise ValueError("agy trả về chuỗi rỗng.")

    try:
        outer = json.loads(text)
        if isinstance(outer, dict):
            if "decision" in outer and "total_score" in outer:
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
    raise ValueError("Kết quả agy không phải JSON object hợp lệ.")


def _extract_stream_json_response(raw_text: str) -> str | None:
    text = (raw_text or "").strip()
    if not text:
        return None
    found_result = False
    last_response: str | None = None
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or not stripped.startswith("{"):
            continue
        try:
            obj = json.loads(stripped)
        except Exception:
            continue
        if not isinstance(obj, dict) or obj.get("event") != "result":
            continue
        found_result = True
        res = obj.get("result")
        if not isinstance(res, dict):
            continue
        status = str(res.get("status") or "").strip().upper()
        if status == "ERROR":
            err = str(res.get("error") or "unknown error").strip()
            raise ValueError(f"agy lỗi: {err[:400]}")
        resp = res.get("response")
        if isinstance(resp, str):
            last_response = resp
    return last_response if found_result else None


def run_signal_review_with_agy(
    signal_payload: dict[str, Any],
    *,
    prompt_path: Path | None = None,
    model: str = DEFAULT_BOSS_MODEL,
    effort: str | None = DEFAULT_BOSS_EFFORT,
    timeout_seconds: int = DEFAULT_BOSS_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    p_path = prompt_path or DEFAULT_PROMPT_PATH
    if not p_path.exists():
        raise FileNotFoundError(f"Không tìm thấy prompt file: {p_path}")

    agy_bin = shutil.which("agy") or shutil.which("agy.cmd") or shutil.which("agy.exe")
    if not agy_bin:
        raise ValueError("Không tìm thấy lệnh 'agy' trong PATH.")

    system_prompt = p_path.read_text(encoding="utf-8")
    user_json = json.dumps(signal_payload, ensure_ascii=False)
    prompt_text = (
        f"{system_prompt}\n\n"
        f"### INPUT JSON (Mục 2)\n```json\n{user_json}\n```\n\n"
        "Trả về duy nhất một JSON hợp lệ theo Mục 8, không thêm chữ bên ngoài."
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
        with tempfile.TemporaryDirectory(prefix="boss_agy_") as isolated_cwd:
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
    return _extract_json_object(stream_response if stream_response is not None else raw_out)


def _normalize_origin_flow_id(flow_id: Any, origin_flow_id: Any = None) -> str:
    raw_orig = str(origin_flow_id or "").strip().upper()
    if raw_orig:
        return raw_orig
    raw = str(flow_id or "").strip().upper()
    for prefix in ("MANUAL(", "WATCH("):
        if raw.startswith(prefix) and raw.endswith(")"):
            return raw[len(prefix) : -1].strip()
    return raw


class BossFlowManager:
    def __init__(
        self,
        *,
        settings: Settings | None = None,
        market_data: Any | None = None,
        live_executor: Any | None = None,
        root_dir: Path | None = None,
        data_dir: Path | None = None,
        prompt_path: Path | None = None,
        close_prompt_path: Path | None = None,
        runner: Any | None = None,
        close_runner: Any | None = None,
        max_queue_size: int = 200,
        initial_balance: Decimal = Decimal(str(FLOW_PAPER_INITIAL_BALANCE)),
    ) -> None:
        self.settings = settings
        self.market_data = market_data
        self.live_executor = live_executor
        self.root_dir = root_dir or ROOT_DIR
        self.data_dir = data_dir or (self.root_dir / "data")
        self.prompt_path = prompt_path or (self.root_dir / "prompts" / "AI_Signal_Review.md")
        self.close_prompt_path = close_prompt_path or (self.root_dir / "prompts" / "AI_Position_Close_Review.md")
        self._runner = runner or run_signal_review_with_agy
        self._close_runner = close_runner
        self._settings_file = self.data_dir / "boss_settings.json"
        self._reviews_file = self.data_dir / "boss_reviews.jsonl"
        self._close_reviews_file = self.data_dir / "boss_close_reviews.jsonl"
        self._queue: queue.Queue[dict[str, Any] | None] = queue.Queue(maxsize=max_queue_size)
        self._lock = threading.Lock()
        self._queue_cond = threading.Condition(self._lock)
        self._stop_event = threading.Event()
        self._worker: threading.Thread | None = None
        self._workers: list[threading.Thread] = []
        self._processed_count = 0
        self._executed_count = 0
        self._close_processed_count = 0
        self._close_executed_count = 0
        self._deduped_count = 0
        self._error_count = 0
        self._dropped_count = 0
        self._last_error: str | None = None
        self._last_reviewed_at: str | None = None
        self._last_enqueue_mono_by_symbol: dict[str, float] = {}
        self._job_seq = 0
        self._active_job: dict[str, Any] | None = None
        self._active_jobs: dict[str, dict[str, Any]] = {}
        self._inflight_symbols: set[str] = set()
        self._inflight_close_keys: set[str] = set()
        self._pending_jobs: dict[str, dict[str, Any]] = {}
        self._cancelled_job_ids: set[str] = set()
        self._watch_list: dict[str, dict[str, Any]] = {}
        self._be_done_ids: set[str] = set()
        self._initial_risk_by_id: dict[str, Decimal] = {}
        self.auto_manager: Any | None = None
        self.experimental_flows: Any | None = None
        self.app_state: Any | None = None
        self._config = self._load_config()
        self.store: Any | None = None
        self.service: Any | None = None
        if self.market_data is not None:
            from .paper_api import PaperTradingService
            from .paper_store import PaperStore

            lev = int(getattr(self.settings, "paper_leverage", 500) or 500) if self.settings else 500
            self.store = PaperStore(self.data_dir / "boss_paper.db")
            self.store.initialize(initial_balance=initial_balance, leverage=lev)
            self.service = PaperTradingService(
                self.store,
                self.market_data,
                isolated_paper_label="BOSS",
            )

    def _load_config(self) -> dict[str, Any]:
        cfg: dict[str, Any] = {
            "enabled": True,
            "model": DEFAULT_BOSS_MODEL,
            "effort": DEFAULT_BOSS_EFFORT,
            "timeout_seconds": DEFAULT_BOSS_TIMEOUT_SECONDS,
            "notify_telegram": True,
            "execute_entries": True,
            "auto_execute_closes": True,
            "min_close_score": 70,
            "live_mode": False,
            "min_score": 75,
            "cooldown_seconds": 300,
            "max_open_per_symbol": 1,
            "enable_break_even": True,
            "watch_wait_bars": 4,
            "enable_external_positioning": True,
            "max_workers": 3,
        }
        if self._settings_file.exists():
            try:
                raw = json.loads(self._settings_file.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    if "enabled" in raw:
                        cfg["enabled"] = bool(raw["enabled"])
                    if raw.get("model"):
                        cfg["model"] = str(raw["model"]).strip()
                    if "effort" in raw:
                        cfg["effort"] = _normalize_boss_effort(raw.get("effort"))
                    if raw.get("timeout_seconds") is not None:
                        cfg["timeout_seconds"] = max(60, min(600, int(raw["timeout_seconds"])))
                    if "notify_telegram" in raw:
                        cfg["notify_telegram"] = bool(raw["notify_telegram"])
                    if "execute_entries" in raw:
                        cfg["execute_entries"] = bool(raw["execute_entries"])
                    if "auto_execute_closes" in raw:
                        cfg["auto_execute_closes"] = bool(raw["auto_execute_closes"])
                    if raw.get("min_close_score") is not None:
                        cfg["min_close_score"] = max(0, min(100, int(raw["min_close_score"])))
                    if "live_mode" in raw:
                        cfg["live_mode"] = bool(raw["live_mode"])
                    if raw.get("min_score") is not None:
                        cfg["min_score"] = max(0, min(100, int(raw["min_score"])))
                    if raw.get("cooldown_seconds") is not None:
                        cfg["cooldown_seconds"] = max(0, min(3600, int(raw["cooldown_seconds"])))
                    if raw.get("max_open_per_symbol") is not None:
                        cfg["max_open_per_symbol"] = max(1, min(10, int(raw["max_open_per_symbol"])))
                    if "enable_break_even" in raw:
                        cfg["enable_break_even"] = bool(raw["enable_break_even"])
                    if raw.get("watch_wait_bars") is not None:
                        cfg["watch_wait_bars"] = max(0, min(12, int(raw["watch_wait_bars"])))
                    if "enable_external_positioning" in raw:
                        cfg["enable_external_positioning"] = bool(raw["enable_external_positioning"])
                    if raw.get("max_workers") is not None:
                        cfg["max_workers"] = max(1, min(6, int(raw["max_workers"])))
            except Exception:
                pass
        return cfg

    def bind_runtime_sources(
        self,
        *,
        auto_manager: Any | None = None,
        experimental_flows: Any | None = None,
        app_state: Any | None = None,
    ) -> None:
        if auto_manager is not None:
            self.auto_manager = auto_manager
        if experimental_flows is not None:
            self.experimental_flows = experimental_flows
        if app_state is not None:
            self.app_state = app_state

    def _lookup_symbol_frame(
        self,
        symbol: str,
        tf: str,
        as_of_ts: pd.Timestamp,
        *,
        allow_disk: bool = True,
    ) -> pd.DataFrame:
        if not symbol or not tf:
            return pd.DataFrame()
        target_delta = _resolve_tf_delta(tf)
        if target_delta is None:
            return pd.DataFrame()
        sym_cf = symbol.strip().casefold()
        candidates: list[pd.DataFrame] = []

        def _tf_matches(cand_key: Any) -> bool:
            k_str = str(cand_key or "").strip()
            if not k_str:
                return False
            if (k_str == "1M") != (tf.strip() == "1M"):
                if k_str in ("1M", "1m", "1min") and tf.strip() in ("1M", "1m", "1min"):
                    return False
            return _resolve_tf_delta(k_str) == target_delta

        get_frames = (
            getattr(self.market_data, "get_closed_frames", None)
            or getattr(self.market_data, "get_frames", None)
            if self.market_data is not None
            else None
        )
        if callable(get_frames):
            try:
                fmap = get_frames(symbol)
                if isinstance(fmap, dict):
                    for k_tf, df_cand in fmap.items():
                        if _tf_matches(k_tf) and isinstance(df_cand, pd.DataFrame) and not df_cand.empty:
                            candidates.append(df_cand)
            except Exception:
                pass

        if self.auto_manager is not None and hasattr(self.auto_manager, "get_engine"):
            try:
                eng = self.auto_manager.get_engine(symbol)
                eng_frames = getattr(eng, "_frames", None) if eng is not None else None
                if isinstance(eng_frames, dict):
                    for k_tf, df_cand in eng_frames.items():
                        if _tf_matches(k_tf) and isinstance(df_cand, pd.DataFrame) and not df_cand.empty:
                            candidates.append(df_cand)
            except Exception:
                pass

        if self.experimental_flows is not None:
            runners = getattr(self.experimental_flows, "runners", None)
            if isinstance(runners, dict):
                for r_obj in runners.values():
                    r_sym = str(getattr(getattr(r_obj, "config", None), "symbol", "") or "").strip().casefold()
                    if r_sym != sym_cf:
                        continue
                    r_frames = getattr(r_obj, "_latest_closed_frames", None)
                    if isinstance(r_frames, dict):
                        for k_tf, df_cand in r_frames.items():
                            if _tf_matches(k_tf) and isinstance(df_cand, pd.DataFrame) and not df_cand.empty:
                                candidates.append(df_cand)

        best_df: pd.DataFrame | None = None
        best_closed: pd.DataFrame = pd.DataFrame()
        best_close: pd.Timestamp | None = None
        for cand in candidates:
            closed = _filter_closed_df(cand, tf, as_of_ts)
            if closed.empty or not _frame_matches_tf_step(closed, target_delta):
                continue
            last_c = pd.Timestamp(closed.iloc[-1]["_close_utc"])
            if best_close is None or last_c > best_close:
                best_close = last_c
                best_df = cand
                best_closed = closed

        if (best_df is not None and _is_frame_fresh(best_closed, target_delta, as_of_ts)) or not allow_disk:
            return best_df if best_df is not None else pd.DataFrame()

        raw_tf = tf.strip()
        low_tf = raw_tf.lower()
        ohlcv_dir = getattr(self.settings, "ohlcv_dir", None) if self.settings is not None else None
        if ohlcv_dir:
            try:
                from .ohlcv_store import ParquetOHLCVStore

                store_p = ParquetOHLCVStore(ohlcv_dir)
                variants: list[str] = []
                if raw_tf == "1M":
                    variants.append("1M")
                elif low_tf in ("1m", "1min"):
                    variants.append("1min")
                else:
                    if low_tf.endswith("m") and low_tf[:-1].isdigit():
                        variants.append(f"{low_tf[:-1]}min")
                    variants.append(raw_tf)
                    if low_tf not in variants:
                        variants.append(low_tf)
                    if low_tf.endswith("min") and low_tf[:-3].isdigit():
                        m_short = f"{low_tf[:-3]}m"
                        if m_short not in variants:
                            variants.append(m_short)
                for tf_variant in variants:
                    stored = store_p.load_frame(tf_variant, symbol)
                    if isinstance(stored, pd.DataFrame) and not stored.empty:
                        trimmed = stored.tail(260).reset_index(drop=True)
                        closed_disk = _filter_closed_df(trimmed, tf, as_of_ts)
                        if not closed_disk.empty and _frame_matches_tf_step(closed_disk, target_delta):
                            last_d = pd.Timestamp(closed_disk.iloc[-1]["_close_utc"])
                            if best_close is None or last_d > best_close:
                                best_close = last_d
                                best_df = trimmed
                                best_closed = closed_disk
                            break
            except Exception:
                pass

        if not _is_frame_fresh(best_closed, target_delta, as_of_ts):
            fetch_sync = getattr(self.market_data, "fetch_rates_sync", None) if self.market_data is not None else None
            md_connected = bool(getattr(self.market_data, "connected", True)) if self.market_data is not None else False
            if callable(fetch_sync) and md_connected:
                try:
                    fetch_tf = "1min" if low_tf in ("1m", "1min") and raw_tf != "1M" else raw_tf
                    fetched = fetch_sync(symbol, fetch_tf, count=260)
                    if isinstance(fetched, pd.DataFrame) and not fetched.empty:
                        closed_f = _filter_closed_df(fetched, tf, as_of_ts)
                        if not closed_f.empty and _frame_matches_tf_step(closed_f, target_delta):
                            last_f = pd.Timestamp(closed_f.iloc[-1]["_close_utc"])
                            if best_close is None or last_f > best_close:
                                best_close = last_f
                                best_df = fetched
                                best_closed = closed_f
                except Exception:
                    pass

        return best_df if best_df is not None else pd.DataFrame()

    def _collect_open_boss_positions_snapshot(self, live_mode: bool) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        if live_mode and self.live_executor is not None and hasattr(self.live_executor, "open_positions"):
            try:
                for p in self.live_executor.open_positions():
                    if str(p.get("origin", "")).strip() == "flow_BOSS":
                        out.append(
                            {
                                "symbol": str(p.get("symbol") or ""),
                                "side": str(p.get("side") or ""),
                                "entry_price": float(p.get("entry_price") or 0.0),
                            }
                        )
            except Exception:
                pass
        elif self.store is not None:
            try:
                for p in self.store.get_open_positions():
                    out.append(
                        {
                            "symbol": str(p.symbol),
                            "side": str(p.side),
                            "entry_price": float(p.entry_price),
                        }
                    )
            except Exception:
                pass
        return out[:10]

    def resolve_runtime_aux_context(
        self,
        symbol: str,
        *,
        ltf_tf: str,
        mtf_tf: str,
        as_of: Any,
    ) -> dict[str, Any]:
        as_of_ts = _to_utc_timestamp(as_of)
        m_tf = resolve_micro_tf(ltf_tf)
        m_df = self._lookup_symbol_frame(symbol, m_tf, as_of_ts) if m_tf else pd.DataFrame()
        if m_tf and not m_df.empty:
            m_closed_chk = _filter_closed_df(m_df, m_tf, as_of_ts)
            if not _is_micro_frame_usable(m_closed_chk, _resolve_tf_delta(m_tf), as_of_ts):
                ltf_probe = self._lookup_symbol_frame(symbol, ltf_tf, as_of_ts, allow_disk=False)
                ltf_probe_closed = _filter_closed_df(ltf_probe, ltf_tf, as_of_ts) if not ltf_probe.empty else pd.DataFrame()
                if ltf_probe_closed.empty or _is_frame_fresh(ltf_probe_closed, _resolve_tf_delta(ltf_tf), as_of_ts):
                    m_df = pd.DataFrame()

        peer_syms = ["EURUSDc", "GBPUSDc", "XAUUSDc", "BTCUSDc", "USOILc", "USTECc", "US500c", "DXY"]
        peer_frames: dict[str, pd.DataFrame] = {}
        for p_sym in peer_syms:
            if p_sym.casefold() == (symbol or "").strip().casefold():
                continue
            p_df = self._lookup_symbol_frame(p_sym, mtf_tf, as_of_ts)
            if not p_df.empty:
                peer_frames[p_sym] = p_df

        with self._lock:
            live_mode = bool(self._config.get("live_mode", False))
            ext_pos = bool(self._config.get("enable_external_positioning", True))
            min_score = max(0, min(100, int(self._config.get("min_score", 75))))
            prev_watch = (self._watch_list.get((symbol or "").strip().casefold()) or {}).get("watch_plan")

        return {
            "micro_tf": m_tf,
            "micro_df": m_df if not m_df.empty else None,
            "peer_frames": peer_frames or None,
            "previous_watch_plan": dict(prev_watch) if isinstance(prev_watch, dict) else None,
            "open_boss_positions": self._collect_open_boss_positions_snapshot(live_mode),
            "enable_external_positioning": ext_pos,
            "min_score": min_score,
            "data_dir": self.data_dir,
        }

    def update_config(
        self,
        *,
        enabled: bool | None = None,
        model: str | None = None,
        effort: str | None = None,
        timeout_seconds: int | None = None,
        notify_telegram: bool | None = None,
        execute_entries: bool | None = None,
        auto_execute_closes: bool | None = None,
        min_close_score: int | None = None,
        live_mode: bool | None = None,
        min_score: int | None = None,
        cooldown_seconds: int | None = None,
        max_open_per_symbol: int | None = None,
        enable_break_even: bool | None = None,
        watch_wait_bars: int | None = None,
        enable_external_positioning: bool | None = None,
        max_workers: int | None = None,
    ) -> dict[str, Any]:
        should_ensure_workers = False
        with self._lock:
            prev_cfg = dict(self._config)
            if enabled is not None:
                self._config["enabled"] = bool(enabled)
            if model is not None and model.strip():
                self._config["model"] = model.strip()
            if effort is not None:
                self._config["effort"] = _normalize_boss_effort(effort)
            if timeout_seconds is not None:
                self._config["timeout_seconds"] = max(60, min(600, int(timeout_seconds)))
            if notify_telegram is not None:
                self._config["notify_telegram"] = bool(notify_telegram)
            if execute_entries is not None:
                self._config["execute_entries"] = bool(execute_entries)
            if auto_execute_closes is not None:
                self._config["auto_execute_closes"] = bool(auto_execute_closes)
            if min_close_score is not None:
                self._config["min_close_score"] = max(0, min(100, int(min_close_score)))
            if live_mode is not None:
                self._config["live_mode"] = bool(live_mode)
            if min_score is not None:
                self._config["min_score"] = max(0, min(100, int(min_score)))
            if cooldown_seconds is not None:
                self._config["cooldown_seconds"] = max(0, min(3600, int(cooldown_seconds)))
            if max_open_per_symbol is not None:
                self._config["max_open_per_symbol"] = max(1, min(10, int(max_open_per_symbol)))
            if enable_break_even is not None:
                self._config["enable_break_even"] = bool(enable_break_even)
            if watch_wait_bars is not None:
                self._config["watch_wait_bars"] = max(0, min(12, int(watch_wait_bars)))
            if enable_external_positioning is not None:
                self._config["enable_external_positioning"] = bool(enable_external_positioning)
            if max_workers is not None:
                self._config["max_workers"] = max(1, min(6, int(max_workers)))
                if any(w.is_alive() for w in self._workers):
                    should_ensure_workers = True
            self._settings_file.parent.mkdir(parents=True, exist_ok=True)
            tmp_settings = self._settings_file.parent / (
                f".{self._settings_file.name}.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}.tmp"
            )
            try:
                tmp_settings.write_text(
                    json.dumps(self._config, indent=2, ensure_ascii=False),
                    encoding="utf-8",
                )
                last_err: OSError | None = None
                for attempt in range(6):
                    try:
                        os.replace(tmp_settings, self._settings_file)
                        last_err = None
                        break
                    except PermissionError as exc:
                        last_err = exc
                        time.sleep(0.015 * (attempt + 1))
                if last_err is not None:
                    raise last_err
            except Exception:
                self._config = prev_cfg
                raise
            finally:
                if tmp_settings.exists():
                    try:
                        tmp_settings.unlink()
                    except OSError:
                        pass
            cfg_copy = dict(self._config)
        if should_ensure_workers:
            self.start()
        return cfg_copy

    def _manage_break_even_on_tick(self, quote: Any) -> None:
        if self.store is None:
            return
        with self._lock:
            if not self._config.get("enable_break_even", True):
                return
        sym = str(getattr(quote, "symbol", "") or "").strip()
        if not sym:
            return
        try:
            open_pos = self.store.get_open_positions()
        except Exception:
            return
        active_ids = {str(p.position_id) for p in open_pos}
        with self._lock:
            self._be_done_ids.intersection_update(active_ids)
            for stale_id in [k for k in self._initial_risk_by_id if k not in active_ids]:
                self._initial_risk_by_id.pop(stale_id, None)
        try:
            bid = Decimal(str(getattr(quote, "bid", 0)))
            ask = Decimal(str(getattr(quote, "ask", 0)))
        except Exception:
            return
        if not (bid.is_finite() and ask.is_finite()) or bid <= Decimal("0") or ask <= Decimal("0"):
            return
        for p in open_pos:
            if str(p.symbol).casefold() != sym.casefold():
                continue
            pid = str(p.position_id)
            with self._lock:
                if pid in self._be_done_ids:
                    continue
                init_r = self._initial_risk_by_id.get(pid)
            if init_r is None or init_r <= Decimal("0"):
                lc_risk: Decimal | None = None
                if self.store is not None and hasattr(self.store, "get_position_lifecycle"):
                    try:
                        lc_row = self.store.get_position_lifecycle(pid)
                        if isinstance(lc_row, dict):
                            cand_r = lc_row.get("initial_risk")
                            if isinstance(cand_r, Decimal) and cand_r > Decimal("0"):
                                lc_risk = cand_r
                    except Exception:
                        lc_risk = None
                if lc_risk is not None:
                    init_r = lc_risk
                elif p.stop_loss > Decimal("0") and (
                    (p.side == "buy" and p.stop_loss < p.entry_price)
                    or (p.side != "buy" and p.stop_loss > p.entry_price)
                ):
                    init_r = abs(p.entry_price - p.stop_loss)
                    if init_r > Decimal("0") and self.store is not None and hasattr(self.store, "save_position_lifecycle"):
                        try:
                            self.store.save_position_lifecycle(pid, initial_risk=init_r)
                        except Exception:
                            pass
                else:
                    init_r = Decimal("0")
                if init_r > Decimal("0"):
                    with self._lock:
                        self._initial_risk_by_id[pid] = init_r
            if init_r <= Decimal("0"):
                continue
            if p.side == "buy":
                if p.stop_loss >= p.entry_price:
                    with self._lock:
                        self._be_done_ids.add(pid)
                    continue
                if bid >= p.entry_price + init_r and p.entry_price > p.stop_loss and bid > p.entry_price:
                    self.store.update_position_stop_loss(pid, p.entry_price)
                    with self._lock:
                        self._be_done_ids.add(pid)
            else:
                if p.stop_loss > Decimal("0") and p.stop_loss <= p.entry_price:
                    with self._lock:
                        self._be_done_ids.add(pid)
                    continue
                if ask <= p.entry_price - init_r and (p.stop_loss <= Decimal("0") or p.entry_price < p.stop_loss) and ask < p.entry_price:
                    self.store.update_position_stop_loss(pid, p.entry_price)
                    with self._lock:
                        self._be_done_ids.add(pid)

    def _evaluate_wait_watch_on_tick(self, quote: Any) -> None:
        sym = str(getattr(quote, "symbol", "") or "").strip()
        if not sym:
            return
        has_source = (
            self.market_data is not None
            or self.auto_manager is not None
            or self.experimental_flows is not None
            or bool(getattr(self.settings, "ohlcv_dir", None))
        )
        if not has_source:
            return
        sym_cf = sym.casefold()
        with self._lock:
            watch = self._watch_list.get(sym_cf)
            if watch is None:
                return
            watch = dict(watch)

        q_msc = int(getattr(quote, "time_msc", 0))
        as_of_ts = _to_utc_timestamp(q_msc)
        min_bucket = q_msc // 60_000
        allow_disk = min_bucket != int(watch.get("last_probe_min_bucket", -1))
        if allow_disk:
            with self._lock:
                cur_b = self._watch_list.get(sym_cf)
                if cur_b is not None:
                    cur_b["last_probe_min_bucket"] = min_bucket

        ltf_tf = str(watch.get("ltf_tf") or "5m")
        micro_tf = str(watch.get("micro_tf") or resolve_micro_tf(ltf_tf) or "")
        ltf_raw = self._lookup_symbol_frame(sym, ltf_tf, as_of_ts, allow_disk=allow_disk)
        ltf_closed = _filter_closed_df(ltf_raw, ltf_tf, as_of_ts)
        micro_raw = (
            self._lookup_symbol_frame(sym, micro_tf, as_of_ts, allow_disk=allow_disk)
            if micro_tf
            else pd.DataFrame()
        )
        micro_closed = _filter_closed_df(micro_raw, micro_tf, as_of_ts) if micro_tf else pd.DataFrame()
        if micro_tf and not micro_closed.empty and not _is_micro_frame_usable(micro_closed, _resolve_tf_delta(micro_tf), as_of_ts):
            micro_raw = pd.DataFrame()
            micro_closed = pd.DataFrame()

        if ltf_closed.empty and micro_closed.empty:
            return

        created_raw = str(watch.get("created_as_of_iso") or "").strip()
        created_ts = _to_utc_timestamp(created_raw) if created_raw else None

        latest_ltf_iso = ""
        new_ltf_bar = False
        if not ltf_closed.empty:
            ltf_c_ts = pd.Timestamp(ltf_closed.iloc[-1]["_close_utc"])
            latest_ltf_iso = ltf_c_ts.isoformat()
            prev_ltf_iso = str(watch.get("last_ltf_close_iso") or "")
            if latest_ltf_iso != prev_ltf_iso:
                if prev_ltf_iso or created_ts is None or ltf_c_ts > created_ts:
                    new_ltf_bar = True

        latest_micro_iso = ""
        new_micro_bar = False
        if not micro_closed.empty:
            mic_c_ts = pd.Timestamp(micro_closed.iloc[-1]["_close_utc"])
            latest_micro_iso = mic_c_ts.isoformat()
            prev_mic_iso = str(watch.get("last_micro_close_iso") or "")
            if latest_micro_iso != prev_mic_iso:
                if prev_mic_iso or created_ts is None or mic_c_ts > created_ts:
                    new_micro_bar = True

        if not new_ltf_bar and not new_micro_bar:
            return

        with self._lock:
            cur = self._watch_list.get(sym_cf)
            if cur is None:
                return
            if new_ltf_bar:
                cur["last_ltf_close_iso"] = latest_ltf_iso
                cur["remaining_bars"] = int(cur.get("remaining_bars", 0)) - 1
            if new_micro_bar:
                cur["last_micro_close_iso"] = latest_micro_iso
            rem = int(cur.get("remaining_bars", 0))

        w_plan = watch.get("watch_plan") if isinstance(watch.get("watch_plan"), dict) else None
        exp_side = w_plan.get("expected_side") if w_plan is not None else None
        inv_px = (
            float(w_plan["invalidation_price"])
            if (w_plan is not None and w_plan.get("invalidation_price") is not None)
            else None
        )

        if new_ltf_bar and not ltf_closed.empty and inv_px is not None:
            last_ltf_cl = float(ltf_closed.iloc[-1]["close"])
            if (exp_side == "long" and last_ltf_cl < inv_px) or (exp_side == "short" and last_ltf_cl > inv_px):
                with self._lock:
                    self._watch_list.pop(sym_cf, None)
                return

        micro_confirmed = False
        if (
            new_micro_bar
            and not micro_closed.empty
            and w_plan is not None
            and isinstance(w_plan.get("ideal_entry_zone"), list)
            and len(w_plan["ideal_entry_zone"]) == 2
        ):
            z_lo = float(w_plan["ideal_entry_zone"][0])
            z_hi = float(w_plan["ideal_entry_zone"][1])
            recent_m = micro_closed.tail(2)
            m_touched = bool(
                float(recent_m["low"].min()) <= z_hi and float(recent_m["high"].max()) >= z_lo
            )
            if m_touched:
                last_m = micro_closed.iloc[-1]
                m_o = float(last_m["open"])
                m_h = float(last_m["high"])
                m_l = float(last_m["low"])
                m_c = float(last_m["close"])
                m_span = max(m_h - m_l, 1e-9)
                m_struct = _detect_micro_structure(micro_closed)
                m_brk = m_struct.get("last_body_break")
                m_ago = m_struct.get("bars_ago")

                if inv_px is not None and (
                    (exp_side == "long" and m_c < inv_px) or (exp_side == "short" and m_c > inv_px)
                ):
                    micro_confirmed = False
                elif exp_side == "long":
                    lo_wick_r = (min(m_o, m_c) - m_l) / m_span
                    close_pos = (m_c - m_l) / m_span
                    has_bull_reject = m_c >= z_lo and (
                        (m_c >= m_o and lo_wick_r >= 0.35)
                        or (m_l < z_lo and m_c > m_o and close_pos >= 0.75)
                    )
                    has_bull_brk = m_brk == "bullish_bos_choch" and m_ago in (0, 1)
                    micro_confirmed = bool(has_bull_reject or has_bull_brk)
                elif exp_side == "short":
                    up_wick_r = (m_h - max(m_o, m_c)) / m_span
                    close_from_hi = (m_h - m_c) / m_span
                    has_bear_reject = m_c <= z_hi and (
                        (m_c <= m_o and up_wick_r >= 0.35)
                        or (m_h > z_hi and m_c < m_o and close_from_hi >= 0.75)
                    )
                    has_bear_brk = m_brk == "bearish_bos_choch" and m_ago in (0, 1)
                    micro_confirmed = bool(has_bear_reject or has_bear_brk)
                else:
                    max_wick_r = max(m_h - max(m_o, m_c), min(m_o, m_c) - m_l) / m_span
                    micro_confirmed = bool((m_brk is not None and m_ago == 0) or max_wick_r >= 0.35)

        ltf_zone_touched = False
        has_fresh_reaction = False
        htf_tf = str(watch.get("htf_tf") or "4h")
        mtf_tf = str(watch.get("mtf_tf") or "1h")
        htf_raw: pd.DataFrame | None = None
        mtf_raw: pd.DataFrame | None = None

        if new_ltf_bar and not ltf_closed.empty:
            last_ltf_row = ltf_closed.iloc[-1]
            last_bar_o = float(last_ltf_row["open"])
            last_bar_hi = float(last_ltf_row["high"])
            last_bar_lo = float(last_ltf_row["low"])
            last_bar_c = float(last_ltf_row["close"])
            if (
                w_plan is not None
                and isinstance(w_plan.get("ideal_entry_zone"), list)
                and len(w_plan["ideal_entry_zone"]) == 2
            ):
                z_lo = float(w_plan["ideal_entry_zone"][0])
                z_hi = float(w_plan["ideal_entry_zone"][1])
                if last_bar_lo <= z_hi and last_bar_hi >= z_lo:
                    ltf_span = max(last_bar_hi - last_bar_lo, 1e-9)
                    ltf_struct = _detect_micro_structure(ltf_closed)
                    ltf_brk = ltf_struct.get("last_body_break")
                    ltf_ago = ltf_struct.get("bars_ago")
                    if exp_side == "long":
                        lo_wick_r = (min(last_bar_o, last_bar_c) - last_bar_lo) / ltf_span
                        has_bull_bar = last_bar_c >= last_bar_o and last_bar_c >= z_lo
                        has_bull_wick = lo_wick_r >= 0.25 and last_bar_c >= z_lo
                        has_bull_brk = ltf_brk == "bullish_bos_choch" and ltf_ago in (0, 1)
                        ltf_zone_touched = bool(has_bull_bar or has_bull_wick or has_bull_brk)
                    elif exp_side == "short":
                        up_wick_r = (last_bar_hi - max(last_bar_o, last_bar_c)) / ltf_span
                        has_bear_bar = last_bar_c <= last_bar_o and last_bar_c <= z_hi
                        has_bear_wick = up_wick_r >= 0.25 and last_bar_c <= z_hi
                        has_bear_brk = ltf_brk == "bearish_bos_choch" and ltf_ago in (0, 1)
                        ltf_zone_touched = bool(has_bear_bar or has_bear_wick or has_bear_brk)
                    else:
                        ltf_zone_touched = True

            htf_raw = self._lookup_symbol_frame(sym, htf_tf, as_of_ts, allow_disk=True)
            mtf_raw = self._lookup_symbol_frame(sym, mtf_tf, as_of_ts, allow_disk=True)
            htf_closed = _filter_closed_df(htf_raw, htf_tf, as_of_ts)
            mtf_closed = _filter_closed_df(mtf_raw, mtf_tf, as_of_ts)
            mid_f = (float(quote.bid) + float(quote.ask)) / 2.0
            ltf_snap = _build_tf_snapshot(ltf_raw, ltf_tf, as_of_ts, max_candles=45)
            liq = _collect_liquidity_context(
                sym,
                htf_closed,
                mtf_closed,
                ltf_closed,
                mid_f,
                float(ltf_snap.get("atr") or 0.0),
                as_of_ts=as_of_ts,
            )
            has_fresh_reaction = any(
                r.get("bars_ago") == 0 and r.get("reaction") in ("sweep_reject", "body_break")
                for r in liq.get("recent_reactions", [])
            )

        if micro_confirmed or ltf_zone_touched or has_fresh_reaction:
            rem_wakeups = int(watch.get("remaining_wakeups", 3))
            last_wakeup_msc = int(watch.get("last_wakeup_msc", 0))
            ltf_delta_obj = _resolve_tf_delta(ltf_tf)
            min_gap_msc = (
                max(120_000, int(ltf_delta_obj.total_seconds() * 1000))
                if ltf_delta_obj is not None
                else 180_000
            )
            if rem_wakeups <= 0:
                with self._lock:
                    self._watch_list.pop(sym_cf, None)
                return
            if last_wakeup_msc > 0 and (q_msc - last_wakeup_msc) < min_gap_msc:
                return
            with self._lock:
                self._watch_list.pop(sym_cf, None)
            if htf_raw is None:
                htf_raw = self._lookup_symbol_frame(sym, htf_tf, as_of_ts, allow_disk=True)
            if mtf_raw is None:
                mtf_raw = self._lookup_symbol_frame(sym, mtf_tf, as_of_ts, allow_disk=True)
            if ltf_raw.empty:
                ltf_raw = self._lookup_symbol_frame(sym, ltf_tf, as_of_ts, allow_disk=True)
            aux = self.resolve_runtime_aux_context(sym, ltf_tf=ltf_tf, mtf_tf=mtf_tf, as_of=q_msc)
            if not micro_raw.empty:
                aux["micro_tf"] = micro_tf
                aux["micro_df"] = micro_raw
            if w_plan is not None:
                aux["previous_watch_plan"] = w_plan
            trigger_tag = "micro" if micro_confirmed else "ltf"
            payload = build_signal_review_payload(
                signal_id=f"WATCH:{sym}:{q_msc}",
                mode=str(watch.get("mode") or "paper"),
                as_of=q_msc,
                symbol=sym,
                bid=float(quote.bid),
                ask=float(quote.ask),
                htf_tf=htf_tf,
                mtf_tf=mtf_tf,
                ltf_tf=ltf_tf,
                htf_df=htf_raw,
                mtf_df=mtf_raw,
                ltf_df=ltf_raw,
                min_net_rr=float(watch.get("min_net_rr") or 1.5),
                notes=f"watch_wakeup:{trigger_tag}",
                **aux,
            )
            self.enqueue_entry(
                {
                    "flow_id": f"WATCH({watch.get('flow_id', 'BOSS')})",
                    "origin_flow_id": str(watch.get("flow_id") or "BOSS"),
                    "payload": payload,
                    "bypass_cooldown": True,
                    "watch_remaining_bars": max(0, rem),
                    "watch_remaining_wakeups": max(0, rem_wakeups - 1),
                    "watch_wakeup_msc": q_msc,
                }
            )
        elif new_ltf_bar and rem <= 0:
            with self._lock:
                self._watch_list.pop(sym_cf, None)

    def process_tick(self, quote: Any) -> None:
        if self.service is not None:
            self.service.process_tick(quote)
        self._evaluate_wait_watch_on_tick(quote)

    def start(self) -> None:
        with self._lock:
            target_workers = max(1, min(6, int(self._config.get("max_workers", 3))))
            self._workers = [w for w in self._workers if w.is_alive()]
            if len(self._workers) >= target_workers:
                self._worker = self._workers[0]
                return
            self._stop_event.clear()
            while len(self._workers) < target_workers:
                idx = len(self._workers) + 1
                worker = threading.Thread(
                    target=self._worker_loop,
                    name=f"boss-signal-review-{idx}",
                    daemon=True,
                )
                worker.start()
                self._workers.append(worker)
            self._worker = self._workers[0] if self._workers else None

    def stop(self, timeout: float = 3.0) -> None:
        self._stop_event.set()
        with self._queue_cond:
            self._queue_cond.notify_all()
            workers = list(self._workers)
        for worker in workers:
            if worker.is_alive():
                worker.join(timeout=timeout)
        with self._lock:
            self._workers = [w for w in self._workers if w.is_alive()]
            self._worker = self._workers[0] if self._workers else None

    def is_enabled(self) -> bool:
        with self._lock:
            return bool(self._config.get("enabled", True))

    def is_live_mode(self) -> bool:
        with self._lock:
            return bool(self._config.get("enabled", True) and self._config.get("live_mode", False))

    def queue_size(self) -> int:
        with self._lock:
            raw_q = max(0, self._queue.qsize() - len(self._cancelled_job_ids))
            return max(len(self._pending_jobs), raw_q)

    def find_inflight_job(
        self,
        flow_id: str,
        *,
        trigger_source: str | None = None,
    ) -> dict[str, Any] | None:
        target_fid = _normalize_origin_flow_id(flow_id)
        if not target_fid:
            return None
        target_src = trigger_source.strip().lower() if trigger_source else None
        now_mono = time.monotonic()
        with self._lock:
            for act in self._active_jobs.values():
                act_fid = str(act.get("origin_flow_id") or "").upper()
                act_src = str(act.get("trigger_source") or "auto").lower()
                if act_fid == target_fid and (target_src is None or act_src == target_src):
                    st_mono = float(act.get("started_mono") or now_mono)
                    return {
                        **{k: v for k, v in act.items() if not k.endswith("_mono")},
                        "state": "running",
                        "position": 0,
                        "elapsed_seconds": max(0, int(round(now_mono - st_mono))),
                    }
            for idx, p_job in enumerate(self._pending_jobs.values(), 1):
                p_fid = str(p_job.get("origin_flow_id") or "").upper()
                p_src = str(p_job.get("trigger_source") or "auto").lower()
                if p_fid == target_fid and (target_src is None or p_src == target_src):
                    q_mono = float(p_job.get("queued_mono") or now_mono)
                    return {
                        **{k: v for k, v in p_job.items() if not k.endswith("_mono")},
                        "state": "queued",
                        "position": idx,
                        "wait_seconds": max(0, int(round(now_mono - q_mono))),
                    }
        return None

    def cancel_pending_job(self, job_id: str) -> dict[str, Any]:
        jid = str(job_id or "").strip()
        if not jid:
            return {"ok": False, "reason": "not_found", "message": "Thiếu mã job cần hủy."}
        with self._lock:
            if jid in self._active_jobs:
                return {
                    "ok": False,
                    "reason": "already_running",
                    "message": "Tín hiệu này đang được AI chấm điểm, không thể hủy giữa chừng.",
                }
            meta = self._pending_jobs.pop(jid, None)
            if meta is None:
                return {
                    "ok": False,
                    "reason": "not_found",
                    "message": "Mục này không còn nằm trong hàng đợi.",
                }
            self._cancelled_job_ids.add(jid)
        clean_meta = {k: v for k, v in meta.items() if not k.endswith("_mono")}
        logger.info(
            "🧠 [BOSS] Người dùng đã hủy mục chờ %s (%s · %s) khỏi hàng đợi.",
            clean_meta.get("signal_id"),
            clean_meta.get("flow_id"),
            clean_meta.get("symbol"),
        )
        return {"ok": True, "cancelled": clean_meta}

    def record_notify_error(self, flow_id: str, error: str) -> None:
        msg = f"[{flow_id}] {error}".strip()
        with self._lock:
            self._error_count += 1
            self._last_error = msg

    def _count_open_for_symbol(self, symbol: str, live_mode: bool) -> int | None:
        sym_cf = symbol.strip().casefold()
        if live_mode:
            if self.live_executor is not None and hasattr(self.live_executor, "open_positions"):
                try:
                    pos_list = self.live_executor.open_positions()
                    return sum(
                        1
                        for p in pos_list
                        if str(p.get("symbol", "")).strip().casefold() == sym_cf
                        and str(p.get("origin", "")).strip() == "flow_BOSS"
                    )
                except Exception:
                    return None
            return 0
        if self.store is not None:
            try:
                return sum(
                    1
                    for p in self.store.get_open_positions()
                    if str(p.symbol).strip().casefold() == sym_cf
                )
            except Exception:
                return None
        return 0

    def enqueue_entry(self, event: dict[str, Any]) -> bool:
        payload = event.get("payload") if isinstance(event, dict) else None
        symbol = str((payload or {}).get("symbol") or event.get("symbol") or "").strip()
        sym_cf = symbol.casefold()
        bypass_cd = bool(event.get("bypass_cooldown"))
        trig_src = str(event.get("trigger_source") or "auto").strip().lower()
        sig_id = (payload or {}).get("signal_id")
        flow_lbl = event.get("flow_id") if isinstance(event, dict) else None
        origin_fid = _normalize_origin_flow_id(
            flow_lbl,
            event.get("origin_flow_id") if isinstance(event, dict) else None,
        )
        now_mono = time.monotonic()

        with self._lock:
            if not self._config.get("enabled", True):
                logger.info(
                    "🧠 [BOSS] Bỏ qua tín hiệu %s từ %s (%s) do Luồng Boss đang TẮT.",
                    sig_id,
                    flow_lbl,
                    symbol,
                )
                return False
            if origin_fid:
                if trig_src == "manual":
                    for act in self._active_jobs.values():
                        if (
                            str(act.get("origin_flow_id") or "").upper() == origin_fid
                            and str(act.get("trigger_source") or "auto").lower() == "manual"
                        ):
                            self._deduped_count += 1
                            logger.info(
                                "🧠 [BOSS] Bỏ qua xếp trùng %s vì %s đang được AI chấm điểm.",
                                sig_id,
                                flow_lbl,
                            )
                            return False
                for p_job in self._pending_jobs.values():
                    if (
                        str(p_job.get("origin_flow_id") or "").upper() == origin_fid
                        and str(p_job.get("trigger_source") or "auto").lower() == trig_src
                    ):
                        self._deduped_count += 1
                        logger.info(
                            "🧠 [BOSS] Bỏ qua xếp trùng %s vì %s đã có sẵn trong hàng đợi.",
                            sig_id,
                            flow_lbl,
                        )
                        return False
            is_watch = str(flow_lbl or "").strip().upper().startswith("WATCH(")
            if is_watch and sym_cf:
                for p_job in self._pending_jobs.values():
                    p_sym_cf = str(p_job.get("symbol") or "").strip().casefold()
                    p_is_watch = str(p_job.get("flow_id") or "").strip().upper().startswith("WATCH(")
                    if p_is_watch and p_sym_cf == sym_cf:
                        self._deduped_count += 1
                        logger.info(
                            "🧠 [BOSS] Bỏ qua xếp trùng %s vì %s đã có WATCH đang chờ cho %s.",
                            sig_id,
                            p_job.get("flow_id"),
                            symbol,
                        )
                        return False
            cd_secs = int(self._config.get("cooldown_seconds", 300))
            if not bypass_cd and sym_cf and cd_secs > 0:
                last_m = self._last_enqueue_mono_by_symbol.get(sym_cf)
                if last_m is not None and (now_mono - last_m) < cd_secs:
                    self._deduped_count += 1
                    rem_cd = max(0, int(round(cd_secs - (now_mono - last_m))))
                    logger.info(
                        "🧠 [BOSS] Bỏ qua tín hiệu %s từ %s (%s) do đang trong thời gian chờ cooldown (%ss còn lại).",
                        sig_id,
                        flow_lbl,
                        symbol,
                        rem_cd,
                    )
                    return False
            self._job_seq += 1
            job_id = str(
                (event.get("job_id") if isinstance(event, dict) else None)
                or f"bossjob-{int(time.time() * 1000)}-{self._job_seq}"
            )
            tfs_payload = (payload or {}).get("timeframes") if isinstance(payload, dict) else {}
            tfs_dict = tfs_payload if isinstance(tfs_payload, dict) else {}
            job_meta = {
                "job_id": job_id,
                "flow_id": str(flow_lbl or ""),
                "origin_flow_id": origin_fid,
                "symbol": symbol,
                "mode": str((payload or {}).get("mode") or "paper"),
                "trigger_source": trig_src,
                "signal_id": str(sig_id or ""),
                "ltf_tf": str((tfs_dict.get("ltf") or {}).get("tf") or ""),
                "mtf_tf": str((tfs_dict.get("mtf") or {}).get("tf") or ""),
                "htf_tf": str((tfs_dict.get("htf") or {}).get("tf") or ""),
                "queued_at": datetime.now(timezone.utc).isoformat(),
                "queued_mono": now_mono,
            }
            event_to_put = (
                {**event, "job_id": job_id, "_queued_mono": now_mono}
                if isinstance(event, dict)
                else event
            )
            target_workers = max(1, min(6, int(self._config.get("max_workers", 3))))
            alive_workers = sum(1 for w in self._workers if w.is_alive())
            need_start = alive_workers < target_workers
            try:
                self._queue.put_nowait(event_to_put)
            except queue.Full:
                self._dropped_count += 1
                logger.warning("[BOSS] Hàng đợi review đầy, bỏ qua tín hiệu %s", sig_id)
                return False
            self._pending_jobs[job_id] = job_meta
            if sym_cf and trig_src != "manual":
                self._last_enqueue_mono_by_symbol[sym_cf] = now_mono
            q_len = len(self._pending_jobs)
            self._queue_cond.notify_all()

        if need_start:
            self.start()
        logger.info(
            "🧠 [BOSS] Đã nhận tín hiệu %s từ %s (%s) vào hàng đợi | queue_size=%s",
            sig_id,
            flow_lbl,
            symbol,
            q_len,
        )
        return True

    def _append_review_record(self, record: dict[str, Any]) -> None:
        self._reviews_file.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(record, ensure_ascii=False)
        with self._lock:
            with self._reviews_file.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")

    def _should_execute_entry(self, review: dict[str, Any], min_score: int) -> tuple[bool, str]:
        decision = str(review.get("decision") or "").strip().upper()
        if decision != "ENTER_NOW":
            return False, f"decision={decision or 'UNKNOWN'}"
        score_raw = review.get("total_score")
        try:
            score = float(score_raw)
        except (TypeError, ValueError):
            return False, "invalid_total_score"
        if not math.isfinite(score):
            return False, "invalid_total_score"
        if score < float(min_score):
            return False, f"score {score} < min_score {min_score}"
        gate_failures = review.get("gate_failures")
        if isinstance(gate_failures, list) and len(gate_failures) > 0:
            return False, f"gate_failures={gate_failures}"
        la = review.get("lookahead_check")
        if isinstance(la, dict) and bool(la.get("future_data_found")):
            return False, "future_data_found"
        return True, "ok"

    def _extract_ai_setup(self, review: dict[str, Any]) -> dict[str, Any] | None:
        setup = review.get("setup")
        if isinstance(setup, dict):
            return setup
        if "side" in review and "stop_loss" in review and "take_profit" in review:
            return review
        return None

    def _execute_boss_entry(
        self,
        payload: dict[str, Any],
        review: dict[str, Any],
    ) -> dict[str, Any]:
        with self._lock:
            execute_entries = bool(self._config.get("execute_entries", True))
            live_mode = bool(self._config.get("live_mode", False))
            min_score = int(self._config.get("min_score", 75))
            max_open = int(self._config.get("max_open_per_symbol", 1))

        if not execute_entries:
            return {"executed": False, "reason": "execute_entries_disabled"}

        allowed, gate_reason = self._should_execute_entry(review, min_score)
        if not allowed:
            return {"executed": False, "reason": gate_reason}

        symbol = str(payload.get("symbol") or "").strip()
        open_count = self._count_open_for_symbol(symbol, live_mode)
        if open_count is None:
            return {"executed": False, "reason": "open_count_check_failed"}
        if open_count >= max_open:
            return {"executed": False, "reason": f"max_open_per_symbol ({max_open}) reached"}

        try:
            from . import liquidity_context

            as_of_ts = _to_utc_timestamp(payload.get("as_of"))
            news_reason = liquidity_context.check_news_blackout(symbol, as_of_ts)
            if not news_reason:
                news_reason = liquidity_context.check_news_blackout(symbol, datetime.now(timezone.utc))
            if news_reason:
                return {"executed": False, "reason": f"news_blackout: {news_reason}"}
        except Exception as exc:
            if live_mode:
                return {"executed": False, "reason": f"news_blackout_check_error: {exc}"}

        setup = self._extract_ai_setup(review)
        if not setup:
            return {"executed": False, "reason": "missing_ai_setup"}

        symbol = str(payload.get("symbol") or "").strip()
        side_raw = str(setup.get("side") or "").strip().lower()
        if side_raw not in ("long", "buy", "short", "sell"):
            return {"executed": False, "reason": f"invalid_ai_side: {side_raw}"}
        side_norm = "buy" if side_raw in ("long", "buy") else "sell"

        try:
            stop_dec = Decimal(str(setup.get("stop_loss")))
            tp_dec = Decimal(str(setup.get("take_profit")))
        except Exception as exc:
            return {"executed": False, "reason": f"invalid_ai_sl_tp: {exc}"}
        if not (stop_dec.is_finite() and tp_dec.is_finite()):
            return {"executed": False, "reason": "non_finite_ai_sl_tp"}
        if stop_dec <= Decimal("0") or tp_dec <= Decimal("0"):
            return {"executed": False, "reason": "non_positive_ai_sl_tp"}

        cur_price_info = payload.get("current_price") or {}
        try:
            cost_f = float(cur_price_info.get("round_trip_cost") or 0.0)
        except (TypeError, ValueError):
            cost_f = 0.0
        if not math.isfinite(cost_f) or cost_f < 0.0:
            cost_f = 0.0
        try:
            min_net_rr = float(payload.get("min_net_rr") or 1.5)
        except (TypeError, ValueError):
            min_net_rr = 1.5
        if not math.isfinite(min_net_rr) or min_net_rr <= 0.0:
            min_net_rr = 1.5

        mode_used = "live" if live_mode else "paper"
        ref_entry: Decimal | None = None
        if self.market_data is not None:
            if getattr(self.market_data, "connected", True) is not True:
                return {"executed": False, "mode": mode_used, "reason": "mt5_disconnected"}
            get_q = getattr(self.market_data, "get_latest_quote", None)
            if callable(get_q):
                try:
                    q = get_q(symbol)
                except Exception as exc:
                    return {"executed": False, "mode": mode_used, "reason": f"quote_error:{exc}"}
                if q is None:
                    return {"executed": False, "mode": mode_used, "reason": f"missing_live_quote:{symbol}"}
                try:
                    q_bid = Decimal(str(q.bid))
                    q_ask = Decimal(str(q.ask))
                except Exception:
                    return {"executed": False, "mode": mode_used, "reason": f"invalid_live_quote:{symbol}"}
                if not (q_bid.is_finite() and q_ask.is_finite() and q_bid > Decimal("0") and q_ask >= q_bid):
                    return {"executed": False, "mode": mode_used, "reason": f"invalid_live_quote:{symbol}"}
                age_fn = getattr(self.market_data, "get_quote_age_seconds", None)
                if callable(age_fn):
                    try:
                        q_age = age_fn(symbol)
                    except Exception:
                        q_age = None
                    if q_age is None:
                        return {"executed": False, "mode": mode_used, "reason": f"stale_quote:{symbol}:age=None"}
                    if isinstance(q_age, (int, float, Decimal)) and not isinstance(q_age, bool):
                        q_age_f = float(q_age)
                        if not math.isfinite(q_age_f) or q_age_f < 0.0 or q_age_f > float(MAX_QUOTE_AGE_SECONDS):
                            return {
                                "executed": False,
                                "mode": mode_used,
                                "reason": f"stale_quote:{symbol}:age={q_age_f:.1f}s",
                            }
                ref_entry = q_ask if side_norm == "buy" else q_bid
        if ref_entry is None and self.market_data is None and cur_price_info:
            raw_px = cur_price_info.get("ask" if side_norm == "buy" else "bid")
            if raw_px is not None:
                try:
                    ref_entry = Decimal(str(raw_px))
                except Exception:
                    ref_entry = None

        if ref_entry is None or not ref_entry.is_finite() or ref_entry <= Decimal("0"):
            return {"executed": False, "mode": mode_used, "reason": "missing_reference_price"}
        snapped_ok = False
        if not live_mode and self.service is not None and hasattr(self.service, "_get_supported_spec"):
            try:
                spec = self.service._get_supported_spec(symbol)
                stop_dec = ((stop_dec / spec.tick_size).to_integral_value() * spec.tick_size).quantize(
                    Decimal(1).scaleb(-spec.digits)
                )
                tp_dec = ((tp_dec / spec.tick_size).to_integral_value() * spec.tick_size).quantize(
                    Decimal(1).scaleb(-spec.digits)
                )
                snapped_ok = True
            except Exception:
                pass
        elif live_mode and self.live_executor is not None and hasattr(self.live_executor, "_snap_for_symbol"):
            try:
                stop_dec = self.live_executor._snap_for_symbol(symbol, stop_dec)
                tp_dec = self.live_executor._snap_for_symbol(symbol, tp_dec)
                snapped_ok = True
            except Exception:
                pass
        if not snapped_ok:
            try:
                from .symbol_specs import CENT_SYMBOL_SPECS

                spec_dict = next(
                    (v for k, v in CENT_SYMBOL_SPECS.items() if k.casefold() == symbol.casefold()),
                    None,
                )
                if spec_dict is not None:
                    t_sz = Decimal(str(spec_dict["trade_tick_size"]))
                    q_dig = Decimal(1).scaleb(-int(spec_dict["digits"]))
                    stop_dec = ((stop_dec / t_sz).to_integral_value() * t_sz).quantize(q_dig)
                    tp_dec = ((tp_dec / t_sz).to_integral_value() * t_sz).quantize(q_dig)
            except Exception:
                pass

        valid = (stop_dec < ref_entry < tp_dec) if side_norm == "buy" else (tp_dec < ref_entry < stop_dec)
        if not valid:
            return {"executed": False, "reason": "invalid_sl_tp_vs_current_price"}
        risk_f = abs(float(ref_entry - stop_dec)) + cost_f
        reward_f = abs(float(tp_dec - ref_entry)) - cost_f
        if not (math.isfinite(risk_f) and math.isfinite(reward_f)) or risk_f <= 0 or (reward_f / risk_f) < min_net_rr:
            return {"executed": False, "reason": f"net_rr_below_min ({min_net_rr})"}
        try:
            if live_mode:
                if self.live_executor is None:
                    return {"executed": False, "mode": mode_used, "reason": "live_executor_unavailable"}
                pos = self.live_executor.open_position_with_risk(
                    symbol,
                    side_norm,
                    stop_dec,
                    tp_dec,
                    origin="flow_BOSS",
                )
            else:
                if self.service is None:
                    return {"executed": False, "mode": mode_used, "reason": "paper_service_unavailable"}
                open_fn = self.service.open_position_with_risk
                paper_kwargs: dict[str, Any] = {}
                try:
                    sig_params = inspect.signature(open_fn).parameters
                    if "origin" in sig_params or any(
                        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig_params.values()
                    ):
                        paper_kwargs["origin"] = "flow_BOSS"
                except (TypeError, ValueError):
                    paper_kwargs["origin"] = "flow_BOSS"
                pos = open_fn(
                    symbol,
                    side_norm,
                    stop_dec,
                    tp_dec,
                    **paper_kwargs,
                )
            with self._lock:
                self._executed_count += 1
                if not live_mode:
                    init_r = abs(Decimal(str(pos.entry_price)) - Decimal(str(pos.stop_loss)))
                    if init_r > Decimal("0"):
                        self._initial_risk_by_id[str(pos.position_id)] = init_r
            logger.info(
                "🧠 [BOSS %s] AI Setup -> Mở lệnh %s %s (ID=%s): Entry=%s, SL=%s, TP=%s",
                mode_used.upper(),
                side_norm.upper(),
                symbol,
                pos.position_id,
                pos.entry_price,
                pos.stop_loss,
                pos.take_profit,
            )
            return {
                "executed": True,
                "mode": mode_used,
                "side": side_norm,
                "position_id": str(pos.position_id),
                "entry_price": float(pos.entry_price),
                "stop_loss": float(pos.stop_loss),
                "take_profit": float(pos.take_profit),
            }
        except Exception as exc:
            return {"executed": False, "mode": mode_used, "reason": str(exc)}

    def _notify_telegram_review(
        self,
        event: dict[str, Any],
        review: dict[str, Any],
        execution: dict[str, Any] | None = None,
    ) -> None:
        if not self.settings:
            return
        with self._lock:
            if not self._config.get("notify_telegram", True):
                return
        try:
            from .notifier import dispatch_telegram_notify, get_bot_token_for_symbol, get_chat_id_for_symbol

            symbol = str(event.get("symbol") or "")
            symbol_esc = html.escape(symbol)
            flow_id = html.escape(str(event.get("flow_id") or ""))
            decision = str(review.get("decision") or "UNKNOWN")
            decision_esc = html.escape(decision)
            score = html.escape(str(review.get("total_score", 0)))
            setup = self._extract_ai_setup(review) or {}
            setup_side = str(setup.get("side") or "-").upper()
            setup_side_esc = html.escape(setup_side)
            setup_entry = html.escape(str(setup.get("entry")))
            setup_sl = html.escape(str(setup.get("stop_loss")))
            setup_tp = html.escape(str(setup.get("take_profit")))
            net_rr = setup.get("net_rr")
            reason = html.escape(str(setup.get("setup_reason") or review.get("strongest_reason_against") or ""))
            rr_txt = html.escape(f"{float(net_rr):.2f}R" if isinstance(net_rr, (int, float)) else "N/A")
            exec_line = ""
            if isinstance(execution, dict):
                if execution.get("executed"):
                    exec_line = (
                        f"\n• <b>Boss vào lệnh ({html.escape(str(execution.get('mode') or '').upper())}):</b> "
                        f"<code>{html.escape(str(execution.get('position_id')))}</code> @ <code>{html.escape(str(execution.get('entry_price')))}</code>"
                    )
                else:
                    exec_line = f"\n• <b>Boss không vào lệnh:</b> {html.escape(str(execution.get('reason')))}"
            setup_line = (
                f"\n• <b>Setup AI:</b> {setup_side_esc} @ <code>{setup_entry}</code> | SL=<code>{setup_sl}</code> | TP=<code>{setup_tp}</code>"
                if setup_side in ("LONG", "SHORT", "BUY", "SELL")
                else ""
            )
            w_plan = _extract_watch_plan(review)
            watch_line = ""
            if w_plan is not None and decision.upper() == "WAIT_SETUP":
                wz = w_plan.get("ideal_entry_zone")
                wz_txt = html.escape(f"[{wz[0]} - {wz[1]}]" if isinstance(wz, list) and len(wz) == 2 else "POI")
                w_side_esc = html.escape(str(w_plan.get("expected_side") or "-").upper())
                w_trig_esc = html.escape(str(w_plan.get("trigger_condition") or ""))
                watch_line = f"\n• <b>Kế hoạch rình ({w_side_esc}):</b> {wz_txt} | {w_trig_esc}"
            text = (
                f"🧠 <b>[BOSS AI SETUP]</b> Đánh thức từ {flow_id} ({symbol_esc})\n"
                f"• <b>Quyết định:</b> <b>{decision_esc}</b> | Điểm: <b>{score}/100</b> | Net RR: <b>{rr_txt}</b>"
                f"{setup_line}{watch_line}"
                f"\n• <b>Nhận định:</b> {reason}"
                f"{exec_line}"
            )
            chat_id = get_chat_id_for_symbol(self.settings, symbol)
            token = get_bot_token_for_symbol(self.settings, symbol)
            dispatch_telegram_notify(self.settings, text, parse_mode="HTML", chat_id=chat_id, token=token)
        except Exception as exc:
            logger.debug("[BOSS] Lỗi gửi Telegram review: %s", exc)

    def _invoke_runner(
        self,
        payload: dict[str, Any],
        *,
        model: str,
        effort: str,
        timeout_seconds: int,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "prompt_path": self.prompt_path,
            "model": model,
        }
        try:
            params = inspect.signature(self._runner).parameters
            has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
            if has_varkw or "effort" in params:
                kwargs["effort"] = effort
            if has_varkw or "timeout_seconds" in params:
                kwargs["timeout_seconds"] = timeout_seconds
        except (TypeError, ValueError):
            pass
        return self._runner(payload, **kwargs)

    @staticmethod
    def _pre_llm_core_failures(payload: dict[str, Any]) -> list[str]:
        failures: list[str] = []
        tfs = payload.get("timeframes")
        if isinstance(tfs, dict) and tfs:
            for key in ("htf", "mtf", "ltf"):
                blk = tfs.get(key)
                candles = blk.get("candles") if isinstance(blk, dict) else None
                if not isinstance(candles, list) or len(candles) == 0:
                    failures.append(f"MISSING_{key.upper()}_CANDLES")
        cur = payload.get("current_price")
        if isinstance(cur, dict):
            try:
                bid_v = float(cur.get("bid") or 0.0)
                ask_v = float(cur.get("ask") or 0.0)
                if not (math.isfinite(bid_v) and math.isfinite(ask_v) and bid_v > 0.0 and ask_v >= bid_v):
                    failures.append("INVALID_CURRENT_PRICE")
            except (TypeError, ValueError):
                failures.append("INVALID_CURRENT_PRICE")
        return failures

    def process_event(self, event: dict[str, Any]) -> dict[str, Any]:
        payload = event.get("payload")
        if not isinstance(payload, dict):
            raise ValueError("Thiếu payload Signal Review.")

        with self._lock:
            model = str(self._config.get("model") or DEFAULT_BOSS_MODEL)
            effort = _normalize_boss_effort(self._config.get("effort"), default=DEFAULT_BOSS_EFFORT)
            timeout_seconds = max(60, min(600, int(self._config.get("timeout_seconds", DEFAULT_BOSS_TIMEOUT_SECONDS))))
            min_score = max(0, min(100, int(self._config.get("min_score", 75))))

        payload = {**payload, "min_score": min_score}

        now_iso = datetime.now(timezone.utc).isoformat()
        pre_failures = self._pre_llm_core_failures(payload)
        if pre_failures:
            review = {
                "signal_id": payload.get("signal_id"),
                "archetype": "NONE",
                "decision": "NO_SETUP",
                "total_score": 0,
                "setup": None,
                "watch_plan": None,
                "gate_failures": pre_failures,
                "missing_data": pre_failures,
                "warnings": ["Blocked pre-LLM due to incomplete core payload"],
            }
            execution = {"executed": False, "reason": f"pre_llm_gate:{','.join(pre_failures)}"}
            record = {
                "reviewed_at": now_iso,
                "status": "ok",
                "signal_id": payload.get("signal_id"),
                "flow_id": event.get("flow_id"),
                "trigger_source": str(event.get("trigger_source") or "auto"),
                "mode": payload.get("mode"),
                "symbol": payload.get("symbol"),
                "side": None,
                "entry": None,
                "stop_loss": None,
                "take_profit": None,
                "watch_plan": None,
                "model": model,
                "effort": effort,
                "elapsed_seconds": 0.0,
                "review": review,
                "execution": execution,
            }
            self._append_review_record(record)
            with self._lock:
                self._processed_count += 1
                self._last_error = None
                self._last_reviewed_at = now_iso
            return record

        started_mono = time.monotonic()
        try:
            review = self._invoke_runner(
                payload,
                model=model,
                effort=effort,
                timeout_seconds=timeout_seconds,
            )
            elapsed_seconds = round(max(0.0, time.monotonic() - started_mono), 2)
            execution = self._execute_boss_entry(payload, review)
            setup = self._extract_ai_setup(review) or {}
            watch_plan = _extract_watch_plan(review)
            if str(review.get("decision") or "").strip().upper() == "WAIT_SETUP":
                with self._lock:
                    watch_bars = int(self._config.get("watch_wait_bars", 4))
                    max_wakeups = min(max(1, watch_bars), 3)
                    is_watch_event = (
                        "watch_remaining_bars" in event
                        or str(event.get("flow_id") or "").strip().upper().startswith("WATCH(")
                    )
                    if is_watch_event:
                        raw_rem = event.get("watch_remaining_bars")
                        eff_rem = max(0, int(raw_rem)) if raw_rem is not None else max(0, watch_bars - 1)
                        raw_w = event.get("watch_remaining_wakeups")
                        eff_wakeups = (
                            max(0, int(raw_w))
                            if raw_w is not None
                            else max(0, min(eff_rem, max_wakeups))
                        )
                    else:
                        eff_rem = watch_bars
                        eff_wakeups = max_wakeups
                    sym_w = str(payload.get("symbol") or "").strip()
                    if sym_w and (eff_rem <= 0 or eff_wakeups <= 0):
                        self._watch_list.pop(sym_w.casefold(), None)
                    elif eff_rem > 0 and eff_wakeups > 0 and sym_w:
                        tfs = payload.get("timeframes") or {}
                        ltf_tf_w = str((tfs.get("ltf") or {}).get("tf") or "5m")
                        ltf_c = (tfs.get("ltf") or {}).get("candles") or []
                        last_c_iso = ltf_c[-1][0] if ltf_c else ""
                        mic_obj = tfs.get("micro") if isinstance(tfs.get("micro"), dict) else {}
                        mic_tf_w = str(mic_obj.get("tf") or resolve_micro_tf(ltf_tf_w) or "")
                        mic_c = mic_obj.get("candles") or []
                        last_mic_iso = mic_c[-1][0] if mic_c else ""
                        watch_fid = str(event.get("origin_flow_id") or event.get("flow_id") or "")
                        self._watch_list[sym_w.casefold()] = {
                            "flow_id": watch_fid,
                            "remaining_bars": eff_rem,
                            "remaining_wakeups": eff_wakeups,
                            "last_wakeup_msc": int(event.get("watch_wakeup_msc") or 0),
                            "ltf_tf": ltf_tf_w,
                            "micro_tf": mic_tf_w,
                            "mtf_tf": str((tfs.get("mtf") or {}).get("tf") or "1h"),
                            "htf_tf": str((tfs.get("htf") or {}).get("tf") or "4h"),
                            "last_ltf_close_iso": str(last_c_iso),
                            "last_micro_close_iso": str(last_mic_iso),
                            "created_as_of_iso": str(payload.get("as_of") or ""),
                            "last_probe_min_bucket": -1,
                            "mode": str(payload.get("mode") or "paper"),
                            "min_net_rr": float(payload.get("min_net_rr") or 1.5),
                            "watch_plan": watch_plan,
                        }
            record = {
                "reviewed_at": now_iso,
                "status": "ok",
                "signal_id": payload.get("signal_id"),
                "flow_id": event.get("flow_id"),
                "trigger_source": str(event.get("trigger_source") or "auto"),
                "mode": payload.get("mode"),
                "symbol": payload.get("symbol"),
                "side": setup.get("side") or (watch_plan.get("expected_side") if watch_plan else None),
                "entry": execution.get("entry_price") if execution.get("executed") else setup.get("entry"),
                "stop_loss": setup.get("stop_loss"),
                "take_profit": setup.get("take_profit"),
                "watch_plan": watch_plan,
                "model": model,
                "effort": effort,
                "elapsed_seconds": elapsed_seconds,
                "review": review,
                "execution": execution,
            }
            self._append_review_record(record)
            with self._lock:
                self._processed_count += 1
                self._last_error = None
                self._last_reviewed_at = now_iso
            logger.info(
                "🧠 [BOSS] Trigger=%s %s -> %s (%s/100) side=%s | executed=%s | %.1fs",
                event.get("flow_id"),
                payload.get("symbol"),
                review.get("decision"),
                review.get("total_score"),
                setup.get("side"),
                execution.get("executed"),
                elapsed_seconds,
            )
            self._notify_telegram_review(
                {
                    "symbol": payload.get("symbol"),
                    "flow_id": event.get("flow_id"),
                    "mode": payload.get("mode"),
                },
                review,
                execution,
            )
            return record
        except Exception as exc:
            elapsed_seconds = round(max(0.0, time.monotonic() - started_mono), 2)
            err_msg = str(exc)
            record = {
                "reviewed_at": now_iso,
                "status": "error",
                "signal_id": payload.get("signal_id"),
                "flow_id": event.get("flow_id"),
                "trigger_source": str(event.get("trigger_source") or "auto"),
                "mode": payload.get("mode"),
                "symbol": payload.get("symbol"),
                "model": model,
                "effort": effort,
                "elapsed_seconds": elapsed_seconds,
                "error": err_msg,
            }
            self._append_review_record(record)
            with self._lock:
                self._error_count += 1
                self._last_error = err_msg
                self._last_reviewed_at = now_iso
            logger.warning("🧠 [BOSS] Lỗi review %s (%.1fs): %s", payload.get("signal_id"), elapsed_seconds, err_msg)
            return record

    def _refresh_event_payload_on_start(
        self,
        event: dict[str, Any],
        wait_seconds: float,
    ) -> dict[str, Any]:
        old_payload = event.get("payload")
        if not isinstance(old_payload, dict) or self.market_data is None:
            return event
        get_q = getattr(self.market_data, "get_latest_quote", None)
        if not callable(get_q):
            return event
        symbol = str(old_payload.get("symbol") or "").strip()
        if not symbol:
            return event
        try:
            quote = get_q(symbol)
            if quote is None:
                return event
            bid_f = float(quote.bid)
            ask_f = float(quote.ask)
            q_msc = int(getattr(quote, "time_msc", 0) or 0)
        except Exception:
            return event
        if not (math.isfinite(bid_f) and math.isfinite(ask_f) and bid_f > 0 and ask_f > 0) or q_msc <= 0:
            return event
        try:
            old_ts = _to_utc_timestamp(old_payload.get("as_of"))
            new_ts = _to_utc_timestamp(q_msc)
        except Exception:
            return event
        if new_ts <= old_ts:
            return event

        raw_tfs = event.get("raw_timeframes") if isinstance(event.get("raw_timeframes"), dict) else {}
        old_tfs = old_payload.get("timeframes") if isinstance(old_payload.get("timeframes"), dict) else {}
        htf_tf = str(raw_tfs.get("htf") or (old_tfs.get("htf") or {}).get("tf") or "4h")
        mtf_tf = str(raw_tfs.get("mtf") or (old_tfs.get("mtf") or {}).get("tf") or "1h")
        ltf_tf = str(raw_tfs.get("ltf") or (old_tfs.get("ltf") or {}).get("tf") or "5m")

        htf_df = self._lookup_symbol_frame(symbol, htf_tf, new_ts, allow_disk=True)
        mtf_df = self._lookup_symbol_frame(symbol, mtf_tf, new_ts, allow_disk=True)
        ltf_df = self._lookup_symbol_frame(symbol, ltf_tf, new_ts, allow_disk=True)
        if htf_df.empty or mtf_df.empty or ltf_df.empty:
            return event

        try:
            aux = self.resolve_runtime_aux_context(
                symbol,
                ltf_tf=ltf_tf,
                mtf_tf=mtf_tf,
                as_of=q_msc,
            )
            base_notes = str(old_payload.get("notes") or "").strip()
            refresh_tag = f"late_refresh_after_{int(round(wait_seconds))}s"
            merged_notes = f"{base_notes}|{refresh_tag}" if base_notes else refresh_tag
            fresh_payload = build_signal_review_payload(
                signal_id=str(old_payload.get("signal_id") or ""),
                mode=str(old_payload.get("mode") or "paper"),
                as_of=q_msc,
                symbol=symbol,
                bid=bid_f,
                ask=ask_f,
                htf_tf=htf_tf,
                mtf_tf=mtf_tf,
                ltf_tf=ltf_tf,
                htf_df=htf_df,
                mtf_df=mtf_df,
                ltf_df=ltf_df,
                min_net_rr=float(old_payload.get("min_net_rr") or 1.5),
                notes=merged_notes,
                **aux,
            )
            if any(
                not fresh_payload["timeframes"][slot]["candles"]
                for slot in ("htf", "mtf", "ltf")
            ):
                return event
            logger.info(
                "🧠 [BOSS] Đã cập nhật snapshot giá/nến mới nhất cho %s (%s) sau %.1fs chờ hàng đợi.",
                old_payload.get("signal_id"),
                symbol,
                wait_seconds,
            )
            return {**event, "payload": fresh_payload}
        except Exception as exc:
            logger.debug("[BOSS] Bỏ qua late refresh cho %s: %s", old_payload.get("signal_id"), exc)
            return event

    def _dequeue_next_eligible_job(self) -> tuple[dict[str, Any], str, str] | None:
        while not self._stop_event.is_set():
            with self._queue_cond:
                chosen_item: dict[str, Any] | None = None
                chosen_jid = ""
                chosen_sym_cf = ""
                chosen_close_key = ""
                with self._queue.mutex:
                    q_deque = self._queue.queue
                    idx = 0
                    while idx < len(q_deque):
                        cand = q_deque[idx]
                        if cand is None:
                            del q_deque[idx]
                            self._queue.unfinished_tasks = max(0, self._queue.unfinished_tasks - 1)
                            continue
                        cand_jid = str(cand.get("job_id") or "") if isinstance(cand, dict) else ""
                        if cand_jid and cand_jid in self._cancelled_job_ids:
                            del q_deque[idx]
                            self._cancelled_job_ids.discard(cand_jid)
                            self._queue.unfinished_tasks = max(0, self._queue.unfinished_tasks - 1)
                            continue
                        cand_kind = str(cand.get("job_kind") or "entry_review") if isinstance(cand, dict) else "entry_review"
                        if cand_kind == "close_review":
                            ck = str(cand.get("close_target_key") or "").strip()
                            if ck and ck in self._inflight_close_keys:
                                idx += 1
                                continue
                            chosen_item = cand
                            chosen_jid = cand_jid
                            chosen_close_key = ck
                            del q_deque[idx]
                            break
                        p_cand = cand.get("payload") if isinstance(cand, dict) else {}
                        sym_cand = str(
                            (p_cand.get("symbol") if isinstance(p_cand, dict) else None)
                            or (cand.get("symbol") if isinstance(cand, dict) else None)
                            or ""
                        ).strip().casefold()
                        if sym_cand and sym_cand in self._inflight_symbols:
                            idx += 1
                            continue
                        chosen_item = cand
                        chosen_jid = cand_jid
                        chosen_sym_cf = sym_cand
                        del q_deque[idx]
                        break
                    if chosen_item is not None:
                        self._queue.not_full.notify()
                if chosen_item is not None:
                    now_mono = time.monotonic()
                    meta = self._pending_jobs.pop(chosen_jid, None) if chosen_jid else None
                    p_obj = chosen_item.get("payload") if isinstance(chosen_item, dict) else {}
                    p_dict = p_obj if isinstance(p_obj, dict) else {}
                    eff_jid = chosen_jid or f"bossjob-direct-{int(time.time() * 1000)}-{threading.get_ident()}"
                    base_meta = meta or {
                        "job_id": eff_jid,
                        "job_kind": str(chosen_item.get("job_kind") or "entry_review") if isinstance(chosen_item, dict) else "entry_review",
                        "flow_id": str(chosen_item.get("flow_id") or "") if isinstance(chosen_item, dict) else "",
                        "origin_flow_id": _normalize_origin_flow_id(
                            chosen_item.get("flow_id") if isinstance(chosen_item, dict) else "",
                            chosen_item.get("origin_flow_id") if isinstance(chosen_item, dict) else None,
                        ),
                        "symbol": str(p_dict.get("symbol") or (chosen_item.get("symbol") if isinstance(chosen_item, dict) else "") or ""),
                        "mode": str(p_dict.get("mode") or (chosen_item.get("mode") if isinstance(chosen_item, dict) else "") or "paper"),
                        "position_id": str(chosen_item.get("position_id") or "") if isinstance(chosen_item, dict) else "",
                        "trigger_source": (
                            str(chosen_item.get("trigger_source") or "auto")
                            if isinstance(chosen_item, dict)
                            else "auto"
                        ),
                        "signal_id": str(p_dict.get("signal_id") or p_dict.get("review_id") or ""),
                        "queued_at": datetime.now(timezone.utc).isoformat(),
                        "queued_mono": now_mono,
                    }
                    active_entry = {
                        **base_meta,
                        "job_id": eff_jid,
                        "started_at": datetime.now(timezone.utc).isoformat(),
                        "started_mono": now_mono,
                    }
                    self._active_jobs[eff_jid] = active_entry
                    self._active_job = next(iter(self._active_jobs.values()), None)
                    if chosen_sym_cf:
                        self._inflight_symbols.add(chosen_sym_cf)
                    if chosen_close_key:
                        self._inflight_close_keys.add(chosen_close_key)
                    return chosen_item, eff_jid, (chosen_close_key if chosen_close_key else chosen_sym_cf)
                if self._stop_event.is_set():
                    return None
                self._queue_cond.wait(timeout=0.5)
        return None

    def _worker_loop(self) -> None:
        while not self._stop_event.is_set():
            dequeued = self._dequeue_next_eligible_job()
            if dequeued is None:
                break
            item, eff_jid, lock_token = dequeued
            is_close_job = isinstance(item, dict) and str(item.get("job_kind") or "") == "close_review"
            try:
                if is_close_job:
                    self.process_close_event(item)
                else:
                    run_item = item
                    if isinstance(item, dict) and bool(item.get("allow_late_refresh")):
                        q_mono = float(item.get("_queued_mono") or time.monotonic())
                        wait_s = max(0.0, time.monotonic() - q_mono)
                        if wait_s >= 5.0:
                            run_item = self._refresh_event_payload_on_start(item, wait_s)
                    self.process_event(run_item)
            except Exception as exc:
                logger.warning("[BOSS] Lỗi worker không mong đợi: %s", exc)
            finally:
                with self._queue_cond:
                    self._active_jobs.pop(eff_jid, None)
                    self._active_job = next(iter(self._active_jobs.values()), None)
                    if lock_token:
                        if is_close_job:
                            self._inflight_close_keys.discard(lock_token)
                        else:
                            self._inflight_symbols.discard(lock_token)
                    self._queue_cond.notify_all()
                try:
                    self._queue.task_done()
                except ValueError:
                    pass

    @staticmethod
    def _iter_jsonl_dicts_reverse(path: Path):
        if not path.exists():
            return
        chunk_size = 65536
        try:
            with path.open("rb") as fh:
                fh.seek(0, os.SEEK_END)
                pos = fh.tell()
                carry = b""
                while pos > 0:
                    read_len = min(chunk_size, pos)
                    pos -= read_len
                    fh.seek(pos, os.SEEK_SET)
                    buf = fh.read(read_len) + carry
                    parts = buf.split(b"\n")
                    if pos > 0:
                        carry = parts[0]
                        lines_bytes = parts[1:]
                    else:
                        carry = b""
                        lines_bytes = parts
                    for raw_b in reversed(lines_bytes):
                        raw = raw_b.decode("utf-8", errors="replace").strip()
                        if not raw:
                            continue
                        try:
                            obj = json.loads(raw)
                            if isinstance(obj, dict):
                                yield obj
                        except Exception:
                            continue
        except Exception:
            return

    def recent_reviews(self, limit: int = 50) -> list[dict[str, Any]]:
        cap = max(1, int(limit))
        items: list[dict[str, Any]] = []
        for obj in self._iter_jsonl_dicts_reverse(self._reviews_file):
            items.append(obj)
            if len(items) >= cap:
                break
        return items

    def _compute_performance_summary(self, reviews: list[dict[str, Any]]) -> dict[str, Any]:
        if self.store is None:
            return {
                "closed_count": 0,
                "wins": 0,
                "losses": 0,
                "winrate_pct": 0.0,
                "profit_factor": 0.0,
                "net_pnl": 0.0,
                "score_buckets": {},
                "recent_history": [],
            }
        try:
            history = self.store.get_history(limit=200)
        except Exception:
            history = []

        score_by_pid: dict[str, float] = {}
        for r in reviews:
            ex = r.get("execution") or {}
            rv = r.get("review") or {}
            pid = ex.get("position_id")
            sc = rv.get("total_score")
            if pid and isinstance(sc, (int, float)):
                score_by_pid[str(pid)] = float(sc)

        close_notes_map: dict[str, dict[str, Any]] = {}
        if history and hasattr(self.store, "get_close_notes_bulk"):
            try:
                cand_notes = self.store.get_close_notes_bulk([t.position.position_id for t in history])
                if isinstance(cand_notes, dict):
                    close_notes_map = cand_notes
            except Exception:
                close_notes_map = {}

        wins = 0
        losses = 0
        gross_win = 0.0
        gross_loss = 0.0
        net_pnl = 0.0
        buckets: dict[str, dict[str, Any]] = {
            "75_84": {"trades": 0, "wins": 0, "net_pnl": 0.0},
            "85_100": {"trades": 0, "wins": 0, "net_pnl": 0.0},
        }
        recent_history: list[dict[str, Any]] = []
        for t in history:
            pnl = float(t.realized_pnl)
            net_pnl += pnl
            if pnl > 0:
                wins += 1
                gross_win += pnl
            elif pnl < 0:
                losses += 1
                gross_loss += abs(pnl)
            pid = str(t.position.position_id)
            sc = score_by_pid.get(pid)
            if sc is not None:
                bkey = "85_100" if sc >= 85 else "75_84"
                buckets[bkey]["trades"] += 1
                if pnl > 0:
                    buckets[bkey]["wins"] += 1
                buckets[bkey]["net_pnl"] = round(buckets[bkey]["net_pnl"] + pnl, 2)
            if len(recent_history) < 20:
                c_info = close_notes_map.get(pid) or {}
                recent_history.append(
                    {
                        "position_id": pid,
                        "symbol": t.position.symbol,
                        "side": t.position.side,
                        "entry_price": float(t.position.entry_price),
                        "exit_price": float(t.exit_price),
                        "opened_at_msc": int(getattr(t.position, "opened_at_msc", 0) or 0),
                        "closed_at_msc": int(getattr(t, "closed_at_msc", 0) or 0),
                        "reason": str(t.reason),
                        "close_note": c_info.get("close_note") or None,
                        "close_source": c_info.get("close_source") or None,
                        "close_reason_code": c_info.get("close_reason_code") or None,
                        "ai_close_score": c_info.get("ai_score"),
                        "realized_pnl": round(pnl, 2),
                        "ai_score": sc,
                    }
                )
        closed_cnt = len(history)
        winrate = round((wins / closed_cnt) * 100.0, 1) if closed_cnt > 0 else 0.0
        pf = round(gross_win / gross_loss, 2) if gross_loss > 0 else (round(gross_win, 2) if gross_win > 0 else 0.0)
        return {
            "closed_count": closed_cnt,
            "wins": wins,
            "losses": losses,
            "winrate_pct": winrate,
            "profit_factor": pf,
            "net_pnl": round(net_pnl, 2),
            "score_buckets": buckets,
            "recent_history": recent_history,
        }

    def status(self, *, limit: int = 20) -> dict[str, Any]:
        now_mono = time.monotonic()
        with self._lock:
            cfg = dict(self._config)
            worker_alive = any(w.is_alive() for w in self._workers)
            processed = self._processed_count
            executed = self._executed_count
            close_processed = self._close_processed_count
            close_executed = self._close_executed_count
            deduped = self._deduped_count
            errors = self._error_count
            dropped = self._dropped_count
            last_error = self._last_error
            last_reviewed_at = self._last_reviewed_at
            watch_symbols = list(self._watch_list.keys())
            watch_plans = {
                k: {
                    "flow_id": v.get("flow_id"),
                    "remaining_bars": v.get("remaining_bars"),
                    "ltf_tf": v.get("ltf_tf"),
                    "micro_tf": v.get("micro_tf"),
                    "watch_plan": v.get("watch_plan"),
                }
                for k, v in self._watch_list.items()
            }
            active_jobs_view: list[dict[str, Any]] = []
            for act in self._active_jobs.values():
                st_mono = float(act.get("started_mono") or now_mono)
                q_mono_act = float(act.get("queued_mono") or st_mono)
                active_jobs_view.append(
                    {
                        **{k: v for k, v in act.items() if not k.endswith("_mono")},
                        "state": "running",
                        "elapsed_seconds": max(0, int(round(now_mono - st_mono))),
                        "queued_wait_seconds": max(0, int(round(st_mono - q_mono_act))),
                    }
                )
            active_job_view: dict[str, Any] | None = active_jobs_view[0] if active_jobs_view else None
            pending_jobs_view: list[dict[str, Any]] = []
            for idx, p_job in enumerate(self._pending_jobs.values(), 1):
                q_mono = float(p_job.get("queued_mono") or now_mono)
                pending_jobs_view.append(
                    {
                        **{k: v for k, v in p_job.items() if not k.endswith("_mono")},
                        "state": "queued",
                        "position": idx,
                        "wait_seconds": max(0, int(round(now_mono - q_mono))),
                    }
                )
            eff_queue_size = max(
                len(pending_jobs_view),
                max(0, self._queue.qsize() - len(self._cancelled_job_ids)),
            )
        paper_summary: dict[str, Any] | None = None
        if self.store is not None:
            try:
                snap_fn = getattr(self.store, "get_account_snapshot", None) or getattr(self.store, "get_account", None)
                snap = snap_fn() if callable(snap_fn) else None
                open_pos = self.store.get_open_positions()
                hist = self.store.get_history(limit=20)
                paper_summary = {
                    "balance": float(getattr(snap, "balance", 0)) if snap is not None else 0.0,
                    "account_currency": str(getattr(self.service, "account_currency", "USC") or "USC").strip().upper(),
                    "open_count": len(open_pos),
                    "history_count": len(hist),
                    "open_positions": [
                        {
                            "position_id": p.position_id,
                            "symbol": p.symbol,
                            "side": p.side,
                            "volume": float(p.volume),
                            "entry_price": float(p.entry_price),
                            "stop_loss": float(p.stop_loss),
                            "take_profit": float(p.take_profit),
                        }
                        for p in open_pos
                    ],
                }
            except Exception:
                paper_summary = None
        all_reviews = self.recent_reviews(limit=200)
        close_reviews = self.recent_close_reviews(limit=max(1, limit))
        perf_summary = self._compute_performance_summary(all_reviews)
        boss_open_positions = self.list_system_open_positions(flow_id="BOSS")
        return {
            "flow_id": "BOSS",
            "enabled": cfg["enabled"],
            "model": cfg["model"],
            "effort": cfg.get("effort", DEFAULT_BOSS_EFFORT),
            "timeout_seconds": cfg.get("timeout_seconds", DEFAULT_BOSS_TIMEOUT_SECONDS),
            "notify_telegram": cfg["notify_telegram"],
            "execute_entries": cfg["execute_entries"],
            "auto_execute_closes": cfg.get("auto_execute_closes", True),
            "min_close_score": cfg.get("min_close_score", 70),
            "live_mode": cfg["live_mode"],
            "min_score": cfg["min_score"],
            "cooldown_seconds": cfg["cooldown_seconds"],
            "max_open_per_symbol": cfg["max_open_per_symbol"],
            "enable_break_even": cfg["enable_break_even"],
            "watch_wait_bars": cfg["watch_wait_bars"],
            "enable_external_positioning": cfg.get("enable_external_positioning", True),
            "max_workers": cfg.get("max_workers", 3),
            "watch_symbols": watch_symbols,
            "watch_plans": watch_plans,
            "worker_alive": worker_alive,
            "queue_size": eff_queue_size,
            "active_job": active_job_view,
            "active_jobs": active_jobs_view,
            "pending_jobs": pending_jobs_view,
            "processed_count": processed,
            "executed_count": executed,
            "close_processed_count": close_processed,
            "close_executed_count": close_executed,
            "deduped_count": deduped,
            "error_count": errors,
            "dropped_count": dropped,
            "last_error": last_error,
            "last_reviewed_at": last_reviewed_at,
            "prompt_path": str(self.prompt_path),
            "close_prompt_path": str(self.close_prompt_path),
            "reviews_file": str(self._reviews_file),
            "close_reviews_file": str(self._close_reviews_file),
            "paper_summary": paper_summary,
            "boss_open_positions": boss_open_positions,
            "performance": perf_summary,
            "recent_reviews": all_reviews[: max(1, limit)],
            "recent_close_reviews": close_reviews,
        }

    def _resolve_live_journal_path(self) -> Path:
        if self.experimental_flows is not None:
            j_path = getattr(self.experimental_flows, "journal_path", None)
            if j_path:
                return Path(j_path)
        return self.data_dir / "tuning" / "live_journal.jsonl"

    def _append_close_review_record(self, record: dict[str, Any]) -> None:
        self._close_reviews_file.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(record, ensure_ascii=False)
        with self._lock:
            with self._close_reviews_file.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")

    def recent_close_reviews(self, limit: int = 50) -> list[dict[str, Any]]:
        cap = max(1, int(limit))
        by_rev_id: dict[str, dict[str, Any]] = {}
        ordered_ids: list[str] = []
        for obj in self._iter_jsonl_dicts_reverse(self._close_reviews_file):
            rid = str(obj.get("review_id") or obj.get("reviewed_at") or "")
            if rid in by_rev_id:
                continue
            by_rev_id[rid] = obj
            ordered_ids.append(rid)
            if len(ordered_ids) >= cap:
                break
        return [by_rev_id[k] for k in ordered_ids]

    def _invoke_close_runner(
        self,
        payload: dict[str, Any],
        *,
        model: str,
        effort: str,
        timeout_seconds: int,
    ) -> dict[str, Any]:
        runner_fn = self._close_runner
        if runner_fn is None:
            from .position_close_review import run_position_close_review_with_agy

            runner_fn = run_position_close_review_with_agy
        kwargs: dict[str, Any] = {
            "prompt_path": self.close_prompt_path,
            "model": model,
        }
        try:
            params = inspect.signature(runner_fn).parameters
            has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
            if has_varkw or "effort" in params:
                kwargs["effort"] = effort
            if has_varkw or "timeout_seconds" in params:
                kwargs["timeout_seconds"] = timeout_seconds
        except (TypeError, ValueError):
            pass
        return runner_fn(payload, **kwargs)

    def _resolve_default_tfs_for_symbol(
        self,
        symbol: str,
        *,
        flow_id: str = "",
        position_id: str = "",
    ) -> tuple[str, str, str, str]:
        fid_up = str(flow_id or "").strip().upper()
        if fid_up == "BOSS" and position_id:
            for rev in self.recent_reviews(limit=200):
                ex = rev.get("execution") or {}
                if str(ex.get("position_id") or "") == str(position_id):
                    for act_tf in ("ltf_tf", "mtf_tf", "htf_tf"):
                        if rev.get(act_tf):
                            return (
                                str(rev.get("ltf_tf") or "15min"),
                                str(rev.get("mtf_tf") or "1h"),
                                str(rev.get("htf_tf") or "4h"),
                                "boss_ai",
                            )
                    break
        runners = getattr(self.experimental_flows, "runners", None) if self.experimental_flows is not None else None
        if isinstance(runners, dict):
            if fid_up and fid_up in runners:
                rcfg = runners[fid_up].config
                return (rcfg.trigger_tf, rcfg.setup_tf, rcfg.macro_tf, rcfg.poi_kind)
            sym_cf = str(symbol or "").strip().casefold()
            for r_obj in runners.values():
                rcfg = getattr(r_obj, "config", None)
                if rcfg is not None and str(rcfg.symbol).strip().casefold() == sym_cf:
                    return (rcfg.trigger_tf, rcfg.setup_tf, rcfg.macro_tf, "boss_ai" if fid_up == "BOSS" else "manual")
        try:
            from .configs import get_symbol_profile

            prof = get_symbol_profile(symbol)
            if prof is not None:
                return (
                    str(prof.trigger_tf or "15min"),
                    str(prof.setup_tf or "1h"),
                    str(prof.macro_tf or "4h"),
                    "boss_ai" if fid_up == "BOSS" else "manual",
                )
        except Exception:
            pass
        return ("15min", "1h", "4h", "boss_ai" if fid_up == "BOSS" else "manual")

    def _find_inflight_close_job_unlocked(
        self,
        pid: str,
        *,
        fid_filter: str | None = None,
        mode_filter: str | None = None,
        now_mono: float | None = None,
    ) -> dict[str, Any] | None:
        ref_mono = time.monotonic() if now_mono is None else now_mono
        for act in self._active_jobs.values():
            if str(act.get("job_kind") or "") != "close_review":
                continue
            if str(act.get("position_id") or "") != pid:
                continue
            if fid_filter and str(act.get("origin_flow_id") or "").upper() != fid_filter:
                continue
            if mode_filter and str(act.get("mode") or "").lower() != mode_filter:
                continue
            st_mono = float(act.get("started_mono") or ref_mono)
            return {
                **{k: v for k, v in act.items() if not k.endswith("_mono")},
                "state": "running",
                "position": 0,
                "elapsed_seconds": max(0, int(round(ref_mono - st_mono))),
            }
        for idx, p_job in enumerate(self._pending_jobs.values(), 1):
            if str(p_job.get("job_kind") or "") != "close_review":
                continue
            if str(p_job.get("position_id") or "") != pid:
                continue
            if fid_filter and str(p_job.get("origin_flow_id") or "").upper() != fid_filter:
                continue
            if mode_filter and str(p_job.get("mode") or "").lower() != mode_filter:
                continue
            q_mono = float(p_job.get("queued_mono") or ref_mono)
            return {
                **{k: v for k, v in p_job.items() if not k.endswith("_mono")},
                "state": "queued",
                "position": idx,
                "wait_seconds": max(0, int(round(ref_mono - q_mono))),
            }
        return None

    def find_inflight_close_job(
        self,
        position_id: str,
        *,
        flow_id: str | None = None,
        mode: str | None = None,
    ) -> dict[str, Any] | None:
        pid = str(position_id or "").strip()
        if not pid:
            return None
        fid_filter = str(flow_id).strip().upper() if flow_id else None
        mode_filter = str(mode).strip().lower() if mode else None
        now_mono = time.monotonic()
        with self._lock:
            return self._find_inflight_close_job_unlocked(
                pid,
                fid_filter=fid_filter,
                mode_filter=mode_filter,
                now_mono=now_mono,
            )

    @staticmethod
    def _normalize_open_row_fields(raw_pos: Any) -> dict[str, Any]:
        if isinstance(raw_pos, dict):
            pid = str(raw_pos.get("position_id") or "").strip()
            sym = str(raw_pos.get("symbol") or "").strip()
            side = str(raw_pos.get("side") or "").strip().lower()
            vol = float(raw_pos.get("volume") or 0.0)
            ep = float(raw_pos.get("entry_price") or 0.0)
            sl = float(raw_pos.get("stop_loss") or 0.0)
            tp = float(raw_pos.get("take_profit") or 0.0)
            opened_msc = int(raw_pos.get("opened_at_msc") or 0)
            upnl = raw_pos.get("unrealized_pnl")
            orig = str(raw_pos.get("origin") or "").strip()
        else:
            pid = str(getattr(raw_pos, "position_id", "") or "").strip()
            sym = str(getattr(raw_pos, "symbol", "") or "").strip()
            side = str(getattr(raw_pos, "side", "") or "").strip().lower()
            vol = float(getattr(raw_pos, "volume", 0.0) or 0.0)
            ep = float(getattr(raw_pos, "entry_price", 0.0) or 0.0)
            sl = float(getattr(raw_pos, "stop_loss", 0.0) or 0.0)
            tp = float(getattr(raw_pos, "take_profit", 0.0) or 0.0)
            opened_msc = int(getattr(raw_pos, "opened_at_msc", 0) or 0)
            upnl = getattr(raw_pos, "unrealized_pnl", None)
            orig = str(getattr(raw_pos, "origin", "") or "").strip()
        upnl_f: float | None = None
        if upnl is not None:
            try:
                cand_u = float(upnl)
                if math.isfinite(cand_u):
                    upnl_f = round(cand_u, 2)
            except (TypeError, ValueError):
                upnl_f = None
        return {
            "position_id": pid,
            "symbol": sym,
            "side": "buy" if side in ("buy", "long") else "sell",
            "volume": vol,
            "entry_price": ep,
            "stop_loss": sl,
            "take_profit": tp,
            "opened_at_msc": opened_msc,
            "unrealized_pnl": upnl_f,
            "origin": orig,
        }

    def _collect_open_position_targets(self, *, app_state: Any = None) -> list[dict[str, Any]]:
        eff_state = app_state if app_state is not None else self.app_state
        targets: list[dict[str, Any]] = []
        seen_keys: set[tuple[str, str, str]] = set()

        live_open_rows: list[Any] = []
        live_origins_map: dict[str, str] = {}
        live_store = getattr(self.live_executor, "store", None) if self.live_executor is not None else None
        if self.live_executor is not None and hasattr(self.live_executor, "open_positions"):
            try:
                live_open_rows = list(self.live_executor.open_positions() or [])
            except Exception:
                live_open_rows = []
            if live_open_rows and live_store is not None and hasattr(live_store, "get_position_origins_bulk"):
                try:
                    pids_live = [
                        str(p.get("position_id") if isinstance(p, dict) else getattr(p, "position_id", ""))
                        for p in live_open_rows
                    ]
                    live_origins_map = dict(live_store.get_position_origins_bulk(pids_live) or {})
                except Exception:
                    live_origins_map = {}

        claimed_live_pids: set[str] = set()

        runners = getattr(self.experimental_flows, "runners", None) if self.experimental_flows is not None else None
        if isinstance(runners, dict):
            for fid, runner in runners.items():
                fid_up = str(fid).strip().upper()
                rcfg = runner.config
                if rcfg.live_mode and self.live_executor is not None:
                    allowed_origins = {f"auto_{fid_up.lower()}"}
                    try:
                        from .configs import core_slot_flow_id, core_slot_matching_origins

                        if core_slot_flow_id(rcfg.symbol, 1).upper() == fid_up:
                            allowed_origins.update(core_slot_matching_origins(rcfg.symbol, 1))
                        elif core_slot_flow_id(rcfg.symbol, 2).upper() == fid_up:
                            allowed_origins.update(core_slot_matching_origins(rcfg.symbol, 2))
                    except Exception:
                        pass
                    for raw_p in live_open_rows:
                        norm = self._normalize_open_row_fields(raw_p)
                        pid = norm["position_id"]
                        if not pid or norm["symbol"].casefold() != rcfg.symbol.strip().casefold():
                            continue
                        orig = norm["origin"] or live_origins_map.get(pid, "")
                        if orig not in allowed_origins:
                            continue
                        dedup_k = ("live", "mt5_live", pid)
                        if dedup_k in seen_keys:
                            continue
                        seen_keys.add(dedup_k)
                        claimed_live_pids.add(pid)
                        targets.append(
                            {
                                **norm,
                                "origin": orig or f"auto_{fid_up.lower()}",
                                "flow_id": fid_up,
                                "mode": "live",
                                "ltf_tf": rcfg.trigger_tf,
                                "mtf_tf": rcfg.setup_tf,
                                "htf_tf": rcfg.macro_tf,
                                "strategy_kind": rcfg.poi_kind,
                                "_close_driver": "exp_flow",
                                "_store": live_store,
                                "_service": self.live_executor,
                            }
                        )
                else:
                    r_store = getattr(runner, "store", None)
                    r_svc = getattr(runner, "service", None)
                    db_key = str(getattr(r_store, "db_path", fid_up))
                    paper_rows: list[Any] = []
                    if r_svc is not None and hasattr(r_svc, "open_positions"):
                        try:
                            paper_rows = list(r_svc.open_positions() or [])
                        except Exception:
                            paper_rows = []
                    if not paper_rows and r_store is not None and hasattr(r_store, "get_open_positions"):
                        try:
                            paper_rows = list(r_store.get_open_positions() or [])
                        except Exception:
                            paper_rows = []
                    for raw_p in paper_rows:
                        norm = self._normalize_open_row_fields(raw_p)
                        pid = norm["position_id"]
                        if not pid:
                            continue
                        dedup_k = ("paper", db_key, pid)
                        if dedup_k in seen_keys:
                            continue
                        seen_keys.add(dedup_k)
                        targets.append(
                            {
                                **norm,
                                "origin": norm["origin"] or f"auto_{fid_up.lower()}",
                                "flow_id": fid_up,
                                "mode": "paper",
                                "ltf_tf": rcfg.trigger_tf,
                                "mtf_tf": rcfg.setup_tf,
                                "htf_tf": rcfg.macro_tf,
                                "strategy_kind": rcfg.poi_kind,
                                "_close_driver": "exp_flow",
                                "_store": r_store,
                                "_service": r_svc,
                            }
                        )

        for raw_p in live_open_rows:
            norm = self._normalize_open_row_fields(raw_p)
            pid = norm["position_id"]
            if not pid or pid in claimed_live_pids:
                continue
            orig = norm["origin"] or live_origins_map.get(pid, "")
            if orig == "flow_BOSS":
                fid_live = "BOSS"
                driver = "boss_live"
            else:
                try:
                    from .trading_report import _resolve_live_flow_id

                    fid_live = _resolve_live_flow_id(norm["symbol"], orig)
                except Exception:
                    fid_live = "MANUAL"
                driver = "live_direct"
            dedup_k = ("live", "mt5_live", pid)
            if dedup_k in seen_keys:
                continue
            seen_keys.add(dedup_k)
            ltf_tf, mtf_tf, htf_tf, skind = self._resolve_default_tfs_for_symbol(
                norm["symbol"],
                flow_id=fid_live,
                position_id=pid,
            )
            targets.append(
                {
                    **norm,
                    "origin": orig or "manual",
                    "flow_id": fid_live,
                    "mode": "live",
                    "ltf_tf": ltf_tf,
                    "mtf_tf": mtf_tf,
                    "htf_tf": htf_tf,
                    "strategy_kind": skind,
                    "_close_driver": driver,
                    "_store": live_store,
                    "_service": self.live_executor,
                }
            )

        if self.store is not None:
            boss_db_key = str(getattr(self.store, "db_path", "boss_paper"))
            boss_rows: list[Any] = []
            if self.service is not None and hasattr(self.service, "open_positions"):
                try:
                    boss_rows = list(self.service.open_positions() or [])
                except Exception:
                    boss_rows = []
            if not boss_rows and hasattr(self.store, "get_open_positions"):
                try:
                    boss_rows = list(self.store.get_open_positions() or [])
                except Exception:
                    boss_rows = []
            for raw_p in boss_rows:
                norm = self._normalize_open_row_fields(raw_p)
                pid = norm["position_id"]
                if not pid:
                    continue
                dedup_k = ("paper", boss_db_key, pid)
                if dedup_k in seen_keys:
                    continue
                seen_keys.add(dedup_k)
                ltf_tf, mtf_tf, htf_tf, skind = self._resolve_default_tfs_for_symbol(
                    norm["symbol"],
                    flow_id="BOSS",
                    position_id=pid,
                )
                targets.append(
                    {
                        **norm,
                        "origin": norm["origin"] or "flow_BOSS",
                        "flow_id": "BOSS",
                        "mode": "paper",
                        "ltf_tf": ltf_tf,
                        "mtf_tf": mtf_tf,
                        "htf_tf": htf_tf,
                        "strategy_kind": skind,
                        "_close_driver": "boss_paper",
                        "_store": self.store,
                        "_service": self.service,
                    }
                )

        if eff_state is not None:
            extra_svcs: list[tuple[str, Any]] = []
            for slot_num, attr_name in ((1, "l1_services_by_symbol"), (2, "l2_services_by_symbol")):
                svc_map = getattr(eff_state, attr_name, None)
                if isinstance(svc_map, dict):
                    for sym_k, svc_obj in svc_map.items():
                        if svc_obj is None:
                            continue
                        try:
                            from .configs import core_slot_flow_id

                            slot_fid = core_slot_flow_id(sym_k, slot_num).upper()
                        except Exception:
                            slot_fid = f"L{slot_num}"
                        extra_svcs.append((slot_fid, svc_obj))
            main_paper_svc = getattr(eff_state, "paper_service", None)
            if main_paper_svc is not None and main_paper_svc is not self.live_executor:
                extra_svcs.append(("MANUAL", main_paper_svc))

            for fallback_fid, svc_obj in extra_svcs:
                s_store = getattr(svc_obj, "store", None)
                if s_store is None or s_store is live_store:
                    continue
                db_key = str(getattr(s_store, "db_path", fallback_fid))
                s_rows: list[Any] = []
                if hasattr(svc_obj, "open_positions"):
                    try:
                        s_rows = list(svc_obj.open_positions() or [])
                    except Exception:
                        s_rows = []
                if not s_rows and hasattr(s_store, "get_open_positions"):
                    try:
                        s_rows = list(s_store.get_open_positions() or [])
                    except Exception:
                        s_rows = []
                for raw_p in s_rows:
                    norm = self._normalize_open_row_fields(raw_p)
                    pid = norm["position_id"]
                    if not pid:
                        continue
                    dedup_k = ("paper", db_key, pid)
                    if dedup_k in seen_keys:
                        continue
                    seen_keys.add(dedup_k)
                    ltf_tf, mtf_tf, htf_tf, skind = self._resolve_default_tfs_for_symbol(
                        norm["symbol"],
                        flow_id=fallback_fid,
                        position_id=pid,
                    )
                    targets.append(
                        {
                            **norm,
                            "origin": norm["origin"] or "manual",
                            "flow_id": fallback_fid,
                            "mode": "paper",
                            "ltf_tf": ltf_tf,
                            "mtf_tf": mtf_tf,
                            "htf_tf": htf_tf,
                            "strategy_kind": skind,
                            "_close_driver": "service_direct",
                            "_store": s_store,
                            "_service": svc_obj,
                        }
                    )

        return targets

    def list_system_open_positions(
        self,
        *,
        flow_id: str | None = None,
        symbol: str | None = None,
        mode: str | None = None,
        app_state: Any = None,
    ) -> list[dict[str, Any]]:
        fid_f = str(flow_id).strip().upper() if flow_id else None
        sym_f = str(symbol).strip().casefold() if symbol else None
        mode_f = str(mode).strip().lower() if mode else None
        out: list[dict[str, Any]] = []
        for item in self._collect_open_position_targets(app_state=app_state):
            if fid_f and str(item["flow_id"]).upper() != fid_f:
                continue
            if sym_f and str(item["symbol"]).casefold() != sym_f:
                continue
            if mode_f and str(item["mode"]).lower() != mode_f:
                continue
            pub = {k: v for k, v in item.items() if not k.startswith("_")}
            pub["inflight_close_job"] = self.find_inflight_close_job(
                pub["position_id"],
                flow_id=pub["flow_id"],
                mode=pub["mode"],
            )
            out.append(pub)
        return out

    def resolve_open_position_target(
        self,
        position_id: str,
        *,
        flow_id: str | None = None,
        mode: str | None = None,
        app_state: Any = None,
    ) -> dict[str, Any] | None:
        pid = str(position_id or "").strip()
        if not pid:
            return None
        fid_f = str(flow_id).strip().upper() if flow_id else None
        mode_f = str(mode).strip().lower() if mode else None
        matches: list[dict[str, Any]] = []
        for item in self._collect_open_position_targets(app_state=app_state):
            if str(item["position_id"]) != pid:
                continue
            if mode_f and str(item["mode"]).lower() != mode_f:
                continue
            if fid_f and str(item["flow_id"]).upper() != fid_f:
                continue
            matches.append(item)
        if matches:
            return matches[0]
        if fid_f:
            for item in self._collect_open_position_targets(app_state=app_state):
                if str(item["position_id"]) == pid and (not mode_f or str(item["mode"]).lower() == mode_f):
                    return item
        return None

    def close_boss_position(
        self,
        position_id: str,
        *,
        mode: str | None = None,
        close_note: str | None = None,
        close_meta: dict[str, Any] | None = None,
    ) -> Any:
        pid = str(position_id or "").strip()
        if not pid:
            raise LookupError("Thiếu mã vị thế Boss cần đóng.")
        with self._lock:
            prefer_live = bool(self._config.get("live_mode", False))
        eff_mode = str(mode).strip().lower() if mode else ("live" if prefer_live else "paper")

        if eff_mode == "live" and self.live_executor is not None:
            open_live = list(self.live_executor.open_positions() or []) if hasattr(self.live_executor, "open_positions") else []
            matched = next(
                (
                    p
                    for p in open_live
                    if str(p.get("position_id") if isinstance(p, dict) else getattr(p, "position_id", "")).strip() == pid
                ),
                None,
            )
            if matched is not None:
                p_orig = matched.get("origin") if isinstance(matched, dict) else getattr(matched, "origin", None)
                live_store = getattr(self.live_executor, "store", None)
                if not p_orig and live_store is not None and hasattr(live_store, "get_position_origin"):
                    try:
                        p_orig = live_store.get_position_origin(pid)
                    except Exception:
                        p_orig = None
                if p_orig != "flow_BOSS":
                    raise PermissionError(f"Vị thế Live #{pid} (origin={p_orig!r}) không thuộc Luồng Boss.")
                try:
                    return self.live_executor.close_position(pid, close_note=close_note, close_meta=close_meta)
                except TypeError:
                    return self.live_executor.close_position(pid)
            if mode == "live":
                raise LookupError(f"Không tìm thấy vị thế Boss Live đang mở #{pid}.")

        if self.service is None:
            raise RuntimeError("Dịch vụ Mô phỏng của Boss chưa được khởi tạo.")
        try:
            return self.service.close_position(pid, close_note=close_note, close_meta=close_meta)
        except TypeError:
            return self.service.close_position(pid)

    def close_resolved_position(
        self,
        target: dict[str, Any],
        *,
        close_note: str | None = None,
        close_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        pid = str(target["position_id"])
        fid = str(target["flow_id"])
        mode = str(target["mode"])
        driver = str(target.get("_close_driver") or "")
        t_store = target.get("_store")
        t_svc = target.get("_service")

        if driver == "exp_flow" and self.experimental_flows is not None:
            trade = self.experimental_flows.close_position(
                fid,
                pid,
                close_note=close_note,
                close_meta=close_meta,
            )
        elif driver in ("boss_live", "boss_paper") or fid.upper() == "BOSS":
            trade = self.close_boss_position(
                pid,
                mode=mode,
                close_note=close_note,
                close_meta=close_meta,
            )
        elif t_svc is not None and hasattr(t_svc, "close_position"):
            try:
                trade = t_svc.close_position(pid, close_note=close_note, close_meta=close_meta)
            except TypeError:
                trade = t_svc.close_position(pid)
        else:
            raise RuntimeError(f"Không tìm thấy dịch vụ thực thi đóng lệnh cho {fid} #{pid}.")

        eff_note = str(close_note or (close_meta or {}).get("close_note") or "").strip()
        eff_src = str((close_meta or {}).get("close_source") or "manual").strip()
        closed_msc = int(getattr(trade, "closed_at_msc", 0) or int(time.time() * 1000))
        exit_px = float(getattr(trade, "exit_price", 0.0) or 0.0)
        realized_pnl = float(getattr(trade, "realized_pnl", 0.0) or 0.0)

        if eff_note and t_store is not None and hasattr(t_store, "save_close_note"):
            try:
                existing = t_store.get_close_note(pid) if hasattr(t_store, "get_close_note") else None
                if not existing:
                    t_store.save_close_note(
                        pid,
                        close_note=eff_note,
                        close_source=eff_src,
                        close_reason_code=(close_meta or {}).get("close_reason_code"),
                        ai_score=(close_meta or {}).get("ai_score"),
                        review_id=(close_meta or {}).get("review_id"),
                        model=(close_meta or {}).get("model"),
                        closed_at_msc=closed_msc,
                    )
            except Exception:
                pass

        if eff_src == "agy_ai":
            try:
                from . import tuning_journal

                tuning_journal.append_event(
                    "agy_close",
                    {
                        "symbol": str(target.get("symbol") or ""),
                        "flow": fid,
                        "mode": mode,
                        "origin": str(target.get("origin") or ""),
                        "position_id": pid,
                        "side": str(target.get("side") or ""),
                        "volume": float(target.get("volume") or 0.0),
                        "entry_price": float(target.get("entry_price") or 0.0),
                        "exit_price": exit_px,
                        "realized_pnl": round(realized_pnl, 2),
                        "close_reason_code": (close_meta or {}).get("close_reason_code"),
                        "close_reason": eff_note,
                        "ai_score": (close_meta or {}).get("ai_score"),
                        "review_id": (close_meta or {}).get("review_id"),
                        "model": (close_meta or {}).get("model"),
                        "closed_at_msc": closed_msc,
                    },
                    path=self._resolve_live_journal_path(),
                )
            except Exception:
                pass

        return {
            "closed": True,
            "mode": mode,
            "flow_id": fid,
            "position_id": pid,
            "symbol": str(target.get("symbol") or ""),
            "side": str(target.get("side") or ""),
            "exit_price": exit_px,
            "realized_pnl": round(realized_pnl, 2),
            "closed_at_msc": closed_msc,
            "close_source": eff_src,
            "close_reason_code": (close_meta or {}).get("close_reason_code"),
            "close_reason": eff_note,
        }

    def build_close_payload_for_target(
        self,
        target: dict[str, Any],
        *,
        review_id: str | None = None,
        min_close_score: int | None = None,
        notes: str = "",
        app_state: Any = None,
    ) -> dict[str, Any]:
        from .position_close_review import DEFAULT_MIN_CLOSE_SCORE, build_position_close_review_payload

        symbol = str(target["symbol"]).strip()
        pid = str(target["position_id"]).strip()
        fid = str(target.get("flow_id") or "MANUAL").strip()
        mode = str(target.get("mode") or "paper").strip().lower()

        quote: Any | None = None
        get_q = getattr(self.market_data, "get_latest_quote", None) if self.market_data is not None else None
        if callable(get_q):
            try:
                quote = get_q(symbol)
            except Exception:
                quote = None
        if quote is None:
            t_svc = target.get("_service")
            svc_quotes = getattr(t_svc, "_quotes", None) if t_svc is not None else None
            if isinstance(svc_quotes, dict):
                quote = svc_quotes.get(symbol) or svc_quotes.get(symbol.casefold())
        if quote is None:
            raise RuntimeError(f"Chưa có báo giá bid/ask hiện tại cho {symbol} (#{pid}).")

        bid_f = float(quote.bid)
        ask_f = float(quote.ask)
        if not (math.isfinite(bid_f) and math.isfinite(ask_f) and bid_f > 0 and ask_f > 0):
            raise RuntimeError(f"Giá bid/ask hiện tại của {symbol} không hợp lệ.")

        q_msc = getattr(quote, "time_msc", None)
        as_of_msc = (
            int(q_msc)
            if isinstance(q_msc, (int, float)) and int(q_msc) > 0
            else int(datetime.now(timezone.utc).timestamp() * 1000)
        )
        as_of_ts = _to_utc_timestamp(as_of_msc)

        ltf_tf = str(target.get("ltf_tf") or "15min")
        mtf_tf = str(target.get("mtf_tf") or "1h")
        htf_tf = str(target.get("htf_tf") or "4h")

        htf_df = self._lookup_symbol_frame(symbol, htf_tf, as_of_ts, allow_disk=True)
        if htf_df.empty and htf_tf != "4h":
            alt_htf = self._lookup_symbol_frame(symbol, "4h", as_of_ts, allow_disk=True)
            if not alt_htf.empty:
                htf_tf = "4h"
                htf_df = alt_htf
        mtf_df = self._lookup_symbol_frame(symbol, mtf_tf, as_of_ts, allow_disk=True)
        if mtf_df.empty and mtf_tf != "1h":
            alt_mtf = self._lookup_symbol_frame(symbol, "1h", as_of_ts, allow_disk=True)
            if not alt_mtf.empty:
                mtf_tf = "1h"
                mtf_df = alt_mtf
        ltf_df = self._lookup_symbol_frame(symbol, ltf_tf, as_of_ts, allow_disk=True)
        if ltf_df.empty:
            for cand_ltf in ("15min", "5min"):
                if cand_ltf == ltf_tf:
                    continue
                alt_ltf = self._lookup_symbol_frame(symbol, cand_ltf, as_of_ts, allow_disk=True)
                if not alt_ltf.empty:
                    ltf_tf = cand_ltf
                    ltf_df = alt_ltf
                    break

        aux = self.resolve_runtime_aux_context(
            symbol,
            ltf_tf=ltf_tf,
            mtf_tf=mtf_tf,
            as_of=as_of_msc,
        )

        init_risk_pts: float | None = None
        lifecycle_dict: dict[str, Any] = {}
        t_store = target.get("_store")
        if t_store is not None and hasattr(t_store, "get_position_lifecycle"):
            try:
                lc = t_store.get_position_lifecycle(pid)
                if isinstance(lc, dict):
                    lifecycle_dict = {
                        "partial_tp_done": bool(lc.get("partial_tp_done", False)),
                        "tp_extensions": int(lc.get("tp_extensions", 0) or 0),
                        "defensive_locked": bool(lc.get("defensive_locked", False)),
                    }
                    raw_ir = lc.get("initial_risk")
                    if raw_ir is not None and float(raw_ir) > 0:
                        init_risk_pts = float(raw_ir)
            except Exception:
                pass
        if init_risk_pts is None and fid.upper() == "BOSS":
            with self._lock:
                boss_ir = self._initial_risk_by_id.get(pid)
                if boss_ir is not None and boss_ir > Decimal("0"):
                    init_risk_pts = float(boss_ir)

        with self._lock:
            eff_min_close = (
                int(min_close_score)
                if min_close_score is not None
                else int(self._config.get("min_close_score", DEFAULT_MIN_CLOSE_SCORE))
            )

        rev_id = review_id or f"CLOSE:{fid}:{pid}:{as_of_msc}"
        opened_msc = int(target.get("opened_at_msc") or 0)
        opened_arg: Any = opened_msc if opened_msc > 0 else as_of_msc

        sym_cf = symbol.casefold()
        sibling_positions = [
            {k: v for k, v in item.items() if not k.startswith("_")}
            for item in self._collect_open_position_targets(app_state=app_state)
            if str(item.get("symbol") or "").strip().casefold() == sym_cf
            and not (
                str(item.get("position_id") or "") == pid
                and str(item.get("flow_id") or "").upper() == fid.upper()
                and str(item.get("mode") or "").lower() == mode
            )
        ]

        return build_position_close_review_payload(
            review_id=rev_id,
            mode=mode,
            as_of=as_of_msc,
            symbol=symbol,
            bid=bid_f,
            ask=ask_f,
            position_id=pid,
            side=str(target["side"]),
            volume=float(target.get("volume") or 0.0),
            entry_price=float(target["entry_price"]),
            stop_loss=float(target.get("stop_loss") or 0.0),
            take_profit=float(target.get("take_profit") or 0.0),
            opened_at=opened_arg,
            flow_id=fid,
            origin=str(target.get("origin") or "manual"),
            strategy_kind=str(target.get("strategy_kind") or ""),
            unrealized_pnl=target.get("unrealized_pnl"),
            initial_risk_points=init_risk_pts,
            lifecycle_state=lifecycle_dict,
            sibling_open_positions=sibling_positions,
            htf_tf=htf_tf,
            mtf_tf=mtf_tf,
            ltf_tf=ltf_tf,
            htf_df=htf_df,
            mtf_df=mtf_df,
            ltf_df=ltf_df,
            micro_tf=aux.get("micro_tf"),
            micro_df=aux.get("micro_df"),
            peer_frames=aux.get("peer_frames"),
            enable_external_positioning=bool(aux.get("enable_external_positioning", True)),
            data_dir=self.data_dir,
            min_close_score=eff_min_close,
            notes=notes,
        )

    def _notify_telegram_close_review(
        self,
        record: dict[str, Any],
    ) -> None:
        if not self.settings:
            return
        with self._lock:
            if not self._config.get("notify_telegram", True):
                return
        try:
            from .notifier import dispatch_telegram_notify, get_bot_token_for_symbol, get_chat_id_for_symbol

            symbol = str(record.get("symbol") or "")
            symbol_esc = html.escape(symbol)
            fid = html.escape(str(record.get("flow_id") or ""))
            pid = html.escape(str(record.get("position_id") or ""))
            side = html.escape(str(record.get("side") or "").upper())
            decision = html.escape(str(record.get("decision") or "UNKNOWN"))
            score = html.escape(str(record.get("close_confidence_score", 0)))
            reason = html.escape(str(record.get("close_reason") or record.get("hold_reason") or ""))
            ex = record.get("execution") or {}
            if ex.get("closed"):
                exec_line = (
                    f"\n• <b>Đã thực thi đóng ({html.escape(str(ex.get('mode') or '').upper())}):</b> "
                    f"Exit=<code>{html.escape(str(ex.get('exit_price')))}</code> | P&L=<b>{html.escape(str(ex.get('realized_pnl')))}</b>"
                )
            else:
                exec_line = f"\n• <b>Trạng thái lệnh:</b> Giữ vị thế ({html.escape(str(ex.get('reason') or 'không đóng'))})"
            text = (
                f"🤖 <b>[AGY ĐÁNH GIÁ ĐÓNG LỆNH]</b> {fid} #{pid} ({symbol_esc} · {side})\n"
                f"• <b>Kết luận AI:</b> <b>{decision}</b> | Điểm tin cậy đóng: <b>{score}/100</b>\n"
                f"• <b>Lý do:</b> {reason}"
                f"{exec_line}"
            )
            chat_id = get_chat_id_for_symbol(self.settings, symbol)
            token = get_bot_token_for_symbol(self.settings, symbol)
            dispatch_telegram_notify(self.settings, text, parse_mode="HTML", chat_id=chat_id, token=token)
        except Exception as exc:
            logger.debug("[BOSS] Lỗi gửi Telegram đánh giá đóng lệnh: %s", exc)

    def process_close_event(self, event: dict[str, Any]) -> dict[str, Any]:
        from .position_close_review import (
            DEFAULT_MIN_CLOSE_SCORE,
            extract_close_reason_summary,
            pre_llm_close_payload_failures,
            should_execute_position_close,
        )

        pid = str(event.get("position_id") or "").strip()
        fid = str(event.get("origin_flow_id") or event.get("flow_id") or "").strip()
        mode = str(event.get("mode") or "").strip().lower() or None
        app_state = event.get("app_state")
        now_iso = datetime.now(timezone.utc).isoformat()

        with self._lock:
            model = str(self._config.get("model") or DEFAULT_BOSS_MODEL)
            effort = _normalize_boss_effort(self._config.get("effort"), default=DEFAULT_BOSS_EFFORT)
            timeout_seconds = max(60, min(600, int(self._config.get("timeout_seconds", DEFAULT_BOSS_TIMEOUT_SECONDS))))
            min_close_score = max(0, min(100, int(self._config.get("min_close_score", DEFAULT_MIN_CLOSE_SCORE))))
            cfg_auto_exec = bool(self._config.get("auto_execute_closes", True))

        auto_execute = cfg_auto_exec if event.get("auto_execute") is None else bool(event.get("auto_execute"))

        target = self.resolve_open_position_target(pid, flow_id=fid or None, mode=mode, app_state=app_state)
        if target is None:
            record = {
                "reviewed_at": now_iso,
                "status": "skipped",
                "review_id": str(event.get("review_id") or f"CLOSE:{fid or 'POS'}:{pid}"),
                "position_id": pid,
                "flow_id": fid,
                "mode": mode or "paper",
                "symbol": str(event.get("symbol") or ""),
                "decision": "SKIPPED_ALREADY_CLOSED",
                "close_reason_code": None,
                "close_confidence_score": 0,
                "close_reason": "",
                "hold_reason": "Vị thế không còn mở tại thời điểm bắt đầu đánh giá.",
                "model": model,
                "effort": effort,
                "elapsed_seconds": 0.0,
                "execution": {"closed": False, "reason": "position_already_closed"},
            }
            self._append_close_review_record(record)
            return record

        eff_fid = str(target["flow_id"])
        eff_mode = str(target["mode"])
        eff_sym = str(target["symbol"])

        payload = event.get("payload")
        if not isinstance(payload, dict) or bool(event.get("refresh_on_start", True)):
            try:
                payload = self.build_close_payload_for_target(
                    target,
                    review_id=str(event.get("review_id") or "") or None,
                    min_close_score=min_close_score,
                    notes=f"close_review_trigger:{event.get('trigger_source') or 'manual'}",
                    app_state=app_state,
                )
            except Exception as exc:
                if not isinstance(payload, dict):
                    err_msg = str(exc)
                    record = {
                        "reviewed_at": now_iso,
                        "status": "error",
                        "review_id": str(event.get("review_id") or f"CLOSE:{eff_fid}:{pid}"),
                        "position_id": pid,
                        "flow_id": eff_fid,
                        "mode": eff_mode,
                        "symbol": eff_sym,
                        "side": target.get("side"),
                        "entry_price": target.get("entry_price"),
                        "model": model,
                        "effort": effort,
                        "elapsed_seconds": 0.0,
                        "error": err_msg,
                        "execution": {"closed": False, "reason": "payload_build_error"},
                    }
                    self._append_close_review_record(record)
                    with self._lock:
                        self._error_count += 1
                        self._last_error = err_msg
                    return record

        payload = {**payload, "min_close_score": min_close_score}
        rev_id = str(payload.get("review_id") or f"CLOSE:{eff_fid}:{pid}")
        pos_ctx = payload.get("position_context") if isinstance(payload.get("position_context"), dict) else {}

        pre_failures = pre_llm_close_payload_failures(payload)
        if pre_failures:
            review = {
                "review_id": rev_id,
                "position_id": pid,
                "decision": "HOLD_POSITION",
                "close_urgency": "NONE",
                "close_reason_code": "DATA_GATE_BLOCKED",
                "close_confidence_score": 0,
                "close_reason": "",
                "hold_reason": f"Thiếu dữ liệu cốt lõi để đánh giá đóng lệnh: {', '.join(pre_failures)}",
                "gate_failures": pre_failures,
                "missing_data": pre_failures,
                "warnings": ["Blocked pre-LLM due to incomplete core payload"],
            }
            execution = {"closed": False, "reason": f"pre_llm_gate:{','.join(pre_failures)}"}
            record = {
                "reviewed_at": now_iso,
                "status": "ok",
                "review_id": rev_id,
                "position_id": pid,
                "flow_id": eff_fid,
                "trigger_source": str(event.get("trigger_source") or "manual"),
                "mode": eff_mode,
                "symbol": eff_sym,
                "side": target.get("side"),
                "volume": target.get("volume"),
                "entry_price": target.get("entry_price"),
                "stop_loss": target.get("stop_loss"),
                "take_profit": target.get("take_profit"),
                "current_r": pos_ctx.get("current_r"),
                "unrealized_pnl": pos_ctx.get("unrealized_pnl"),
                "decision": "HOLD_POSITION",
                "close_reason_code": "DATA_GATE_BLOCKED",
                "close_confidence_score": 0,
                "close_reason": "",
                "hold_reason": review["hold_reason"],
                "auto_execute": auto_execute,
                "model": model,
                "effort": effort,
                "elapsed_seconds": 0.0,
                "review": review,
                "execution": execution,
            }
            self._append_close_review_record(record)
            with self._lock:
                self._close_processed_count += 1
                self._last_reviewed_at = now_iso
            return record

        started_mono = time.monotonic()
        try:
            review = self._invoke_close_runner(
                payload,
                model=model,
                effort=effort,
                timeout_seconds=timeout_seconds,
            )
            elapsed_seconds = round(max(0.0, time.monotonic() - started_mono), 2)
            decision = str(review.get("decision") or "HOLD_POSITION").strip().upper()
            should_close, gate_reason = should_execute_position_close(review, min_close_score)
            note_txt, reason_code, score_val = extract_close_reason_summary(review)
            hold_txt = str(review.get("hold_reason") or "").strip()

            execution: dict[str, Any]
            if should_close and auto_execute:
                live_target = self.resolve_open_position_target(
                    pid,
                    flow_id=eff_fid,
                    mode=eff_mode,
                    app_state=app_state,
                )
                if live_target is None:
                    execution = {"closed": False, "reason": "position_closed_during_review"}
                else:
                    try:
                        close_meta = {
                            "close_source": "agy_ai",
                            "close_reason_code": reason_code,
                            "close_note": note_txt,
                            "ai_score": score_val,
                            "review_id": rev_id,
                            "model": model,
                        }
                        execution = self.close_resolved_position(
                            live_target,
                            close_note=note_txt,
                            close_meta=close_meta,
                        )
                        with self._lock:
                            self._close_executed_count += 1
                    except Exception as close_exc:
                        execution = {"closed": False, "reason": f"close_failed:{close_exc}"}
            elif should_close and not auto_execute:
                execution = {
                    "closed": False,
                    "pending_confirmation": True,
                    "reason": "awaiting_user_confirm",
                }
            else:
                execution = {"closed": False, "reason": gate_reason}

            same_sym_exp = pos_ctx.get("same_symbol_exposure") if isinstance(pos_ctx.get("same_symbol_exposure"), dict) else {}
            record = {
                "reviewed_at": now_iso,
                "status": "ok",
                "review_id": rev_id,
                "position_id": pid,
                "flow_id": eff_fid,
                "trigger_source": str(event.get("trigger_source") or "manual"),
                "mode": eff_mode,
                "symbol": eff_sym,
                "side": target.get("side"),
                "volume": target.get("volume"),
                "entry_price": target.get("entry_price"),
                "stop_loss": target.get("stop_loss"),
                "take_profit": target.get("take_profit"),
                "current_r": pos_ctx.get("current_r"),
                "unrealized_pnl": pos_ctx.get("unrealized_pnl"),
                "same_symbol_conflict_type": same_sym_exp.get("conflict_type") or "NONE",
                "sibling_opposing_count": int(same_sym_exp.get("opposing_same_tier_count") or 0) + int(same_sym_exp.get("opposing_multi_tf_count") or 0),
                "decision": decision,
                "close_urgency": review.get("close_urgency"),
                "close_reason_code": reason_code if decision == "CLOSE_NOW" else str(review.get("close_reason_code") or "THESIS_INTACT"),
                "close_confidence_score": score_val if score_val is not None else 0,
                "close_reason": note_txt if decision == "CLOSE_NOW" else "",
                "hold_reason": hold_txt,
                "auto_execute": auto_execute,
                "model": model,
                "effort": effort,
                "elapsed_seconds": elapsed_seconds,
                "review": review,
                "execution": execution,
            }
            self._append_close_review_record(record)
            with self._lock:
                self._close_processed_count += 1
                self._last_error = None
                self._last_reviewed_at = now_iso
            logger.info(
                "🤖 [AGY CLOSE REVIEW] %s #%s (%s) -> %s (%s/100) | closed=%s | %.1fs",
                eff_fid,
                pid,
                eff_sym,
                decision,
                score_val,
                execution.get("closed"),
                elapsed_seconds,
            )
            self._notify_telegram_close_review(record)
            return record
        except Exception as exc:
            elapsed_seconds = round(max(0.0, time.monotonic() - started_mono), 2)
            err_msg = str(exc)
            record = {
                "reviewed_at": now_iso,
                "status": "error",
                "review_id": rev_id,
                "position_id": pid,
                "flow_id": eff_fid,
                "trigger_source": str(event.get("trigger_source") or "manual"),
                "mode": eff_mode,
                "symbol": eff_sym,
                "side": target.get("side"),
                "entry_price": target.get("entry_price"),
                "auto_execute": auto_execute,
                "model": model,
                "effort": effort,
                "elapsed_seconds": elapsed_seconds,
                "error": err_msg,
                "execution": {"closed": False, "reason": "agy_cli_error"},
            }
            self._append_close_review_record(record)
            with self._lock:
                self._error_count += 1
                self._last_error = err_msg
                self._last_reviewed_at = now_iso
            logger.warning("🤖 [AGY CLOSE REVIEW] Lỗi đánh giá %s #%s (%.1fs): %s", eff_fid, pid, elapsed_seconds, err_msg)
            return record

    def enqueue_close_evaluation(
        self,
        target: dict[str, Any],
        *,
        auto_execute: bool | None = None,
        trigger_source: str = "manual",
        app_state: Any = None,
    ) -> dict[str, Any]:
        pid = str(target["position_id"]).strip()
        fid = str(target["flow_id"]).strip().upper()
        mode = str(target["mode"]).strip().lower()
        symbol = str(target["symbol"]).strip()

        now_mono = time.monotonic()
        now_msc = int(time.time() * 1000)
        rev_id = f"CLOSE:{fid}:{pid}:{now_msc}"
        close_key = f"{mode}:{fid}:{pid}"

        with self._lock:
            existing = self._find_inflight_close_job_unlocked(
                pid,
                fid_filter=fid,
                mode_filter=mode,
                now_mono=now_mono,
            )
            if existing is not None:
                q_sz = max(
                    len(self._pending_jobs),
                    max(0, self._queue.qsize() - len(self._cancelled_job_ids)),
                )
                return {
                    "status": "already_inflight",
                    "inflight_state": existing.get("state", "queued"),
                    "flow_id": fid,
                    "position_id": pid,
                    "symbol": symbol,
                    "mode": mode,
                    "job": existing,
                    "queue_size": q_sz,
                }
            self._job_seq += 1
            job_id = f"bossclose-{now_msc}-{self._job_seq}"
            job_meta = {
                "job_id": job_id,
                "job_kind": "close_review",
                "flow_id": f"CLOSE({fid}#{pid})",
                "origin_flow_id": fid,
                "position_id": pid,
                "symbol": symbol,
                "mode": mode,
                "trigger_source": trigger_source,
                "signal_id": rev_id,
                "ltf_tf": str(target.get("ltf_tf") or ""),
                "mtf_tf": str(target.get("mtf_tf") or ""),
                "htf_tf": str(target.get("htf_tf") or ""),
                "queued_at": datetime.now(timezone.utc).isoformat(),
                "queued_mono": now_mono,
            }
            event_to_put = {
                "job_id": job_id,
                "job_kind": "close_review",
                "close_target_key": close_key,
                "review_id": rev_id,
                "flow_id": f"CLOSE({fid}#{pid})",
                "origin_flow_id": fid,
                "position_id": pid,
                "symbol": symbol,
                "mode": mode,
                "auto_execute": auto_execute,
                "trigger_source": trigger_source,
                "refresh_on_start": True,
                "app_state": app_state,
                "_queued_mono": now_mono,
            }
            target_workers = max(1, min(6, int(self._config.get("max_workers", 3))))
            alive_workers = sum(1 for w in self._workers if w.is_alive())
            need_start = alive_workers < target_workers
            try:
                self._queue.put_nowait(event_to_put)
            except queue.Full as exc:
                self._dropped_count += 1
                raise OverflowError("Hàng đợi đánh giá AI đang đầy, vui lòng thử lại sau ít giây.") from exc
            self._pending_jobs[job_id] = job_meta
            pos_in_q = len(self._pending_jobs)
            self._queue_cond.notify_all()

        if need_start:
            self.start()
        return {
            "status": "queued",
            "flow_id": fid,
            "position_id": pid,
            "symbol": symbol,
            "mode": mode,
            "review_id": rev_id,
            "job": {
                **{k: v for k, v in job_meta.items() if not k.endswith("_mono")},
                "state": "queued",
                "position": pos_in_q,
                "wait_seconds": 0,
            },
            "queue_size": pos_in_q,
        }

    def evaluate_position_close(
        self,
        *,
        position_id: str,
        flow_id: str | None = None,
        mode: str | None = None,
        auto_execute: bool | None = None,
        sync: bool = False,
        trigger_source: str = "manual",
        app_state: Any = None,
    ) -> dict[str, Any]:
        target = self.resolve_open_position_target(
            position_id,
            flow_id=flow_id,
            mode=mode,
            app_state=app_state,
        )
        if target is None:
            raise LookupError(f"Không tìm thấy vị thế đang mở #{position_id}" + (f" trên luồng {flow_id}." if flow_id else "."))
        if sync:
            now_msc = int(time.time() * 1000)
            rev_id = f"CLOSE:{target['flow_id']}:{target['position_id']}:{now_msc}"
            return self.process_close_event(
                {
                    "job_kind": "close_review",
                    "review_id": rev_id,
                    "flow_id": f"CLOSE({target['flow_id']}#{target['position_id']})",
                    "origin_flow_id": target["flow_id"],
                    "position_id": target["position_id"],
                    "symbol": target["symbol"],
                    "mode": target["mode"],
                    "auto_execute": auto_execute,
                    "trigger_source": trigger_source,
                    "refresh_on_start": True,
                    "app_state": app_state,
                }
            )
        return self.enqueue_close_evaluation(
            target,
            auto_execute=auto_execute,
            trigger_source=trigger_source,
            app_state=app_state,
        )

    def evaluate_all_open_positions_close(
        self,
        *,
        flow_id: str | None = None,
        symbol: str | None = None,
        mode: str | None = None,
        auto_execute: bool | None = None,
        sync: bool = False,
        trigger_source: str = "manual_batch",
        app_state: Any = None,
    ) -> dict[str, Any]:
        fid_f = str(flow_id).strip().upper() if flow_id else None
        sym_f = str(symbol).strip().casefold() if symbol else None
        mode_f = str(mode).strip().lower() if mode else None
        targets = [
            t
            for t in self._collect_open_position_targets(app_state=app_state)
            if (not fid_f or str(t["flow_id"]).upper() == fid_f)
            and (not sym_f or str(t["symbol"]).casefold() == sym_f)
            and (not mode_f or str(t["mode"]).lower() == mode_f)
        ]
        results: list[dict[str, Any]] = []
        for t in targets:
            if sync:
                now_msc = int(time.time() * 1000)
                rev_id = f"CLOSE:{t['flow_id']}:{t['position_id']}:{now_msc}"
                results.append(
                    self.process_close_event(
                        {
                            "job_kind": "close_review",
                            "review_id": rev_id,
                            "flow_id": f"CLOSE({t['flow_id']}#{t['position_id']})",
                            "origin_flow_id": t["flow_id"],
                            "position_id": t["position_id"],
                            "symbol": t["symbol"],
                            "mode": t["mode"],
                            "auto_execute": auto_execute,
                            "trigger_source": trigger_source,
                            "refresh_on_start": True,
                            "app_state": app_state,
                        }
                    )
                )
            else:
                results.append(
                    self.enqueue_close_evaluation(
                        t,
                        auto_execute=auto_execute,
                        trigger_source=trigger_source,
                        app_state=app_state,
                    )
                )
        return {
            "status": "ok",
            "total_open_matched": len(targets),
            "items": results,
        }

    def execute_close_from_review(
        self,
        review_id: str,
        *,
        app_state: Any = None,
    ) -> dict[str, Any]:
        from .position_close_review import (
            DEFAULT_MIN_CLOSE_SCORE,
            extract_close_reason_summary,
            should_execute_position_close,
        )

        rid = str(review_id or "").strip()
        if not rid:
            raise LookupError("Thiếu mã review_id cần thực thi đóng lệnh.")
        matched_rec = next(
            (r for r in self.recent_close_reviews(limit=500) if str(r.get("review_id") or "") == rid),
            None,
        )
        if matched_rec is None:
            raise LookupError(f"Không tìm thấy bản ghi đánh giá đóng lệnh {rid!r}.")
        prev_exec = matched_rec.get("execution")
        if isinstance(prev_exec, dict) and prev_exec.get("closed") is True:
            raise ValueError(f"Bản ghi {rid!r} đã được thực thi đóng lệnh trước đó.")
        if str(matched_rec.get("decision") or "").upper() != "CLOSE_NOW":
            raise ValueError(f"Bản ghi {rid!r} không có khuyến nghị CLOSE_NOW.")
        rev_obj = matched_rec.get("review") if isinstance(matched_rec.get("review"), dict) else matched_rec
        with self._lock:
            min_close_score = max(0, min(100, int(self._config.get("min_close_score", DEFAULT_MIN_CLOSE_SCORE))))
        can_close, close_gate_reason = should_execute_position_close(rev_obj, min_close_score=min_close_score)
        if not can_close:
            raise ValueError(
                f"Bản ghi {rid!r} không vượt qua cổng an toàn ({close_gate_reason})."
            )
        pid = str(matched_rec.get("position_id") or "").strip()
        fid = str(matched_rec.get("flow_id") or "").strip() or None
        mode = str(matched_rec.get("mode") or "").strip().lower() or None
        exec_lock_key = f"{mode or ''}:{fid or ''}:{pid}"
        with self._lock:
            executing_set = getattr(self, "_executing_close_keys", None)
            if executing_set is None:
                executing_set = set()
                self._executing_close_keys = executing_set
            if exec_lock_key in executing_set or rid in executing_set:
                raise ValueError(f"Vị thế #{pid} đang được thực thi đóng lệnh ở một yêu cầu song song.")
            executing_set.add(exec_lock_key)
            executing_set.add(rid)
        try:
            latest_rec = next(
                (r for r in self.recent_close_reviews(limit=500) if str(r.get("review_id") or "") == rid),
                matched_rec,
            )
            if isinstance(latest_rec.get("execution"), dict) and latest_rec["execution"].get("closed") is True:
                raise ValueError(f"Bản ghi {rid!r} đã được thực thi đóng lệnh trước đó.")
            target = self.resolve_open_position_target(pid, flow_id=fid, mode=mode, app_state=app_state)
            if target is None:
                raise LookupError(f"Vị thế #{pid} đã được đóng hoặc không còn tồn tại.")
            note_txt, reason_code, score_val = extract_close_reason_summary(rev_obj)
            if matched_rec.get("close_reason"):
                note_txt = str(matched_rec["close_reason"]).strip()
            model = str(matched_rec.get("model") or self._config.get("model") or DEFAULT_BOSS_MODEL)
            close_meta = {
                "close_source": "agy_ai",
                "close_reason_code": reason_code,
                "close_note": note_txt,
                "ai_score": score_val,
                "review_id": rid,
                "model": model,
            }
            exec_res = self.close_resolved_position(
                target,
                close_note=note_txt,
                close_meta=close_meta,
            )
            with self._lock:
                self._close_executed_count += 1
            updated_rec = {
                **latest_rec,
                "reviewed_at": datetime.now(timezone.utc).isoformat(),
                "execution": exec_res,
            }
            self._append_close_review_record(updated_rec)
            return {
                "status": "ok",
                "review_id": rid,
                "execution": exec_res,
            }
        finally:
            with self._lock:
                executing_set = getattr(self, "_executing_close_keys", None)
                if executing_set is not None:
                    executing_set.discard(exec_lock_key)
                    executing_set.discard(rid)

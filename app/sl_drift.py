from __future__ import annotations

from datetime import datetime, timezone
import math
from typing import Any

import numpy as np

from .vector_core.trade_ledger import compute_vector_sl_drift_from_arrays

RAW_SL_OUTCOMES: frozenset[str] = frozenset({"SL", "STOP_LOSS", "LOSS"})

DEFAULT_TIME_KEYS: tuple[str, ...] = (
    "entry_utc",
    "entry_time",
    "opened_at",
    "closed_at",
    "exit_utc",
    "closed_at_msc",
    "opened_at_msc",
)

DEFAULT_OUTCOME_KEYS: tuple[str, ...] = (
    "outcome",
    "out_16",
    "out_15",
    "out_20",
    "reason",
)


def _to_utc_msc_and_date(val: Any) -> tuple[int, str] | None:
    if val is None or isinstance(val, bool) or type(val).__name__ == "NaTType":
        return None
    if isinstance(val, (int, float, np.number)):
        fval = float(val)
        if not math.isfinite(fval) or fval <= 0.0:
            return None
        msc = int(fval) if fval > 1e11 else int(fval * 1000.0)
        if msc < 0 or msc > 253_402_300_799_000:
            return None
        try:
            dt = datetime.fromtimestamp(msc / 1000.0, tz=timezone.utc)
        except (OSError, OverflowError, ValueError):
            return None
        return msc, dt.strftime("%Y-%m-%d")
    if hasattr(val, "to_pydatetime"):
        try:
            val = val.to_pydatetime()
        except Exception:
            return None
        if val is None or type(val).__name__ == "NaTType":
            return None
    if isinstance(val, datetime):
        try:
            dt = val.replace(tzinfo=timezone.utc) if val.tzinfo is None else val.astimezone(timezone.utc)
            msc = int(dt.timestamp() * 1000.0)
            if msc < 0:
                return None
            return msc, dt.strftime("%Y-%m-%d")
        except (OSError, OverflowError, ValueError):
            return None
    raw = str(val).strip()
    if not raw or raw.lower() in ("nan", "nat", "none"):
        return None
    try:
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)
        dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
        msc = int(dt.timestamp() * 1000.0)
        if msc < 0:
            return None
        return msc, dt.strftime("%Y-%m-%d")
    except Exception:
        return None


def _iter_record_dicts(records: Any) -> list[dict[str, Any]]:
    if records is None:
        return []
    if hasattr(records, "to_dict") and hasattr(records, "empty"):
        if bool(records.empty):
            return []
        return list(records.to_dict(orient="records"))
    if isinstance(records, list):
        return [r for r in records if isinstance(r, dict)]
    return [r for r in list(records) if isinstance(r, dict)]


def _resolve_key(sample: dict[str, Any], explicit_key: str | None, candidates: tuple[str, ...]) -> str | None:
    if explicit_key and explicit_key in sample:
        return explicit_key
    for cand in candidates:
        if cand in sample:
            return cand
    for k in sample:
        if k.startswith("out_"):
            return k
    return explicit_key


def compute_rolling_sl_drift(
    records: Any,
    *,
    time_key: str | None = None,
    outcome_key: str | None = None,
    sl_outcomes: frozenset[str] | set[str] = RAW_SL_OUTCOMES,
    min_trades: int = 8,
    min_active_days: int = 4,
    include_daily_series: bool = True,
) -> dict[str, Any]:
    rows = _iter_record_dicts(records)
    empty_res: dict[str, Any] = {
        "n": 0,
        "sl_cnt": 0,
        "overall_sl_pct": 0.0,
        "active_days": 0,
        "daily_sl_slope_pct_per_day": 0.0,
        "prior_days": 0,
        "prior_n": 0,
        "prior_sl_pct": 0.0,
        "tail_days": 0,
        "tail_n": 0,
        "tail_sl_pct": 0.0,
        "tail_sl_delta_pct": 0.0,
        "roll3_start_sl_pct": 0.0,
        "roll3_latest_sl_pct": 0.0,
        "roll3_worsening_streak": 0,
        "tail_sl_trade_streak": 0,
        "tail_sl_day_streak": 0,
        "drift_status": "INSUFFICIENT_SAMPLE",
        "alert": False,
    }
    if include_daily_series:
        empty_res["daily_series"] = []
    if not rows:
        return empty_res

    sl_set = {str(x).strip().upper() for x in sl_outcomes}
    parsed: list[tuple[int, int, str, int]] = []

    for idx, rec in enumerate(rows):
        t_key = _resolve_key(rec, time_key, DEFAULT_TIME_KEYS)
        o_key = _resolve_key(rec, outcome_key, DEFAULT_OUTCOME_KEYS)
        if not t_key or not o_key:
            continue
        oc_raw = rec.get(o_key)
        if oc_raw is None:
            continue
        oc_up = str(oc_raw).strip().upper()
        if not oc_up or oc_up == "OPEN":
            continue
        ts_info = _to_utc_msc_and_date(rec.get(t_key))
        if ts_info is None:
            continue
        msc, day_str = ts_info
        is_sl = 1 if oc_up in sl_set else 0
        parsed.append((msc, idx, day_str, is_sl))

    if not parsed:
        return empty_res

    ts_arr = np.asarray([item[0] for item in parsed], dtype=np.int64)
    sl_arr = np.asarray([item[3] for item in parsed], dtype=np.int64)
    return compute_vector_sl_drift_from_arrays(
        ts_arr,
        sl_arr,
        min_trades=min_trades,
        min_active_days=min_active_days,
        include_daily_series=include_daily_series,
    )


def format_sl_drift_badge(drift: dict[str, Any]) -> str:
    status = str(drift.get("drift_status") or "INSUFFICIENT_SAMPLE")
    n = int(drift.get("n") or 0)
    days = int(drift.get("active_days") or 0)
    if status == "INSUFFICIENT_SAMPLE":
        return f"⏳ Ít mẫu ({n} lệnh/{days}d)"
    prior = float(drift.get("prior_sl_pct") or 0.0)
    tail = float(drift.get("tail_sl_pct") or 0.0)
    slope = float(drift.get("daily_sl_slope_pct_per_day") or 0.0)
    t_streak = int(drift.get("tail_sl_trade_streak") or 0)
    if status == "CREEPING_SL_ALERT":
        return f"🔴 SL tăng dần ({prior:.0f}%→{tail:.0f}%, {slope:+.1f}%/d, streak={t_streak})"
    if status == "WATCH":
        return f"🟡 Theo dõi ({prior:.0f}%→{tail:.0f}%, {slope:+.1f}%/d)"
    if status == "IMPROVING":
        return f"🟢 Giảm SL ({prior:.0f}%→{tail:.0f}%, {slope:+.1f}%/d)"
    return f"✅ Ổn định ({prior:.0f}%→{tail:.0f}%, {slope:+.1f}%/d)"

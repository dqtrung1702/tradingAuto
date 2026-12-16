from __future__ import annotations

from datetime import datetime, timezone
import math
from typing import Any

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
    if val is None:
        return None
    if isinstance(val, (int, float)):
        fval = float(val)
        if not math.isfinite(fval) or fval <= 0.0:
            return None
        msc = int(fval) if fval > 1e11 else int(fval * 1000.0)
        dt = datetime.fromtimestamp(msc / 1000.0, tz=timezone.utc)
        return msc, dt.strftime("%Y-%m-%d")
    if hasattr(val, "to_pydatetime"):
        try:
            if hasattr(val, "isna") and bool(val.isna()):
                return None
        except Exception:
            pass
        try:
            val = val.to_pydatetime()
        except Exception:
            return None
    if isinstance(val, datetime):
        dt = val.replace(tzinfo=timezone.utc) if val.tzinfo is None else val.astimezone(timezone.utc)
        return int(dt.timestamp() * 1000.0), dt.strftime("%Y-%m-%d")
    raw = str(val).strip()
    if not raw or raw.lower() in ("nan", "nat", "none"):
        return None
    try:
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)
        dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
        return int(dt.timestamp() * 1000.0), dt.strftime("%Y-%m-%d")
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

    parsed.sort(key=lambda item: (item[0], item[1]))
    n_total = len(parsed)
    sl_total = sum(item[3] for item in parsed)
    overall_sl_pct = round(sl_total / n_total * 100.0, 1)

    tail_sl_trade_streak = 0
    for _, _, _, is_sl in reversed(parsed):
        if is_sl == 1:
            tail_sl_trade_streak += 1
        else:
            break

    day_map: dict[str, list[int]] = {}
    for _, _, day_str, is_sl in parsed:
        bucket = day_map.get(day_str)
        if bucket is None:
            day_map[day_str] = [1, is_sl]
        else:
            bucket[0] += 1
            bucket[1] += is_sl

    sorted_days = sorted(day_map.keys())
    active_days = len(sorted_days)
    daily_series: list[dict[str, Any]] = []
    for k, d_str in enumerate(sorted_days):
        d_n, d_sl = day_map[d_str]
        win_start = max(0, k - 2)
        r3_n = sum(day_map[sorted_days[j]][0] for j in range(win_start, k + 1))
        r3_sl = sum(day_map[sorted_days[j]][1] for j in range(win_start, k + 1))
        daily_series.append(
            {
                "date": d_str,
                "n": int(d_n),
                "sl_cnt": int(d_sl),
                "sl_pct": round(d_sl / d_n * 100.0, 1),
                "roll3_sl_pct": round(r3_sl / r3_n * 100.0, 1),
            }
        )

    tail_sl_day_streak = 0
    for item in reversed(daily_series):
        if int(item["sl_cnt"]) * 2 > int(item["n"]):
            tail_sl_day_streak += 1
        else:
            break

    roll3_start = float(daily_series[min(2, active_days - 1)]["roll3_sl_pct"])
    roll3_latest = float(daily_series[-1]["roll3_sl_pct"])
    roll3_worsening_streak = 0
    for k in range(active_days - 1, 0, -1):
        if float(daily_series[k]["roll3_sl_pct"]) > float(daily_series[k - 1]["roll3_sl_pct"]) + 1e-6:
            roll3_worsening_streak += 1
        else:
            break

    slope = 0.0
    if active_days >= 2:
        w_sum = float(n_total)
        x_bar = sum(float(k) * float(daily_series[k]["n"]) for k in range(active_days)) / w_sum
        y_bar = (float(sl_total) / w_sum) * 100.0
        num = 0.0
        den = 0.0
        for k, item in enumerate(daily_series):
            w_k = float(item["n"])
            dx = float(k) - x_bar
            y_k = (float(item["sl_cnt"]) / w_k) * 100.0
            num += w_k * dx * (y_k - y_bar)
            den += w_k * dx * dx
        if den > 1e-12:
            slope = round(num / den, 2)

    if active_days >= 4:
        tail_k = max(2, min(5, active_days // 3))
        while tail_k < (active_days // 2) and sum(int(b["n"]) for b in daily_series[-tail_k:]) < 3:
            tail_k += 1
    elif active_days >= 2:
        tail_k = 1
    else:
        tail_k = active_days

    prior_buckets = daily_series[:-tail_k] if tail_k < active_days else []
    tail_buckets = daily_series[-tail_k:] if tail_k > 0 else []

    prior_n = sum(int(b["n"]) for b in prior_buckets)
    prior_sl = sum(int(b["sl_cnt"]) for b in prior_buckets)
    tail_n = sum(int(b["n"]) for b in tail_buckets)
    tail_sl = sum(int(b["sl_cnt"]) for b in tail_buckets)

    prior_sl_pct = round(prior_sl / prior_n * 100.0, 1) if prior_n > 0 else 0.0
    tail_sl_pct = round(tail_sl / tail_n * 100.0, 1) if tail_n > 0 else 0.0
    tail_sl_delta = round(tail_sl_pct - prior_sl_pct, 1) if (prior_n > 0 and tail_n > 0) else 0.0

    sample_ok = (
        n_total >= int(min_trades)
        and active_days >= int(min_active_days)
        and prior_n >= 4
        and tail_n >= 3
    )

    alert = False
    if not sample_ok:
        drift_status = "INSUFFICIENT_SAMPLE"
    elif (slope >= 4.0 and tail_sl_pct >= 65.0 and tail_sl_delta >= 20.0) or (
        slope > 0.0 and tail_sl_pct >= 75.0 and tail_sl_trade_streak >= 4 and tail_sl_day_streak >= 3
    ):
        drift_status = "CREEPING_SL_ALERT"
        alert = True
    elif (slope >= 2.5 and tail_sl_pct >= 55.0 and tail_sl_delta >= 15.0) or (
        tail_sl_trade_streak >= 3 and tail_sl_pct >= 60.0 and slope > 0.0
    ):
        drift_status = "WATCH"
    elif slope <= -3.0 and tail_sl_delta <= -15.0:
        drift_status = "IMPROVING"
    else:
        drift_status = "STABLE"

    out: dict[str, Any] = {
        "n": int(n_total),
        "sl_cnt": int(sl_total),
        "overall_sl_pct": overall_sl_pct,
        "active_days": int(active_days),
        "daily_sl_slope_pct_per_day": slope,
        "prior_days": int(len(prior_buckets)),
        "prior_n": int(prior_n),
        "prior_sl_pct": prior_sl_pct,
        "tail_days": int(len(tail_buckets)),
        "tail_n": int(tail_n),
        "tail_sl_pct": tail_sl_pct,
        "tail_sl_delta_pct": tail_sl_delta,
        "roll3_start_sl_pct": roll3_start,
        "roll3_latest_sl_pct": roll3_latest,
        "roll3_worsening_streak": int(roll3_worsening_streak),
        "tail_sl_trade_streak": int(tail_sl_trade_streak),
        "tail_sl_day_streak": int(tail_sl_day_streak),
        "drift_status": drift_status,
        "alert": alert,
    }
    if include_daily_series:
        out["daily_series"] = daily_series
    return out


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

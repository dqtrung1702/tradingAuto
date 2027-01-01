from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from typing import Any, Sequence

import numpy as np
import pandas as pd

from .market_tensor import _ro_f64, _ro_i64

RAW_SL_OUTCOMES: frozenset[str] = frozenset({"SL", "STOP_LOSS", "LOSS"})


def compute_vector_metrics(
    r_mults: Sequence[float] | np.ndarray,
    outcomes: Sequence[str] | np.ndarray | None = None,
) -> dict[str, Any]:
    r = np.asarray(r_mults, dtype=np.float64)
    n = int(r.size)
    if n == 0:
        return {
            "n": 0,
            "net_r": 0.0,
            "pf": 0.0,
            "wr_pct": 0.0,
            "sl_pct": 0.0,
            "exp_r": 0.0,
            "max_dd_r": 0.0,
        }
    finite = np.where(np.isfinite(r), r, 0.0)
    gross_win = float(np.sum(finite[finite > 0.0]))
    gross_loss = float(-np.sum(finite[finite < 0.0]))
    pf = round(gross_win / gross_loss, 2) if gross_loss > 1e-9 else (99.0 if gross_win > 0.0 else 0.0)
    eq = np.cumsum(finite)
    peak = np.maximum(0.0, np.maximum.accumulate(eq))
    max_dd = float(np.max(peak - eq)) if eq.size else 0.0
    if outcomes is not None and len(outcomes) == n:
        oc_up = np.asarray([str(x or "").strip().upper() for x in outcomes], dtype=object)
        sl_cnt = int(np.sum(oc_up == "SL"))
        win_cnt = int(np.sum((oc_up == "TP") | (oc_up == "TRAIL") | ((finite > 0.0) & (oc_up != "SL") & (oc_up != "BE"))))
    else:
        sl_cnt = int(np.sum(finite < 0.0))
        win_cnt = int(np.sum(finite > 0.0))
    return {
        "n": n,
        "net_r": round(float(np.sum(finite)), 2),
        "pf": pf,
        "wr_pct": round(win_cnt / n * 100.0, 1),
        "sl_pct": round(sl_cnt / n * 100.0, 1),
        "exp_r": round(float(np.mean(finite)), 3),
        "max_dd_r": round(max_dd, 2),
    }


def compute_vector_sl_drift_from_arrays(
    timestamps_msc: np.ndarray,
    is_sl_arr: np.ndarray,
    *,
    min_trades: int = 8,
    min_active_days: int = 4,
    include_daily_series: bool = True,
) -> dict[str, Any]:
    ts = np.asarray(timestamps_msc, dtype=np.int64)
    sl_raw = np.asarray(is_sl_arr, dtype=np.float64)
    if ts.size != sl_raw.size:
        raise ValueError(f"timestamps_msc ({ts.size}) and is_sl_arr ({sl_raw.size}) length mismatch")
    sl_flags = np.where(np.isfinite(sl_raw) & (sl_raw > 0.0), 1, 0).astype(np.int64)
    valid_ts = (ts >= 0) & (ts <= 253_402_300_799_000)
    if not np.all(valid_ts):
        ts = ts[valid_ts]
        sl_flags = sl_flags[valid_ts]
    n_total = int(ts.size)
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
    if n_total == 0:
        return empty_res

    order = np.argsort(ts, kind="mergesort")
    ts_s = ts[order]
    sl_s = sl_flags[order]
    sl_total = int(np.sum(sl_s))
    overall_sl_pct = round(sl_total / n_total * 100.0, 1)

    non_sl = np.flatnonzero(sl_s == 0)
    tail_sl_trade_streak = int(n_total - 1 - int(non_sl[-1])) if non_sl.size > 0 else n_total

    day_ids = ts_s // 86_400_000
    uniq_days, inv_idx = np.unique(day_ids, return_inverse=True)
    active_days = int(uniq_days.size)
    day_n = np.bincount(inv_idx, minlength=active_days).astype(np.int64)
    day_sl = np.bincount(inv_idx, weights=sl_s, minlength=active_days).astype(np.int64)

    cs_n = np.concatenate((np.zeros(1, dtype=np.int64), np.cumsum(day_n)))
    cs_sl = np.concatenate((np.zeros(1, dtype=np.int64), np.cumsum(day_sl)))
    idx_hi = np.arange(1, active_days + 1, dtype=np.int64)
    idx_lo = np.maximum(0, idx_hi - 3)
    r3_n = cs_n[idx_hi] - cs_n[idx_lo]
    r3_sl = cs_sl[idx_hi] - cs_sl[idx_lo]
    r3_pct = np.round(r3_sl / np.maximum(r3_n, 1) * 100.0, 1)
    day_sl_pct = np.round(day_sl / np.maximum(day_n, 1) * 100.0, 1)

    day_maj_sl = (day_sl * 2) > day_n
    non_maj = np.flatnonzero(~day_maj_sl)
    tail_sl_day_streak = int(active_days - 1 - int(non_maj[-1])) if non_maj.size > 0 else active_days

    roll3_start = float(r3_pct[min(2, active_days - 1)])
    roll3_latest = float(r3_pct[-1])
    roll3_worsening_streak = 0
    if active_days >= 2:
        diffs = np.diff(r3_pct)
        not_worse = np.flatnonzero(diffs <= 1e-6)
        roll3_worsening_streak = int(diffs.size - 1 - int(not_worse[-1])) if not_worse.size > 0 else int(diffs.size)

    slope = 0.0
    if active_days >= 2:
        w = day_n.astype(np.float64)
        w_sum = float(n_total)
        x = np.arange(active_days, dtype=np.float64)
        x_bar = float(np.sum(x * w)) / w_sum
        y_bar = (float(sl_total) / w_sum) * 100.0
        y = (day_sl.astype(np.float64) / np.maximum(w, 1.0)) * 100.0
        dx = x - x_bar
        den = float(np.sum(w * dx * dx))
        if den > 1e-12:
            num = float(np.sum(w * dx * (y - y_bar)))
            slope = round(num / den, 2)

    if active_days >= 4:
        tail_k = max(2, min(5, active_days // 3))
        while tail_k < (active_days // 2) and int(np.sum(day_n[-tail_k:])) < 3:
            tail_k += 1
    elif active_days >= 2:
        tail_k = 1
    else:
        tail_k = active_days

    prior_days = max(0, active_days - tail_k)
    prior_n = int(np.sum(day_n[:prior_days])) if prior_days > 0 else 0
    prior_sl = int(np.sum(day_sl[:prior_days])) if prior_days > 0 else 0
    tail_n = int(np.sum(day_n[prior_days:])) if tail_k > 0 else 0
    tail_sl = int(np.sum(day_sl[prior_days:])) if tail_k > 0 else 0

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
        "prior_days": int(prior_days),
        "prior_n": int(prior_n),
        "prior_sl_pct": prior_sl_pct,
        "tail_days": int(tail_k),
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
        epoch_utc = datetime(1970, 1, 1, tzinfo=timezone.utc)
        out["daily_series"] = [
            {
                "date": (epoch_utc + timedelta(days=int(uniq_days[k]))).strftime("%Y-%m-%d"),
                "n": int(day_n[k]),
                "sl_cnt": int(day_sl[k]),
                "sl_pct": float(day_sl_pct[k]),
                "roll3_sl_pct": float(r3_pct[k]),
            }
            for k in range(active_days)
        ]
    return out


class IntervalIndex:
    def __init__(self, intervals: Sequence[tuple[int, int, Any]]) -> None:
        if len(intervals) == 0:
            self._starts = _ro_i64(np.empty(0, dtype=np.int64))
            self._ends = _ro_i64(np.empty(0, dtype=np.int64))
            self._prefix_max_end = _ro_i64(np.empty(0, dtype=np.int64))
            self._payloads: list[Any] = []
            return
        ordered = sorted(intervals, key=lambda x: (int(x[0]), int(x[1])))
        starts = np.asarray([int(x[0]) for x in ordered], dtype=np.int64)
        ends = np.asarray([int(x[1]) for x in ordered], dtype=np.int64)
        self._starts = _ro_i64(starts)
        self._ends = _ro_i64(ends)
        self._prefix_max_end = _ro_i64(np.maximum.accumulate(ends))
        self._payloads = [x[2] for x in ordered]

    @property
    def size(self) -> int:
        return int(self._starts.size)

    def first_covering(self, ts_msc: int) -> Any | None:
        if self._starts.size == 0:
            return None
        t = int(ts_msc)
        hi = int(np.searchsorted(self._starts, t, side="right"))
        if hi == 0 or int(self._prefix_max_end[hi - 1]) < t:
            return None
        lo = int(np.searchsorted(self._prefix_max_end[:hi], t, side="left"))
        for idx in range(lo, hi):
            if int(self._starts[idx]) <= t <= int(self._ends[idx]):
                return self._payloads[idx]
        return None

    def all_covering(self, ts_msc: int) -> list[Any]:
        if self._starts.size == 0:
            return []
        t = int(ts_msc)
        hi = int(np.searchsorted(self._starts, t, side="right"))
        if hi == 0 or int(self._prefix_max_end[hi - 1]) < t:
            return []
        lo = int(np.searchsorted(self._prefix_max_end[:hi], t, side="left"))
        return [
            self._payloads[idx]
            for idx in range(lo, hi)
            if int(self._starts[idx]) <= t <= int(self._ends[idx])
        ]


@dataclass(frozen=True)
class DailyCumulativeRLedger:
    day_ids: np.ndarray
    close_msc: np.ndarray
    cum_r: np.ndarray
    day_start_idx: np.ndarray
    day_end_idx: np.ndarray

    @classmethod
    def from_events(cls, close_msc_list: Sequence[int] | np.ndarray, r_mult_list: Sequence[float] | np.ndarray) -> DailyCumulativeRLedger:
        if len(close_msc_list) == 0:
            e_i = _ro_i64(np.empty(0, dtype=np.int64))
            e_f = _ro_f64(np.empty(0, dtype=np.float64))
            return cls(e_i, e_i, e_f, e_i, e_i)
        cl = np.asarray(close_msc_list, dtype=np.int64)
        rv_raw = np.asarray(r_mult_list, dtype=np.float64)
        if cl.size != rv_raw.size:
            raise ValueError(f"close_msc_list ({cl.size}) and r_mult_list ({rv_raw.size}) length mismatch")
        rv = np.where(np.isfinite(rv_raw), rv_raw, 0.0)
        order = np.argsort(cl, kind="mergesort")
        cl_g = cl[order]
        rv_g = rv[order]
        day_g = cl_g // 86_400_000
        uniq_days, start_idx, counts = np.unique(day_g, return_index=True, return_counts=True)
        end_idx = start_idx + counts
        cum_r = np.empty_like(rv_g)
        for k in range(uniq_days.size):
            lo, hi = int(start_idx[k]), int(end_idx[k])
            cum_r[lo:hi] = np.cumsum(rv_g[lo:hi])
        return cls(
            day_ids=_ro_i64(uniq_days),
            close_msc=_ro_i64(cl_g),
            cum_r=_ro_f64(cum_r),
            day_start_idx=_ro_i64(start_idx),
            day_end_idx=_ro_i64(end_idx),
        )

    def realized_r_at(self, at_msc: int) -> float:
        if self.day_ids.size == 0:
            return 0.0
        t = int(at_msc)
        day_id = t // 86_400_000
        d_idx = int(np.searchsorted(self.day_ids, day_id, side="left"))
        if d_idx >= self.day_ids.size or int(self.day_ids[d_idx]) != day_id:
            return 0.0
        lo = int(self.day_start_idx[d_idx])
        hi = int(self.day_end_idx[d_idx])
        pos = int(np.searchsorted(self.close_msc[lo:hi], t, side="right")) - 1
        if pos < 0:
            return 0.0
        return float(self.cum_r[lo + pos])


@dataclass(frozen=True)
class CanonicalTradeLedger:
    flow_id: np.ndarray
    symbol: np.ndarray
    side_is_buy: np.ndarray
    entry_msc: np.ndarray
    exit_msc: np.ndarray
    entry: np.ndarray
    sl: np.ndarray
    tp: np.ndarray
    risk: np.ndarray
    r_mult: np.ndarray
    outcome: np.ndarray
    tick_exact: np.ndarray
    note: np.ndarray
    lifecycle_note: np.ndarray

    @property
    def size(self) -> int:
        return int(self.entry_msc.shape[0])

    @classmethod
    def from_dataframe(cls, df: pd.DataFrame) -> CanonicalTradeLedger:
        if df is None or df.empty:
            e_i = _ro_i64(np.empty(0, dtype=np.int64))
            e_f = _ro_f64(np.empty(0, dtype=np.float64))
            e_b = np.empty(0, dtype=bool)
            e_b.setflags(write=False)
            e_o = np.empty(0, dtype=object)
            e_o.setflags(write=False)
            return cls(e_o, e_o, e_b, e_i, e_i, e_f, e_f, e_f, e_f, e_f, e_o, e_b, e_o, e_o)
        work = df.copy()
        n = len(work)
        en_col = "entry_utc" if "entry_utc" in work.columns else ("entry_time" if "entry_time" in work.columns else None)
        ex_col = "exit_utc" if "exit_utc" in work.columns else ("exit_time" if "exit_time" in work.columns else en_col)
        en_dt = (
            pd.to_datetime(work[en_col], format="ISO8601", utc=True, errors="coerce")
            if en_col
            else pd.Series(pd.NaT, index=work.index, dtype="datetime64[ns, UTC]")
        )
        ex_dt = (
            pd.to_datetime(work[ex_col], format="ISO8601", utc=True, errors="coerce").fillna(en_dt)
            if ex_col
            else en_dt
        )
        en_na = en_dt.isna().to_numpy(dtype=bool)
        ex_na = ex_dt.isna().to_numpy(dtype=bool)
        en_ns = en_dt.dt.as_unit("ns").astype("int64").to_numpy(dtype=np.int64)
        ex_ns = ex_dt.dt.as_unit("ns").astype("int64").to_numpy(dtype=np.int64)
        i64_min = np.iinfo(np.int64).min
        en_msc = np.where(en_na, i64_min, en_ns // 1_000_000)
        ex_msc = np.where(ex_na, en_msc, ex_ns // 1_000_000)
        def _fin_f64(col_name: str) -> np.ndarray:
            if col_name not in work.columns:
                return np.zeros(n, dtype=np.float64)
            arr = pd.to_numeric(work[col_name], errors="coerce").to_numpy(dtype=np.float64)
            return np.where(np.isfinite(arr), arr, 0.0)

        e_px = _fin_f64("entry")
        sl_px = _fin_f64("sl")
        if "tp" in work.columns:
            tp_raw = pd.to_numeric(work["tp"], errors="coerce").to_numpy(dtype=np.float64)
            tp_px = np.where(np.isfinite(tp_raw), tp_raw, e_px)
        else:
            tp_px = e_px
        raw_risk = pd.to_numeric(work["risk"], errors="coerce").to_numpy(dtype=np.float64) if "risk" in work.columns else np.abs(e_px - sl_px)
        risk = np.where(np.isfinite(raw_risk) & (raw_risk > 0.0), raw_risk, np.maximum(np.abs(e_px - sl_px), 1e-9))
        r_mult = _fin_f64("r_mult")
        fid = (
            np.asarray(work["flow_id"].fillna("").astype(str).str.strip().str.upper().tolist(), dtype=object)
            if "flow_id" in work.columns
            else np.asarray([""] * n, dtype=object)
        )
        sym = (
            np.asarray(work["symbol"].fillna("").astype(str).str.strip().tolist(), dtype=object)
            if "symbol" in work.columns
            else np.asarray([""] * n, dtype=object)
        )
        side_buy = (
            (work["side"].fillna("").astype(str).str.strip().str.lower() == "buy").to_numpy(dtype=bool)
            if "side" in work.columns
            else np.zeros(n, dtype=bool)
        )
        outcome = (
            np.asarray(work["outcome"].fillna("").astype(str).str.strip().str.upper().tolist(), dtype=object)
            if "outcome" in work.columns
            else np.asarray([""] * n, dtype=object)
        )
        tick_ex = work["tick_exact"].fillna(False).astype(bool).to_numpy(dtype=bool) if "tick_exact" in work.columns else np.zeros(n, dtype=bool)
        note = np.asarray(work["note"].fillna("").astype(str).tolist(), dtype=object) if "note" in work.columns else np.asarray([""] * n, dtype=object)
        lc = np.asarray(work["lifecycle_note"].fillna("").astype(str).tolist(), dtype=object) if "lifecycle_note" in work.columns else np.asarray([""] * n, dtype=object)
        for arr in (fid, sym, side_buy, outcome, tick_ex, note, lc):
            arr.setflags(write=False)
        return cls(
            flow_id=fid,
            symbol=sym,
            side_is_buy=side_buy,
            entry_msc=_ro_i64(en_msc),
            exit_msc=_ro_i64(np.maximum(en_msc, ex_msc)),
            entry=_ro_f64(e_px),
            sl=_ro_f64(sl_px),
            tp=_ro_f64(tp_px),
            risk=_ro_f64(risk),
            r_mult=_ro_f64(r_mult),
            outcome=outcome,
            tick_exact=tick_ex,
            note=note,
            lifecycle_note=lc,
        )

    @classmethod
    def from_manifest(cls, manifest_path: Path | str, *, include_open: bool = False) -> CanonicalTradeLedger:
        payload = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError(f"Manifest must be a JSON object: {manifest_path}")
        rows = payload.get("trades") or []
        df = pd.DataFrame(rows) if rows else pd.DataFrame()
        if not df.empty and not include_open and "outcome" in df.columns:
            df = df.loc[df["outcome"].astype(str).str.strip().str.upper() != "OPEN"].reset_index(drop=True)
        return cls.from_dataframe(df)

    def metrics(self) -> dict[str, Any]:
        return compute_vector_metrics(self.r_mult, self.outcome)

    def sl_drift(
        self,
        *,
        sl_outcomes: frozenset[str] | set[str] = RAW_SL_OUTCOMES,
        min_trades: int = 8,
        min_active_days: int = 4,
        include_daily_series: bool = True,
    ) -> dict[str, Any]:
        if self.size == 0:
            return compute_vector_sl_drift_from_arrays(
                np.empty(0, dtype=np.int64),
                np.empty(0, dtype=np.int64),
                min_trades=min_trades,
                min_active_days=min_active_days,
                include_daily_series=include_daily_series,
            )
        sl_set = {str(x).strip().upper() for x in sl_outcomes}
        is_open = np.asarray([str(x) == "OPEN" for x in self.outcome], dtype=bool)
        keep = ~is_open
        is_sl = np.asarray([1 if str(x) in sl_set else 0 for x in self.outcome[keep]], dtype=np.int64)
        return compute_vector_sl_drift_from_arrays(
            self.entry_msc[keep],
            is_sl,
            min_trades=min_trades,
            min_active_days=min_active_days,
            include_daily_series=include_daily_series,
        )

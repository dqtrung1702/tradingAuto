from __future__ import annotations

from dataclasses import dataclass
import gc
import json
import os
from pathlib import Path
import shutil
import threading
import time
from typing import Any, Mapping, Sequence

try:
    import fcntl
except ImportError:
    fcntl = None

import numpy as np
import pandas as pd

from app.ohlcv_store import ParquetOHLCVStore

VECTOR_MMAP_ENV_VAR = "RADAR_VECTOR_MMAP_DIR"
_ACTIVE_MMAP_LOCK_GUARD = threading.Lock()
_ACTIVE_MMAP_LOCK_COUNTS: dict[Path, int] = {}

TIMEFRAME_MS_MAP: dict[str, int] = {
    "1min": 60_000,
    "3min": 180_000,
    "5min": 300_000,
    "9min": 540_000,
    "15min": 900_000,
    "20min": 1_200_000,
    "30min": 1_800_000,
    "45min": 2_700_000,
    "1h": 3_600_000,
    "2h": 7_200_000,
    "3h": 10_800_000,
    "4h": 14_400_000,
    "1d": 86_400_000,
}

DEFAULT_BASE_TIMEFRAMES: tuple[str, ...] = tuple(TIMEFRAME_MS_MAP.keys())
DEFAULT_SUBBAR_TIMEFRAMES: tuple[str, ...] = ("1min", "3min", "5min", "9min", "15min", "1h")


def _ro_f64(arr: np.ndarray) -> np.ndarray:
    out = np.ascontiguousarray(arr, dtype=np.float64)
    out.setflags(write=False)
    return out


def _ro_i64(arr: np.ndarray) -> np.ndarray:
    out = np.ascontiguousarray(arr, dtype=np.int64)
    out.setflags(write=False)
    return out


def _empty_i64() -> np.ndarray:
    return _ro_i64(np.empty(0, dtype=np.int64))


def _empty_f64() -> np.ndarray:
    return _ro_f64(np.empty(0, dtype=np.float64))


def _normalize_tf_key(timeframe: str) -> str:
    raw = str(timeframe or "").strip()
    low = raw.lower()
    if raw.endswith("M") and raw[:-1].isdigit():
        return f"{int(raw[:-1])}M"
    if low in ("1month", "1mo", "1mon", "month", "monthly", "mn1"):
        return "1M"
    if low in ("1week", "week", "weekly", "w"):
        return "1w"
    if low in ("1day", "day", "daily"):
        return "1d"
    if low.endswith("m") and not low.endswith("min") and low[:-1].isdigit():
        return f"{int(low[:-1])}min"
    return low


def timeframe_to_ms(timeframe: str) -> int:
    key = _normalize_tf_key(timeframe)
    if key in TIMEFRAME_MS_MAP:
        return TIMEFRAME_MS_MAP[key]
    if key.endswith("M") and key[:-1].isdigit():
        val = int(key[:-1])
        if val <= 0:
            raise ValueError(f"Unsupported timeframe: {timeframe!r}")
        return val * 2_592_000_000
    if key.endswith("w") and key[:-1].isdigit():
        val = int(key[:-1])
        if val <= 0:
            raise ValueError(f"Unsupported timeframe: {timeframe!r}")
        return val * 604_800_000
    if key.endswith("min") and key[:-3].isdigit():
        val = int(key[:-3])
        if val <= 0:
            raise ValueError(f"Unsupported timeframe: {timeframe!r}")
        return val * 60_000
    if key.endswith("h") and key[:-1].isdigit():
        val = int(key[:-1])
        if val <= 0:
            raise ValueError(f"Unsupported timeframe: {timeframe!r}")
        return val * 3_600_000
    if key.endswith("d") and key[:-1].isdigit():
        val = int(key[:-1])
        if val <= 0:
            raise ValueError(f"Unsupported timeframe: {timeframe!r}")
        return val * 86_400_000
    if key.endswith("m") and key[:-1].isdigit():
        val = int(key[:-1])
        if val <= 0:
            raise ValueError(f"Unsupported timeframe: {timeframe!r}")
        return val * 60_000
    raise ValueError(f"Unsupported timeframe: {timeframe!r}")


def _to_epoch_ms_series(series: pd.Series) -> np.ndarray:
    dt = pd.to_datetime(series, format="ISO8601", utc=True, errors="coerce")
    na_mask = dt.isna().to_numpy(dtype=bool)
    ns = dt.dt.as_unit("ns").astype("int64").to_numpy(dtype=np.int64)
    return np.where(na_mask, np.iinfo(np.int64).min, ns // 1_000_000)


def _sanitize_key_part(val: str) -> str:
    return "".join(ch if ch.isalnum() or ch in ("_", "-") else "_" for ch in str(val or "").strip().upper())


@dataclass(frozen=True)
class OHLCVTensor:
    symbol: str
    timeframe: str
    tf_ms: int
    open_msc: np.ndarray
    close_msc: np.ndarray
    open: np.ndarray
    high: np.ndarray
    low: np.ndarray
    close: np.ndarray
    volume: np.ndarray

    @property
    def size(self) -> int:
        return int(self.open_msc.shape[0])

    @property
    def empty(self) -> bool:
        return self.size == 0

    def slice_closed_up_to(self, at_msc: int) -> int:
        if self.close_msc.size == 0:
            return 0
        return int(np.searchsorted(self.close_msc, int(at_msc), side="right"))

    def to_dataframe(self, start_idx: int = 0, end_idx: int | None = None) -> pd.DataFrame:
        hi = self.size if end_idx is None else int(end_idx)
        lo = max(0, int(start_idx))
        if hi <= lo:
            return pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "volume"])
        return pd.DataFrame(
            {
                "datetime": pd.to_datetime(self.open_msc[lo:hi], unit="ms", utc=True),
                "open": np.array(self.open[lo:hi], dtype=np.float64, copy=True),
                "high": np.array(self.high[lo:hi], dtype=np.float64, copy=True),
                "low": np.array(self.low[lo:hi], dtype=np.float64, copy=True),
                "close": np.array(self.close[lo:hi], dtype=np.float64, copy=True),
                "volume": np.array(self.volume[lo:hi], dtype=np.float64, copy=True),
            }
        )


def slice_price_stream_after_with_mask(
    tick_msc: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    sub_msc: np.ndarray,
    sub_bid: np.ndarray,
    sub_ask: np.ndarray,
    start_msc: int,
    max_days: int = 7,
    tick_freshness_ms: int = 120_000,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    i64_info = np.iinfo(np.int64)
    s_ms = max(int(i64_info.min), min(int(i64_info.max), int(start_msc)))
    raw_horizon = s_ms + int(max_days) * 86_400_000
    horizon_msc = max(int(i64_info.min), min(int(i64_info.max), raw_horizon))
    gap_ms = int(tick_freshness_ms)
    if tick_msc.size > 0:
        i_tk = int(np.searchsorted(tick_msc, s_ms, side="right"))
        if i_tk < tick_msc.size and (int(tick_msc[i_tk]) - s_ms) <= gap_ms:
            i_end = int(np.searchsorted(tick_msc, horizon_msc, side="right"))
            tk_t = np.asarray(tick_msc[i_tk:i_end])
            tk_b = np.asarray(tick_bid[i_tk:i_end])
            tk_a = np.asarray(tick_ask[i_tk:i_end])
            if sub_msc.size > 0 and tk_t.size > 0:
                gap_idxs = (
                    np.flatnonzero(np.diff(tk_t) > gap_ms)
                    if tk_t.size >= 2
                    else np.empty(0, dtype=np.int64)
                )
                seg_t: list[np.ndarray] = []
                seg_b: list[np.ndarray] = []
                seg_a: list[np.ndarray] = []
                seg_m: list[np.ndarray] = []
                spliced = False
                prev = 0
                for g_i in gap_idxs:
                    g_idx = int(g_i)
                    g_st = int(tk_t[g_idx])
                    g_en = int(tk_t[g_idx + 1])
                    sb_s = int(np.searchsorted(sub_msc, g_st, side="right"))
                    sb_e = int(np.searchsorted(sub_msc, g_en, side="left"))
                    if sb_s < sb_e:
                        loc_s = max(0, sb_s - 2)
                        loc_e = min(sub_msc.size, sb_e + 2)
                        loc_diffs = np.diff(sub_msc[loc_s:loc_e])
                        if loc_diffs.size == 0 or float(np.median(loc_diffs)) <= float(gap_ms):
                            tk_seg = tk_t[prev : g_idx + 1]
                            sb_seg = np.asarray(sub_msc[sb_s:sb_e])
                            seg_t.append(tk_seg)
                            seg_b.append(tk_b[prev : g_idx + 1])
                            seg_a.append(tk_a[prev : g_idx + 1])
                            seg_m.append(np.ones(tk_seg.size, dtype=np.bool_))
                            seg_t.append(sb_seg)
                            seg_b.append(np.asarray(sub_bid[sb_s:sb_e]))
                            seg_a.append(np.asarray(sub_ask[sb_s:sb_e]))
                            seg_m.append(np.zeros(sb_seg.size, dtype=np.bool_))
                            prev = g_idx + 1
                            spliced = True
                tk_rem = tk_t[prev:]
                seg_t.append(tk_rem)
                seg_b.append(tk_b[prev:])
                seg_a.append(tk_a[prev:])
                seg_m.append(np.ones(tk_rem.size, dtype=np.bool_))
                if int(tk_t[-1]) < horizon_msc:
                    tail_s = int(np.searchsorted(sub_msc, int(tk_t[-1]), side="right"))
                    tail_e = int(np.searchsorted(sub_msc, horizon_msc, side="right"))
                    if tail_s < tail_e and int(sub_msc[tail_e - 1]) > int(tk_t[-1]) + 300_000:
                        tail_seg = np.asarray(sub_msc[tail_s:tail_e])
                        seg_t.append(tail_seg)
                        seg_b.append(np.asarray(sub_bid[tail_s:tail_e]))
                        seg_a.append(np.asarray(sub_ask[tail_s:tail_e]))
                        seg_m.append(np.zeros(tail_seg.size, dtype=np.bool_))
                        spliced = True
                if spliced:
                    return (
                        np.concatenate(seg_t),
                        np.concatenate(seg_b),
                        np.concatenate(seg_a),
                        np.concatenate(seg_m),
                    )
            return tk_t, tk_b, tk_a, np.ones(tk_t.size, dtype=np.bool_)
    if sub_msc.size > 0:
        i_sb = int(np.searchsorted(sub_msc, s_ms, side="right"))
        i_end = int(np.searchsorted(sub_msc, horizon_msc, side="right"))
        sb_t = np.asarray(sub_msc[i_sb:i_end])
        return (
            sb_t,
            np.asarray(sub_bid[i_sb:i_end]),
            np.asarray(sub_ask[i_sb:i_end]),
            np.zeros(sb_t.size, dtype=np.bool_),
        )
    empty_t = _empty_i64()
    empty_p = _empty_f64()
    return empty_t, empty_p, empty_p, np.empty(0, dtype=np.bool_)


def slice_price_stream_after(
    tick_msc: np.ndarray,
    tick_bid: np.ndarray,
    tick_ask: np.ndarray,
    sub_msc: np.ndarray,
    sub_bid: np.ndarray,
    sub_ask: np.ndarray,
    start_msc: int,
    max_days: int = 7,
    tick_freshness_ms: int = 120_000,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, bool]:
    t_arr, b_arr, a_arr, tick_mask = slice_price_stream_after_with_mask(
        tick_msc,
        tick_bid,
        tick_ask,
        sub_msc,
        sub_bid,
        sub_ask,
        start_msc,
        max_days=max_days,
        tick_freshness_ms=tick_freshness_ms,
    )
    return t_arr, b_arr, a_arr, bool(tick_mask.size > 0 and bool(tick_mask.all()))


@dataclass(frozen=True)
class PriceStreamTensor:
    symbol: str
    spread_cost: float
    slippage_cost: float
    tick_msc: np.ndarray
    tick_bid: np.ndarray
    tick_ask: np.ndarray
    sub_msc: np.ndarray
    sub_bid: np.ndarray
    sub_ask: np.ndarray

    def slice_after(
        self,
        start_msc: int,
        max_days: int = 7,
        tick_freshness_ms: int = 120_000,
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, bool]:
        return slice_price_stream_after(
            self.tick_msc,
            self.tick_bid,
            self.tick_ask,
            self.sub_msc,
            self.sub_bid,
            self.sub_ask,
            start_msc,
            max_days=max_days,
            tick_freshness_ms=tick_freshness_ms,
        )

    def slice_after_with_mask(
        self,
        start_msc: int,
        max_days: int = 7,
        tick_freshness_ms: int = 120_000,
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        return slice_price_stream_after_with_mask(
            self.tick_msc,
            self.tick_bid,
            self.tick_ask,
            self.sub_msc,
            self.sub_bid,
            self.sub_ask,
            start_msc,
            max_days=max_days,
            tick_freshness_ms=tick_freshness_ms,
        )


def empty_ohlcv_tensor(symbol: str, timeframe: str, tf_ms: int | None = None) -> OHLCVTensor:
    eff_ms = int(tf_ms) if tf_ms is not None else timeframe_to_ms(timeframe)
    e_i = _empty_i64()
    e_f = _empty_f64()
    return OHLCVTensor(
        symbol=str(symbol).strip().upper(),
        timeframe=_normalize_tf_key(timeframe),
        tf_ms=eff_ms,
        open_msc=e_i,
        close_msc=e_i,
        open=e_f,
        high=e_f,
        low=e_f,
        close=e_f,
        volume=e_f,
    )


def dataframe_to_ohlcv_tensor(
    symbol: str,
    timeframe: str,
    df: pd.DataFrame | None,
    tf_ms: int | None = None,
) -> OHLCVTensor:
    eff_ms = int(tf_ms) if tf_ms is not None else timeframe_to_ms(timeframe)
    if df is None or df.empty or "datetime" not in df.columns:
        return empty_ohlcv_tensor(symbol, timeframe, eff_ms)
    work = df.copy()
    dt_utc = pd.to_datetime(work["datetime"], format="ISO8601", utc=True, errors="coerce")
    valid = dt_utc.notna()
    if not valid.any():
        return empty_ohlcv_tensor(symbol, timeframe, eff_ms)
    work = work.loc[valid].copy()
    work["datetime"] = dt_utc.loc[valid]
    work = work.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)
    open_msc = _ro_i64(_to_epoch_ms_series(work["datetime"]))
    tf_norm = _normalize_tf_key(timeframe)
    if tf_norm.endswith("M") and tf_norm[:-1].isdigit():
        months_n = max(int(tf_norm[:-1]), 1)
        close_dt = work["datetime"].apply(lambda ts: pd.Timestamp(ts) + pd.DateOffset(months=months_n))
        close_msc = _ro_i64(_to_epoch_ms_series(close_dt))
    else:
        close_msc = _ro_i64(open_msc + eff_ms)
    n = open_msc.shape[0]

    def _finite_f64(raw_arr: np.ndarray, fill_inf: float = np.nan) -> np.ndarray:
        return _ro_f64(np.where(np.isfinite(raw_arr), raw_arr, fill_inf))

    o_arr = _finite_f64(pd.to_numeric(work["open"], errors="coerce").to_numpy(dtype=np.float64)) if "open" in work.columns else _ro_f64(np.zeros(n, dtype=np.float64))
    h_arr = _finite_f64(pd.to_numeric(work["high"], errors="coerce").to_numpy(dtype=np.float64)) if "high" in work.columns else o_arr
    l_arr = _finite_f64(pd.to_numeric(work["low"], errors="coerce").to_numpy(dtype=np.float64)) if "low" in work.columns else o_arr
    c_arr = _finite_f64(pd.to_numeric(work["close"], errors="coerce").to_numpy(dtype=np.float64)) if "close" in work.columns else o_arr
    v_arr = _finite_f64(pd.to_numeric(work["volume"], errors="coerce").fillna(0.0).to_numpy(dtype=np.float64), fill_inf=0.0) if "volume" in work.columns else _ro_f64(np.zeros(n, dtype=np.float64))
    return OHLCVTensor(
        symbol=str(symbol).strip().upper(),
        timeframe=_normalize_tf_key(timeframe),
        tf_ms=eff_ms,
        open_msc=open_msc,
        close_msc=close_msc,
        open=o_arr,
        high=h_arr,
        low=l_arr,
        close=c_arr,
        volume=v_arr,
    )


def align_closed_htf_indices(
    target_close_msc: np.ndarray,
    htf_close_msc: np.ndarray,
) -> np.ndarray:
    t_arr = np.asarray(target_close_msc, dtype=np.int64)
    h_arr = np.asarray(htf_close_msc, dtype=np.int64)
    if t_arr.size == 0:
        return _empty_i64()
    if h_arr.size == 0:
        return _ro_i64(np.full(t_arr.shape[0], -1, dtype=np.int64))
    idx = np.searchsorted(h_arr, t_arr, side="right").astype(np.int64) - 1
    return _ro_i64(idx)


def load_tick_arrays(
    parquet_dir: Path | str,
    symbol: str,
    start_utc: pd.Timestamp | None = None,
    *,
    lookback_days: int = 2,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    raw_sym = str(symbol).strip()
    sym_up = raw_sym.upper()
    base_pq = Path(parquet_dir)
    sym_dir = base_pq / sym_up
    if not sym_dir.exists() or not sym_dir.is_dir():
        alt_dir = base_pq / raw_sym
        if raw_sym and alt_dir.exists() and alt_dir.is_dir():
            sym_dir = alt_dir
        else:
            return _empty_i64(), _empty_f64(), _empty_f64()
    min_date: str | None = None
    if start_utc is not None:
        ts_utc = pd.Timestamp(start_utc)
        if ts_utc.tzinfo is None:
            ts_utc = ts_utc.tz_localize("UTC")
        else:
            ts_utc = ts_utc.tz_convert("UTC")
        min_date = (ts_utc - pd.Timedelta(days=int(lookback_days))).strftime("%Y%m%d")
    parts: list[pd.DataFrame] = []
    for fp in sorted(sym_dir.glob("*.parquet")):
        stem = fp.stem[:8]
        if min_date is not None and stem.isdigit() and stem < min_date:
            continue
        try:
            df = pd.read_parquet(fp, columns=["time_msc", "bid", "ask"])
            if not df.empty:
                parts.append(df)
        except Exception:
            continue
    if not parts:
        return _empty_i64(), _empty_f64(), _empty_f64()
    merged = pd.concat(parts, ignore_index=True)
    tm_num = pd.to_numeric(merged["time_msc"], errors="coerce").to_numpy(dtype=np.float64)
    bid_num = pd.to_numeric(merged["bid"], errors="coerce").to_numpy(dtype=np.float64)
    ask_num = pd.to_numeric(merged["ask"], errors="coerce").to_numpy(dtype=np.float64)
    valid = np.isfinite(tm_num) & np.isfinite(bid_num) & np.isfinite(ask_num)
    if not bool(valid.any()):
        return _empty_i64(), _empty_f64(), _empty_f64()
    sub = pd.DataFrame(
        {
            "time_msc": tm_num[valid].astype(np.int64),
            "bid": bid_num[valid],
            "ask": ask_num[valid],
        }
    ).sort_values("time_msc", kind="mergesort")
    t_msc = _ro_i64(sub["time_msc"].to_numpy(dtype=np.int64))
    bid = _ro_f64(sub["bid"].to_numpy(dtype=np.float64))
    ask = _ro_f64(sub["ask"].to_numpy(dtype=np.float64))
    return t_msc, bid, ask


def build_subbar_fallback_arrays(
    frames: Mapping[str, pd.DataFrame],
    start_utc: pd.Timestamp | None,
    spread_cost: float,
    *,
    lookback_days: int = 1,
    timeframes: Sequence[str] = DEFAULT_SUBBAR_TIMEFRAMES,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    cut_msc: int | None = None
    if start_utc is not None:
        ts_utc = pd.Timestamp(start_utc)
        ts_utc = ts_utc.tz_localize("UTC") if ts_utc.tzinfo is None else ts_utc.tz_convert("UTC")
        cut_msc = int((ts_utc - pd.Timedelta(days=int(lookback_days))).timestamp() * 1000)

    covered_ranges: list[tuple[int, int]] = []
    msc_chunks: list[np.ndarray] = []
    bid_chunks: list[np.ndarray] = []

    for tf in timeframes:
        cand = frames.get(tf)
        if (
            cand is None
            or cand.empty
            or "datetime" not in cand.columns
            or not {"open", "high", "low", "close"}.issubset(cand.columns)
        ):
            continue
        dt_ser = pd.to_datetime(cand["datetime"], format="ISO8601", utc=True, errors="coerce")
        valid_mask = dt_ser.notna()
        if cut_msc is not None:
            cut_ts = pd.Timestamp(cut_msc, unit="ms", tz="UTC")
            valid_mask &= dt_ser >= cut_ts
        if not bool(valid_mask.any()):
            continue
        sub = (
            cand.loc[valid_mask]
            .assign(datetime=dt_ser.loc[valid_mask])
            .drop_duplicates("datetime", keep="last")
            .sort_values("datetime", kind="mergesort")
            .reset_index(drop=True)
        )
        o_arr = pd.to_numeric(sub["open"], errors="coerce").to_numpy(dtype=np.float64)
        h_arr = pd.to_numeric(sub["high"], errors="coerce").to_numpy(dtype=np.float64)
        l_arr = pd.to_numeric(sub["low"], errors="coerce").to_numpy(dtype=np.float64)
        c_arr = pd.to_numeric(sub["close"], errors="coerce").to_numpy(dtype=np.float64)
        fin_mask = np.isfinite(o_arr) & np.isfinite(h_arr) & np.isfinite(l_arr) & np.isfinite(c_arr)
        if not bool(fin_mask.any()):
            continue
        if not bool(fin_mask.all()):
            sub = sub.iloc[np.nonzero(fin_mask)[0]].reset_index(drop=True)
            o_arr = o_arr[fin_mask]
            h_arr = h_arr[fin_mask]
            l_arr = l_arr[fin_mask]
            c_arr = c_arr[fin_mask]
        tf_ms = timeframe_to_ms(tf)
        base_ms = _to_epoch_ms_series(sub["datetime"])
        if covered_ranges:
            keep_mask = np.ones(len(base_ms), dtype=bool)
            for c_st, c_en in covered_ranges:
                keep_mask &= (base_ms + tf_ms <= c_st) | (base_ms >= c_en)
            if not keep_mask.any():
                continue
            base_ms = base_ms[keep_mask]
            o_arr = o_arr[keep_mask]
            h_arr = h_arr[keep_mask]
            l_arr = l_arr[keep_mask]
            c_arr = c_arr[keep_mask]

        step_ms = max(1, tf_ms // 4)
        n = len(base_ms)
        m_c = np.empty(n * 4, dtype=np.int64)
        b_c = np.empty(n * 4, dtype=np.float64)
        bull = c_arr >= o_arr
        m_c[0::4] = base_ms + 100
        m_c[1::4] = base_ms + step_ms
        m_c[2::4] = base_ms + step_ms * 2
        m_c[3::4] = base_ms + tf_ms - 100
        b_c[0::4] = o_arr
        b_c[1::4] = np.where(bull, l_arr, h_arr)
        b_c[2::4] = np.where(bull, h_arr, l_arr)
        b_c[3::4] = c_arr
        msc_chunks.append(m_c)
        bid_chunks.append(b_c)
        if len(base_ms) == 1:
            covered_ranges.append((int(base_ms[0]), int(base_ms[0]) + tf_ms))
        else:
            gap_thresh = max(tf_ms * 4, 3_600_000)
            splits = np.nonzero(np.diff(base_ms) > gap_thresh)[0] + 1
            seg_starts = np.concatenate(([0], splits))
            seg_ends = np.concatenate((splits, [len(base_ms)]))
            for s_i, e_i in zip(seg_starts, seg_ends):
                covered_ranges.append((int(base_ms[s_i]), int(base_ms[e_i - 1]) + tf_ms))

    if not msc_chunks:
        return _empty_i64(), _empty_f64(), _empty_f64()
    all_m = np.concatenate(msc_chunks)
    all_b = np.concatenate(bid_chunks)
    order = np.argsort(all_m, kind="mergesort")
    sub_msc = _ro_i64(all_m[order])
    sub_bid = _ro_f64(all_b[order])
    sub_ask = _ro_f64(sub_bid + float(spread_cost))
    return sub_msc, sub_bid, sub_ask


def _read_parquet_if_exists(base_dir: Path, tf: str, symbol: str) -> pd.DataFrame:
    store = ParquetOHLCVStore(str(base_dir))
    df = store.load_frame(tf, symbol)
    if df is None or df.empty or "datetime" not in df.columns:
        return pd.DataFrame()
    dt_ser = pd.to_datetime(df["datetime"], format="ISO8601", utc=True, errors="coerce")
    valid = dt_ser.notna()
    if not bool(valid.any()):
        return pd.DataFrame()
    out = df.loc[valid].copy()
    out["datetime"] = dt_ser.loc[valid]
    return (
        out.sort_values("datetime", kind="mergesort")
        .drop_duplicates("datetime", keep="last")
        .reset_index(drop=True)
    )


def load_merged_symbol_frames(
    symbol: str,
    timeframes: Sequence[str] = DEFAULT_BASE_TIMEFRAMES,
    *,
    main_ohlcv_dir: Path | str,
    tuning_ohlcv_dir: Path | str | None = None,
) -> dict[str, pd.DataFrame]:
    main_dir = Path(main_ohlcv_dir)
    tune_dir = Path(tuning_ohlcv_dir) if tuning_ohlcv_dir is not None else None
    frames: dict[str, pd.DataFrame] = {}
    for tf in sorted({_normalize_tf_key(t) for t in timeframes if str(t).strip()}):
        df_main = _read_parquet_if_exists(main_dir, tf, symbol)
        df_tune = _read_parquet_if_exists(tune_dir, tf, symbol) if tune_dir is not None else pd.DataFrame()
        if not df_main.empty and not df_tune.empty:
            merged = pd.concat([df_tune, df_main], ignore_index=True)
            frames[tf] = (
                merged.drop_duplicates("datetime", keep="last")
                .sort_values("datetime", kind="mergesort")
                .reset_index(drop=True)
            )
        elif not df_main.empty:
            frames[tf] = df_main
        elif not df_tune.empty:
            frames[tf] = df_tune
    return frames


def load_merged_symbol_tensors(
    symbol: str,
    timeframes: Sequence[str] = DEFAULT_BASE_TIMEFRAMES,
    start_utc: pd.Timestamp | None = None,
    *,
    main_ohlcv_dir: Path | str,
    tuning_ohlcv_dir: Path | str | None = None,
    parquet_ticks_dir: Path | str | None = None,
    spread_cost: float = 0.0,
    slippage_cost: float = 0.0,
) -> tuple[dict[str, OHLCVTensor], dict[str, pd.DataFrame], PriceStreamTensor]:
    frames = load_merged_symbol_frames(
        symbol,
        timeframes,
        main_ohlcv_dir=main_ohlcv_dir,
        tuning_ohlcv_dir=tuning_ohlcv_dir,
    )
    tensors: dict[str, OHLCVTensor] = {}
    for tf, df in frames.items():
        try:
            tf_ms = timeframe_to_ms(tf)
        except ValueError:
            continue
        tensors[tf] = dataframe_to_ohlcv_tensor(symbol, tf, df, tf_ms=tf_ms)
    if parquet_ticks_dir is not None:
        tk_msc, tk_bid, tk_ask = load_tick_arrays(parquet_ticks_dir, symbol, start_utc)
    else:
        tk_msc, tk_bid, tk_ask = _empty_i64(), _empty_f64(), _empty_f64()
    sb_msc, sb_bid, sb_ask = build_subbar_fallback_arrays(frames, start_utc, spread_cost)
    stream = PriceStreamTensor(
        symbol=str(symbol).strip().upper(),
        spread_cost=float(spread_cost),
        slippage_cost=float(slippage_cost),
        tick_msc=tk_msc,
        tick_bid=tk_bid,
        tick_ask=tk_ask,
        sub_msc=sb_msc,
        sub_bid=sb_bid,
        sub_ask=sb_ask,
    )
    return tensors, frames, stream


def _write_array_bin(bundle_dir: Path, name: str, arr: np.ndarray) -> dict[str, Any]:
    contig = np.ascontiguousarray(arr)
    rel = f"{name}.bin"
    fp = bundle_dir / rel
    if contig.size > 0:
        mm = np.memmap(fp, dtype=contig.dtype, mode="w+", shape=contig.shape)
        try:
            mm[:] = contig
            mm.flush()
        finally:
            _close_memmap_array(mm)
            del mm
    else:
        fp.write_bytes(b"")
    return {
        "file": rel,
        "dtype": str(contig.dtype),
        "shape": [int(x) for x in contig.shape],
    }


def _open_array_memmap(bundle_dir: Path, spec: dict[str, Any]) -> np.ndarray:
    dtype = np.dtype(str(spec["dtype"]))
    shape = tuple(int(x) for x in spec["shape"])
    if int(np.prod(shape)) == 0:
        out = np.empty(shape, dtype=dtype)
        out.setflags(write=False)
        return out
    fp = bundle_dir / str(spec["file"])
    mm = np.memmap(fp, dtype=dtype, mode="r", shape=shape)
    return mm


def _close_memmap_array(arr: Any) -> None:
    mm_obj = getattr(arr, "_mmap", None)
    if mm_obj is not None:
        try:
            mm_obj.close()
        except Exception:
            pass
    base = getattr(arr, "base", None)
    if base is not None and base is not arr:
        _close_memmap_array(base)


class MmapBundle:
    def __init__(self, bundle_dir: Path, manifest: dict[str, Any]) -> None:
        if not isinstance(manifest, dict):
            raise ValueError("MmapBundle manifest must be a JSON object")
        self.bundle_dir = Path(bundle_dir).resolve()
        self.manifest = manifest
        self._ohlcv_cache: dict[tuple[str, str], OHLCVTensor] = {}
        self._stream_cache: dict[str, PriceStreamTensor] = {}
        self._closed = False
        self._lock_fh: Any = None
        self._lock_registered = False
        if self.bundle_dir.exists() and self.bundle_dir.is_dir():
            fh: Any = None
            try:
                fh = open(self.bundle_dir / ".active.lock", "a+b")
                if fcntl is not None:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
                self._lock_fh = fh
                with _ACTIVE_MMAP_LOCK_GUARD:
                    _ACTIVE_MMAP_LOCK_COUNTS[self.bundle_dir] = _ACTIVE_MMAP_LOCK_COUNTS.get(self.bundle_dir, 0) + 1
                self._lock_registered = True
            except OSError:
                if fh is not None:
                    try:
                        fh.close()
                    except Exception:
                        pass
                self._lock_fh = None

    def close(self) -> None:
        self._closed = True
        if getattr(self, "_lock_registered", False):
            self._lock_registered = False
            with _ACTIVE_MMAP_LOCK_GUARD:
                cur = _ACTIVE_MMAP_LOCK_COUNTS.get(self.bundle_dir, 0)
                if cur <= 1:
                    _ACTIVE_MMAP_LOCK_COUNTS.pop(self.bundle_dir, None)
                else:
                    _ACTIVE_MMAP_LOCK_COUNTS[self.bundle_dir] = cur - 1
        lock_fh = getattr(self, "_lock_fh", None)
        self._lock_fh = None
        if lock_fh is not None:
            try:
                if fcntl is not None:
                    fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
            except Exception:
                pass
            try:
                lock_fh.close()
            except Exception:
                pass
        empty_i = _empty_i64()
        empty_f = _empty_f64()
        for tensor in getattr(self, "_ohlcv_cache", {}).values():
            old_cols = (
                tensor.open_msc,
                tensor.close_msc,
                tensor.open,
                tensor.high,
                tensor.low,
                tensor.close,
                tensor.volume,
            )
            object.__setattr__(tensor, "open_msc", empty_i)
            object.__setattr__(tensor, "close_msc", empty_i)
            object.__setattr__(tensor, "open", empty_f)
            object.__setattr__(tensor, "high", empty_f)
            object.__setattr__(tensor, "low", empty_f)
            object.__setattr__(tensor, "close", empty_f)
            object.__setattr__(tensor, "volume", empty_f)
            for col in old_cols:
                _close_memmap_array(col)
        getattr(self, "_ohlcv_cache", {}).clear()
        for stream in getattr(self, "_stream_cache", {}).values():
            old_scols = (
                stream.tick_msc,
                stream.tick_bid,
                stream.tick_ask,
                stream.sub_msc,
                stream.sub_bid,
                stream.sub_ask,
            )
            object.__setattr__(stream, "tick_msc", empty_i)
            object.__setattr__(stream, "tick_bid", empty_f)
            object.__setattr__(stream, "tick_ask", empty_f)
            object.__setattr__(stream, "sub_msc", empty_i)
            object.__setattr__(stream, "sub_bid", empty_f)
            object.__setattr__(stream, "sub_ask", empty_f)
            for col in old_scols:
                _close_memmap_array(col)
        getattr(self, "_stream_cache", {}).clear()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def __enter__(self) -> MmapBundle:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    @property
    def symbols(self) -> list[str]:
        return sorted(set(self.manifest.get("symbols", [])))

    def has_symbol(self, symbol: str) -> bool:
        sym_up = str(symbol).strip().upper()
        return sym_up in (self.manifest.get("streams") or {}) or sym_up in (self.manifest.get("ohlcv") or {})

    def get_ohlcv_tensor(self, symbol: str, timeframe: str) -> OHLCVTensor | None:
        if self._closed:
            raise RuntimeError("MmapBundle is closed")
        sym_up = str(symbol).strip().upper()
        tf_norm = _normalize_tf_key(timeframe)
        key = (sym_up, tf_norm)
        if key in self._ohlcv_cache:
            return self._ohlcv_cache[key]
        sym_map = (self.manifest.get("ohlcv") or {}).get(sym_up) or {}
        entry = sym_map.get(tf_norm)
        if not isinstance(entry, dict):
            return None
        cols = entry["columns"]
        opened: list[np.ndarray] = []
        try:
            for col_name in ("open_msc", "close_msc", "open", "high", "low", "close", "volume"):
                opened.append(_open_array_memmap(self.bundle_dir, cols[col_name]))
            tensor = OHLCVTensor(
                symbol=sym_up,
                timeframe=tf_norm,
                tf_ms=int(entry["tf_ms"]),
                open_msc=opened[0],
                close_msc=opened[1],
                open=opened[2],
                high=opened[3],
                low=opened[4],
                close=opened[5],
                volume=opened[6],
            )
        except Exception:
            for arr_opened in opened:
                _close_memmap_array(arr_opened)
            raise
        self._ohlcv_cache[key] = tensor
        return tensor

    def get_symbol_frames(self, symbol: str, timeframes: Sequence[str] | None = None) -> dict[str, pd.DataFrame]:
        if self._closed:
            raise RuntimeError("MmapBundle is closed")
        sym_up = str(symbol).strip().upper()
        sym_map = (self.manifest.get("ohlcv") or {}).get(sym_up) or {}
        wanted = [_normalize_tf_key(t) for t in timeframes] if timeframes is not None else sorted(sym_map.keys())
        out: dict[str, pd.DataFrame] = {}
        for tf in wanted:
            tensor = self.get_ohlcv_tensor(sym_up, tf)
            if tensor is not None and not tensor.empty:
                out[tf] = tensor.to_dataframe()
        return out

    def get_stream_tensor(self, symbol: str) -> PriceStreamTensor | None:
        if self._closed:
            raise RuntimeError("MmapBundle is closed")
        sym_up = str(symbol).strip().upper()
        if sym_up in self._stream_cache:
            return self._stream_cache[sym_up]
        entry = (self.manifest.get("streams") or {}).get(sym_up)
        if not isinstance(entry, dict):
            return None
        cols = entry["columns"]
        opened: list[np.ndarray] = []
        try:
            for col_name in ("tick_msc", "tick_bid", "tick_ask", "sub_msc", "sub_bid", "sub_ask"):
                opened.append(_open_array_memmap(self.bundle_dir, cols[col_name]))
            stream = PriceStreamTensor(
                symbol=sym_up,
                spread_cost=float(entry.get("spread_cost", 0.0)),
                slippage_cost=float(entry.get("slippage_cost", 0.0)),
                tick_msc=opened[0],
                tick_bid=opened[1],
                tick_ask=opened[2],
                sub_msc=opened[3],
                sub_bid=opened[4],
                sub_ask=opened[5],
            )
        except Exception:
            for arr_opened in opened:
                _close_memmap_array(arr_opened)
            raise
        self._stream_cache[sym_up] = stream
        return stream

    @classmethod
    def export(
        cls,
        bundle_dir: Path | str,
        tensors_by_sym: Mapping[str, Mapping[str, OHLCVTensor]],
        streams_by_sym: Mapping[str, PriceStreamTensor],
        *,
        start_utc_msc: int | None = None,
    ) -> MmapBundle:
        target_dir = Path(bundle_dir).resolve()
        target_dir.mkdir(parents=True, exist_ok=True)
        ohlcv_meta: dict[str, dict[str, Any]] = {}
        streams_meta: dict[str, dict[str, Any]] = {}
        norm_tensors = {str(k).strip().upper(): v for k, v in tensors_by_sym.items()}
        norm_streams = {str(k).strip().upper(): v for k, v in streams_by_sym.items()}
        symbols = sorted(set(norm_tensors.keys()) | set(norm_streams.keys()))

        for sym_up in symbols:
            sym_key = _sanitize_key_part(sym_up)
            t_map = norm_tensors.get(sym_up) or {}
            sym_ohlcv: dict[str, Any] = {}
            for tf_raw, tensor in sorted(t_map.items()):
                tf_norm = _normalize_tf_key(tf_raw)
                tf_tag = f"{tf_norm[:-1]}mo" if tf_norm.endswith("M") else tf_norm
                tf_key = _sanitize_key_part(tf_tag)
                prefix = f"ohlcv_{sym_key}_{tf_key}"
                sym_ohlcv[tf_norm] = {
                    "tf_ms": int(tensor.tf_ms),
                    "columns": {
                        "open_msc": _write_array_bin(target_dir, f"{prefix}_open_msc", tensor.open_msc),
                        "close_msc": _write_array_bin(target_dir, f"{prefix}_close_msc", tensor.close_msc),
                        "open": _write_array_bin(target_dir, f"{prefix}_open", tensor.open),
                        "high": _write_array_bin(target_dir, f"{prefix}_high", tensor.high),
                        "low": _write_array_bin(target_dir, f"{prefix}_low", tensor.low),
                        "close": _write_array_bin(target_dir, f"{prefix}_close", tensor.close),
                        "volume": _write_array_bin(target_dir, f"{prefix}_volume", tensor.volume),
                    },
                }
            ohlcv_meta[sym_up] = sym_ohlcv

            stream = norm_streams.get(sym_up)
            if stream is not None:
                s_prefix = f"stream_{sym_key}"
                streams_meta[sym_up] = {
                    "spread_cost": float(stream.spread_cost),
                    "slippage_cost": float(stream.slippage_cost),
                    "columns": {
                        "tick_msc": _write_array_bin(target_dir, f"{s_prefix}_tick_msc", stream.tick_msc),
                        "tick_bid": _write_array_bin(target_dir, f"{s_prefix}_tick_bid", stream.tick_bid),
                        "tick_ask": _write_array_bin(target_dir, f"{s_prefix}_tick_ask", stream.tick_ask),
                        "sub_msc": _write_array_bin(target_dir, f"{s_prefix}_sub_msc", stream.sub_msc),
                        "sub_bid": _write_array_bin(target_dir, f"{s_prefix}_sub_bid", stream.sub_bid),
                        "sub_ask": _write_array_bin(target_dir, f"{s_prefix}_sub_ask", stream.sub_ask),
                    },
                }

        manifest = {
            "version": 1,
            "start_utc_msc": int(start_utc_msc) if start_utc_msc is not None else None,
            "symbols": symbols,
            "ohlcv": ohlcv_meta,
            "streams": streams_meta,
        }
        tmp_path = target_dir / f".manifest.json.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}.tmp"
        final_path = target_dir / "manifest.json"
        try:
            tmp_path.write_text(json.dumps(manifest, ensure_ascii=False), encoding="utf-8")
            last_err: OSError | None = None
            for attempt in range(6):
                try:
                    os.replace(tmp_path, final_path)
                    last_err = None
                    break
                except (PermissionError, OSError) as exc:
                    last_err = exc
                    time.sleep(0.015 * (attempt + 1))
            if last_err is not None:
                raise last_err
        finally:
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
        return cls(target_dir, manifest)

    @classmethod
    def attach(cls, bundle_dir: Path | str) -> MmapBundle:
        target_dir = Path(bundle_dir).resolve()
        manifest_path = target_dir / "manifest.json"
        if not manifest_path.exists():
            raise FileNotFoundError(f"MmapBundle manifest not found: {manifest_path}")
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if not isinstance(manifest, dict):
            raise ValueError(f"MmapBundle manifest must be a JSON object: {manifest_path}")
        return cls(target_dir, manifest)

    @staticmethod
    def cleanup(bundle_dir: Path | str) -> None:
        target_dir = Path(bundle_dir).resolve()
        if target_dir.exists() and target_dir.is_dir():
            shutil.rmtree(target_dir, ignore_errors=True)
            if target_dir.exists():
                gc.collect()
                time.sleep(0.01)
                shutil.rmtree(target_dir, ignore_errors=True)


def cleanup_stale_mmap_dirs(
    roots: Sequence[Path | str],
    *,
    max_age_hours: float = 24.0,
    now_ts: float | None = None,
) -> list[str]:
    cutoff = (time.time() if now_ts is None else float(now_ts)) - max(0.0, float(max_age_hours)) * 3600.0
    protected_dir: Path | None = None
    env_mmap = os.environ.get(VECTOR_MMAP_ENV_VAR, "").strip()
    if env_mmap:
        try:
            protected_dir = Path(env_mmap).resolve()
        except OSError:
            protected_dir = None
    removed: list[str] = []
    for root in roots:
        root_path = Path(root)
        if not root_path.exists() or not root_path.is_dir():
            continue
        try:
            children = list(root_path.iterdir())
        except OSError:
            continue
        for child in children:
            if "mmap" not in child.name.lower():
                continue
            try:
                if child.is_symlink() or not child.is_dir():
                    continue
                c_res = child.resolve()
                if protected_dir is not None and (
                    c_res == protected_dir
                    or protected_dir in c_res.parents
                    or c_res in protected_dir.parents
                ):
                    continue
                if child.stat().st_mtime > cutoff:
                    continue
                with _ACTIVE_MMAP_LOCK_GUARD:
                    if _ACTIVE_MMAP_LOCK_COUNTS.get(c_res, 0) > 0:
                        continue
                lock_fp = child / ".active.lock"
                if lock_fp.exists():
                    if fcntl is not None:
                        try:
                            with open(lock_fp, "a+b") as probe_fh:
                                fcntl.flock(probe_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                                fcntl.flock(probe_fh.fileno(), fcntl.LOCK_UN)
                        except OSError:
                            continue
                    try:
                        os.remove(lock_fp)
                    except OSError:
                        continue
                shutil.rmtree(child, ignore_errors=True)
                if not child.exists():
                    removed.append(str(child))
            except OSError:
                continue
    return removed

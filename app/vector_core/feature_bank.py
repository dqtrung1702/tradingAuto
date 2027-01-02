from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

import numpy as np
import pandas as pd

from .market_tensor import OHLCVTensor, _ro_f64, _ro_i64


def _ro_bool(arr: np.ndarray) -> np.ndarray:
    out = np.ascontiguousarray(arr, dtype=bool)
    out.setflags(write=False)
    return out


def _sanitize_finite_f64(values: np.ndarray | pd.Series) -> np.ndarray:
    arr = np.asarray(values, dtype=np.float64)
    if arr.size == 0 or np.isfinite(arr).all():
        return arr
    return np.where(np.isfinite(arr), arr, np.nan)


def vector_ema(values: np.ndarray | pd.Series, span: int) -> np.ndarray:
    arr = _sanitize_finite_f64(values)
    if arr.size == 0:
        return _ro_f64(arr)
    ser = pd.Series(arr, dtype="float64")
    return _ro_f64(ser.ewm(span=max(int(span), 1), adjust=False).mean().to_numpy(dtype=np.float64))


def vector_atr(
    high: np.ndarray | pd.Series,
    low: np.ndarray | pd.Series,
    close: np.ndarray | pd.Series,
    period: int = 14,
) -> np.ndarray:
    h = _sanitize_finite_f64(high)
    l = _sanitize_finite_f64(low)
    c = _sanitize_finite_f64(close)
    if not (h.size == l.size == c.size):
        raise ValueError(f"high ({h.size}), low ({l.size}), close ({c.size}) length mismatch")
    n = h.size
    if n == 0:
        return _ro_f64(np.empty(0, dtype=np.float64))
    prev_c = np.empty(n, dtype=np.float64)
    prev_c[0] = np.nan
    if n > 1:
        prev_c[1:] = c[:-1]
    tr1 = h - l
    tr2 = np.abs(h - prev_c)
    tr3 = np.abs(l - prev_c)
    tr = np.fmax(np.fmax(tr1, tr2), tr3)
    res = pd.Series(tr, dtype="float64").rolling(window=max(int(period), 1), min_periods=1).mean().to_numpy(dtype=np.float64)
    return _ro_f64(res)


def vector_wilder_rsi(values: np.ndarray | pd.Series, period: int = 14) -> np.ndarray:
    arr = _sanitize_finite_f64(values)
    if arr.size == 0:
        return _ro_f64(np.empty(0, dtype=np.float64))
    p = max(int(period), 1)
    s = pd.Series(arr, dtype="float64")
    delta = s.diff()
    avg_gain = delta.clip(lower=0.0).ewm(alpha=1.0 / p, adjust=False, min_periods=p).mean()
    avg_loss = (-delta.clip(upper=0.0)).ewm(alpha=1.0 / p, adjust=False, min_periods=p).mean()
    valid = avg_gain.notna() & avg_loss.notna()
    rsi_val = pd.Series(50.0, index=s.index, dtype="float64")
    pure_up = valid & (avg_loss == 0.0) & (avg_gain > 0.0)
    normal = valid & (avg_loss > 0.0)
    rsi_val.loc[pure_up] = 100.0
    rs = avg_gain.loc[normal] / avg_loss.loc[normal]
    rsi_val.loc[normal] = 100.0 - (100.0 / (1.0 + rs))
    return _ro_f64(rsi_val.to_numpy(dtype=np.float64))


def vector_adx(
    high: np.ndarray | pd.Series,
    low: np.ndarray | pd.Series,
    close: np.ndarray | pd.Series,
    period: int = 14,
) -> np.ndarray:
    h_arr = _sanitize_finite_f64(high)
    l_arr = _sanitize_finite_f64(low)
    c_arr = _sanitize_finite_f64(close)
    if not (h_arr.size == l_arr.size == c_arr.size):
        raise ValueError(f"high ({h_arr.size}), low ({l_arr.size}), close ({c_arr.size}) length mismatch")
    n = h_arr.size
    if n < 2:
        return _ro_f64(np.full(n, np.nan, dtype=np.float64))
    prev_c = np.empty_like(c_arr)
    prev_c[0] = np.nan
    prev_c[1:] = c_arr[:-1]
    tr = pd.Series(
        np.fmax(np.fmax(h_arr - l_arr, np.abs(h_arr - prev_c)), np.abs(l_arr - prev_c)),
        dtype="float64",
    )
    up_arr = np.empty_like(h_arr)
    dn_arr = np.empty_like(l_arr)
    up_arr[0] = np.nan
    dn_arr[0] = np.nan
    up_arr[1:] = h_arr[1:] - h_arr[:-1]
    dn_arr[1:] = l_arr[:-1] - l_arr[1:]
    plus_dm = pd.Series(np.where((up_arr > dn_arr) & (up_arr > 0.0), up_arr, 0.0), dtype="float64")
    minus_dm = pd.Series(np.where((dn_arr > up_arr) & (dn_arr > 0.0), dn_arr, 0.0), dtype="float64")
    alpha = 1.0 / max(int(period), 1)
    atr_w = tr.ewm(alpha=alpha, adjust=False).mean()
    plus_di = 100.0 * plus_dm.ewm(alpha=alpha, adjust=False).mean() / atr_w.replace(0.0, np.nan)
    minus_di = 100.0 * minus_dm.ewm(alpha=alpha, adjust=False).mean() / atr_w.replace(0.0, np.nan)
    dx = 100.0 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0.0, np.nan)
    return _ro_f64(dx.ewm(alpha=alpha, adjust=False).mean().to_numpy(dtype=np.float64))


@dataclass(frozen=True)
class CandleMicrostructureArrays:
    body: np.ndarray
    full_range: np.ndarray
    upper_wick: np.ndarray
    lower_wick: np.ndarray
    body_atr_ratio: np.ndarray
    upper_wick_body_ratio: np.ndarray
    lower_wick_body_ratio: np.ndarray


def compute_candle_microstructure(
    open_arr: np.ndarray,
    high_arr: np.ndarray,
    low_arr: np.ndarray,
    close_arr: np.ndarray,
    atr_arr: np.ndarray,
) -> CandleMicrostructureArrays:
    o = _sanitize_finite_f64(open_arr)
    h = _sanitize_finite_f64(high_arr)
    l = _sanitize_finite_f64(low_arr)
    c = _sanitize_finite_f64(close_arr)
    a = _sanitize_finite_f64(atr_arr)
    if not (o.size == h.size == l.size == c.size == a.size):
        raise ValueError("OHLC and ATR arrays must have identical length")
    body = np.abs(c - o)
    full_range = np.maximum(h - l, 0.0)
    upper_wick = np.maximum(h - np.maximum(o, c), 0.0)
    lower_wick = np.maximum(np.minimum(o, c) - l, 0.0)
    atr_ok = np.isfinite(a) & (a > 0.0)
    body_ok = np.isfinite(body) & (body > 1e-12)
    body_atr_ratio = np.zeros_like(body)
    np.divide(body, a, out=body_atr_ratio, where=atr_ok & np.isfinite(body))
    upper_wick_body_ratio = np.where(np.isfinite(upper_wick) & (upper_wick > 0.0), 99.0, 0.0)
    np.divide(upper_wick, body, out=upper_wick_body_ratio, where=body_ok & np.isfinite(upper_wick))
    upper_wick_body_ratio = np.where(body_ok & ~np.isfinite(upper_wick), 0.0, upper_wick_body_ratio)
    lower_wick_body_ratio = np.where(np.isfinite(lower_wick) & (lower_wick > 0.0), 99.0, 0.0)
    np.divide(lower_wick, body, out=lower_wick_body_ratio, where=body_ok & np.isfinite(lower_wick))
    lower_wick_body_ratio = np.where(body_ok & ~np.isfinite(lower_wick), 0.0, lower_wick_body_ratio)
    return CandleMicrostructureArrays(
        body=_ro_f64(body),
        full_range=_ro_f64(full_range),
        upper_wick=_ro_f64(upper_wick),
        lower_wick=_ro_f64(lower_wick),
        body_atr_ratio=_ro_f64(body_atr_ratio),
        upper_wick_body_ratio=_ro_f64(upper_wick_body_ratio),
        lower_wick_body_ratio=_ro_f64(lower_wick_body_ratio),
    )


@dataclass(frozen=True)
class CausalSwingArrays:
    left: int
    right: int
    high_indices: np.ndarray
    high_prices: np.ndarray
    high_confirmed_at: np.ndarray
    low_indices: np.ndarray
    low_prices: np.ndarray
    low_confirmed_at: np.ndarray

    def confirmed_highs_up_to(self, bar_idx: int) -> tuple[np.ndarray, np.ndarray]:
        end = int(np.searchsorted(self.high_confirmed_at, int(bar_idx), side="right"))
        return self.high_indices[:end], self.high_prices[:end]

    def confirmed_lows_up_to(self, bar_idx: int) -> tuple[np.ndarray, np.ndarray]:
        end = int(np.searchsorted(self.low_confirmed_at, int(bar_idx), side="right"))
        return self.low_indices[:end], self.low_prices[:end]


def compute_causal_swings(
    high: np.ndarray | pd.Series,
    low: np.ndarray | pd.Series,
    *,
    left: int = 2,
    right: int | None = None,
) -> CausalSwingArrays:
    r = int(left if right is None else right)
    lf = int(left)
    h_arr = np.asarray(high, dtype=np.float64)
    l_arr = np.asarray(low, dtype=np.float64)
    if h_arr.size != l_arr.size:
        raise ValueError(f"high ({h_arr.size}) and low ({l_arr.size}) length mismatch")
    n = int(h_arr.size)
    w = lf + r + 1
    empty_i = _ro_i64(np.empty(0, dtype=np.int64))
    empty_f = _ro_f64(np.empty(0, dtype=np.float64))
    if n < w or lf < 1 or r < 1:
        return CausalSwingArrays(lf, r, empty_i, empty_f, empty_i, empty_i, empty_f, empty_i)
    if not (np.isfinite(h_arr).all() and np.isfinite(l_arr).all()):
        hi_idx_list: list[int] = []
        lo_idx_list: list[int] = []
        for idx in range(lf, n - r):
            h_val = float(h_arr[idx])
            l_val = float(l_arr[idx])
            if np.isfinite(h_val):
                h_nb = np.concatenate((h_arr[idx - lf : idx], h_arr[idx + 1 : idx + r + 1]))
                if np.all(np.isfinite(h_nb)) and h_val > float(np.max(h_nb)):
                    hi_idx_list.append(idx)
            if np.isfinite(l_val):
                l_nb = np.concatenate((l_arr[idx - lf : idx], l_arr[idx + 1 : idx + r + 1]))
                if np.all(np.isfinite(l_nb)) and l_val < float(np.min(l_nb)):
                    lo_idx_list.append(idx)
        hi_idx = np.asarray(hi_idx_list, dtype=np.int64)
        lo_idx = np.asarray(lo_idx_list, dtype=np.int64)
    else:
        h_win = np.lib.stride_tricks.sliding_window_view(h_arr, w)
        l_win = np.lib.stride_tricks.sliding_window_view(l_arr, w)
        h_center = h_win[:, lf]
        l_center = l_win[:, lf]
        is_sh = (h_center > h_win[:, :lf].max(axis=1)) & (h_center > h_win[:, lf + 1 :].max(axis=1))
        is_sl = (l_center < l_win[:, :lf].min(axis=1)) & (l_center < l_win[:, lf + 1 :].min(axis=1))
        hi_idx = np.flatnonzero(is_sh).astype(np.int64) + lf
        lo_idx = np.flatnonzero(is_sl).astype(np.int64) + lf
    return CausalSwingArrays(
        left=lf,
        right=r,
        high_indices=_ro_i64(hi_idx),
        high_prices=_ro_f64(h_arr[hi_idx] if hi_idx.size else np.empty(0, dtype=np.float64)),
        high_confirmed_at=_ro_i64(hi_idx + r),
        low_indices=_ro_i64(lo_idx),
        low_prices=_ro_f64(l_arr[lo_idx] if lo_idx.size else np.empty(0, dtype=np.float64)),
        low_confirmed_at=_ro_i64(lo_idx + r),
    )


@dataclass(frozen=True)
class SessionMasks:
    rollover_mask: np.ndarray
    session_code: np.ndarray
    weekday_utc: np.ndarray


def compute_session_masks(
    timestamps_msc: np.ndarray,
    *,
    rollover_start_hour_utc: int = 21,
    rollover_end_hour_utc: int = 0,
    rollover_end_minute_utc: int = 30,
) -> SessionMasks:
    ts = np.asarray(timestamps_msc, dtype=np.int64)
    if ts.size == 0:
        return SessionMasks(_ro_bool(np.empty(0, dtype=bool)), _ro_i64(np.empty(0, dtype=np.int64)), _ro_i64(np.empty(0, dtype=np.int64)))
    magnitude = float(np.median(np.abs(ts)))
    if magnitude >= 1e18:
        normalized_ms = ts // 1_000_000
    elif magnitude >= 1e12:
        normalized_ms = ts
    elif magnitude >= 1e9:
        normalized_ms = ts * 1000
    else:
        normalized_ms = ts * 1000
    sec = normalized_ms // 1000
    day_sec = np.mod(sec, 86_400)
    hour = day_sec // 3_600
    minute = (day_sec % 3_600) // 60
    days_since_epoch = sec // 86_400
    weekday_utc = np.mod(days_since_epoch + 3, 7).astype(np.int64)
    st_hr = int(rollover_start_hour_utc) % 24
    en_hr = int(rollover_end_hour_utc) % 24
    en_mn = int(rollover_end_minute_utc)
    if st_hr > en_hr:
        rollover = (hour >= st_hr) | (hour < en_hr) | ((hour == en_hr) & (minute < en_mn))
    elif st_hr < en_hr:
        rollover = ((hour >= st_hr) & (hour < en_hr)) | ((hour == en_hr) & (minute < en_mn))
    else:
        rollover = (hour == st_hr) & (minute < en_mn)
    session_code = np.full(ts.shape[0], 3, dtype=np.int64)
    session_code = np.where(hour < 13, 2, session_code)
    session_code = np.where(hour < 6, 1, session_code)
    session_code = np.where(rollover, 0, session_code)
    return SessionMasks(
        rollover_mask=_ro_bool(rollover),
        session_code=_ro_i64(session_code),
        weekday_utc=_ro_i64(weekday_utc),
    )


def compute_pit_news_mask(
    eval_msc: np.ndarray,
    news_windows: Sequence[tuple[object, ...]],
) -> np.ndarray:
    ts = np.asarray(eval_msc, dtype=np.int64)
    mask = np.zeros(ts.shape[0], dtype=bool)
    if ts.size == 0 or not news_windows:
        return _ro_bool(mask)
    for win in news_windows:
        w_st = int(win[0])
        w_en = int(win[1])
        w_known = int(win[3]) if len(win) >= 4 and win[3] is not None else 0
        w_revoked = int(win[4]) if len(win) >= 5 and win[4] is not None else None
        hit = (ts >= w_st) & (ts <= w_en) & (ts >= w_known)
        if w_revoked is not None:
            hit &= ts < w_revoked
        mask |= hit
    return _ro_bool(mask)


def extract_intraday_tick_gaps(
    tick_msc: np.ndarray,
    *,
    threshold_sec: float = 120.0,
    max_intraday_sec: float = 6.0 * 3600.0,
    is_24_7: bool = False,
) -> np.ndarray:
    ts = np.asarray(tick_msc, dtype=np.int64)
    if ts.size < 2:
        out = np.empty((0, 3), dtype=np.float64)
        out.setflags(write=False)
        return out
    diffs_raw = np.diff(ts)
    if bool((diffs_raw < 0).any()):
        ts = np.sort(ts)
        diffs_raw = np.diff(ts)
    diffs_sec = diffs_raw.astype(np.float64) / 1000.0
    if is_24_7:
        hit = np.flatnonzero(diffs_sec > float(threshold_sec))
    else:
        hit = np.flatnonzero((diffs_sec > float(threshold_sec)) & (diffs_sec <= float(max_intraday_sec)))
    if hit.size == 0:
        out = np.empty((0, 3), dtype=np.float64)
        out.setflags(write=False)
        return out
    out = np.column_stack((ts[hit].astype(np.float64), ts[hit + 1].astype(np.float64), diffs_sec[hit]))
    return _ro_f64(out)


@dataclass(frozen=True)
class VectorFeatureBank:
    tensor: OHLCVTensor
    atr14: np.ndarray
    ema21: np.ndarray
    wilder_rsi14: np.ndarray
    adx14: np.ndarray
    micro: CandleMicrostructureArrays
    sessions: SessionMasks

    @classmethod
    def from_tensor(cls, tensor: OHLCVTensor) -> VectorFeatureBank:
        atr14 = vector_atr(tensor.high, tensor.low, tensor.close, period=14)
        ema21 = vector_ema(tensor.close, span=21)
        rsi14 = vector_wilder_rsi(tensor.close, period=14)
        adx14 = vector_adx(tensor.high, tensor.low, tensor.close, period=14)
        micro = compute_candle_microstructure(tensor.open, tensor.high, tensor.low, tensor.close, atr14)
        sessions = compute_session_masks(tensor.close_msc)
        return cls(
            tensor=tensor,
            atr14=atr14,
            ema21=ema21,
            wilder_rsi14=rsi14,
            adx14=adx14,
            micro=micro,
            sessions=sessions,
        )

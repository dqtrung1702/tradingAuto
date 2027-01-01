from __future__ import annotations

import math
from typing import Any, List, Optional, Tuple

import numpy as np
import pandas as pd


def resample_ticks(df: pd.DataFrame, timeframe: str = "1min") -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "tick_count", "volume"])
    df = df.copy()
    if "datetime" not in df.columns:
        if "time_msc" not in df.columns:
            return pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "tick_count", "volume"])
        df["datetime"] = pd.to_datetime(df["time_msc"], unit="ms", utc=True, errors="coerce")
    else:
        df["datetime"] = pd.to_datetime(df["datetime"], utc=True, errors="coerce")
    df = df.dropna(subset=["datetime"])
    if df.empty or "bid" not in df.columns or "ask" not in df.columns:
        return pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "tick_count", "volume"])
    df["price"] = _clean_series_inf((pd.to_numeric(df["bid"], errors="coerce") + pd.to_numeric(df["ask"], errors="coerce")) / 2.0)
    if "volume" not in df.columns:
        df["volume"] = 0.0
    else:
        df["volume"] = _clean_series_inf(df["volume"]).fillna(0.0)
    if "volume_real" not in df.columns:
        df["volume_real"] = 0.0
    else:
        df["volume_real"] = _clean_series_inf(df["volume_real"]).fillna(0.0)
    if "time_msc" not in df.columns:
        df["time_msc"] = 1
    tf_raw = (timeframe or "1min").strip()
    tf_lower = tf_raw.lower()
    if tf_raw.endswith("M") and tf_raw[:-1].isdigit():
        tf = f"{int(tf_raw[:-1])}ME"
    elif tf_raw == "M" or tf_lower in ("1month", "1mo", "1mon", "month", "monthly", "mn1"):
        tf = "1ME"
    elif tf_lower in ("1w", "w", "1week"):
        tf = "1W"
    elif tf_lower in ("1day", "1d", "d"):
        tf = "1D"
    elif tf_lower.endswith("m") and not tf_lower.endswith("min") and tf_lower[:-1].isdigit():
        tf = f"{int(tf_lower[:-1])}min"
    else:
        tf = tf_lower
    agg = {
        "price": ["first", "max", "min", "last"],
        "volume": "sum",
        "volume_real": "sum",
        "time_msc": "count",
    }
    resampled = df.set_index("datetime").resample(tf).agg(agg)
    resampled.columns = ["open", "high", "low", "close", "volume", "volume_real", "tick_count"]
    resampled = resampled.dropna(subset=["close"])
    return resampled.reset_index()


def _clean_series_inf(series: pd.Series) -> pd.Series:
    s = pd.to_numeric(series, errors="coerce").astype("float64")
    arr = s.to_numpy(dtype=np.float64)
    if arr.size == 0 or np.isfinite(arr).all():
        return s
    return pd.Series(np.where(np.isfinite(arr), arr, np.nan), index=series.index, dtype="float64")


def _clean_arr_inf(values: Any) -> np.ndarray:
    arr = np.asarray(values, dtype=np.float64)
    if arr.size == 0 or np.isfinite(arr).all():
        return arr
    return np.where(np.isfinite(arr), arr, np.nan)


def ema(series: pd.Series, period: int) -> pd.Series:
    return _clean_series_inf(series).ewm(span=max(int(period), 1), adjust=False).mean()


def atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    if df.empty:
        return pd.Series(dtype=float, index=df.index)
    p = max(int(period), 1)
    h = _clean_arr_inf(df["high"])
    l = _clean_arr_inf(df["low"])
    c = _clean_arr_inf(df["close"])
    prev_c = np.empty_like(c)
    prev_c[0] = np.nan
    prev_c[1:] = c[:-1]
    tr_arr = np.fmax(np.fmax(h - l, np.abs(h - prev_c)), np.abs(l - prev_c))
    return pd.Series(tr_arr, index=df.index, dtype="float64").rolling(window=p, min_periods=1).mean()


def rsi(series: pd.Series, period: int = 14) -> pd.Series:
    p = max(int(period), 1)
    clean_s = _clean_series_inf(series)
    delta = clean_s.diff()
    gain = delta.clip(lower=0.0)
    loss = -delta.clip(upper=0.0)
    avg_gain = gain.rolling(window=p, min_periods=p).mean()
    avg_loss = loss.rolling(window=p, min_periods=p).mean()
    valid = avg_gain.notna() & avg_loss.notna()
    rsi_val = pd.Series(50.0, index=series.index, dtype="float64")
    pure_up = valid & (avg_loss == 0.0) & (avg_gain > 0.0)
    normal = valid & (avg_loss > 0.0)
    rsi_val.loc[pure_up] = 100.0
    rs = avg_gain.loc[normal] / avg_loss.loc[normal]
    rsi_val.loc[normal] = 100.0 - (100.0 / (1.0 + rs))
    return rsi_val


def wilder_rsi(series: pd.Series, period: int = 14) -> pd.Series:
    p = max(int(period), 1)
    s = _clean_series_inf(series)
    delta = s.diff()
    avg_gain = delta.clip(lower=0.0).ewm(alpha=1.0 / p, adjust=False, min_periods=p).mean()
    avg_loss = (-delta.clip(upper=0.0)).ewm(alpha=1.0 / p, adjust=False, min_periods=p).mean()
    valid = avg_gain.notna() & avg_loss.notna()
    rsi_val = pd.Series(50.0, index=series.index, dtype="float64")
    pure_up = valid & (avg_loss == 0.0) & (avg_gain > 0.0)
    normal = valid & (avg_loss > 0.0)
    rsi_val.loc[pure_up] = 100.0
    rs = avg_gain.loc[normal] / avg_loss.loc[normal]
    rsi_val.loc[normal] = 100.0 - (100.0 / (1.0 + rs))
    return rsi_val


def macd(series: pd.Series, fast: int = 12, slow: int = 26, signal: int = 9) -> Tuple[pd.Series, pd.Series, pd.Series]:
    fast_ema = ema(series, fast)
    slow_ema = ema(series, slow)
    macd_line = fast_ema - slow_ema
    signal_line = ema(macd_line, signal)
    hist = macd_line - signal_line
    return macd_line, signal_line, hist


def fractals(df: pd.DataFrame, window: int = 2) -> pd.DataFrame:
    w = int(window)
    if w < 0:
        raise ValueError("window must be >= 0")
    if df.empty:
        return pd.DataFrame(
            {
                "fractal_high": pd.Series(dtype=bool, index=df.index),
                "fractal_low": pd.Series(dtype=bool, index=df.index),
            },
            index=df.index,
        )
    size = w * 2 + 1
    n = len(df)
    if n < size:
        zeros = np.zeros(n, dtype=bool)
        return pd.DataFrame(
            {
                "fractal_high": zeros,
                "fractal_low": zeros.copy(),
            },
            index=df.index,
        )
    h_arr = df["high"].to_numpy(dtype=np.float64)
    l_arr = df["low"].to_numpy(dtype=np.float64)
    if np.isfinite(h_arr).all() and np.isfinite(l_arr).all():
        fh = np.zeros(n, dtype=bool)
        fl = np.zeros(n, dtype=bool)
        if w == 0:
            fh[:] = True
            fl[:] = True
        else:
            h_win = np.lib.stride_tricks.sliding_window_view(h_arr, size)
            l_win = np.lib.stride_tricks.sliding_window_view(l_arr, size)
            fh[w : n - w] = h_win[:, w] == h_win.max(axis=1)
            fl[w : n - w] = l_win[:, w] == l_win.min(axis=1)
        return pd.DataFrame({"fractal_high": fh, "fractal_low": fl}, index=df.index)
    highs = _clean_series_inf(df["high"])
    lows = _clean_series_inf(df["low"])
    high_cond = highs.rolling(size, center=True).apply(lambda x: x[w] == x.max(), raw=True)
    low_cond = lows.rolling(size, center=True).apply(lambda x: x[w] == x.min(), raw=True)
    res = pd.DataFrame(
        {
            "fractal_high": high_cond.fillna(0).astype(bool),
            "fractal_low": low_cond.fillna(0).astype(bool),
        },
        index=df.index,
    )
    return res


def zigzag(df: pd.DataFrame, *, depth: int = 12, deviation: float = 0.0015) -> List[Tuple[int, float, str]]:
    if df.empty or len(df) < depth + 2 or "close" not in df.columns:
        return []
    closes_arr = df["close"].to_numpy(dtype=np.float64)
    n = len(closes_arr)
    swings: List[Tuple[int, float, str]] = []
    last_pivot_idx = 0
    last_pivot_price = float(closes_arr[0])
    last_side: Optional[str] = None

    for i in range(1, n):
        price = float(closes_arr[i])
        if not math.isfinite(price):
            continue
        if not math.isfinite(last_pivot_price):
            last_pivot_idx = i
            last_pivot_price = price
            continue
        change = (price - last_pivot_price) / max(abs(last_pivot_price), 1e-9)
        side = "high" if change > 0 else "low" if change < 0 else last_side
        if side is None:
            continue
        if abs(change) < deviation:
            continue
        if last_side and side == last_side and i - last_pivot_idx < depth:
            continue
        swings.append((i, price, side))
        last_pivot_idx = i
        last_pivot_price = price
        last_side = side
    return swings


def rolling_percentile(series: pd.Series, pct: float) -> float:
    if series is None or series.empty:
        return 0.0
    try:
        pct_f = float(pct)
    except (TypeError, ValueError):
        return 0.0
    if not math.isfinite(pct_f):
        return 0.0
    clean = pd.to_numeric(series, errors="coerce").replace([np.inf, -np.inf], np.nan).dropna()
    if clean.empty:
        return 0.0
    pct_clamped = max(min(pct_f, 1.0), 0.0)
    return float(np.nanpercentile(clean, pct_clamped * 100.0))


def adx(df: pd.DataFrame, period: int = 14) -> pd.Series:
    if df.empty or len(df) < 2:
        return pd.Series(dtype=float, index=df.index)
    h_arr = _clean_arr_inf(df["high"])
    l_arr = _clean_arr_inf(df["low"])
    c_arr = _clean_arr_inf(df["close"])
    prev_c = np.empty_like(c_arr)
    prev_c[0] = np.nan
    prev_c[1:] = c_arr[:-1]
    tr = pd.Series(
        np.fmax(np.fmax(h_arr - l_arr, np.abs(h_arr - prev_c)), np.abs(l_arr - prev_c)),
        index=df.index,
        dtype="float64",
    )
    up_arr = np.empty_like(h_arr)
    dn_arr = np.empty_like(l_arr)
    up_arr[0] = np.nan
    dn_arr[0] = np.nan
    up_arr[1:] = h_arr[1:] - h_arr[:-1]
    dn_arr[1:] = l_arr[:-1] - l_arr[1:]
    plus_dm = pd.Series(
        np.where((up_arr > dn_arr) & (up_arr > 0.0), up_arr, 0.0),
        index=df.index,
        dtype="float64",
    )
    minus_dm = pd.Series(
        np.where((dn_arr > up_arr) & (dn_arr > 0.0), dn_arr, 0.0),
        index=df.index,
        dtype="float64",
    )
    alpha = 1.0 / max(int(period), 1)
    atr_w = tr.ewm(alpha=alpha, adjust=False).mean()
    plus_di = 100.0 * plus_dm.ewm(alpha=alpha, adjust=False).mean() / atr_w.replace(0.0, np.nan)
    minus_di = 100.0 * minus_dm.ewm(alpha=alpha, adjust=False).mean() / atr_w.replace(0.0, np.nan)
    dx = 100.0 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0.0, np.nan)
    return dx.ewm(alpha=alpha, adjust=False).mean()

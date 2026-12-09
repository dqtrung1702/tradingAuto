from __future__ import annotations

from typing import List, Optional, Tuple

import numpy as np
import pandas as pd


def resample_ticks(df: pd.DataFrame, timeframe: str = "1min") -> pd.DataFrame:
    """Resample tick data thành OHLCV."""
    if df.empty:
        return pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "tick_count", "volume"])
    df = df.copy()
    if "datetime" not in df.columns:
        df["datetime"] = pd.to_datetime(df["time_msc"], unit="ms", utc=True, errors="coerce")
    df = df.dropna(subset=["datetime"])
    df["price"] = (df.get("bid") + df.get("ask")) / 2
    tf_raw = (timeframe or "1min").strip()
    tf_lower = tf_raw.lower()
    if tf_raw.endswith("M") or tf_lower in ("1month", "1mo", "1mon", "month", "monthly"):
        tf = "1ME"
    elif tf_lower in ("1w", "w", "1week"):
        tf = "1W"  # dùng 'W' thay vì 'w' để tránh cảnh báo deprecated
    elif tf_lower in ("1day", "1d"):
        tf = "1D"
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


def ema(series: pd.Series, period: int) -> pd.Series:
    return series.ewm(span=period, adjust=False).mean()


def atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    high = df["high"]
    low = df["low"]
    close = df["close"]
    tr1 = high - low
    tr2 = (high - close.shift()).abs()
    tr3 = (low - close.shift()).abs()
    tr = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
    return tr.rolling(window=period, min_periods=1).mean()


def rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.rolling(window=period, min_periods=period).mean()
    avg_loss = loss.rolling(window=period, min_periods=period).mean()
    rs = avg_gain / (avg_loss.replace(0, np.nan))
    rsi_val = 100 - (100 / (1 + rs))
    return rsi_val.fillna(50.0)


def wilder_rsi(series: pd.Series, period: int = 14) -> pd.Series:
    """Wilder's smoothed RSI (EMA alpha=1/period), zero-lookahead, trả 50.0 cho đoạn warm-up."""
    s = series.astype(float)
    delta = s.diff()
    avg_gain = delta.clip(lower=0.0).ewm(alpha=1.0 / period, adjust=False, min_periods=period).mean()
    avg_loss = (-delta.clip(upper=0.0)).ewm(alpha=1.0 / period, adjust=False, min_periods=period).mean()
    rs = avg_gain / avg_loss.replace(0.0, np.nan)
    rsi_val = 100.0 - (100.0 / (1.0 + rs))
    return rsi_val.fillna(50.0)


def macd(series: pd.Series, fast: int = 12, slow: int = 26, signal: int = 9) -> Tuple[pd.Series, pd.Series, pd.Series]:
    fast_ema = ema(series, fast)
    slow_ema = ema(series, slow)
    macd_line = fast_ema - slow_ema
    signal_line = ema(macd_line, signal)
    hist = macd_line - signal_line
    return macd_line, signal_line, hist


def fractals(df: pd.DataFrame, window: int = 2) -> pd.DataFrame:
    """Đánh dấu fractal high/low (mặc định 2-2 = 5 cây)."""
    if df.empty:
        return pd.DataFrame(columns=["fractal_high", "fractal_low"])
    highs = df["high"]
    lows = df["low"]
    size = window * 2 + 1
    high_cond = highs.rolling(size, center=True).apply(lambda x: x[window] == x.max(), raw=True)
    low_cond = lows.rolling(size, center=True).apply(lambda x: x[window] == x.min(), raw=True)
    res = pd.DataFrame(
        {
            "fractal_high": high_cond.fillna(0).astype(bool),
            "fractal_low": low_cond.fillna(0).astype(bool),
        },
        index=df.index,
    )
    return res


def zigzag(df: pd.DataFrame, *, depth: int = 12, deviation: float = 0.0015) -> List[Tuple[int, float, str]]:
    """ZigZag đơn giản dựa trên biến động tối thiểu và khoảng cách bar."""
    if df.empty or len(df) < depth + 2:
        return []
    closes = df["close"].reset_index(drop=True)
    swings: List[Tuple[int, float, str]] = []
    last_pivot_idx = 0
    last_pivot_price = closes.iloc[0]
    last_side: Optional[str] = None

    for i in range(1, len(closes)):
        price = closes.iloc[i]
        change = (price - last_pivot_price) / max(abs(last_pivot_price), 1e-9)
        side = "high" if change > 0 else "low" if change < 0 else last_side
        if side is None:
            continue
        if abs(change) < deviation:
            continue
        if last_side and side == last_side and i - last_pivot_idx < depth:
            # chưa đủ sâu để đổi pivot
            continue
        swings.append((i, float(price), side))
        last_pivot_idx = i
        last_pivot_price = price
        last_side = side
    return swings


def rolling_percentile(series: pd.Series, pct: float) -> float:
    """Tính percentile (0-1) an toàn với series rỗng."""
    if series.empty:
        return 0.0
    pct = max(min(pct, 1.0), 0.0)
    return float(np.nanpercentile(series.dropna(), pct * 100))

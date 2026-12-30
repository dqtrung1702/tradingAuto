
from __future__ import annotations

from dataclasses import dataclass
import math
from statistics import median
from typing import Literal

import pandas as pd


StrategyTimeframe = Literal[
    "1min", "2min", "3min", "4min", "5min", "6min", "9min", "10min", "12min", "15min", "20min", "30min", "45min",
    "1h", "2h", "3h", "4h", "6h", "8h", "12h",
    "1d", "1w", "1M"
]
VALID_STRATEGY_TIMEFRAMES = {
    "1min", "2min", "3min", "4min", "5min", "6min", "9min", "10min", "12min", "15min", "20min", "30min", "45min",
    "1h", "2h", "3h", "4h", "6h", "8h", "12h",
    "1d", "1w", "1M"
}
_MINIMUM_CLEAN_BARS = 5
_BASELINE_WINDOW = 20
_DISCONTINUITY_MULTIPLIER = 10.0
_PRICE_FLOOR_FRACTION = 0.02

_TIMEFRAME_DURATION: dict[str, pd.Timedelta] = {
    "1min": pd.Timedelta(minutes=1),
    "2min": pd.Timedelta(minutes=2),
    "3min": pd.Timedelta(minutes=3),
    "4min": pd.Timedelta(minutes=4),
    "5min": pd.Timedelta(minutes=5),
    "6min": pd.Timedelta(minutes=6),
    "9min": pd.Timedelta(minutes=9),
    "10min": pd.Timedelta(minutes=10),
    "12min": pd.Timedelta(minutes=12),
    "15min": pd.Timedelta(minutes=15),
    "20min": pd.Timedelta(minutes=20),
    "30min": pd.Timedelta(minutes=30),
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
}

_TIMEFRAME_MIN_CLEAN: dict[str, int] = {
    "1min": 14,
    "2min": 10,
    "3min": 10,
    "4min": 8,
    "5min": 8,
    "6min": 6,
    "9min": 5,
    "10min": 5,
    "12min": 5,
    "15min": 5,
    "20min": 5,
    "30min": 5,
    "45min": 5,
    "1h": 5,
    "2h": 5,
    "3h": 5,
    "4h": 5,
    "6h": 5,
    "8h": 5,
    "12h": 5,
    "1d": 5,
    "1w": 4,
    "1M": 3,
}


@dataclass(frozen=True)
class StrategyBarQuality:
    frame: pd.DataFrame
    flagged_timestamps: tuple[pd.Timestamp, ...]
    ready: bool
    reason: str | None


def _timestamp_at(frame: pd.DataFrame, position: int) -> pd.Timestamp:
    if "datetime" in frame.columns:
        value = frame.iloc[position]["datetime"]
    else:
        value = frame.index[position]
    return pd.Timestamp(value)


def _is_session_break(
    prev_time: pd.Timestamp,
    curr_time: pd.Timestamp,
    timeframe: StrategyTimeframe,
) -> bool:
    time_gap = curr_time - prev_time
    duration = _TIMEFRAME_DURATION.get(timeframe)
    if duration is None:
        return False
    if duration <= pd.Timedelta(minutes=45) and time_gap >= pd.Timedelta(minutes=50):
        return True
    if duration <= pd.Timedelta(hours=4) and time_gap >= duration * 2:
        return True
    if duration >= pd.Timedelta(hours=6) and time_gap >= pd.Timedelta(days=2):
        return True
    return False


def filter_strategy_bars(
    frame: pd.DataFrame,
    timeframe: StrategyTimeframe,
    min_clean_bars: int | None = None,
) -> StrategyBarQuality:
    if timeframe not in VALID_STRATEGY_TIMEFRAMES:
        raise ValueError(f"Unsupported strategy timeframe: {timeframe}")

    default_min = _TIMEFRAME_MIN_CLEAN.get(timeframe, _MINIMUM_CLEAN_BARS)
    required_min = min_clean_bars if min_clean_bars is not None else default_min
    required_ohlc = {"open", "high", "low", "close"}

    if frame is None or frame.empty or not required_ohlc.issubset(frame.columns):
        empty_df = pd.DataFrame() if frame is None else frame.iloc[0:0].copy()
        return StrategyBarQuality(
            frame=empty_df,
            flagged_timestamps=(),
            ready=False,
            reason=f"Need {required_min} clean bars after the most recent discontinuity; found 0.",
        )

    clean_positions: list[int] = []
    clean_true_ranges: list[float] = []
    flagged_timestamps: list[pd.Timestamp] = []
    latest_discontinuity_position = -1
    previous_close: float | None = None
    previous_time: pd.Timestamp | None = None

    datetimes = pd.DatetimeIndex(
        pd.to_datetime(frame["datetime"] if "datetime" in frame.columns else frame.index, utc=True, errors="coerce")
    )
    opens = frame["open"].to_numpy(dtype=float)
    highs = frame["high"].to_numpy(dtype=float)
    lows = frame["low"].to_numpy(dtype=float)
    closes = frame["close"].to_numpy(dtype=float)
    n = len(frame)

    for position in range(n):
        current_time = pd.Timestamp(datetimes[position])
        open_price = float(opens[position])
        high = float(highs[position])
        low = float(lows[position])
        close = float(closes[position])

        if (
            pd.isna(current_time)
            or not (
                math.isfinite(open_price)
                and math.isfinite(high)
                and math.isfinite(low)
                and math.isfinite(close)
            )
            or open_price <= 0.0
            or high <= 0.0
            or low <= 0.0
            or close <= 0.0
            or high < low
            or high < max(open_price, close)
            or low > min(open_price, close)
        ):
            flagged_timestamps.append(current_time)
            latest_discontinuity_position = position
            previous_close = None
            previous_time = None
            continue

        bar_range = high - low

        if previous_close is None or previous_time is None:
            clean_positions.append(position)
            clean_true_ranges.append(bar_range)
            previous_close = close
            previous_time = current_time
            continue

        session_break = _is_session_break(previous_time, current_time, timeframe)
        if current_time <= previous_time:
            flagged_timestamps.append(current_time)
            latest_discontinuity_position = position
            previous_close = None
            previous_time = None
            continue

        baseline = (
            median(clean_true_ranges[-_BASELINE_WINDOW:])
            if clean_true_ranges
            else 0.0
        )
        threshold = max(
            _DISCONTINUITY_MULTIPLIER * baseline,
            _PRICE_FLOOR_FRACTION * previous_close,
        )
        gap = abs(open_price - previous_close)
        
        if (gap > threshold and not session_break) or (bar_range > threshold):
            flagged_timestamps.append(current_time)
            latest_discontinuity_position = position
            previous_close = close
            previous_time = current_time
            continue

        true_range = max(
            bar_range,
            abs(high - previous_close),
            abs(low - previous_close),
        )
        clean_positions.append(position)
        clean_true_ranges.append(true_range)
        previous_close = close
        previous_time = current_time

    strategy_positions = [
        position
        for position in clean_positions
        if position > latest_discontinuity_position
    ]
    filtered_frame = frame.iloc[strategy_positions].copy(deep=True).reset_index(drop=True)

    default_min = _TIMEFRAME_MIN_CLEAN.get(timeframe, _MINIMUM_CLEAN_BARS)
    required_min = min_clean_bars if min_clean_bars is not None else default_min
    ready = len(filtered_frame) >= required_min
    reason = (
        None
        if ready
        else (
            f"Need {required_min} clean bars after the most recent "
            f"discontinuity; found {len(filtered_frame)}."
        )
    )
    return StrategyBarQuality(
        frame=filtered_frame,
        flagged_timestamps=tuple(flagged_timestamps),
        ready=ready,
        reason=reason,
    )

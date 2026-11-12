"""Non-mutating quality filters for closed strategy OHLC bars."""

from __future__ import annotations

from dataclasses import dataclass
from statistics import median
from typing import Literal

import pandas as pd


StrategyTimeframe = Literal[
    "1min", "3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "4h", "1d"
]
VALID_STRATEGY_TIMEFRAMES = {
    "1min", "3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "4h", "1d"
}
_MINIMUM_CLEAN_BARS = 20
_BASELINE_WINDOW = 20
_DISCONTINUITY_MULTIPLIER = 10.0
_PRICE_FLOOR_FRACTION = 0.02

_TIMEFRAME_DURATION: dict[str, pd.Timedelta] = {
    "1min": pd.Timedelta(minutes=1),
    "3min": pd.Timedelta(minutes=3),
    "5min": pd.Timedelta(minutes=5),
    "9min": pd.Timedelta(minutes=9),
    "15min": pd.Timedelta(minutes=15),
    "20min": pd.Timedelta(minutes=20),
    "30min": pd.Timedelta(minutes=30),
    "45min": pd.Timedelta(minutes=45),
    "1h": pd.Timedelta(hours=1),
    "4h": pd.Timedelta(hours=4),
    "1d": pd.Timedelta(days=1),
}

_TIMEFRAME_MIN_CLEAN: dict[str, int] = {
    "1min": 14,
    "3min": 14,
    "5min": 10,
    "9min": 5,
    "15min": 5,
    "20min": 5,
    "30min": 5,
    "45min": 5,
    "1h": 9,
    "4h": 9,
    "1d": 9,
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
    """Xác định xem khoảng cách giữa 2 nến có phải là giờ nghỉ phiên / rollover / cuối tuần không."""
    time_gap = curr_time - prev_time
    duration = _TIMEFRAME_DURATION.get(timeframe)
    if duration is None:
        return False
    if duration <= pd.Timedelta(minutes=45) and time_gap >= pd.Timedelta(minutes=50):
        return True
    if duration == pd.Timedelta(hours=1) and time_gap >= pd.Timedelta(hours=2):
        return True
    if duration == pd.Timedelta(hours=4) and time_gap >= pd.Timedelta(hours=8):
        return True
    if duration >= pd.Timedelta(days=1) and time_gap >= pd.Timedelta(days=2):
        return True
    return False


def filter_strategy_bars(
    frame: pd.DataFrame,
    timeframe: StrategyTimeframe,
    min_clean_bars: int | None = None,
) -> StrategyBarQuality:
    """Exclude discontinuous bars and return only the latest continuous regime.

    The rolling range baseline uses up to the preceding 20 clean bars while
    history warms up; the 2% price floor remains available from the first
    bar with a previous-close reference.
    Session breaks (market closures > 50m / weekends) are preserved and do not
    invalidate preceding historical bars.
    """
    if timeframe not in VALID_STRATEGY_TIMEFRAMES:
        raise ValueError(f"Unsupported strategy timeframe: {timeframe}")

    clean_positions: list[int] = []
    clean_true_ranges: list[float] = []
    flagged_timestamps: list[pd.Timestamp] = []
    latest_discontinuity_position = -1
    previous_close: float | None = None
    previous_time: pd.Timestamp | None = None

    for position in range(len(frame)):
        bar = frame.iloc[position]
        current_time = _timestamp_at(frame, position)
        open_price = float(bar["open"])
        high = float(bar["high"])
        low = float(bar["low"])
        close = float(bar["close"])
        bar_range = high - low

        if previous_close is None or previous_time is None:
            clean_positions.append(position)
            clean_true_ranges.append(bar_range)
            previous_close = close
            previous_time = current_time
            continue

        session_break = _is_session_break(previous_time, current_time, timeframe)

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
        
        # Nếu là giờ nghỉ phiên / cuối tuần thì khoảng nhảy giá mở cửa (gap) là bình thường, không coi là lỗi
        if (gap > threshold or bar_range > threshold) and not session_break:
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
    filtered_frame = frame.iloc[strategy_positions].copy(deep=True)

    if min_clean_bars is not None:
        required_min = min_clean_bars
    elif latest_discontinuity_position >= 0:
        required_min = _MINIMUM_CLEAN_BARS
    else:
        required_min = _TIMEFRAME_MIN_CLEAN.get(timeframe, _MINIMUM_CLEAN_BARS)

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

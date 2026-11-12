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


def filter_strategy_bars(
    frame: pd.DataFrame,
    timeframe: StrategyTimeframe,
) -> StrategyBarQuality:
    """Exclude discontinuous bars and return only the latest continuous regime.

    The rolling range baseline uses up to the preceding 20 clean bars while
    history warms up; the 2% price floor remains available from the first
    bar with a previous-close reference.
    """
    if timeframe not in VALID_STRATEGY_TIMEFRAMES:
        raise ValueError(f"Unsupported strategy timeframe: {timeframe}")

    clean_positions: list[int] = []
    clean_true_ranges: list[float] = []
    flagged_timestamps: list[pd.Timestamp] = []
    latest_discontinuity_position = -1
    previous_close: float | None = None

    for position in range(len(frame)):
        bar = frame.iloc[position]
        open_price = float(bar["open"])
        high = float(bar["high"])
        low = float(bar["low"])
        close = float(bar["close"])
        bar_range = high - low

        if previous_close is None:
            clean_positions.append(position)
            clean_true_ranges.append(bar_range)
            previous_close = close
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
        if gap > threshold or bar_range > threshold:
            flagged_timestamps.append(_timestamp_at(frame, position))
            latest_discontinuity_position = position
            previous_close = close
            continue

        true_range = max(
            bar_range,
            abs(high - previous_close),
            abs(low - previous_close),
        )
        clean_positions.append(position)
        clean_true_ranges.append(true_range)
        previous_close = close

    strategy_positions = [
        position
        for position in clean_positions
        if position > latest_discontinuity_position
    ]
    filtered_frame = frame.iloc[strategy_positions].copy(deep=True)
    ready = len(filtered_frame) >= _MINIMUM_CLEAN_BARS
    reason = (
        None
        if ready
        else (
            f"Need {_MINIMUM_CLEAN_BARS} clean bars after the most recent "
            f"discontinuity; found {len(filtered_frame)}."
        )
    )
    return StrategyBarQuality(
        frame=filtered_frame,
        flagged_timestamps=tuple(flagged_timestamps),
        ready=ready,
        reason=reason,
    )

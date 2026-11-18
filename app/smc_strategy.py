"""Pure SMC signal primitives for OHLC frames containing closed candles."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

import pandas as pd

from app.indicators import atr


Bias = Literal["buy", "sell"]
SwingKind = Literal["high", "low"]
ZoneKind = Literal["order_block", "fvg"]


@dataclass(frozen=True)
class SMCSwing:
    index: int
    price: float
    kind: SwingKind


@dataclass(frozen=True)
class SMCZone:
    lower: float
    upper: float
    side: Bias
    kind: ZoneKind
    formed_at: pd.Timestamp


def confirmed_swings(
    frame: pd.DataFrame,
    left: int = 2,
    right: int = 2,
) -> list[SMCSwing]:
    """Return unique, closed-bar pivots with the requested bars on both sides."""
    if frame.empty or left < 1 or right < 1:
        return []

    highs = frame["high"].to_numpy()
    lows = frame["low"].to_numpy()
    swings: list[SMCSwing] = []
    for index in range(left, len(frame) - right):
        high_neighbors = (
            list(highs[index - left : index])
            + list(highs[index + 1 : index + right + 1])
        )
        low_neighbors = (
            list(lows[index - left : index])
            + list(lows[index + 1 : index + right + 1])
        )
        high = float(highs[index])
        low = float(lows[index])
        if high > max(high_neighbors):
            swings.append(SMCSwing(index=index, price=high, kind="high"))
        if low < min(low_neighbors):
            swings.append(SMCSwing(index=index, price=low, kind="low"))

    swings.sort(key=lambda swing: (swing.index, swing.kind))
    return swings


def determine_structure_bias(
    frame: pd.DataFrame,
    left: int = 2,
    right: int | None = None,
) -> Bias | None:
    r = left if right is None else right
    swings = confirmed_swings(frame, left=left, right=r)
    highs = [swing for swing in swings if swing.kind == "high"]
    lows = [swing for swing in swings if swing.kind == "low"]
    if len(highs) < 2 or len(lows) < 2:
        return None

    higher_highs = highs[-1].price > highs[-2].price
    lower_highs = highs[-1].price < highs[-2].price
    higher_lows = lows[-1].price > lows[-2].price
    lower_lows = lows[-1].price < lows[-2].price
    if higher_highs and higher_lows:
        return "buy"
    if lower_highs and lower_lows:
        return "sell"
    return None


def determine_h4_bias(frame: pd.DataFrame, **kwargs) -> Bias | None:
    """Keep the H4 API while sharing the confirmed-structure bias rule."""
    return determine_structure_bias(frame, **kwargs)


def determine_h1_bias(frame: pd.DataFrame, **kwargs) -> Bias | None:
    """Determine structure bias from H1 frame."""
    return determine_structure_bias(frame, **kwargs)


def find_fvgs(frame: pd.DataFrame, side: Bias) -> list[SMCZone]:
    zones: list[SMCZone] = []
    for index in range(len(frame) - 2):
        first = frame.iloc[index]
        third = frame.iloc[index + 2]
        if side == "buy" and float(third["low"]) > float(first["high"]):
            lower, upper = float(first["high"]), float(third["low"])
        elif side == "sell" and float(third["high"]) < float(first["low"]):
            lower, upper = float(third["high"]), float(first["low"])
        else:
            continue
        zones.append(
            SMCZone(
                lower=lower,
                upper=upper,
                side=side,
                kind="fvg",
                formed_at=pd.Timestamp(third["datetime"]),
            )
        )
    return zones


def find_order_blocks(
    frame: pd.DataFrame,
    side: Bias,
    left: int = 2,
    right: int | None = None,
) -> list[SMCZone]:
    break_kind: SwingKind = "high" if side == "buy" else "low"
    zones: list[SMCZone] = []
    processed_swings: set[int] = set()
    r = left if right is None else right

    for break_index in range(len(frame)):
        close = float(frame.iloc[break_index]["close"])
        swings = [
            swing
            for swing in confirmed_swings(frame.iloc[: break_index + 1], left=left, right=r)
            if swing.kind == break_kind and swing.index < break_index
        ]
        if not swings:
            continue
        broken_swing = swings[-1]
        if broken_swing.index in processed_swings:
            continue
        if (side == "buy" and close <= broken_swing.price) or (
            side == "sell" and close >= broken_swing.price
        ):
            continue

        processed_swings.add(broken_swing.index)
        source_index = None
        for index in range(break_index - 1, broken_swing.index, -1):
            candle = frame.iloc[index]
            is_opposite = (
                float(candle["close"]) < float(candle["open"])
                if side == "buy"
                else float(candle["close"]) > float(candle["open"])
            )
            if is_opposite:
                source_index = index
                break
        if source_index is None:
            continue

        source = frame.iloc[source_index]
        zones.append(
            SMCZone(
                lower=float(source["low"]),
                upper=float(source["high"]),
                side=side,
                kind="order_block",
                formed_at=pd.Timestamp(source["datetime"]),
            )
        )

    return zones


def has_mss_displacement(
    frame: pd.DataFrame,
    side: Bias,
    displacement_atr: float = 0.5,
    swing_window: int = 1,
) -> bool:
    if len(frame) < 2 or displacement_atr < 0:
        return False

    last_index = len(frame) - 1
    last = frame.iloc[last_index]
    relevant_kind: SwingKind = "high" if side == "buy" else "low"
    swings = [
        swing
        for swing in confirmed_swings(
            frame.iloc[: last_index + 1], left=swing_window, right=swing_window
        )
        if swing.kind == relevant_kind and swing.index < last_index
    ]
    if not swings:
        return False

    close = float(last["close"])
    broken_swing = swings[-1]
    if (side == "buy" and close <= broken_swing.price) or (
        side == "sell" and close >= broken_swing.price
    ):
        return False

    current_atr = float(atr(frame, period=14).iloc[last_index])
    open_price = float(last["open"])
    direction_matches = (
        close > open_price if side == "buy" else close < open_price
    )
    if not direction_matches:
        return False
    body = abs(close - open_price)
    return pd.notna(current_atr) and body + 1e-9 >= displacement_atr * current_atr

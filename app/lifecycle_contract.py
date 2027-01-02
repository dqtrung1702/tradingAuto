from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import math
from typing import Any, Callable, Sequence

from .smc_risk import (
    MAX_TP_EXTENSIONS,
    check_defensive_profit_lock,
    check_momentum_tp_extension,
    compute_partial_close_volume,
)

EVENT_ENTRY = "ENTRY"
EVENT_BE_ARMED = "BE_ARMED"
EVENT_PRE_NEWS_BE = "PRE_NEWS_BE"
EVENT_PARTIAL_CLOSE = "PARTIAL_CLOSE"
EVENT_TP_EXTEND = "TP_EXTEND"
EVENT_DEFENSIVE_LOCK = "DEFENSIVE_LOCK"
EVENT_EXIT_SL = "EXIT_SL"
EVENT_EXIT_TP = "EXIT_TP"
EVENT_OPEN = "OPEN"

TERMINAL_EVENTS = frozenset({EVENT_EXIT_SL, EVENT_EXIT_TP, EVENT_OPEN})
KNOWN_EVENTS = frozenset(
    {
        EVENT_ENTRY,
        EVENT_BE_ARMED,
        EVENT_PRE_NEWS_BE,
        EVENT_PARTIAL_CLOSE,
        EVENT_TP_EXTEND,
        EVENT_DEFENSIVE_LOCK,
    }
    | TERMINAL_EVENTS
)

ACTION_NONE = "NONE"
ACTION_EXTEND = "EXTEND"
ACTION_DEFENSIVE_LOCK = "DEFENSIVE_LOCK"

VolumeSpecProvider = Callable[[], tuple[Decimal, Decimal]]


class LifecycleContractError(ValueError):
    pass


@dataclass(frozen=True)
class NearTpDecision:
    action: str
    new_sl: Decimal | None = None
    new_tp: Decimal | None = None
    note: str = ""
    partial_volume: Decimal = Decimal("0")
    remaining_volume: Decimal = Decimal("0")
    post_partial_sl: Decimal | None = None
    post_partial_tp: Decimal | None = None
    post_partial_note: str = ""

    @property
    def wants_partial(self) -> bool:
        return self.action == ACTION_EXTEND and self.partial_volume > Decimal("0")

    def extension_levels(self, partial_executed: bool) -> tuple[Decimal, Decimal, str]:
        if self.action != ACTION_EXTEND or self.new_sl is None or self.new_tp is None:
            raise LifecycleContractError("Decision is not an extension.")
        if (
            partial_executed
            and self.wants_partial
            and self.post_partial_sl is not None
            and self.post_partial_tp is not None
        ):
            return self.post_partial_sl, self.post_partial_tp, self.post_partial_note
        return self.new_sl, self.new_tp, self.note


_NONE_DECISION = NearTpDecision(action=ACTION_NONE)


def decide_near_tp_action(
    *,
    side: Any,
    entry: Decimal,
    current_sl: Decimal,
    current_tp: Decimal,
    current_price: Decimal,
    frame_15m: Any,
    extension_count: int,
    initial_risk: Decimal | None,
    opposing_levels: Sequence[float],
    partial_done: bool,
    defensive_locked: bool,
    current_volume: Decimal,
    volume_spec_provider: VolumeSpecProvider,
    momentum_ext_fn: Callable[..., Any] = check_momentum_tp_extension,
    defensive_lock_fn: Callable[..., Any] = check_defensive_profit_lock,
) -> NearTpDecision:
    ext_ok, ext_sl, ext_tp, ext_note = momentum_ext_fn(
        side=side,
        entry=entry,
        current_sl=current_sl,
        current_tp=current_tp,
        current_price=current_price,
        frame_15m=frame_15m,
        extension_count=extension_count,
        initial_risk=initial_risk,
        opposing_levels=opposing_levels,
        partial_closed=bool(partial_done and extension_count == 0),
    )
    if ext_ok and ext_sl is not None and ext_tp is not None:
        part_vol = Decimal("0")
        rem_vol = current_volume
        post_sl: Decimal | None = None
        post_tp: Decimal | None = None
        post_note = ""
        if extension_count == 0 and not partial_done:
            vol_min, vol_step = volume_spec_provider()
            part_vol, rem_vol = compute_partial_close_volume(current_volume, vol_min, vol_step)
            if part_vol > Decimal("0"):
                re_ok, re_sl, re_tp, re_note = momentum_ext_fn(
                    side=side,
                    entry=entry,
                    current_sl=current_sl,
                    current_tp=current_tp,
                    current_price=current_price,
                    frame_15m=frame_15m,
                    extension_count=extension_count,
                    initial_risk=initial_risk,
                    opposing_levels=opposing_levels,
                    partial_closed=True,
                )
                if re_ok and re_sl is not None and re_tp is not None:
                    post_sl, post_tp, post_note = re_sl, re_tp, re_note
        return NearTpDecision(
            action=ACTION_EXTEND,
            new_sl=ext_sl,
            new_tp=ext_tp,
            note=ext_note,
            partial_volume=part_vol,
            remaining_volume=rem_vol,
            post_partial_sl=post_sl,
            post_partial_tp=post_tp,
            post_partial_note=post_note,
        )
    if extension_count == 0 and not defensive_locked:
        def_ok, def_sl, def_note = defensive_lock_fn(
            side=side,
            entry=entry,
            current_sl=current_sl,
            current_tp=current_tp,
            current_price=current_price,
            frame_15m=frame_15m,
        )
        if def_ok and def_sl is not None:
            return NearTpDecision(action=ACTION_DEFENSIVE_LOCK, new_sl=def_sl, note=def_note)
    return _NONE_DECISION


def is_sl_not_widened(side: Any, old_sl: Decimal | float, new_sl: Decimal | float) -> bool:
    if isinstance(old_sl, bool) or isinstance(new_sl, bool):
        return False
    try:
        new_f = float(new_sl)
        old_f = float(old_sl)
    except (TypeError, ValueError):
        return False
    if not (math.isfinite(new_f) and math.isfinite(old_f)) or new_f <= 0.0:
        return False
    if old_f <= 0.0:
        return True
    side_raw = getattr(side, "value", side)
    side_norm = str(side_raw or "").strip().lower()
    if side_norm == "buy":
        return new_f >= old_f
    if side_norm == "sell":
        return new_f <= old_f
    return False


def validate_event_sequence(events: Sequence[str]) -> None:
    if not events:
        raise LifecycleContractError("Empty lifecycle event sequence.")
    unknown = [e for e in events if e not in KNOWN_EVENTS]
    if unknown:
        raise LifecycleContractError(f"Unknown lifecycle events: {unknown}")
    terminals = [i for i, e in enumerate(events) if e in TERMINAL_EVENTS]
    if len(terminals) != 1:
        raise LifecycleContractError(f"Expected exactly one terminal event, got {len(terminals)}.")
    if terminals[0] != len(events) - 1:
        raise LifecycleContractError("Terminal event must be the last event.")
    if events[0] != EVENT_ENTRY:
        raise LifecycleContractError("Sequence must start with ENTRY.")
    if events.count(EVENT_ENTRY) != 1:
        raise LifecycleContractError("ENTRY must appear exactly once.")
    if events.count(EVENT_PARTIAL_CLOSE) > 1:
        raise LifecycleContractError("PARTIAL_CLOSE must appear at most once.")
    if events.count(EVENT_DEFENSIVE_LOCK) > 1:
        raise LifecycleContractError("DEFENSIVE_LOCK must appear at most once.")
    if events.count(EVENT_BE_ARMED) > 1:
        raise LifecycleContractError("BE_ARMED must appear at most once.")
    if events.count(EVENT_PRE_NEWS_BE) > 1:
        raise LifecycleContractError("PRE_NEWS_BE must appear at most once.")
    if EVENT_BE_ARMED in events and EVENT_PRE_NEWS_BE in events:
        raise LifecycleContractError("BE_ARMED and PRE_NEWS_BE are mutually exclusive.")
    if events.count(EVENT_TP_EXTEND) > MAX_TP_EXTENSIONS:
        raise LifecycleContractError("TP_EXTEND exceeds maximum extensions.")
    if EVENT_DEFENSIVE_LOCK in events and EVENT_TP_EXTEND in events:
        if events.index(EVENT_DEFENSIVE_LOCK) > events.index(EVENT_TP_EXTEND):
            raise LifecycleContractError("DEFENSIVE_LOCK is not allowed after TP_EXTEND.")
    if EVENT_PARTIAL_CLOSE in events:
        p_idx = events.index(EVENT_PARTIAL_CLOSE)
        if EVENT_TP_EXTEND not in events or events.index(EVENT_TP_EXTEND) < p_idx:
            raise LifecycleContractError("PARTIAL_CLOSE must be followed by its TP_EXTEND.")
        if events[:p_idx].count(EVENT_TP_EXTEND) > 0:
            raise LifecycleContractError("PARTIAL_CLOSE is only allowed on the first extension.")

from __future__ import annotations

from decimal import Decimal, DecimalException

from . import paper_trading
from .paper_trading import PaperTradingError, Side, SymbolSpec


def size_volume_for_risk(
    side: Side,
    entry: Decimal,
    stop_loss: Decimal,
    equity: Decimal,
    risk_fraction: Decimal,
    spec: SymbolSpec,
    profit_to_usd: Decimal,
) -> Decimal:
    paper_trading._validate_side(side)
    paper_trading._validate_symbol_spec(spec)
    paper_trading._validate_positive_finite(entry, "Entry price")
    paper_trading._validate_positive_finite(stop_loss, "Stop Loss")
    paper_trading._validate_positive_finite(equity, "Equity")
    paper_trading._validate_positive_finite(risk_fraction, "Risk fraction")
    paper_trading._validate_positive_finite(profit_to_usd, "Profit currency conversion rate")

    try:
        paper_trading._validate_price(entry, spec, "Entry price")
        paper_trading._validate_price(stop_loss, spec, "Stop Loss")
        if (side == "buy" and stop_loss >= entry) or (side == "sell" and stop_loss <= entry):
            raise PaperTradingError("Stop Loss must be on the protective side of entry.")

        risk_budget = equity * risk_fraction
        loss_per_lot = abs(entry - stop_loss) * spec.contract_size * profit_to_usd
        volume_limit = risk_budget / loss_per_lot
        if volume_limit < spec.volume_min:
            raise PaperTradingError("Risk budget cannot support the symbol's minimum volume.")

        capped_volume = min(volume_limit, spec.volume_max)
        volume = spec.volume_min + (
            (capped_volume - spec.volume_min) // spec.volume_step
        ) * spec.volume_step
        return volume
    except DecimalException as exc:
        raise PaperTradingError("Risk sizing calculation is invalid.") from exc


def daily_loss_reached(
    start_equity: Decimal,
    current_equity: Decimal,
    limit_fraction: Decimal = Decimal("0.02"),
) -> bool:
    paper_trading._validate_positive_finite(start_equity, "Starting equity")
    paper_trading._validate_positive_finite(
        current_equity, "Current equity", allow_zero=True,
    )
    paper_trading._validate_positive_finite(
        limit_fraction, "Daily loss limit", allow_zero=True,
    )
    try:
        return start_equity - current_equity >= start_equity * limit_fraction
    except DecimalException as exc:
        raise PaperTradingError("Daily loss calculation is invalid.") from exc

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Literal


Side = Literal["buy", "sell"]
ExitReason = Literal["manual", "stop_loss", "take_profit"]

PAPER_LEVERAGE = Decimal("200")

TRADE_CALC_MODE_FOREX = 0
TRADE_CALC_MODE_CFD = 2
TRADE_CALC_MODE_CFDINDEX = 3
TRADE_CALC_MODE_CFDLEVERAGE = 4
TRADE_CALC_MODE_FOREX_NO_LEVERAGE = 10
SUPPORTED_TRADE_CALC_MODES = frozenset(
    {
        TRADE_CALC_MODE_FOREX,
        TRADE_CALC_MODE_CFD,
        TRADE_CALC_MODE_CFDINDEX,
        TRADE_CALC_MODE_CFDLEVERAGE,
        TRADE_CALC_MODE_FOREX_NO_LEVERAGE,
    }
)


class PaperTradingError(ValueError):
    pass


@dataclass(frozen=True)
class Quote:
    symbol: str
    time_msc: int
    bid: Decimal
    ask: Decimal
    cursor: str


@dataclass(frozen=True)
class SymbolSpec:
    symbol: str
    digits: int
    tick_size: Decimal
    volume_min: Decimal
    volume_max: Decimal
    volume_step: Decimal
    contract_size: Decimal
    currency_base: str
    currency_profit: str
    currency_margin: str
    trade_calc_mode: int


@dataclass(frozen=True)
class PaperAccount:
    balance: Decimal
    leverage: Decimal
    currency: str = "USD"


@dataclass(frozen=True)
class PaperAccountSummary:
    balance: Decimal
    equity: Decimal
    margin_used: Decimal
    margin_available: Decimal
    leverage: Decimal


@dataclass(frozen=True)
class PaperPosition:
    position_id: str
    symbol: str
    side: Side
    volume: Decimal
    entry_price: Decimal
    stop_loss: Decimal
    take_profit: Decimal
    opened_at_msc: int
    margin_used: Decimal


@dataclass(frozen=True)
class PaperTrade:
    position: PaperPosition
    exit_price: Decimal
    closed_at_msc: int
    reason: ExitReason
    realized_pnl: Decimal
    pnl_currency: str | None = field(default=None, compare=False)


def entry_price(side: Side, quote: Quote) -> Decimal:
    _validate_quote(quote)
    _validate_side(side)
    return quote.ask if side == "buy" else quote.bid


def validate_open_order(
    side: Side,
    volume: Decimal,
    stop_loss: Decimal,
    take_profit: Decimal,
    quote: Quote,
    spec: SymbolSpec,
    margin_available: Decimal,
    margin_to_usd: Decimal,
    leverage: Decimal = PAPER_LEVERAGE,
) -> None:
    _validate_side(side)
    _validate_quote(quote)
    _validate_symbol_quote(quote, spec)
    _validate_symbol_spec(spec)
    _validate_volume(volume, spec)
    _validate_price(stop_loss, spec, "Stop Loss")
    _validate_price(take_profit, spec, "Take Profit")

    executable_entry = entry_price(side, quote)
    if side == "buy":
        valid_protection = stop_loss < executable_entry < take_profit
    else:
        valid_protection = take_profit < executable_entry < stop_loss
    if not valid_protection:
        raise PaperTradingError("Stop Loss and Take Profit must be on the protective sides of entry.")

    _validate_positive_finite(margin_available, "Available margin", allow_zero=True)
    required = required_margin(
        spec, executable_entry, volume, leverage, margin_to_usd,
    )
    if required > margin_available:
        raise PaperTradingError("Insufficient virtual margin for this position.")


def required_margin(
    spec: SymbolSpec,
    price: Decimal,
    volume: Decimal,
    leverage: Decimal,
    margin_to_usd: Decimal,
) -> Decimal:
    _validate_symbol_spec(spec)
    _validate_positive_finite(price, "Price")
    _validate_positive_finite(volume, "Volume")
    _validate_positive_finite(leverage, "Leverage")
    _validate_positive_finite(margin_to_usd, "Margin currency conversion rate")

    if spec.currency_margin == spec.currency_base:
        margin_native = volume * spec.contract_size
    elif spec.currency_margin == spec.currency_profit:
        margin_native = volume * spec.contract_size * price
    else:
        raise PaperTradingError(
            f"Unsupported margin currency {spec.currency_margin!r} for {spec.symbol}."
        )
    return margin_native * margin_to_usd / leverage


def unrealized_pnl(
    position: PaperPosition,
    quote: Quote,
    spec: SymbolSpec,
    profit_to_usd: Decimal,
) -> Decimal:
    _validate_position(position)
    _validate_quote(quote)
    _validate_symbol_quote(quote, spec)
    _validate_symbol_position(position, spec)
    _validate_symbol_spec(spec)
    _validate_positive_finite(profit_to_usd, "Profit currency conversion rate")

    close_price = quote.bid if position.side == "buy" else quote.ask
    price_delta = close_price - position.entry_price
    if position.side == "sell":
        price_delta = -price_delta
    return price_delta * spec.contract_size * position.volume * profit_to_usd


def protective_exit(position: PaperPosition, quote: Quote) -> tuple[Decimal, ExitReason] | None:
    _validate_position(position)
    _validate_quote(quote)
    if quote.symbol != position.symbol:
        raise PaperTradingError("Quote symbol does not match the open position.")

    close_price = quote.bid if position.side == "buy" else quote.ask
    if position.side == "buy":
        if close_price <= position.stop_loss:
            return close_price, "stop_loss"
        if close_price >= position.take_profit:
            return close_price, "take_profit"
    else:
        if close_price >= position.stop_loss:
            return close_price, "stop_loss"
        if close_price <= position.take_profit:
            return close_price, "take_profit"
    return None


def _validate_side(side: str) -> None:
    if side not in ("buy", "sell"):
        raise PaperTradingError(f"Unsupported position side: {side!r}.")


def _validate_quote(quote: Quote) -> None:
    if not quote.symbol or not quote.cursor:
        raise PaperTradingError("Quote must include a symbol and raw-tick cursor.")
    if isinstance(quote.time_msc, bool) or not isinstance(quote.time_msc, int) or quote.time_msc < 0:
        raise PaperTradingError("Quote timestamp must be a non-negative millisecond value.")
    _validate_positive_finite(quote.bid, "Bid")
    _validate_positive_finite(quote.ask, "Ask")
    if quote.bid > quote.ask:
        raise PaperTradingError("Bid must not exceed Ask.")


def _validate_symbol_spec(spec: SymbolSpec) -> None:
    if spec.trade_calc_mode not in SUPPORTED_TRADE_CALC_MODES:
        raise PaperTradingError(
            f"Unsupported MT5 calculation mode {spec.trade_calc_mode} for {spec.symbol}."
        )
    if not spec.symbol or not spec.currency_base or not spec.currency_profit or not spec.currency_margin:
        raise PaperTradingError("Symbol metadata is incomplete.")
    if spec.digits < 0:
        raise PaperTradingError("Symbol digits must be non-negative.")
    _validate_positive_finite(spec.tick_size, "Tick size")
    _validate_positive_finite(spec.volume_min, "Minimum volume")
    _validate_positive_finite(spec.volume_max, "Maximum volume")
    _validate_positive_finite(spec.volume_step, "Volume step")
    _validate_positive_finite(spec.contract_size, "Contract size")
    if spec.volume_min > spec.volume_max:
        raise PaperTradingError("Symbol minimum volume exceeds its maximum volume.")


def _validate_symbol_quote(quote: Quote, spec: SymbolSpec) -> None:
    if quote.symbol != spec.symbol:
        raise PaperTradingError("Quote symbol does not match symbol metadata.")


def _validate_symbol_position(position: PaperPosition, spec: SymbolSpec) -> None:
    if position.symbol != spec.symbol:
        raise PaperTradingError("Position symbol does not match symbol metadata.")


def _validate_position(position: PaperPosition) -> None:
    _validate_side(position.side)
    if not position.position_id or not position.symbol:
        raise PaperTradingError("Position must include an ID and symbol.")
    _validate_positive_finite(position.volume, "Position volume")
    _validate_positive_finite(position.entry_price, "Position entry price")
    _validate_positive_finite(position.stop_loss, "Position Stop Loss")
    _validate_positive_finite(position.take_profit, "Position Take Profit")


def _validate_volume(volume: Decimal, spec: SymbolSpec) -> None:
    _validate_positive_finite(volume, "Volume")
    if volume < spec.volume_min or volume > spec.volume_max:
        raise PaperTradingError("Volume is outside the symbol's allowed range.")
    if (volume - spec.volume_min) % spec.volume_step != 0:
        raise PaperTradingError("Volume does not match the symbol's volume step.")


def _validate_price(price: Decimal, spec: SymbolSpec, label: str) -> None:
    _validate_positive_finite(price, label)
    decimal_quantum = Decimal(1).scaleb(-spec.digits)
    if price.quantize(decimal_quantum) != price or price % spec.tick_size != 0:
        raise PaperTradingError(f"{label} must match the symbol's digits and tick size.")


def _validate_positive_finite(value: Decimal, label: str, allow_zero: bool = False) -> None:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise PaperTradingError(f"{label} must be a finite decimal value.")
    if value < 0 or (value == 0 and not allow_zero):
        qualifier = "non-negative" if allow_zero else "positive"
        raise PaperTradingError(f"{label} must be {qualifier}.")

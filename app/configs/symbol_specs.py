from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any, Dict

CENT_ACCOUNT_CURRENCIES: frozenset[str] = frozenset({"USC", "CENT", "CENTS", "EUC"})

CENT_SYMBOL_SPECS: Dict[str, Dict[str, Any]] = {
    "BTCUSDc": {
        "name": "BTCUSDc",
        "external_symbol": "BTCUSDT",
        "digits": 2,
        "trade_tick_size": Decimal("0.01"),
        "volume_min": Decimal("0.01"),
        "volume_max": Decimal("100.0"),
        "volume_step": Decimal("0.01"),
        "trade_contract_size": Decimal("0.01"),
        "currency_base": "BTC",
        "currency_profit": "USD",
        "currency_margin": "USD",
        "trade_calc_mode": 0,
    },
    "ETHUSDc": {
        "name": "ETHUSDc",
        "external_symbol": "ETHUSDT",
        "digits": 2,
        "trade_tick_size": Decimal("0.01"),
        "volume_min": Decimal("0.01"),
        "volume_max": Decimal("100.0"),
        "volume_step": Decimal("0.01"),
        "trade_contract_size": Decimal("0.01"),
        "currency_base": "ETH",
        "currency_profit": "USD",
        "currency_margin": "USD",
        "trade_calc_mode": 0,
    },
    "XAUUSDc": {
        "name": "XAUUSDc",
        "external_symbol": "PAXGUSDT",
        "digits": 2,
        "trade_tick_size": Decimal("0.01"),
        "volume_min": Decimal("0.01"),
        "volume_max": Decimal("100.0"),
        "volume_step": Decimal("0.01"),
        "trade_contract_size": Decimal("1.0"),
        "currency_base": "XAU",
        "currency_profit": "USD",
        "currency_margin": "USD",
        "trade_calc_mode": 0,
    },
    "EURUSDc": {
        "name": "EURUSDc",
        "external_symbol": "EURUSDT",
        "digits": 5,
        "trade_tick_size": Decimal("0.00001"),
        "volume_min": Decimal("0.01"),
        "volume_max": Decimal("100.0"),
        "volume_step": Decimal("0.01"),
        "trade_contract_size": Decimal("1000.0"),
        "currency_base": "EUR",
        "currency_profit": "USD",
        "currency_margin": "EUR",
        "trade_calc_mode": 0,
    },
    "GBPUSDc": {
        "name": "GBPUSDc",
        "external_symbol": "GBPUSDT",
        "digits": 5,
        "trade_tick_size": Decimal("0.00001"),
        "volume_min": Decimal("0.01"),
        "volume_max": Decimal("100.0"),
        "volume_step": Decimal("0.01"),
        "trade_contract_size": Decimal("1000.0"),
        "currency_base": "GBP",
        "currency_profit": "USD",
        "currency_margin": "GBP",
        "trade_calc_mode": 0,
    },
    "EURJPYc": {
        "name": "EURJPYc",
        "external_symbol": "EURJPY",
        "digits": 3,
        "trade_tick_size": Decimal("0.001"),
        "volume_min": Decimal("0.01"),
        "volume_max": Decimal("100.0"),
        "volume_step": Decimal("0.01"),
        "trade_contract_size": Decimal("1000.0"),
        "currency_base": "EUR",
        "currency_profit": "JPY",
        "currency_margin": "EUR",
        "trade_calc_mode": 0,
    },
    "USDJPYc": {
        "name": "USDJPYc",
        "external_symbol": "USDJPY",
        "digits": 3,
        "trade_tick_size": Decimal("0.001"),
        "volume_min": Decimal("0.01"),
        "volume_max": Decimal("100.0"),
        "volume_step": Decimal("0.01"),
        "trade_contract_size": Decimal("1000.0"),
        "currency_base": "USD",
        "currency_profit": "JPY",
        "currency_margin": "USD",
        "trade_calc_mode": 0,
    },
    "USTECc": {
        "name": "USTECc",
        "external_symbol": "USTEC",
        "digits": 2,
        "trade_tick_size": Decimal("0.01"),
        "volume_min": Decimal("0.05"),
        "volume_max": Decimal("500.0"),
        "volume_step": Decimal("0.01"),
        "trade_contract_size": Decimal("0.01"),
        "currency_base": "USTEC",
        "currency_profit": "USD",
        "currency_margin": "USD",
        "trade_calc_mode": 4,
    },
    "USOILc": {
        "name": "USOILc",
        "external_symbol": "USOIL",
        "digits": 3,
        "trade_tick_size": Decimal("0.001"),
        "volume_min": Decimal("0.01"),
        "volume_max": Decimal("100.0"),
        "volume_step": Decimal("0.01"),
        "trade_contract_size": Decimal("10.0"),
        "currency_base": "USOIL",
        "currency_profit": "USD",
        "currency_margin": "USD",
        "trade_calc_mode": 4,
    },
}

SYMBOL_CANONICAL_MAP: Dict[str, str] = {
    "btcusdc": "BTCUSDc",
    "btcusd": "BTCUSDc",
    "btcusdt": "BTCUSDc",
    "btc": "BTCUSDc",
    "ethusdc": "ETHUSDc",
    "ethusd": "ETHUSDc",
    "ethusdt": "ETHUSDc",
    "eth": "ETHUSDc",
    "xauusdc": "XAUUSDc",
    "xauusd": "XAUUSDc",
    "paxgusdt": "XAUUSDc",
    "paxg": "XAUUSDc",
    "gold": "XAUUSDc",
    "eurusdc": "EURUSDc",
    "eurusd": "EURUSDc",
    "eur": "EURUSDc",
    "gbpusdc": "GBPUSDc",
    "gbpusd": "GBPUSDc",
    "gu": "GBPUSDc",
    "eurjpyc": "EURJPYc",
    "eurjpy": "EURJPYc",
    "usdjpyc": "USDJPYc",
    "usdjpy": "USDJPYc",
    "uj": "USDJPYc",
    "ustecc": "USTECc",
    "ustec": "USTECc",
    "nas100": "USTECc",
    "usoilc": "USOILc",
    "usoil": "USOILc",
    "wti": "USOILc",
}


def resolve_canonical_symbol(symbol: str) -> str:
    raw = str(symbol or "").strip()
    cleaned = raw.casefold()
    if cleaned in SYMBOL_CANONICAL_MAP:
        return SYMBOL_CANONICAL_MAP[cleaned]
    for key, spec in CENT_SYMBOL_SPECS.items():
        if key.casefold() == cleaned or spec["external_symbol"].casefold() == cleaned:
            return key
    return raw


def get_external_symbol(canonical_symbol: str) -> str:
    canonical = resolve_canonical_symbol(canonical_symbol)
    spec = CENT_SYMBOL_SPECS.get(canonical)
    if spec:
        return spec["external_symbol"]
    return canonical


def _safe_dec(value: Any) -> Decimal:
    if value is None or isinstance(value, bool):
        return Decimal("0")
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value))
        return dec if dec.is_finite() else Decimal("0")
    except (InvalidOperation, ValueError, TypeError):
        return Decimal("0")


def normalize_closed_trade_pnl(
    realized_pnl: Any,
    *,
    pnl_currency: str | None = None,
    symbol: str = "",
    entry_price: Any = None,
    exit_price: Any = None,
    volume: Any = None,
    is_isolated_paper: bool = False,
    account_currency_hint: str | None = None,
) -> tuple[Decimal, Decimal, str]:
    raw = _safe_dec(realized_pnl)
    ccy = str(pnl_currency or "").strip().upper()
    if ccy in CENT_ACCOUNT_CURRENCIES:
        return (raw / Decimal("100"), raw, "USC")
    if ccy == "USD":
        return (raw, raw * Decimal("100"), "USD")
    if not is_isolated_paper or raw == Decimal("0"):
        return (raw, raw * Decimal("100"), "USD")

    canonical = resolve_canonical_symbol(str(symbol or ""))
    spec = CENT_SYMBOL_SPECS.get(canonical)
    if spec is None:
        sym_up = str(symbol or "").strip().upper()
        if any(k in sym_up for k in ("BTC", "ETH", "USTEC", "NAS100")):
            c_size, prof_ccy = Decimal("0.01"), "USD"
        elif "XAU" in sym_up or "GOLD" in sym_up:
            c_size, prof_ccy = Decimal("1.0"), "USD"
        elif "OIL" in sym_up or "WTI" in sym_up:
            c_size, prof_ccy = Decimal("10.0"), "USD"
        elif "JPY" in sym_up:
            c_size, prof_ccy = Decimal("1000.0"), "JPY"
        else:
            c_size, prof_ccy = Decimal("1000.0"), "USD"
    else:
        c_size = Decimal(str(spec["trade_contract_size"]))
        prof_ccy = str(spec["currency_profit"]).strip().upper()

    hint = str(account_currency_hint or "").strip().upper()
    ent = _safe_dec(entry_price)
    ex = _safe_dec(exit_price)
    vol = _safe_dec(volume)
    px_diff = abs(ex - ent)
    if ent > Decimal("0") and ex > Decimal("0") and vol > Decimal("0") and px_diff > Decimal("0"):
        theo_usd = px_diff * vol * c_size
        notional_usd = ent * vol * c_size
        if prof_ccy == "JPY":
            theo_usd = theo_usd / ex
            notional_usd = notional_usd / ex
        if theo_usd > Decimal("0"):
            if (abs(raw) / theo_usd) > Decimal("25"):
                return (raw / Decimal("100"), raw, "USC")
            if hint in CENT_ACCOUNT_CURRENCIES and notional_usd >= Decimal("2500"):
                return (raw / Decimal("100"), raw, "USC")
            return (raw, raw * Decimal("100"), "USD")

    if hint in CENT_ACCOUNT_CURRENCIES and abs(raw) >= Decimal("5"):
        return (raw / Decimal("100"), raw, "USC")
    return (raw, raw * Decimal("100"), "USD")

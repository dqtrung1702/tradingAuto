from __future__ import annotations

from decimal import Decimal
from typing import Any, Dict


# Cấu hình chuẩn hóa các cặp tiền Cent theo Phương án A:
# - Số dư lưu & tính theo USD
# - contract_size chia nhỏ 100 lần (Cent size):
#     BTCUSDc: 1 lot = 0.01 BTC
#     ETHUSDc: 1 lot = 0.01 ETH
#     XAUUSDc: 1 lot = 1.0 oz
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

# Mapping các biến thể tên gọi về chuẩn nội bộ của bot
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
    """Chuẩn hóa mọi biến thể symbol (kể cả Binance symbol) về tên Cent nội bộ."""
    cleaned = symbol.strip().casefold()
    if cleaned in SYMBOL_CANONICAL_MAP:
        return SYMBOL_CANONICAL_MAP[cleaned]
    for key, spec in CENT_SYMBOL_SPECS.items():
        if key.casefold() == cleaned or spec["external_symbol"].casefold() == cleaned:
            return key
    return symbol.strip()


def get_external_symbol(canonical_symbol: str) -> str:
    """Lấy symbol tương ứng trên sàn ngoài (Binance)."""
    canonical = resolve_canonical_symbol(canonical_symbol)
    spec = CENT_SYMBOL_SPECS.get(canonical)
    if spec:
        return spec["external_symbol"]
    return canonical

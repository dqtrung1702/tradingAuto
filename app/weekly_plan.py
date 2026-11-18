from __future__ import annotations

from typing import List, Tuple, Optional, Dict, Any

from . import weekly_plan_xau
from . import weekly_plan_btc

# ===========================================================================
# WEEKLY PLAN ROUTER: ĐIỀU HƯỚNG KẾ HOẠCH TUẦN CHO TỪNG SYMBOL (BTC & XAU)
# - Cập nhật kế hoạch vàng tại: app/weekly_plan_xau.py
# - Cập nhật kế hoạch Bitcoin tại: app/weekly_plan_btc.py
# ===========================================================================


def get_plan_module(symbol: Optional[str] = None):
    """Lấy module kế hoạch tuần tương ứng theo symbol.

    - Nếu symbol là BTC -> weekly_plan_btc
    - Mặc định (hoặc XAU/Gold) -> weekly_plan_xau
    """
    if symbol:
        sym_clean = str(symbol).strip().upper()
        if "BTC" in sym_clean:
            return weekly_plan_btc
    return weekly_plan_xau


def get_plan_zones(symbol: Optional[str] = None) -> Tuple[
    List[Tuple[float, float, str]],
    List[Tuple[float, float, str]],
    List[Tuple[float, float, str]],
]:
    """Trả về (BUY_ZONES, SELL_ZONES, AVOID_ZONES) cho symbol tương ứng."""
    mod = get_plan_module(symbol)
    return getattr(mod, "BUY_ZONES", []), getattr(mod, "SELL_ZONES", []), getattr(mod, "AVOID_ZONES", [])


def get_plan_keys_dict(symbol: Optional[str] = None) -> Dict[str, List[Tuple[float, str]]]:
    """Trả về dict PLAN_KEYS cho symbol tương ứng."""
    mod = get_plan_module(symbol)
    return getattr(mod, "PLAN_KEYS", {"sell": [], "buy": [], "avoid": []})


def get_plan_keys(symbol: Optional[str] = None) -> List[Dict[str, object]]:
    """Trả về payload key levels cho snapshot/UI theo symbol."""
    mod = get_plan_module(symbol)
    return mod.get_plan_keys()


def get_smc_context(price: Optional[float] = None, symbol: Optional[str] = None) -> Dict[str, object]:
    """Payload SMC cho snapshot/UI: dealing range, premium/discount, liquidity, kịch bản theo symbol."""
    mod = get_plan_module(symbol)
    return mod.get_smc_context(price)


def compute_smc_alerts(
    *,
    price: Optional[float],
    reaction_flags: Optional[Dict[str, bool]] = None,
    symbol: Optional[str] = None,
) -> List[str]:
    """Alert SMC: giá sát liquidity pool theo symbol."""
    mod = get_plan_module(symbol)
    return mod.compute_smc_alerts(price=price, reaction_flags=reaction_flags)


def compute_plan_alerts(
    *,
    price: Optional[float],
    reaction_flags: Optional[Dict[str, bool]] = None,
    symbol: Optional[str] = None,
) -> List[str]:
    """Alert kế hoạch giá tuần cho symbol."""
    mod = get_plan_module(symbol)
    return mod.compute_plan_alerts(price=price, reaction_flags=reaction_flags)


def compute_plan_alerts_all(symbol: Optional[str] = None) -> List[str]:
    """Trả về toàn bộ plan notes để hiển thị UI theo symbol."""
    mod = get_plan_module(symbol)
    return mod.compute_plan_alerts_all()


# ===========================================================================
# CÁC BIẾN & HẰNG SỐ MẶC ĐỊNH (Tương thích ngược cho các module gọi trực tiếp)
# ===========================================================================
SMC_RANGE_HIGH = weekly_plan_xau.SMC_RANGE_HIGH
SMC_RANGE_LOW = weekly_plan_xau.SMC_RANGE_LOW
SMC_HTF_BIAS = weekly_plan_xau.SMC_HTF_BIAS
SMC_EQUILIBRIUM = weekly_plan_xau.SMC_EQUILIBRIUM
SMC_EQ_BAND = weekly_plan_xau.SMC_EQ_BAND
SMC_OTE_SELL = weekly_plan_xau.SMC_OTE_SELL

BASE_SELL_ZONES = weekly_plan_xau.BASE_SELL_ZONES
BASE_BUY_ZONES = weekly_plan_xau.BASE_BUY_ZONES
BASE_AVOID_ZONES = weekly_plan_xau.BASE_AVOID_ZONES
PLAN_KEYS = weekly_plan_xau.PLAN_KEYS
SMC_LIQUIDITY = weekly_plan_xau.SMC_LIQUIDITY
SMC_SCENARIOS = weekly_plan_xau.SMC_SCENARIOS
PLAN_KEY_BUFFER = weekly_plan_xau.PLAN_KEY_BUFFER

BUY_ZONES = weekly_plan_xau.BUY_ZONES
SELL_ZONES = weekly_plan_xau.SELL_ZONES
AVOID_ZONES = weekly_plan_xau.AVOID_ZONES

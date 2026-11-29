from __future__ import annotations

import importlib
import logging
import os
from typing import List, Tuple, Optional, Dict, Any

from . import daily_plan_xau
from . import daily_plan_btc

logger = logging.getLogger(__name__)

# ===========================================================================
# DAILY PLAN ROUTER: ĐIỀU HƯỚNG KẾ HOẠCH NGÀY CHO TỪNG SYMBOL (BTC & XAU)
# - Cập nhật kế hoạch vàng tại: app/daily_plan_xau.py
# - Cập nhật kế hoạch Bitcoin tại: app/daily_plan_btc.py
# Tự động Hot-reload ngay khi phát hiện file trên đĩa có thay đổi (không cần restart app).
# ===========================================================================

_LAST_MTIME: Dict[str, float] = {}


def _check_and_reload(mod: Any) -> Any:
    file_path = getattr(mod, "__file__", None)
    if not file_path or not os.path.exists(file_path):
        return mod
    try:
        mtime = os.path.getmtime(file_path)
        last_mtime = _LAST_MTIME.get(file_path, 0.0)
        if mtime > last_mtime:
            _LAST_MTIME[file_path] = mtime
            if last_mtime > 0.0:  # Đã load trước đó và file vừa được sửa đổi
                reloaded = importlib.reload(mod)
                logger.info("Hot-reloaded kế hoạch %s (mtime: %s)", mod.__name__, mtime)
                return reloaded
    except Exception as exc:
        logger.warning("Lỗi hot-reload module %s: %s", getattr(mod, "__name__", "unknown"), exc)
    return mod


def get_plan_module(symbol: Optional[str] = None):
    """Lấy module kế hoạch ngày tương ứng theo symbol.
    Tự động hot-reload nếu file daily_plan_*.py trên đĩa vừa được cập nhật.
    - Nếu symbol là BTC -> daily_plan_btc
    - Mặc định (hoặc XAU/Gold) -> daily_plan_xau
    """
    if symbol:
        sym_clean = str(symbol).strip().upper()
        if "BTC" in sym_clean:
            return _check_and_reload(daily_plan_btc)
    return _check_and_reload(daily_plan_xau)


def _is_forex_symbol(symbol: Optional[str]) -> bool:
    if not symbol:
        return False
    s = str(symbol).strip().upper()
    return ("BTC" not in s) and ("XAU" not in s) and ("GOLD" not in s)


def get_plan_key_buffer(symbol: Optional[str] = None) -> float:
    """Khoảng đệm hợp lý theo đơn vị giá từng mã để cảnh báo khi tiệm cận mốc Plan."""
    s = str(symbol or "").strip().upper()
    if "BTC" in s:
        return 80.0
    if "XAU" in s or "GOLD" in s:
        return 1.5
    if "JPY" in s:
        return 0.06
    if any(c in s for c in ("EUR", "GBP", "AUD", "NZD", "CHF", "CAD")):
        return 0.0005
    return 1.0


def _load_dynamic_map_entry(symbol: Optional[str]) -> Dict[str, Any]:
    if not symbol:
        return {}
    try:
        from .liquidity_context import load_liquidity_map, _find_symbol_entry
        return _find_symbol_entry(load_liquidity_map(), str(symbol))
    except Exception:
        return {}


def get_plan_zones(symbol: Optional[str] = None) -> Tuple[
    List[Tuple[float, float, str]],
    List[Tuple[float, float, str]],
    List[Tuple[float, float, str]],
]:
    """Trả về (BUY_ZONES, SELL_ZONES, AVOID_ZONES) cho symbol tương ứng."""
    if _is_forex_symbol(symbol):
        entry = _load_dynamic_map_entry(symbol)
        avoid = [
            (float(az["lower"]), float(az["upper"]), str(az.get("reason", "Avoid zone")))
            for az in (entry.get("avoid_zones") or [])
            if isinstance(az, dict) and az.get("enabled", True) is not False and "lower" in az and "upper" in az
        ]
        return [], [], avoid
    mod = get_plan_module(symbol)
    return getattr(mod, "BUY_ZONES", []), getattr(mod, "SELL_ZONES", []), getattr(mod, "AVOID_ZONES", [])


def get_plan_keys_dict(symbol: Optional[str] = None) -> Dict[str, List[Tuple[float, str]]]:
    """Trả về dict PLAN_KEYS cho symbol tương ứng (Forex đọc từ `daily_liquidity_map.json` có lọc `enabled`)."""
    if _is_forex_symbol(symbol):
        entry = _load_dynamic_map_entry(symbol)
        out: Dict[str, List[Tuple[float, str]]] = {"sell": [], "buy": [], "avoid": []}
        for kl in (entry.get("key_levels") or []):
            if (
                isinstance(kl, dict)
                and kl.get("enabled", True) is not False
                and kl.get("side") in ("buy", "sell")
                and "price" in kl
            ):
                out[str(kl["side"])].append((float(kl["price"]), str(kl.get("label", kl.get("kind", "")))))
        return out
    mod = get_plan_module(symbol)
    return getattr(mod, "PLAN_KEYS", {"sell": [], "buy": [], "avoid": []})


def get_plan_keys(symbol: Optional[str] = None) -> List[Dict[str, object]]:
    """Trả về payload key levels cho snapshot/UI theo symbol."""
    if _is_forex_symbol(symbol):
        d = get_plan_keys_dict(symbol)
        return [
            {"level": lvl, "note": note, "kind": kind}
            for kind, items in d.items()
            for lvl, note in items
        ]
    mod = get_plan_module(symbol)
    return mod.get_plan_keys()


def get_smc_context(price: Optional[float] = None, symbol: Optional[str] = None) -> Dict[str, object]:
    """Payload SMC cho snapshot/UI: Forex lấy `dealing_range_4h` thực tế từ `daily_liquidity_map.json`."""
    if _is_forex_symbol(symbol):
        entry = _load_dynamic_map_entry(symbol)
        dr = entry.get("dealing_range_4h") if isinstance(entry, dict) else None
        if isinstance(dr, dict) and "high" in dr and "low" in dr:
            hi = float(dr["high"])
            lo = float(dr["low"])
            eq = float(dr.get("equilibrium", (hi + lo) / 2.0))
            zone_pos = "neutral"
            if price is not None and hi > lo:
                zone_pos = "premium" if float(price) >= eq else "discount"
            return {
                "range_high": hi,
                "range_low": lo,
                "equilibrium": eq,
                "position": zone_pos,
                "bias_4h": dr.get("bias_4h"),
                "bias_1h": dr.get("bias_1h"),
            }
        return {}
    mod = get_plan_module(symbol)
    return mod.get_smc_context(price)


def compute_smc_alerts(
    *,
    price: Optional[float],
    reaction_flags: Optional[Dict[str, bool]] = None,
    symbol: Optional[str] = None,
) -> List[str]:
    """Alert SMC: giá tiệm cận liquidity pool thực tế theo đúng biên độ từng symbol."""
    if _is_forex_symbol(symbol):
        if price is None:
            return []
        buf = get_plan_key_buffer(symbol)
        alerts: List[str] = []
        d = get_plan_keys_dict(symbol)
        for side_k, items in d.items():
            for lvl, note in items:
                if abs(float(price) - lvl) <= buf:
                    alerts.append(f"[{side_k.upper()}] Giá tiệm cận {note}")
        return alerts[:6]
    mod = get_plan_module(symbol)
    return mod.compute_smc_alerts(price=price, reaction_flags=reaction_flags)


def compute_plan_alerts(
    *,
    price: Optional[float],
    reaction_flags: Optional[Dict[str, bool]] = None,
    symbol: Optional[str] = None,
) -> List[str]:
    """Alert kế hoạch giá ngày cho symbol."""
    if _is_forex_symbol(symbol):
        return compute_smc_alerts(price=price, reaction_flags=reaction_flags, symbol=symbol)
    mod = get_plan_module(symbol)
    return mod.compute_plan_alerts(price=price, reaction_flags=reaction_flags)


def compute_plan_alerts_all(symbol: Optional[str] = None) -> List[str]:
    """Trả về toàn bộ plan notes để hiển thị UI theo symbol."""
    if _is_forex_symbol(symbol):
        d = get_plan_keys_dict(symbol)
        return [f"[{k.upper()}] {note}" for k, items in d.items() for _, note in items][:12]
    mod = get_plan_module(symbol)
    return mod.compute_plan_alerts_all()


# ===========================================================================
# CÁC BIẾN & HẰNG SỐ MẶC ĐỊNH (Tương thích ngược cho các module gọi trực tiếp)
# ===========================================================================
SMC_RANGE_HIGH = daily_plan_xau.SMC_RANGE_HIGH
SMC_RANGE_LOW = daily_plan_xau.SMC_RANGE_LOW
SMC_HTF_BIAS = daily_plan_xau.SMC_HTF_BIAS
SMC_EQUILIBRIUM = daily_plan_xau.SMC_EQUILIBRIUM
SMC_EQ_BAND = daily_plan_xau.SMC_EQ_BAND
SMC_OTE_SELL = daily_plan_xau.SMC_OTE_SELL

BASE_SELL_ZONES = daily_plan_xau.BASE_SELL_ZONES
BASE_BUY_ZONES = daily_plan_xau.BASE_BUY_ZONES
BASE_AVOID_ZONES = daily_plan_xau.BASE_AVOID_ZONES
PLAN_KEYS = daily_plan_xau.PLAN_KEYS
SMC_LIQUIDITY = daily_plan_xau.SMC_LIQUIDITY
SMC_SCENARIOS = daily_plan_xau.SMC_SCENARIOS
PLAN_KEY_BUFFER = daily_plan_xau.PLAN_KEY_BUFFER

BUY_ZONES = daily_plan_xau.BUY_ZONES
SELL_ZONES = daily_plan_xau.SELL_ZONES
AVOID_ZONES = daily_plan_xau.AVOID_ZONES

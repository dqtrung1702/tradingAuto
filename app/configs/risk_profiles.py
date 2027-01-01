
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import math

DAILY_LOSS_FRACTION: Decimal = Decimal("0.08")
TRADE_RISK_FRACTION: Decimal = Decimal("0.02")
THIN_LIQUIDITY_RISK_MULT: Decimal = Decimal("0.5")
MAX_SPREAD_TO_SL_RATIO: float = 0.15
MAX_SPREAD_BASELINE_MULT: float = 3.5
FLOW_DAILY_STOP_R: Decimal = Decimal("-3.0")
MAX_OPEN_PER_FLOW: int = 1
MAX_QUOTE_AGE_SECONDS: float = 15.0
QUOTE_FRESHNESS_RETRY_SECONDS: float = 20.0
SESSION_CHECKPOINT_HOURS_VN: tuple[int, ...] = (0, 7, 14, 19)

BE_TRIGGER_RR: float = 1.2


def get_be_trigger_rr_decimal() -> Decimal:
    return Decimal(str(BE_TRIGGER_RR))
EFFECTIVE_BUFFER_CAP_ATR: float = 0.6
MAX_SL_ATR_L1: float = 2.2
MAX_SL_ATR_L2: float = 1.8
MAX_SL_CHASE_ATR_L1: float = 4.2
MAX_SL_CHASE_ATR_L2: float = 2.8
THICK_ZONE_CE_THRESHOLD_ATR: float = 1.5
US_SESSION_HOURS_UTC: tuple[int, int] = (14, 21)
US_SESSION_MAX_SL_MULT: Decimal = Decimal("1.25")

REGIME_ATR_WINDOW_BARS_15M: int = 2400
REGIME_SCALE_DEADBAND: float = 0.10
REGIME_SCALE_MIN: float = 0.45
REGIME_SCALE_MAX: float = 3.00


@dataclass(frozen=True)
class SymbolRiskProfile:

    key: str
    abs_min_dist: float
    min_dist: float
    atr_floor_mult: float
    max_dist: float
    tp_floor: float
    tp_ceiling: float
    be_offset: float
    spread_cost: float = 0.0
    typical_spread: float = 0.0
    slippage_cost: float = 0.0
    ref_price: float = 0.0
    ref_atr_15m: float = 0.0
    min_sl_pct_floor: float = 0.0

    def to_float_dict(self) -> dict[str, float]:
        return {
            "abs_min_dist": self.abs_min_dist,
            "min_dist": self.min_dist,
            "atr_floor_mult": self.atr_floor_mult,
            "max_dist": self.max_dist,
            "tp_floor": self.tp_floor,
            "tp_ceiling": self.tp_ceiling,
            "be_offset": self.be_offset,
            "spread_cost": self.spread_cost,
            "typical_spread": self.typical_spread,
            "slippage_cost": self.slippage_cost,
            "ref_price": self.ref_price,
            "ref_atr_15m": self.ref_atr_15m,
            "min_sl_pct_floor": self.min_sl_pct_floor,
        }


SYMBOL_RISK_PROFILES: dict[str, SymbolRiskProfile] = {
    "BTCUSDc": SymbolRiskProfile(
        key="BTCUSDc",
        abs_min_dist=160.0,
        min_dist=280.0,
        atr_floor_mult=0.85,
        max_dist=800.0,
        tp_floor=450.0,
        tp_ceiling=1250.0,
        be_offset=25.0,
        spread_cost=6.40,
        typical_spread=10.0,
        slippage_cost=3.60,
        ref_price=47500.0,
        ref_atr_15m=280.0,
        min_sl_pct_floor=0.0028,
    ),
    "ETHUSDc": SymbolRiskProfile(
        key="ETHUSDc",
        abs_min_dist=10.0,
        min_dist=18.0,
        atr_floor_mult=0.85,
        max_dist=50.0,
        tp_floor=28.0,
        tp_ceiling=90.0,
        be_offset=1.8,
        spread_cost=0.45,
        slippage_cost=0.20,
        ref_price=2800.0,
        ref_atr_15m=22.0,
        min_sl_pct_floor=0.0028,
    ),
    "XAUUSDc": SymbolRiskProfile(
        key="XAUUSDc",
        abs_min_dist=3.5,
        min_dist=7.55,
        atr_floor_mult=0.75,
        max_dist=20.0,
        tp_floor=10.95,
        tp_ceiling=28.0,
        be_offset=0.60,
        spread_cost=0.20,
        typical_spread=0.24,
        slippage_cost=0.10,
        ref_price=3770.0,
        ref_atr_15m=8.90,
        min_sl_pct_floor=0.0009,
    ),
    "GBPUSDc": SymbolRiskProfile(
        key="GBPUSDc",
        abs_min_dist=0.00075,
        min_dist=0.00090,
        atr_floor_mult=0.80,
        max_dist=0.00185,
        tp_floor=0.00125,
        tp_ceiling=0.00300,
        be_offset=0.00020,
        spread_cost=0.00010,
        typical_spread=0.00010,
        slippage_cost=0.00003,
        ref_price=1.3000,
        ref_atr_15m=0.00063,
        min_sl_pct_floor=0.00050,
    ),
    "EURUSDc": SymbolRiskProfile(
        key="EURUSDc",
        abs_min_dist=0.00075,
        min_dist=0.00075,
        atr_floor_mult=0.80,
        max_dist=0.00150,
        tp_floor=0.00109,
        tp_ceiling=0.00260,
        be_offset=0.00020,
        spread_cost=0.00008,
        typical_spread=0.00010,
        slippage_cost=0.00002,
        ref_price=1.0850,
        ref_atr_15m=0.00051,
        min_sl_pct_floor=0.00055,
    ),
    "USDJPYc": SymbolRiskProfile(
        key="USDJPYc",
        abs_min_dist=0.065,
        min_dist=0.068,
        atr_floor_mult=0.80,
        max_dist=0.200,
        tp_floor=0.099,
        tp_ceiling=0.340,
        be_offset=0.025,
        spread_cost=0.010,
        typical_spread=0.010,
        slippage_cost=0.003,
        ref_price=160.60,
        ref_atr_15m=0.081,
        min_sl_pct_floor=0.00040,
    ),
    "EURJPYc": SymbolRiskProfile(
        key="EURJPYc",
        abs_min_dist=0.065,
        min_dist=0.150,
        atr_floor_mult=0.80,
        max_dist=0.450,
        tp_floor=0.220,
        tp_ceiling=0.900,
        be_offset=0.025,
        spread_cost=0.015,
        slippage_cost=0.004,
        ref_price=174.00,
        ref_atr_15m=0.110,
        min_sl_pct_floor=0.00040,
    ),
    "USTECc": SymbolRiskProfile(
        key="USTECc",
        abs_min_dist=25.0,
        min_dist=35.0,
        atr_floor_mult=0.85,
        max_dist=130.0,
        tp_floor=55.0,
        tp_ceiling=240.0,
        be_offset=3.0,
        spread_cost=1.12,
        typical_spread=1.12,
        slippage_cost=0.50,
        ref_price=26680.0,
        ref_atr_15m=71.70,
        min_sl_pct_floor=0.00080,
    ),
    "USOILc": SymbolRiskProfile(
        key="USOILc",
        abs_min_dist=0.16,
        min_dist=0.24,
        atr_floor_mult=0.85,
        max_dist=0.85,
        tp_floor=0.38,
        tp_ceiling=1.50,
        be_offset=0.035,
        spread_cost=0.014,
        typical_spread=0.014,
        slippage_cost=0.006,
        ref_price=81.80,
        ref_atr_15m=0.325,
        min_sl_pct_floor=0.00180,
    ),
}

DEFAULT_FX_RISK_PROFILE = SymbolRiskProfile(
    key="FX_MAJOR_DEFAULT",
    abs_min_dist=0.00075,
    min_dist=0.00090,
    atr_floor_mult=0.80,
    max_dist=0.00250,
    tp_floor=0.00120,
    tp_ceiling=0.00550,
    be_offset=0.00020,
    spread_cost=0.00010,
    slippage_cost=0.00003,
)


def get_risk_profile(symbol: str) -> SymbolRiskProfile:
    s = (symbol or "").strip().upper()
    for code, prof in SYMBOL_RISK_PROFILES.items():
        if code.upper() == s:
            return prof
    if "BTC" in s:
        return SYMBOL_RISK_PROFILES["BTCUSDc"]
    if "ETH" in s:
        return SYMBOL_RISK_PROFILES["ETHUSDc"]
    if "XAU" in s or "GOLD" in s:
        return SYMBOL_RISK_PROFILES["XAUUSDc"]
    if "GBPUSD" in s:
        return SYMBOL_RISK_PROFILES["GBPUSDc"]
    if "EURUSD" in s:
        return SYMBOL_RISK_PROFILES["EURUSDc"]
    if "USTEC" in s or "NAS100" in s:
        return SYMBOL_RISK_PROFILES["USTECc"]
    if "USOIL" in s or "WTI" in s:
        return SYMBOL_RISK_PROFILES["USOILc"]
    if "JPY" in s:
        return SYMBOL_RISK_PROFILES["USDJPYc"]
    return DEFAULT_FX_RISK_PROFILE


def compute_regime_scale_factor(
    symbol: str,
    *,
    regime_atr_15m: float | None = None,
    current_price: float | None = None,
) -> float:
    rprof = get_risk_profile(symbol)
    atr_ratio: float | None = None
    if (
        regime_atr_15m is not None
        and math.isfinite(float(regime_atr_15m))
        and float(regime_atr_15m) > 0
        and rprof.ref_atr_15m > 0
    ):
        atr_ratio = float(regime_atr_15m) / float(rprof.ref_atr_15m)

    px_ratio: float | None = None
    if (
        current_price is not None
        and math.isfinite(float(current_price))
        and float(current_price) > 0
        and rprof.ref_price > 0
    ):
        px_ratio = float(current_price) / float(rprof.ref_price)

    if atr_ratio is None and px_ratio is None:
        return 1.0

    if atr_ratio is not None:
        if px_ratio is not None and px_ratio > 1.0:
            raw_ratio = max(atr_ratio, 0.75 * px_ratio)
        else:
            raw_ratio = atr_ratio
    else:
        return 1.0

    if abs(raw_ratio - 1.0) <= REGIME_SCALE_DEADBAND:
        return 1.0
    return round(min(REGIME_SCALE_MAX, max(REGIME_SCALE_MIN, raw_ratio)), 4)


def resolve_dynamic_sl_tp_bounds(
    symbol: str,
    *,
    sl_min_override: float | None = None,
    sl_max_override: float | None = None,
    tp_floor_override: float | None = None,
    tp_ceiling_override: float | None = None,
    max_tf_scale: float = 1.0,
    tp_tf_scale: float = 1.0,
    regime_atr_15m: float | None = None,
    current_price: float | None = None,
) -> dict[str, float]:
    rprof = get_risk_profile(symbol)
    scale = compute_regime_scale_factor(
        symbol,
        regime_atr_15m=regime_atr_15m,
        current_price=current_price,
    )
    pct_floor = (
        float(current_price) * float(rprof.min_sl_pct_floor)
        if (
            current_price is not None
            and math.isfinite(float(current_price))
            and float(current_price) > 0
            and rprof.min_sl_pct_floor > 0
        )
        else 0.0
    )
    eff_max_tf_scale = float(max_tf_scale) if (math.isfinite(float(max_tf_scale)) and float(max_tf_scale) > 0) else 1.0
    eff_tp_tf_scale = float(tp_tf_scale) if (math.isfinite(float(tp_tf_scale)) and float(tp_tf_scale) > 0) else 1.0
    abs_min_eff = max(float(rprof.abs_min_dist) * scale, pct_floor)
    base_min_eff = max(float(rprof.min_dist) * scale, abs_min_eff)
    sl_min_ov_eff = (
        max(float(sl_min_override) * scale, pct_floor)
        if (sl_min_override is not None and math.isfinite(float(sl_min_override)) and float(sl_min_override) > 0)
        else None
    )
    if sl_max_override is not None and math.isfinite(float(sl_max_override)) and float(sl_max_override) > 0:
        sl_max_eff = float(sl_max_override) * scale
    else:
        sl_max_eff = float(rprof.max_dist) * eff_max_tf_scale * scale
    eff_floor_ref = sl_min_ov_eff if sl_min_ov_eff is not None else abs_min_eff
    sl_max_eff = max(sl_max_eff, eff_floor_ref)

    if tp_floor_override is not None and math.isfinite(float(tp_floor_override)) and float(tp_floor_override) > 0:
        tp_floor_eff = float(tp_floor_override) * scale
    else:
        tp_floor_eff = float(rprof.tp_floor) * eff_tp_tf_scale * scale
    if tp_ceiling_override is not None and math.isfinite(float(tp_ceiling_override)) and float(tp_ceiling_override) > 0:
        tp_ceiling_eff = float(tp_ceiling_override) * scale
    else:
        tp_ceiling_eff = float(rprof.tp_ceiling) * eff_tp_tf_scale * scale
    tp_ceiling_eff = max(tp_ceiling_eff, tp_floor_eff)

    return {
        "regime_scale": scale,
        "abs_min_dist": abs_min_eff,
        "min_dist": base_min_eff,
        "sl_min_override": sl_min_ov_eff,
        "sl_max_dist": sl_max_eff,
        "tp_floor": tp_floor_eff,
        "tp_ceiling": tp_ceiling_eff,
        "be_offset": float(rprof.be_offset) * scale,
    }

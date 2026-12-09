"""Hồ sơ Quản trị Rủi ro, Sàn/Trần SL-TP & Hòa vốn Chuyên biệt Từng Mã (`SymbolRiskProfile`).

Nguồn chuẩn duy nhất (Single Source of Truth) cho:
  - `app/smc_auto.py::_stop_price` & tính toán TP
  - `app/live_trading.py::_compute_auto_swing_sl_tp` & `_be_offset_for_symbol`
  - `app/smc_risk.py` (Hòa vốn 1.2R, Giới hạn lỗ ngày 8%, Mốc phiên)
  - `scripts/tuning_common.py::asset_spec` & `sl_distance` (Bảo đảm 100% không bao giờ lệch giữa Live và Tuning)
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

# ============================================================================
# 1. THAM SỐ QUẢN TRỊ VỐN & VÒNG ĐỜI LỆNH CẤP DANH MỤC (PORTFOLIO RISK)
# ============================================================================
DAILY_LOSS_FRACTION: Decimal = Decimal("0.08")         # Ngắt mạch phiên khi sụt giảm 8% vốn mốc đầu phiên
TRADE_RISK_FRACTION: Decimal = Decimal("0.02")         # Tỷ lệ rủi ro cố định 2% equity mỗi lệnh (SSOT)
FLOW_DAILY_STOP_R: Decimal = Decimal("-3.0")           # Ngắt mạch ngày UTC riêng từng luồng trên XAU/BTC (SSOT)
MAX_OPEN_PER_FLOW: int = 1                             # Mỗi luồng chỉ được 1 lệnh mở; các luồng độc lập hoàn toàn, không có trần tổng danh mục
MAX_QUOTE_AGE_SECONDS: float = 15.0                    # Tuổi báo giá tối đa cho phép khớp lệnh (chống rớt lệnh đóng nến đa khung)
QUOTE_FRESHNESS_RETRY_SECONDS: float = 20.0            # Cửa sổ giữ tín hiệu chờ tick tươi kế tiếp khi vừa đóng nến
SESSION_CHECKPOINT_HOURS_VN: tuple[int, ...] = (0, 7, 14, 19)

BE_TRIGGER_RR: float = 1.2                             # Kéo SL về Hòa vốn (+be_offset) khi lãi nổi chạm +1.2R


def get_be_trigger_rr_decimal() -> Decimal:
    """Trả về ngưỡng Break-Even (R) kiểu Decimal đọc trực tiếp từ SSOT `BE_TRIGGER_RR`."""
    return Decimal(str(BE_TRIGGER_RR))
EFFECTIVE_BUFFER_CAP_ATR: float = 0.6                  # Trần đệm ATR tối đa cộng ngoài mỏm râu/vùng cản (0.6x ATR)
MAX_SL_ATR_L1: float = 2.2                             # Trần SL động tối đa theo ATR khung Trigger cho Luồng 1 & POI/EMA/Breakout
MAX_SL_ATR_L2: float = 1.8                             # Trần SL động tối đa theo ATR khung Trigger cho Luồng 2 & SFP Sweep
MAX_SL_CHASE_ATR_L1: float = 4.2                       # Lọc bỏ kèo mua/bán đuổi quá đà khi SL cấu trúc (sau neo CE) > 4.2x ATR_trig
MAX_SL_CHASE_ATR_L2: float = 2.8                       # Lọc bỏ kèo râu quét dị biệt khi SL cấu trúc > 2.8x ATR_trig (L2/SFP)
THICK_ZONE_CE_THRESHOLD_ATR: float = 1.5               # Vùng Zone dày > 1.5x ATR_trig sẽ neo SL qua mức 50% CE thay vì biên xa 1H
US_SESSION_HOURS_UTC: tuple[int, int] = (14, 21)       # Cửa sổ mở rộng trần biến động SL Phiên Mỹ (14:00-21:00 UTC)
US_SESSION_MAX_SL_MULT: Decimal = Decimal("1.25")      # Hệ số nới trần SL trong Phiên Mỹ (1.25x)

# Tham số hiệu chuẩn biên SL/TP động theo Rolling ATR_15m (25 ngày ~ 2,400 nến 15m) + sàn bảo vệ % giá
REGIME_ATR_WINDOW_BARS_15M: int = 2400
REGIME_SCALE_DEADBAND: float = 0.10                    # Vùng đệm không nhiễu [0.90, 1.10] -> giữ hệ số 1.00
REGIME_SCALE_MIN: float = 0.45                         # Biên co tối thiểu khi biến động/giá thu hẹp sâu
REGIME_SCALE_MAX: float = 3.00                         # Biên giãn tối đa khi giá/biến động tăng gấp nhiều lần


# ============================================================================
# 2. HỒ SƠ SÀN/TRẦN SL - TP - BE OFFSET CHUYÊN BIỆT TỪNG MÃ (CHUẨN GỐC 15M)
# ============================================================================
@dataclass(frozen=True)
class SymbolRiskProfile:
    """Thông số biên độ dừng lỗ, chốt lời và đệm hòa vốn chuẩn hóa tại khung gốc 15m."""

    key: str
    abs_min_dist: float       # Sàn SL tuyệt đối chống nhiễu spread & săn stop vi mô
    min_dist: float           # Sàn SL cơ sở chuẩn 15m khi ATR vượt ngưỡng
    atr_floor_mult: float     # Hệ số nhân ATR cho sàn SL động
    max_dist: float           # Trần SL tối đa chuẩn 15m (tự co giãn sqrt(tf/15))
    tp_floor: float           # Sàn khoảng cách TP tối thiểu chuẩn 15m
    tp_ceiling: float         # Trần khoảng cách TP tối đa chuẩn 15m
    be_offset: float          # Khoảng đệm cộng thêm qua giá Entry khi dời Hòa vốn (bù spread/phí)
    spread_cost: float = 0.0  # Chênh lệch Ask-Bid thực tế đo từ tick sàn Exness Cent (dùng cho Backtest trung thực)
    slippage_cost: float = 0.0  # Độ trượt giá khớp Market bảo thủ trên sàn thật
    ref_price: float = 0.0      # Mặt bằng giá tham chiếu tại thời điểm hiệu chuẩn bộ hằng số gốc
    ref_atr_15m: float = 0.0    # Median ATR_15m (25d) tham chiếu tại thời điểm hiệu chuẩn gốc (regime_scale = 1.0)
    min_sl_pct_floor: float = 0.0  # Sàn SL vi cấu trúc tối thiểu tính theo tỷ lệ giá tài sản (chống bóp SL khi giá tăng mạnh)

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
        max_dist=800.0,        # Thu gọn chuẩn Intraday kết hợp trần động 2.2x/1.8x ATR_trig
        tp_floor=450.0,
        tp_ceiling=1250.0,
        be_offset=25.0,
        spread_cost=6.40,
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
        min_dist=7.55,         # Hiệu chuẩn theo Med ATR_15m 25-30d (~8.90 giá @ $3,770)
        atr_floor_mult=0.75,
        max_dist=20.0,         # Thu gọn trần SL chuẩn 15m = 20 giá (9m ~15.5 giá) kèm trần 2.2x/1.8x ATR_trig
        tp_floor=10.95,
        tp_ceiling=28.0,       # Đưa TP Vàng về dải thực tế 15–28 giá dễ cán dứt điểm trong 1 sóng Intraday
        be_offset=0.60,
        spread_cost=0.20,
        slippage_cost=0.10,
        ref_price=3770.0,
        ref_atr_15m=8.90,
        min_sl_pct_floor=0.0009,
    ),
    "GBPUSDc": SymbolRiskProfile(
        key="GBPUSDc",
        abs_min_dist=0.00075,  # 7.5 pips chống quét spread Cable đầu phiên
        min_dist=0.00090,      # 9.0 pips chuẩn 15m
        atr_floor_mult=0.80,
        max_dist=0.00185,      # 18.5 pips chuẩn Intraday kèm trần động ATR
        tp_floor=0.00125,
        tp_ceiling=0.00300,    # 30.0 pips
        be_offset=0.00020,
        spread_cost=0.00010,
        slippage_cost=0.00003,
        ref_price=1.3000,
        ref_atr_15m=0.00063,
        min_sl_pct_floor=0.00050,
    ),
    "EURUSDc": SymbolRiskProfile(
        key="EURUSDc",
        abs_min_dist=0.00075,  # 7.5 pips chống nhiễu vi cấu trúc
        min_dist=0.00075,      # 7.5 pips chuẩn 15m (khớp Med ATR_15m ~5.1 pips)
        atr_floor_mult=0.80,
        max_dist=0.00150,      # 15.0 pips chuẩn Intraday
        tp_floor=0.00109,
        tp_ceiling=0.00260,    # 26.0 pips
        be_offset=0.00020,
        spread_cost=0.00008,
        slippage_cost=0.00002,
        ref_price=1.0850,
        ref_atr_15m=0.00051,
        min_sl_pct_floor=0.00055,
    ),
    "USDJPYc": SymbolRiskProfile(
        key="USDJPYc",
        abs_min_dist=0.065,    # 6.5 pips
        min_dist=0.068,        # 6.8 pips chuẩn 15m (khớp Med ATR_15m ~8.1 pips, xóa lạm phát sàn F:55%)
        atr_floor_mult=0.80,
        max_dist=0.200,        # 20.0 pips chuẩn 15m
        tp_floor=0.099,
        tp_ceiling=0.340,      # 34.0 pips chuẩn 15m
        be_offset=0.025,
        spread_cost=0.010,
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
    """Lấy hồ sơ rủi ro SL/TP/BE chuyên biệt theo tên mã giao dịch."""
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
    """Tính hệ số co giãn động SL/TP theo Rolling ATR_15m (25d) và mặt bằng giá thực tế.

    - Có vùng đệm không nhiễu `±10%` (`REGIME_SCALE_DEADBAND = 0.10`): trong biên dao động bình thường
      (`0.90 <= raw_ratio <= 1.10`) giữ nguyên `1.0` để không làm nhảy vi mô các ngưỡng chuẩn đã kiểm chứng.
    - Khi biến động hoặc mặt bằng giá dịch chuyển thực chất (`> ±10%`, ví dụ giá BTC/XAU tăng/giảm ±40%),
      tự động co giãn mượt trong `[0.45, 3.00]`, đồng thời có sàn tỷ lệ mặt bằng giá `0.75 * (price / ref_price)`
      để khi giá tăng cao nhưng nghỉ lễ lặng sóng, SL vẫn không bị bóp nhỏ hơn vi cấu trúc spread/stop-hunt.
    """
    rprof = get_risk_profile(symbol)
    atr_ratio: float | None = None
    if (
        regime_atr_15m is not None
        and regime_atr_15m > 0
        and rprof.ref_atr_15m > 0
    ):
        atr_ratio = float(regime_atr_15m) / float(rprof.ref_atr_15m)

    px_ratio: float | None = None
    if (
        current_price is not None
        and current_price > 0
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
        # Không tự co theo giá đơn thuần khi thiếu regime_atr_15m (bảo toàn tính tất định cho unit test tổng hợp)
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
    """Chuẩn hóa biên sàn/trần SL–TP động (dùng chung 1:1 giữa Runtime, Tuning và Backtest Live-Parity).

    Khi `regime_atr_15m` được cấp (từ Map 3 ca / Tuning 04:00 / Causal Rolling 25d trong Backtest),
    cả biên mặc định `SymbolRiskProfile` lẫn biên override khung nhỏ (`BTC [420..1000]`, `XAU L8 [12..25]`,
    `JPY J1 [0.14..0.28]`, `USTEC T1 [38..130]`, `USOIL U1 [0.26..0.85]`) đều được nhân đồng bộ theo
    `regime_scale`, kèm sàn bảo vệ vi cấu trúc `current_price * min_sl_pct_floor`.
    """
    rprof = get_risk_profile(symbol)
    scale = compute_regime_scale_factor(
        symbol,
        regime_atr_15m=regime_atr_15m,
        current_price=current_price,
    )
    pct_floor = (
        float(current_price) * float(rprof.min_sl_pct_floor)
        if (
            regime_atr_15m is not None
            and current_price is not None
            and current_price > 0
            and rprof.min_sl_pct_floor > 0
        )
        else 0.0
    )
    abs_min_eff = max(float(rprof.abs_min_dist) * scale, pct_floor)
    base_min_eff = max(float(rprof.min_dist) * scale, abs_min_eff)
    sl_min_ov_eff = (
        max(float(sl_min_override) * scale, pct_floor)
        if sl_min_override is not None
        else None
    )
    if sl_max_override is not None:
        sl_max_eff = float(sl_max_override) * scale
    else:
        sl_max_eff = float(rprof.max_dist) * float(max_tf_scale) * scale
    eff_floor_ref = sl_min_ov_eff if sl_min_ov_eff is not None else abs_min_eff
    sl_max_eff = max(sl_max_eff, eff_floor_ref)

    if tp_floor_override is not None:
        tp_floor_eff = float(tp_floor_override) * scale
    else:
        tp_floor_eff = float(rprof.tp_floor) * float(tp_tf_scale) * scale
    if tp_ceiling_override is not None:
        tp_ceiling_eff = float(tp_ceiling_override) * scale
    else:
        tp_ceiling_eff = float(rprof.tp_ceiling) * float(tp_tf_scale) * scale
    tp_ceiling_eff = max(tp_ceiling_eff, tp_floor_eff)

    return {
        "regime_scale": scale,
        "abs_min_dist": abs_min_eff,
        "min_dist": base_min_eff,
        "sl_min_override": sl_min_ov_eff,  # type: ignore[dict-item]
        "sl_max_dist": sl_max_eff,
        "tp_floor": tp_floor_eff,
        "tp_ceiling": tp_ceiling_eff,
        "be_offset": float(rprof.be_offset) * scale,
    }

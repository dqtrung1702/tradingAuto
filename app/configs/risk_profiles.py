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
MAX_OPEN_PER_FLOW: int = 1                             # Mỗi luồng chỉ được 1 lệnh mở; các luồng độc lập hoàn toàn, không có trần tổng danh mục
MAX_QUOTE_AGE_SECONDS: float = 15.0                    # Tuổi báo giá tối đa cho phép khớp lệnh (chống rớt lệnh đóng nến đa khung)
QUOTE_FRESHNESS_RETRY_SECONDS: float = 20.0            # Cửa sổ giữ tín hiệu chờ tick tươi kế tiếp khi vừa đóng nến
SESSION_CHECKPOINT_HOURS_VN: tuple[int, ...] = (0, 7, 14, 19)

BE_TRIGGER_RR: float = 1.2                             # Kéo SL về Hòa vốn (+be_offset) khi lãi nổi chạm +1.2R
EFFECTIVE_BUFFER_CAP_ATR: float = 0.6                  # Trần đệm ATR tối đa cộng ngoài mỏm râu/vùng cản (0.6x ATR)
MAX_SL_ATR_L1: float = 2.2                             # Trần SL động tối đa theo ATR khung Trigger cho Luồng 1 & POI/EMA/Breakout
MAX_SL_ATR_L2: float = 1.8                             # Trần SL động tối đa theo ATR khung Trigger cho Luồng 2 & SFP Sweep
MAX_SL_CHASE_ATR_L1: float = 4.2                       # Lọc bỏ kèo mua/bán đuổi quá đà khi SL cấu trúc (sau neo CE) > 4.2x ATR_trig
MAX_SL_CHASE_ATR_L2: float = 2.8                       # Lọc bỏ kèo râu quét dị biệt khi SL cấu trúc > 2.8x ATR_trig (L2/SFP)
THICK_ZONE_CE_THRESHOLD_ATR: float = 1.5               # Vùng Zone dày > 1.5x ATR_trig sẽ neo SL qua mức 50% CE thay vì biên xa 1H
US_SESSION_HOURS_UTC: tuple[int, int] = (14, 21)       # Cửa sổ mở rộng trần biến động SL Phiên Mỹ (14:00-21:00 UTC)
US_SESSION_MAX_SL_MULT: Decimal = Decimal("1.25")      # Hệ số nới trần SL trong Phiên Mỹ (1.25x)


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
    ),
    "XAUUSDc": SymbolRiskProfile(
        key="XAUUSDc",
        abs_min_dist=3.5,
        min_dist=7.55,         # Hiệu chuẩn theo Med ATR_15m 30d (~8.88 giá @ $3,640)
        atr_floor_mult=0.75,
        max_dist=20.0,         # Thu gọn trần SL chuẩn 15m = 20 giá (9m ~15.5 giá) kèm trần 2.2x/1.8x ATR_trig
        tp_floor=10.95,
        tp_ceiling=28.0,       # Đưa TP Vàng về dải thực tế 15–28 giá dễ cán dứt điểm trong 1 sóng Intraday
        be_offset=0.60,
        spread_cost=0.20,
        slippage_cost=0.10,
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
    ),
    "EURUSDc": SymbolRiskProfile(
        key="EURUSDc",
        abs_min_dist=0.00075,  # 7.5 pips chống nhiễu vi cấu trúc
        min_dist=0.00075,      # 7.5 pips chuẩn 15m (khớp Med ATR_15m ~5.0 pips)
        atr_floor_mult=0.80,
        max_dist=0.00150,      # 15.0 pips chuẩn Intraday
        tp_floor=0.00109,
        tp_ceiling=0.00260,    # 26.0 pips
        be_offset=0.00020,
        spread_cost=0.00008,
        slippage_cost=0.00002,
    ),
    "USDJPYc": SymbolRiskProfile(
        key="USDJPYc",
        abs_min_dist=0.065,    # 6.5 pips
        min_dist=0.068,        # 6.8 pips chuẩn 15m (khớp Med ATR_15m ~8.0 pips, xóa lạm phát sàn F:55%)
        atr_floor_mult=0.80,
        max_dist=0.200,        # 20.0 pips chuẩn 15m
        tp_floor=0.099,
        tp_ceiling=0.340,      # 34.0 pips chuẩn 15m
        be_offset=0.025,
        spread_cost=0.010,
        slippage_cost=0.003,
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
    if "JPY" in s:
        return SYMBOL_RISK_PROFILES["USDJPYc"]
    return DEFAULT_FX_RISK_PROFILE

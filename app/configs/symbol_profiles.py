"""Hồ sơ Kiến trúc Chiến lược & Khung Thời Gian Chuyên Biệt Từng Mã (`SymbolStrategyProfile`).

Định nghĩa tập trung đội hình 7 mã giao dịch chính thức (`LIVE_SYMBOLS`), phân lớp tài sản,
bộ khung thời gian gốc, phân vai Luồng 1 V2 / Luồng 2 V3 và các cờ vi cấu trúc riêng của từng mã.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

AssetClass = Literal[
    "crypto_24_7",
    "precious_metal",
    "fx_high_beta_dual",
    "fx_interbank_sniper",
    "fx_yen_scalp_sniper",
    "us_equity_index",
    "energy_commodity",
]

# Danh sách 7 mã giao dịch chính thức trên toàn hệ thống RadarTrading
LIVE_SYMBOLS: tuple[str, ...] = (
    "BTCUSDc",
    "XAUUSDc",
    "EURUSDc",
    "USDJPYc",
    "GBPUSDc",
    "USTECc",
    "USOILc",
)


@dataclass(frozen=True)
class SymbolStrategyProfile:
    """Hồ sơ chiến lược chuyên biệt cho từng mã giao dịch."""

    symbol: str
    display_name: str
    asset_class: AssetClass
    timeframe_preset: str
    trigger_tf: str
    setup_tf: str
    macro_tf: str
    enable_luong_1: bool                 # Bật/tắt Luồng 1 V2 (3-Zone Institutional POI Retest)
    enable_luong_2: bool                 # Bật/tắt Luồng 2 V3 (Behavioral Key Liquidity Sweep)
    is_24_7: bool                        # Thị trường mở cửa xuyên Thứ Bảy & Chủ Nhật
    enable_fvg_inducement_shield: bool   # Khiên chặn bẫy FVG mồi trước OB (tắt trên XAU theo kiểm chứng Pareto)
    weekend_require_mss: bool            # Cuối tuần thanh khoản mỏng bắt buộc L1 có nến MSS thực sự
    default_displacement_mult: float
    default_buffer_atr_mult: float
    default_swing_left: int
    default_max_penetration_atr: float
    default_min_wick_body_ratio: float
    default_eqh_tolerance_atr: float
    telegram_route_key: str              # Khóa định tuyến kênh Telegram riêng ("btc", "xau", "eur", "jpy", "gbp")
    default_primary_rr: float = 1.6
    l1_default_max_chase_atr: float | None = None
    l1_ob_only: bool = False             # Chỉ lấy Strong Order Block cho L1 (tắt standalone FVG rỗng trên XAU/GBPUSD)
    l1_composite_poi: bool = False       # Hợp nhất 4 họ POI tổ chức (Strong OB + Breaker OB + Aligned IFVG + Aligned Disp FVG — XAU X1)
    l1_align_setup: bool = False         # Bắt buộc cấu trúc Setup TF đồng pha Macro TF trước khi bóp cò L1 (chống bắt dao rơi trên BTC)
    l1_london_ny_only: bool = False      # Chỉ mở lệnh L1 trong cửa sổ Âu–Mỹ mở sớm (06:00–20:00 UTC = 13:00–03:00 VN)
    allow_l2_counter_setup: bool = True  # Cho phép L2 quét ngược cấu trúc Setup (tắt trên mã Trend có L1: BTC/XAU/GBPUSD)
    # Tham số mặc định độc lập cho Luồng 2 (nếu None sẽ kế thừa khung thời gian gốc của mã)
    l2_timeframe_preset: str | None = None
    l2_trigger_tf: str | None = None
    l2_setup_tf: str | None = None
    l2_macro_tf: str | None = None
    l2_default_buffer_atr_mult: float = 0.80
    l2_default_swing_left: int = 2
    l2_default_primary_rr: float | None = None
    l2_default_min_opposing_rr: float | None = None
    l2_default_max_opposing_rr: float | None = None
    l2_default_min_penetration_atr: float | None = None
    l2_default_min_pool_score: float | None = None
    l2_exclude_htf_swing: bool = False
    l1_live_mode: bool = False
    l2_live_mode: bool = False
    # Sàn/trần SL–TP và trần ATR chuyên biệt chống quét râu trên khung nhỏ cho L1 & L2
    l1_buffer_cap_atr: float | None = None
    l1_sl_min_dist: float | None = None
    l1_sl_max_dist: float | None = None
    l1_max_sl_atr: float | None = None
    l1_max_sl_chase_atr: float | None = None
    l1_tp_floor: float | None = None
    l1_tp_ceiling: float | None = None
    l2_buffer_cap_atr: float | None = None
    l2_sl_min_dist: float | None = None
    l2_sl_max_dist: float | None = None
    l2_max_sl_atr: float | None = None
    l2_max_sl_chase_atr: float | None = None
    l2_tp_floor: float | None = None
    l2_tp_ceiling: float | None = None


SYMBOL_STRATEGY_PROFILES: dict[str, SymbolStrategyProfile] = {
    "BTCUSDc": SymbolStrategyProfile(
        symbol="BTCUSDc",
        display_name="Bitcoin / USD (Cent)",
        asset_class="crypto_24_7",
        timeframe_preset="5m_1h_4h",
        trigger_tf="5min",
        setup_tf="1h",
        macro_tf="4h",
        enable_luong_1=True,
        enable_luong_2=True,
        is_24_7=True,
        enable_fvg_inducement_shield=True,
        weekend_require_mss=True,
        default_displacement_mult=0.80,
        default_buffer_atr_mult=0.95,
        default_swing_left=3,
        default_max_penetration_atr=1.00,
        default_min_wick_body_ratio=1.20,
        default_eqh_tolerance_atr=0.12,
        telegram_route_key="btc",
        default_primary_rr=1.6,
        l1_ob_only=False,
        l1_align_setup=True,             # 5m/1h/4h sw=3 align(1h==4h) disp=0.80 SL=[420..1000] (+23.46R, PF=3.35)
        allow_l2_counter_setup=False,    # 5m/15m/4h đồng thuận 15m==4h SL=[320..800] (+21.47R, PF=1.98)
        l2_timeframe_preset="5m_15m_4h",
        l2_trigger_tf="5min",
        l2_setup_tf="15min",
        l2_macro_tf="4h",
        l2_default_buffer_atr_mult=0.80,
        l2_default_swing_left=3,
        l2_default_primary_rr=1.30,
        l2_default_min_opposing_rr=1.20,
        l2_default_max_opposing_rr=1.30,
        l1_live_mode=True,
        l2_live_mode=True,
        l1_buffer_cap_atr=1.15,
        l1_sl_min_dist=420.0,
        l1_sl_max_dist=1000.0,
        l1_max_sl_atr=4.2,
        l1_max_sl_chase_atr=5.5,
        l1_tp_floor=672.0,
        l1_tp_ceiling=1750.0,
        l2_buffer_cap_atr=1.00,
        l2_sl_min_dist=320.0,
        l2_sl_max_dist=800.0,
        l2_max_sl_atr=3.5,
        l2_max_sl_chase_atr=4.8,
        l2_tp_floor=400.0,
        l2_tp_ceiling=1300.0,
    ),
    "XAUUSDc": SymbolStrategyProfile(
        symbol="XAUUSDc",
        display_name="Gold Spot / USD (Cent)",
        asset_class="precious_metal",
        timeframe_preset="9m_45m_3h",
        trigger_tf="9min",
        setup_tf="45min",
        macro_tf="3h",
        enable_luong_1=True,
        enable_luong_2=True,
        is_24_7=False,
        enable_fvg_inducement_shield=False,  # XAU chỉ lấy Strong OB nên không cần khiên chặn FVG
        weekend_require_mss=False,
        default_displacement_mult=0.55,
        default_buffer_atr_mult=0.55,
        default_swing_left=2,
        default_max_penetration_atr=0.85,
        default_min_wick_body_ratio=1.25,
        default_eqh_tolerance_atr=0.12,
        telegram_route_key="xau",
        default_primary_rr=1.6,
        l1_default_max_chase_atr=2.5,    # Chặn đuổi xa > 2.5x ATR_9m khỏi OB 45m (+21.03R, PF=3.10, cả TICK lẫn OHLC cùng tăng)
        l1_ob_only=True,                 # Loại bỏ standalone FVG rỗng; dùng bộ tứ Composite POI qua l1_composite_poi=True
        l1_composite_poi=True,           # XAU X1 (9m/45m/3h, disp=0.55, buf=0.55): gộp Strong OB + Breaker OB + Aligned IFVG + Aligned Disp FVG
        l1_london_ny_only=True,          # Khóa sáng Á (07:30-12:59 VN), mở từ tiền-London 13:00 VN (06:00-20:00 UTC)
        allow_l2_counter_setup=True,
        l2_timeframe_preset="15m_1h_4h", # 15m/1h/4h sc>=3.0 noHTF RR=1.6
        l2_trigger_tf="15min",
        l2_setup_tf="1h",
        l2_macro_tf="4h",
        l2_default_buffer_atr_mult=0.55,
        l2_default_swing_left=3,
        l2_default_primary_rr=1.6,
        l2_default_min_penetration_atr=0.04,
        l2_default_min_pool_score=3.0,
        l2_exclude_htf_swing=True,
        l1_live_mode=True,
        l2_live_mode=True,
        l1_tp_ceiling=32.0,              # Giải phóng bẫy trần 21.70$ phiên Mỹ (SL US ~19.4$ * 1.6R = 31$ -> luôn kích hoạt được BE 1.20R)
    ),
    "GBPUSDc": SymbolStrategyProfile(
        symbol="GBPUSDc",
        display_name="British Pound / USD (Cable Cent)",
        asset_class="fx_high_beta_dual",
        timeframe_preset="15m_1h_4h",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        enable_luong_1=True,                 # Cable đủ biên độ ATR chạy Song kiếm L1 V2 + L2 V3
        enable_luong_2=True,
        is_24_7=False,
        enable_fvg_inducement_shield=True,
        weekend_require_mss=False,
        default_displacement_mult=0.50,
        default_buffer_atr_mult=0.80,
        default_swing_left=2,
        default_max_penetration_atr=1.00,
        default_min_wick_body_ratio=1.20,
        default_eqh_tolerance_atr=0.12,
        telegram_route_key="gbp",
        l1_ob_only=True,                 # Cable L1 chỉ đánh Strong Order Block (6/6 Win vs FVG thua 75% sau spread)
        allow_l2_counter_setup=True,     # Mở quét ngược Setup trên L2 Paper độc lập để thu thập dữ liệu đối chiếu
    ),
    "EURUSDc": SymbolStrategyProfile(
        symbol="EURUSDc",
        display_name="Euro / USD (Cent)",
        asset_class="fx_interbank_sniper",
        timeframe_preset="15m_1h_4h",
        trigger_tf="15min",
        setup_tf="1h",
        macro_tf="4h",
        enable_luong_1=False,                # Tắt L1 chống nhiễu cấu trúc liên ngân hàng biên độ hẹp -> Chuyên biệt L2
        enable_luong_2=True,
        is_24_7=False,
        enable_fvg_inducement_shield=True,
        weekend_require_mss=False,
        default_displacement_mult=0.50,
        default_buffer_atr_mult=0.80,
        default_swing_left=2,
        default_max_penetration_atr=1.00,
        default_min_wick_body_ratio=1.20,
        default_eqh_tolerance_atr=0.12,
        telegram_route_key="eur",
    ),
    "USDJPYc": SymbolStrategyProfile(
        symbol="USDJPYc",
        display_name="US Dollar / Japanese Yen (Cent)",
        asset_class="fx_yen_scalp_sniper",
        timeframe_preset="5m_15m_1h",
        trigger_tf="5min",
        setup_tf="15min",
        macro_tf="1h",
        enable_luong_1=True,                 # Chuyên biệt L1 Strong OB Aligned (5m/15m/1h, RR=1.5, SL [14..28p], TP [20..45p])
        enable_luong_2=False,                # Đã loại bỏ hoàn toàn L2 SFP trên USDJPYc
        is_24_7=False,
        enable_fvg_inducement_shield=False,  # L1 chỉ đánh Strong Order Block
        weekend_require_mss=False,
        default_displacement_mult=0.50,
        default_buffer_atr_mult=0.90,
        default_swing_left=2,
        default_max_penetration_atr=1.00,
        default_min_wick_body_ratio=1.20,
        default_eqh_tolerance_atr=0.12,
        telegram_route_key="jpy",
        default_primary_rr=1.5,
        l1_ob_only=True,
        l1_align_setup=True,
        l1_london_ny_only=False,
        allow_l2_counter_setup=False,
        l1_live_mode=True,
        l2_live_mode=False,
        l1_sl_min_dist=0.14,
        l1_sl_max_dist=0.28,
        l1_max_sl_atr=3.8,
        l1_max_sl_chase_atr=5.3,
        l1_tp_floor=0.20,
        l1_tp_ceiling=0.45,
    ),
    "USTECc": SymbolStrategyProfile(
        symbol="USTECc",
        display_name="Nasdaq 100 Index / USD (Cent)",
        asset_class="us_equity_index",
        timeframe_preset="5m_15m_1h",
        trigger_tf="5min",
        setup_tf="15min",
        macro_tf="1h",
        enable_luong_1=False,                # Tắt L1 — chuyên biệt 1 luồng T1 (Swing-Sweep RSI Div 06–13 UTC)
        enable_luong_2=False,                # Tắt L2
        is_24_7=False,
        enable_fvg_inducement_shield=False,
        weekend_require_mss=False,
        default_displacement_mult=0.50,
        default_buffer_atr_mult=0.85,
        default_swing_left=2,
        default_max_penetration_atr=0.90,
        default_min_wick_body_ratio=1.20,
        default_eqh_tolerance_atr=0.12,
        telegram_route_key="ustec",
        default_primary_rr=1.6,
        l1_live_mode=False,
        l2_live_mode=False,
    ),
    "USOILc": SymbolStrategyProfile(
        symbol="USOILc",
        display_name="WTI Crude Oil / USD (Cent)",
        asset_class="energy_commodity",
        timeframe_preset="5m_15m_1h",
        trigger_tf="5min",
        setup_tf="15min",
        macro_tf="1h",
        enable_luong_1=False,                # Tắt L1 — chuyên biệt 1 luồng U1 (V-Reversal Breakout 13–20 UTC)
        enable_luong_2=False,                # Tắt L2
        is_24_7=False,
        enable_fvg_inducement_shield=False,
        weekend_require_mss=False,
        default_displacement_mult=0.50,
        default_buffer_atr_mult=0.80,
        default_swing_left=2,
        default_max_penetration_atr=0.90,
        default_min_wick_body_ratio=1.20,
        default_eqh_tolerance_atr=0.12,
        telegram_route_key="usoil",
        default_primary_rr=1.6,
        l1_live_mode=False,
        l2_live_mode=False,
    ),
}


def get_symbol_profile(symbol: str) -> SymbolStrategyProfile | None:
    """Tra cứu hồ sơ chiến lược chuyên biệt của symbol (không phân biệt hoa thường)."""
    s = (symbol or "").strip().upper()
    for key, prof in SYMBOL_STRATEGY_PROFILES.items():
        if key.upper() == s:
            return prof
    if "BTC" in s:
        return SYMBOL_STRATEGY_PROFILES["BTCUSDc"]
    if "XAU" in s or "GOLD" in s:
        return SYMBOL_STRATEGY_PROFILES["XAUUSDc"]
    if "GBPUSD" in s:
        return SYMBOL_STRATEGY_PROFILES["GBPUSDc"]
    if "EURUSD" in s:
        return SYMBOL_STRATEGY_PROFILES["EURUSDc"]
    if "USDJPY" in s:
        return SYMBOL_STRATEGY_PROFILES["USDJPYc"]
    if "USTEC" in s or "NAS100" in s:
        return SYMBOL_STRATEGY_PROFILES["USTECc"]
    if "USOIL" in s or "WTI" in s:
        return SYMBOL_STRATEGY_PROFILES["USOILc"]
    return None


def is_crypto_24_7(symbol: str) -> bool:
    prof = get_symbol_profile(symbol)
    if prof is not None:
        return prof.is_24_7
    return any(k in (symbol or "").upper() for k in ("BTC", "ETH", "SOL", "BNB", "XRP"))


def is_forex_l2_only_symbol(symbol: str) -> bool:
    """Trả về True nếu mã giao dịch được cấu hình chuyên biệt Luồng 2 Sniper (tắt Luồng 1)."""
    s = (symbol or "").strip().upper()
    if not s:
        return False
    prof = get_symbol_profile(s)
    if prof is not None:
        return not prof.enable_luong_1
    return not any(k in s for k in ("BTC", "ETH", "SOL", "BNB", "XRP", "XAU", "XAG", "GOLD", "SILVER", "GBPUSD"))

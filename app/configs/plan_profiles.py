from __future__ import annotations

from dataclasses import dataclass, replace
import json
import os
from pathlib import Path
from typing import Any

ROOT_DIR = (
    Path(os.getenv("RADAR_WORKSPACE_DIR")).resolve()
    if os.getenv("RADAR_WORKSPACE_DIR")
    else Path(__file__).resolve().parent.parent.parent
)
PLAN_OVERRIDES_PATH = ROOT_DIR / "configs" / "symbol_plan_overrides.json"


@dataclass(frozen=True)
class SymbolPlanProfile:
    """Đặc tả toàn bộ quy tắc dựng Bản đồ Key Liquidity & Ngưỡng lọc Luồng 2 cho một mã giao dịch."""

    symbol: str
    # Khung thời gian và số nến cần tải khi dựng Plan
    extra_tf_counts: tuple[tuple[str, int], ...]
    # Ngưỡng điểm hợp lưu tối thiểu của Luồng 2 cho mã này
    base_min_pool_score: float
    weekend_min_pool_score: float             # > 0 nếu muốn nâng điểm lọc vào Thứ Bảy - Chủ Nhật (BTC 24/7)
    avoid_zone_min_score: float               # Ngưỡng điểm khi giá lọt vào vùng cân bằng giằng co (Equilibrium Dead-Zone)
    # Cấu trúc Swings trung hạn & Dealing Range
    mid_swing_tf: str                         # "4h" chuẩn, "3h" cho XAUUSDc, "1h" cho USDJPYc
    mid_swing_score: float
    mid_swing_atr_cap: float
    dealing_range_macro_tf: str               # "4h" chuẩn, "3h" cho XAUUSDc, "1h" cho USDJPYc
    dealing_range_setup_tf: str               # "1h" chuẩn, "45min" cho XAUUSDc, "15min" cho USDJPYc
    # Điểm Tựa Ngày Tự Hủy (Daily Intact S/R Anchor — tỷ lệ 1:5)
    enable_daily_anchor: bool
    daily_anchor_zone_tf: str                 # "45min" cho XAUUSDc, "1h" cho BTCUSDc
    daily_anchor_eq_hours: int = 48
    daily_anchor_max_per_side: int = 2
    daily_anchor_gap_atr: float = 1.0
    daily_anchor_radius_atr: float = 4.0
    # Trọng số các phiên giao dịch tổ chức trong ngày & phiên Mỹ hôm trước
    asia_session_score: float = 2.90
    london_session_score: float = 3.00
    enable_prev_ny_session: bool = True
    prev_ny_hours_utc: tuple[int, int] = (12, 21)
    prev_ny_session_score: float = 3.05
    prev_ny_label_prefix: str = "NY Session"
    # Râu Thanh Lý Dây Chuyền H1 (Climax Liquidation Cascade Wick)
    climax_range_atr_mult: float = 1.9
    climax_wick_ratio: float = 0.42
    climax_score: float = 3.75

    def required_tf_counts(self) -> dict[str, int]:
        base = {"1M": 14, "1w": 28, "1d": 75, "4h": 150, "1h": 420, "15min": 2450}
        for tf, cnt in self.extra_tf_counts:
            base[tf] = max(base.get(tf, 0), int(cnt))
        return base


SYMBOL_PLAN_PROFILES: dict[str, SymbolPlanProfile] = {
    "BTCUSDc": SymbolPlanProfile(
        symbol="BTCUSDc",
        extra_tf_counts=(("15min", 320), ("20min", 240)),
        base_min_pool_score=2.50,
        weekend_min_pool_score=3.00,          # Thứ Bảy & Chủ Nhật thanh khoản mỏng chỉ quét mỏ >= 3.0đ
        avoid_zone_min_score=3.05,
        mid_swing_tf="4h",
        mid_swing_score=3.00,
        mid_swing_atr_cap=5.0,
        dealing_range_macro_tf="4h",
        dealing_range_setup_tf="1h",
        enable_daily_anchor=True,
        daily_anchor_zone_tf="1h",
        asia_session_score=2.90,
        london_session_score=3.00,
        enable_prev_ny_session=True,
        prev_ny_hours_utc=(13, 21),           # Phiên Phố Wall / CME / Spot BTC ETF (13:00 - 21:00 UTC)
        prev_ny_session_score=3.20,
        prev_ny_label_prefix="US ETF Session",
    ),
    "XAUUSDc": SymbolPlanProfile(
        symbol="XAUUSDc",
        extra_tf_counts=(("45min", 220), ("3h", 180)),
        base_min_pool_score=2.50,
        weekend_min_pool_score=0.0,
        avoid_zone_min_score=3.05,
        mid_swing_tf="3h",                    # Đồng bộ bộ khung gốc 9m / 45m / 3h của Vàng
        mid_swing_score=3.05,
        mid_swing_atr_cap=5.0,
        dealing_range_macro_tf="3h",
        dealing_range_setup_tf="45min",
        enable_daily_anchor=True,
        daily_anchor_zone_tf="45min",         # Đạt +84% lợi nhuận ròng trên 90 ngày OOS
        asia_session_score=2.95,
        london_session_score=3.05,            # Phiên định giá London Bullion
        enable_prev_ny_session=True,
        prev_ny_hours_utc=(13, 21),           # Phiên COMEX / New York Bullion (13:00 - 21:00 UTC)
        prev_ny_session_score=3.10,
        prev_ny_label_prefix="COMEX NY Session",
    ),
    "GBPUSDc": SymbolPlanProfile(
        symbol="GBPUSDc",
        extra_tf_counts=(),
        base_min_pool_score=2.50,             # Mở ngưỡng 2.50 trên L2 Paper để không lỡ kèo HTF Swing / London H-L (2.5-2.8đ)
        weekend_min_pool_score=0.0,
        avoid_zone_min_score=3.05,
        mid_swing_tf="4h",
        mid_swing_score=3.05,
        mid_swing_atr_cap=5.0,
        dealing_range_macro_tf="4h",
        dealing_range_setup_tf="1h",
        enable_daily_anchor=False,            # Tắt Điểm Tựa Ngày tránh nhiễu nội biên FX
        daily_anchor_zone_tf="1h",
        asia_session_score=2.95,              # Biên Á làm mồi cho kịch bản London Judas Swing
        london_session_score=3.10,            # Phiên London là phiên thanh khoản gốc của Bảng Anh
        enable_prev_ny_session=True,
        prev_ny_hours_utc=(12, 21),
        prev_ny_session_score=3.05,
        prev_ny_label_prefix="NY Session",
    ),
    "EURUSDc": SymbolPlanProfile(
        symbol="EURUSDc",
        extra_tf_counts=(),
        base_min_pool_score=2.50,             # Mở ngưỡng 2.50 trên L2 Paper để bắt trọn cú quét 2.5-2.9đ
        weekend_min_pool_score=0.0,
        avoid_zone_min_score=3.05,
        mid_swing_tf="4h",
        mid_swing_score=3.05,
        mid_swing_atr_cap=5.0,
        dealing_range_macro_tf="4h",
        dealing_range_setup_tf="1h",
        enable_daily_anchor=False,
        daily_anchor_zone_tf="1h",
        asia_session_score=2.95,
        london_session_score=3.10,            # Phiên Frankfurt / London
        enable_prev_ny_session=True,
        prev_ny_hours_utc=(12, 21),
        prev_ny_session_score=3.05,
        prev_ny_label_prefix="NY Session",
    ),
    "USDJPYc": SymbolPlanProfile(
        symbol="USDJPYc",
        extra_tf_counts=(("15min", 320),),
        base_min_pool_score=2.50,             # Mở ngưỡng 2.50 trên L2 Paper để không bỏ lỡ quét HTF Swing (2.5đ+)
        weekend_min_pool_score=0.0,
        avoid_zone_min_score=3.05,
        mid_swing_tf="1h",                    # Đồng bộ Macro 1h của bộ khung 5m / 15m / 1h (thay vì 4h quá xa)
        mid_swing_score=3.10,
        mid_swing_atr_cap=5.0,
        dealing_range_macro_tf="1h",
        dealing_range_setup_tf="15min",
        enable_daily_anchor=False,
        daily_anchor_zone_tf="1h",
        asia_session_score=3.15,              # Phiên Tokyo (00:00 - 07:00 UTC) là phiên định giá gốc của JPY!
        london_session_score=3.00,
        enable_prev_ny_session=True,
        prev_ny_hours_utc=(12, 21),
        prev_ny_session_score=3.10,
        prev_ny_label_prefix="NY Session",
    ),
    "USTECc": SymbolPlanProfile(
        symbol="USTECc",
        extra_tf_counts=(("15min", 320),),
        base_min_pool_score=2.50,
        weekend_min_pool_score=0.0,
        avoid_zone_min_score=3.05,
        mid_swing_tf="1h",
        mid_swing_score=3.10,
        mid_swing_atr_cap=5.0,
        dealing_range_macro_tf="1h",
        dealing_range_setup_tf="15min",
        enable_daily_anchor=False,
        daily_anchor_zone_tf="1h",
        asia_session_score=2.85,
        london_session_score=3.00,
        enable_prev_ny_session=True,
        prev_ny_hours_utc=(13, 21),
        prev_ny_session_score=3.20,
        prev_ny_label_prefix="NYSE Cash Session",
    ),
    "USOILc": SymbolPlanProfile(
        symbol="USOILc",
        extra_tf_counts=(("15min", 320),),
        base_min_pool_score=2.50,
        weekend_min_pool_score=0.0,
        avoid_zone_min_score=3.05,
        mid_swing_tf="1h",
        mid_swing_score=3.10,
        mid_swing_atr_cap=5.0,
        dealing_range_macro_tf="1h",
        dealing_range_setup_tf="15min",
        enable_daily_anchor=False,
        daily_anchor_zone_tf="1h",
        asia_session_score=2.85,
        london_session_score=3.00,
        enable_prev_ny_session=True,
        prev_ny_hours_utc=(13, 21),
        prev_ny_session_score=3.20,
        prev_ny_label_prefix="NYMEX Session",
    ),
}

DEFAULT_PLAN_PROFILE = SymbolPlanProfile(
    symbol="DEFAULT",
    extra_tf_counts=(),
    base_min_pool_score=2.50,
    weekend_min_pool_score=0.0,
    avoid_zone_min_score=3.05,
    mid_swing_tf="4h",
    mid_swing_score=3.00,
    mid_swing_atr_cap=5.0,
    dealing_range_macro_tf="4h",
    dealing_range_setup_tf="1h",
    enable_daily_anchor=False,
    daily_anchor_zone_tf="1h",
    enable_prev_ny_session=False,
)

_OVERRIDE_MTIME: float = -1.0
_OVERRIDE_CACHE: dict[str, dict[str, Any]] = {}


def _load_plan_overrides() -> dict[str, dict[str, Any]]:
    global _OVERRIDE_MTIME, _OVERRIDE_CACHE
    try:
        if not PLAN_OVERRIDES_PATH.exists():
            _OVERRIDE_MTIME = -1.0
            _OVERRIDE_CACHE = {}
            return {}
        mtime = os.path.getmtime(PLAN_OVERRIDES_PATH)
        if mtime == _OVERRIDE_MTIME:
            return _OVERRIDE_CACHE
        raw = json.loads(PLAN_OVERRIDES_PATH.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            _OVERRIDE_MTIME = mtime
            _OVERRIDE_CACHE = {str(k).strip().upper(): v for k, v in raw.items() if isinstance(v, dict)}
            return _OVERRIDE_CACHE
    except Exception as exc:
        import logging

        logging.getLogger(__name__).error(
            "Lỗi đọc/parse %s (%s) — giữ lại cache override hợp lệ gần nhất thay vì âm thầm reset về mặc định.",
            PLAN_OVERRIDES_PATH,
            exc,
        )
        return _OVERRIDE_CACHE
    return _OVERRIDE_CACHE


def get_plan_profile(symbol: str) -> SymbolPlanProfile:
    """Lấy Hồ sơ Plan Thanh khoản chuyên biệt của mã giao dịch (kèm áp dụng JSON override nếu có)."""
    s = (symbol or "").strip().upper()
    prof: SymbolPlanProfile | None = None
    for code, candidate in SYMBOL_PLAN_PROFILES.items():
        if code.upper() == s:
            prof = candidate
            break
    if prof is None:
        if "BTC" in s:
            prof = SYMBOL_PLAN_PROFILES["BTCUSDc"]
        elif "XAU" in s or "GOLD" in s:
            prof = SYMBOL_PLAN_PROFILES["XAUUSDc"]
        elif "GBPUSD" in s:
            prof = SYMBOL_PLAN_PROFILES["GBPUSDc"]
        elif "EURUSD" in s:
            prof = SYMBOL_PLAN_PROFILES["EURUSDc"]
        elif "USDJPY" in s:
            prof = SYMBOL_PLAN_PROFILES["USDJPYc"]
        elif "USTEC" in s or "NAS100" in s:
            prof = SYMBOL_PLAN_PROFILES["USTECc"]
        elif "USOIL" in s or "WTI" in s:
            prof = SYMBOL_PLAN_PROFILES["USOILc"]
        else:
            prof = DEFAULT_PLAN_PROFILE

    all_overrides = _load_plan_overrides()
    overrides = all_overrides.get(prof.symbol.upper()) or all_overrides.get(s)
    if not overrides:
        return prof

    valid_updates: dict[str, Any] = {}
    for field_name in prof.__dataclass_fields__:
        if field_name in overrides and field_name != "symbol":
            val = overrides[field_name]
            if field_name == "prev_ny_hours_utc" and isinstance(val, (list, tuple)) and len(val) == 2:
                val = (int(val[0]), int(val[1]))
            elif field_name == "extra_tf_counts" and isinstance(val, dict):
                val = tuple((str(k), int(v)) for k, v in val.items())
            valid_updates[field_name] = val
    return replace(prof, **valid_updates) if valid_updates else prof

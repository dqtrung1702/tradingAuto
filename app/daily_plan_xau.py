from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import List, Tuple, Optional, Dict

# ===========================================================================
# DAILY PLAN XAUUSDc (SMC) - PHIÊN MỸ THỨ NĂM 26/11/2026 (19:00 VN)
# Cập nhật vĩ mô Phiên Mỹ 26/11: Dữ liệu Mỹ công bố tối 25/11 giữ áp lực
# diều hâu dài hạn khi Core PCE T10 tăng lên 3.3% YoY (vượt dự báo 3.2%),
# Headline PCE 3.8% YoY, Q3 GDP điều chỉnh tăng mạnh lên 4.3% và Initial
# Jobless Claims giảm sâu về 189K. CME FedWatch định giá ~92%-98% khả năng
# Fed tăng +25bps tại FOMC tháng 12. Tuy nhiên đầu Phiên Mỹ 26/11, do tâm lý
# phòng thủ trước thông tin thuế quan & địa chính trị, US 10Y Yield hạ nhiệt
# nhẹ về ~4.81%-4.84% và DXY lùi quanh ~103.61. Hôm nay 26/11 Mỹ đóng cửa
# nghỉ lễ Thanksgiving cả ngày (NYSE/Nasdaq/Bond Market đóng cửa, thanh khoản
# Phiên Mỹ rất mỏng). Tại châu Âu, BoE Financial Stability Report (17:30 VN)
# đề xuất hạ nhẹ yêu cầu vốn Tier 1 (-30~50bps RWA) & cảnh báo rủi ro AI/tech;
# lúc 19:30 VN có ECB Monetary Policy Accounts (M3 Eurozone T10 +3.6% YoY).
# ETF vàng toàn cầu vừa chịu rút ròng mạnh tuần qua (>$2.0B do thanh lý ký
# quỹ), trong khi NHTW vẫn gom dài hạn (321.2 tấn Q3, PBoC mua ròng).
# Diễn biến giá thực tế XAUUSDc (26/11 tính đến 19:02 VN): Sau cú quét đáy
# 3426.35 (22:15 VN 25/11), Phiên Á 26/11 đẩy lên đỉnh 3607.30 (09:36 VN)
# và 3605.29 (12:30 VN), chạm sâu vào vùng Bearish FVG H4/H1 24/11 & Flip
# Supply 3607.42 rồi bị từ chối. Sang Phiên Âu, vàng tạo các Lower High
# 3583.82 (13:00 VN) -> 3576.94 (16:30 VN), để lại Bearish FVG H1 13:00 VN
# (3575.16-3577.81) & Bearish FVG M15 17:00 VN (3566.66-3572.98), sau đó
# quét SSL về 3552.15 lúc 17:45 VN (tin BoE) và hồi lên ~3571.56 lúc 19:02 VN.
# ===========================================================================

# ---- Dealing range (SMC) ----
SMC_RANGE_HIGH = 3646.8   # Đỉnh Lower High Phiên Mỹ 24/11 (3646.76 / 3646.88): Khởi phát sóng xả xuyên 3607.4 -> 3502.7 -> 3426.35
SMC_RANGE_LOW = 3426.4    # Đáy Capitulation / SSL Sweep lập lúc 22:15 VN 25/11 (3426.35)
SMC_HTF_BIAS = "bearish"  # D1/H4 giữ cấu trúc Lower High 3646.8 -> Lower Low 3426.4 dưới áp lực Core PCE 3.3%, GDP 4.3% & FedWatch hike T12; nhịp hồi Phiên Á chạm Bearish FVG H4/H1 tại 3607.30 rồi bị từ chối tạo chuỗi Lower High Phiên Âu (3583.82 -> 3576.94)

_RANGE = SMC_RANGE_HIGH - SMC_RANGE_LOW
SMC_EQUILIBRIUM = SMC_RANGE_LOW + 0.5 * _RANGE            # ~3536.6
SMC_EQ_BAND = 0.05 * _RANGE                               # ~±11.0
SMC_OTE_SELL = (SMC_RANGE_LOW + 0.62 * _RANGE, SMC_RANGE_LOW + 0.79 * _RANGE)  # ~3563.0-3600.5
SMC_OTE_BUY = (SMC_RANGE_LOW + 0.21 * _RANGE, SMC_RANGE_LOW + 0.38 * _RANGE)   # ~3472.7-3510.2

# Vùng gốc đọc từ key map (trên xuống)
BASE_SELL_ZONES: List[Tuple[float, float, str]] = [
    (
        3613, 3647,
        "ĐỈNH RANGE 3646.8 & FLIP SUPPLY 3636.7 / BEARISH FVG H1 24/11 (3613-3647): Hợp lưu đỉnh Dealing Range "
        "24/11 (3646.76), Bearish FVG H1 09:00 VN 24/11 (3643.03-3652.79), Flip Supply 3636.7-3637.4 và mép trên "
        "chưa lấp của Bearish FVG H4 24/11 (3607.30-3615.32); vùng Short swing bảo vệ cấu trúc giảm HTF nếu giá quét vượt 3607.3",
    ),
    (
        3573, 3608,
        "BEARISH FVG H4/H1 & ĐỈNH PHIÊN Á 3607.3 / FVG H1 13:00 VN (3573-3608): Vùng canh Short ưu tiên nhất Phiên Mỹ; "
        "hợp lưu mép trên Bearish FVG M15 17:00 VN (3572.98), Bearish FVG H4 24/11 (3573.93-3615.32), Bearish FVG H1 "
        "13:00 VN 26/11 (3575.16-3577.81), đỉnh Phiên Âu (3576.94-3583.82), đỉnh Phiên Á (3605.29-3607.30) & OTE Sell "
        "(3563.0-3600.5); canh Short khi giá hồi test 3575-3585 (hoặc quét nhẹ 3584 / 3607) rồi rút râu + Bearish MSS M3-M5",
    ),
]

BASE_BUY_ZONES: List[Tuple[float, float, str]] = [
    (
        3512, 3536,
        "BULLISH FVG H1 01:00 VN & H4 00:00 VN / EQUILIBRIUM (3512-3536): Vùng canh Buy pullback đẹp nhất Phiên Mỹ; "
        "hợp lưu Bullish FVG H1 01:00 VN (3526.05-3534.96), phần dưới Bullish FVG H4 00:00 VN (3523.30-3558.48), "
        "Equilibrium (~3536.6) và mép trên Bullish FVG H1 00:00 VN / đáy Âu 25/11 (3512.35-3512.70); vào Buy khi có "
        "rút chân + Bullish MSS M3-M5 (chốt sớm 3560-3575 do thanh khoản lễ mỏng & ngược bias D1)",
    ),
    (
        3469, 3511,
        "BULLISH FVG H1 00:00 VN & FLIP SUPPORT 3502.8 / OTE BUY (3469-3511): Hợp lưu toàn bộ dải Bullish FVG H1 00:00 VN "
        "(3469.11-3512.70), dải OTE Buy (3472.7-3510.2), đáy tuần 20/11 (3502.78) & mốc tâm lý 3500.0, cùng đáy 18:45 VN "
        "25/11 (3484.24); vùng canh Buy phản ứng sâu nếu giá gãy đáy Âu 3552.15 và xả xuyên 3512",
    ),
    (
        3426, 3454,
        "SSL ĐÁY ĐÊM 25/11 3426.4 & ĐÁY 21:45 VN (3426-3454): Hợp lưu đáy quét sâu nhất 22:15 VN 25/11 "
        "(3426.35) và đáy M15 21:45 VN (3454.04); chỉ Scalp Buy khi quét kiệt lực + rút chân mạnh Reclaim",
    ),
]

BASE_AVOID_ZONES: List[Tuple[float, float, str]] = [
    (
        3548, 3572,
        "VÙNG GIẰNG CO ĐẦU PHIÊN MỸ 26/11 (3548-3572): Sau pha quét đáy Âu 3552.15 lúc 17:45 VN (tin BoE) và bật lên "
        "~3571.6 lúc 19:02 VN (chạm Bearish FVG M15 17:00 VN 3566.7-3573.0), khoảng 3548-3572 kẹp giữa đáy Âu 3551.2-3552.2 "
        "và vùng cung H1/H4 3573-3608 trong bối cảnh Mỹ nghỉ lễ Thanksgiving thanh khoản mỏng & sát tin ECB 19:30 VN; "
        "tránh đuổi Buy sát 3573+ hoặc Short sớm giữa biên, chờ vào hẳn vùng cung 3573-3608 để Short hoặc hồi sâu về 3512-3536 để Buy",
    ),
]

# Key levels plan Vàng: buy/sell/avoid và target (mục tiêu TP)
PLAN_KEYS: Dict[str, List[Tuple[float, str]]] = {
    "sell": [
        (3646.8, "BSL đỉnh Lower High Phiên Mỹ 24/11 (3646.76): Đỉnh Dealing Range hiện tại"),
        (3636.7, "Mép dưới Bearish FVG H4 19/11 (3636.83) & đỉnh H4 15:00 VN 24/11 (3637.44): Mốc Flip Supply trọng yếu"),
        (3613.2, "Mép trên Bearish FVG H1 22:00 VN 24/11 (3575.20-3613.24) & sát trần FVG H4 (3615.32)"),
        (3607.3, "BSL đỉnh Phiên Á 09:36 VN 26/11 (3607.30) trùng Flip Supply 3607.42 & FVG H4 24/11"),
        (3605.3, "BSL đỉnh trưa Phiên Á 12:30 VN 26/11 (3605.29): Đỉnh kép thanh khoản vùng 3605-3607.4"),
        (3583.8, "BSL đỉnh đầu Phiên Âu 13:00 VN 26/11 (3583.82): Kháng cự Lower High bảo vệ nhịp giảm Phiên Âu"),
        (3576.9, "Đỉnh Phiên Âu 16:30 VN (3576.94) nằm trong Bearish FVG H1 13:00 VN (3575.16-3577.81)"),
        (3573.0, "Mép trên Bearish FVG M15 17:00 VN (3566.66-3572.98) & sát mép Bearish FVG H4 (3573.93): Ngưỡng mở vùng cung"),
    ],
    "buy": [
        (3535.0, "Mép trên Bullish FVG H1 01:00 VN 26/11 (3526.05-3534.96) & sát Equilibrium (~3536.6)"),
        (3526.0, "Mép dưới Bullish FVG H1 01:00 VN 26/11 (3526.05) & nằm trong Bullish FVG H4 00:00 VN (3523.30-3558.48)"),
        (3512.7, "Mép trên Bullish FVG H1 00:00 VN 26/11 (3469.11-3512.70) & đáy Âu 25/11 (3512.35)"),
        (3502.8, "Đáy tuần 20/11 (3502.78) & mốc tâm lý 3500.0 đã được reclaim thành Flip Support"),
        (3484.2, "Đáy 18:45 VN 25/11 (3484.24) trong vùng Bullish FVG H1 00:00 VN (3469.1-3512.7)"),
        (3469.1, "Mép dưới Bullish FVG H1 00:00 VN 26/11 (3469.11)"),
        (3426.4, "SSL đáy quét sâu nhất đêm 25/11 (3426.35): Đáy Dealing Range hiện tại"),
    ],
    "avoid": [
        (3562.0, "Giữa vùng giằng co Phiên Mỹ 26/11 (3548-3572, quanh Bullish FVG M15 18:00 VN 3560.9-3563.7): Mỹ nghỉ lễ Thanksgiving thanh khoản mỏng, né đuổi lệnh giữa biên"),
    ],
    "target": [
        (3646.8, "BSL đỉnh Dealing Range 24/11 (3646.76) nếu H1/H4 đóng vượt dứt khoát 3615.5"),
        (3552.2, "Mục tiêu Short TP1 tại SSL đáy Phiên Âu 17:45 VN (3552.15) khi giá bị từ chối ở 3573-3585"),
        (3526.0, "Mục tiêu Short TP2 tại Bullish FVG H1 01:00 VN (3526.0-3535.0) nếu gãy đáy Âu 3551.2"),
        (3469.1, "Mục tiêu Short TP3 tại mép dưới FVG H1 00:00 VN (3469.1) nếu gãy hỗ trợ 3502.8"),
        (3426.4, "Mục tiêu Short mở rộng tại SSL đáy 3426.4 nếu DXY bật tăng mạnh & gãy 3469"),
    ],
}

# Liquidity pools (SMC):
SMC_LIQUIDITY: List[Tuple[str, float, str]] = [
    ("BSL", 3678.34, "Đỉnh Phiên Á 24/11 (3678.34)"),
    ("BSL", 3646.76, "Đỉnh Phiên Mỹ 16:00-19:00 VN 24/11 (3646.76 - đỉnh Dealing Range)"),
    ("BSL", 3637.44, "Đỉnh H4 15:00 VN 24/11 (3637.44 - sát Flip Supply 3636.8)"),
    ("BSL", 3615.32, "Mép trên Bearish FVG H4 24/11 (3615.32) & sát FVG H1 (3613.24)"),
    ("BSL", 3607.30, "Đỉnh cao nhất Phiên Á 09:36 VN 26/11 (3607.30 - chạm Flip Supply 3607.4)"),
    ("BSL", 3605.29, "Đỉnh trưa Phiên Á 12:30 VN 26/11 (3605.29)"),
    ("BSL", 3583.82, "Đỉnh đầu Phiên Âu 13:00 VN 26/11 (3583.82 - BSL gần nhất)"),
    ("BSL", 3576.94, "Đỉnh giữa Phiên Âu 16:30 VN 26/11 (3576.94 - trong Bearish FVG H1 13:00 VN)"),
    ("SSL", 3552.15, "Đáy quét thanh khoản Phiên Âu 17:45 VN 26/11 (3552.15 - sát đáy Á 3551.17)"),
    ("SSL", 3534.96, "Đáy hồi H1 01:00 VN 26/11 (3534.96 - mép trên Bullish FVG H1)"),
    ("SSL", 3512.70, "Mép trên Bullish FVG H1 00:00 VN 26/11 (3512.70) & đáy Âu 25/11 (3512.35)"),
    ("SSL", 3502.78, "Đáy tuần 20/11 (3502.78) & số tròn tâm lý 3500.0"),
    ("SSL", 3484.24, "Đáy 18:45 VN 25/11 (3484.24 - nằm trong Bullish FVG H1 00:00 VN)"),
    ("SSL", 3465.68, "Đáy H1 00:00 VN 26/11 (3465.68 - ngay dưới FVG 3469.1)"),
    ("SSL", 3454.04, "Đáy M15 21:45 VN 25/11 (3454.04)"),
    ("SSL", 3426.35, "Đáy thấp nhất Phiên Mỹ 22:15 VN 25/11 (3426.35 - đáy Dealing Range)"),
]

# Kịch bản SMC cho Vàng (Phiên Mỹ Thứ Năm 26/11/2026)
SMC_SCENARIOS: List[str] = [
    "A) SHORT THUẬN BIAS D1/H4 TẠI VÙNG CUNG FVG H1/H4 & OTE SELL (3573-3608) (ƯU TIÊN): Sau nhịp từ chối đỉnh Phiên Á 3607.30 và chuỗi Lower High Phiên Âu (3583.82 -> 3576.94), giá hồi lên sát Bearish FVG M15 17:00 VN (3566.7-3573.0) & Bearish FVG H1 13:00 VN (3575.2-3577.8); Phiên Mỹ chờ giá test lại 3574-3585 (hoặc quét nhẹ BSL 3583.8 / 3605-3607.3) rồi rút râu từ chối + Bearish MSS M3-M5 -> Short thuận cấu trúc giảm D1/H4, SL trên 3590.0 (hoặc trên 3616.0 nếu vào ở vùng trên), TP1 3552.2, TP2 3535.0, TP3 3512.7 / 3484.2.",
    "B) SCALP BUY PULLBACK KHI GIÁ HỒI TEST BULLISH FVG H1/H4 (3512-3536): Nếu Phiên Mỹ phá đáy 3551.2 và lùi về lấp Bullish FVG H1 01:00 VN (3526.0-3535.0) / Bullish FVG H4 (3523.3-3558.5) mà không đóng nến H1 dưới 3500, xuất hiện rút chân + Bullish MSS M3-M5 -> Buy lướt nhịp hồi tại Equilibrium, SL dưới 3508.0 (hoặc 3496.0 nếu vào sát 3512), TP1 3555, TP2 3572-3580 (giảm size vì ngược bias D1/H4 & thanh khoản lễ Thanksgiving mỏng).",
    "C) PHÁ VỠ CẤU TRÚC MỞ RỘNG (BOS): (1) Nến H1/H4 đóng dứt khoát trên 3615.5 -> Vô hiệu Bearish FVG H1/H4 24/11, mở đường quét BSL đỉnh range 3637-3646.8 và vùng 3678; (2) Nến H1 đóng dứt khoát dưới 3500.0 -> Phủ định cú hồi 26/11, rơi lại về đáy FVG 3469.1 và test lại đáy 3426.4.",
]

PLAN_KEY_BUFFER = 1.0
_ZONE_KINDS = ("buy", "sell", "avoid")
_VN_TZ = timezone(timedelta(hours=7))


def _vn(y: int, m: int, d: int, hh: int, mm: int) -> datetime:
    return datetime(y, m, d, hh, mm, tzinfo=_VN_TZ)


EVENT_RISK_WINDOWS: List[Tuple[str, datetime, datetime]] = [
    ("ECB Monetary Policy Accounts (19:30 VN) & EU Summit (T5 26/11)", _vn(2026, 11, 26, 19, 15), _vn(2026, 11, 26, 20, 15)),
    ("Mỹ đóng cửa nghỉ lễ Thanksgiving Day (thanh khoản mỏng Phiên Mỹ T5 26/11)", _vn(2026, 11, 26, 20, 30), _vn(2026, 11, 27, 1, 0)),
]


def get_event_risk_windows() -> List[Dict[str, str]]:
    """Danh sách khung giờ né tin cho snapshot/UI (ISO-8601, múi giờ VN)."""
    return [
        {"label": label, "start": start.isoformat(), "end": end.isoformat()}
        for label, start, end in EVENT_RISK_WINDOWS
    ]


def get_active_event_risk(now: Optional[datetime] = None) -> List[str]:
    """Các sự kiện đang trong khung né tin tại thời điểm now (naive datetime coi như giờ VN)."""
    if now is None:
        return []
    if now.tzinfo is None:
        now = now.replace(tzinfo=_VN_TZ)
    return [label for label, start, end in EVENT_RISK_WINDOWS if start <= now <= end]


def _fmt(level: float) -> str:
    """Định dạng mức giá giữ số thập phân có nghĩa (3975.65 -> '3975.65', 66500.0 -> '66500')."""
    return f"{level:g}"


def _level_in_base_zones(level: float) -> bool:
    for lower, upper, _ in (BASE_BUY_ZONES + BASE_SELL_ZONES + BASE_AVOID_ZONES):
        if lower <= level <= upper:
            return True
    return False


def _iter_plan_keys() -> List[Tuple[str, float, str]]:
    """Toàn bộ plan key (kind, level, note), không lọc."""
    items: List[Tuple[str, float, str]] = []
    for kind, lst in PLAN_KEYS.items():
        for lvl, note in lst:
            items.append((kind, lvl, note))
    return items


def _is_zone_derived(kind: str, level: float) -> bool:
    """Key được sinh thành zone riêng: loại vùng (buy/sell/avoid) và chưa nằm trong base zone."""
    return kind in _ZONE_KINDS and not _level_in_base_zones(level)


def _iter_plan_keys_filtered() -> List[Tuple[str, float, str]]:
    """Các key dùng để sinh zone phụ (bỏ key nằm trong base zone và key loại 'target')."""
    return [(k, lvl, n) for k, lvl, n in _iter_plan_keys() if _is_zone_derived(k, lvl)]


def get_plan_keys() -> List[Dict[str, object]]:
    """Trả về payload key levels cho snapshot/UI (đủ mọi key, kể cả key nằm trong base zone và target)."""
    return [{"level": lvl, "note": note, "kind": kind} for kind, lvl, note in _iter_plan_keys()]


def _zones_from_plan_keys(buffer: float = PLAN_KEY_BUFFER) -> Dict[str, List[Tuple[float, float, str]]]:
    """Chuyển PLAN_KEYS (loại buy/sell/avoid, chưa nằm trong base zone) thành zone hẹp."""
    zones: Dict[str, List[Tuple[float, float, str]]] = {"buy": [], "sell": [], "avoid": []}
    for kind, lvl, note in _iter_plan_keys_filtered():
        zones[kind].append((lvl - buffer, lvl + buffer, f"PLAN {_fmt(lvl)}: {note}"))
    return zones


_plan_zone_map = _zones_from_plan_keys()
BUY_ZONES: List[Tuple[float, float, str]] = BASE_BUY_ZONES + _plan_zone_map.get("buy", [])
SELL_ZONES: List[Tuple[float, float, str]] = BASE_SELL_ZONES + _plan_zone_map.get("sell", [])
AVOID_ZONES: List[Tuple[float, float, str]] = BASE_AVOID_ZONES + _plan_zone_map.get("avoid", [])


def get_smc_context(price: Optional[float] = None, now: Optional[datetime] = None) -> Dict[str, object]:
    """Payload SMC cho snapshot/UI: dealing range, premium/discount, liquidity, kịch bản, rủi ro tin."""
    zone: Optional[str] = None
    if price is not None:
        if price > SMC_EQUILIBRIUM + SMC_EQ_BAND:
            zone = "premium"
        elif price < SMC_EQUILIBRIUM - SMC_EQ_BAND:
            zone = "discount"
        else:
            zone = "equilibrium"
    return {
        "htf_bias": SMC_HTF_BIAS,
        "range_high": SMC_RANGE_HIGH,
        "range_low": SMC_RANGE_LOW,
        "equilibrium": round(SMC_EQUILIBRIUM, 1),
        "ote_sell": (round(SMC_OTE_SELL[0], 1), round(SMC_OTE_SELL[1], 1)),
        "ote_buy": (round(SMC_OTE_BUY[0], 1), round(SMC_OTE_BUY[1], 1)),
        "price_zone": zone,
        "liquidity": [
            {"kind": k, "level": lvl, "note": n}
            for k, lvl, n in sorted(SMC_LIQUIDITY, key=lambda x: -x[1])
        ],
        "scenarios": list(SMC_SCENARIOS),
        "event_risk": get_active_event_risk(now),
    }


def _signal_text(flags: Dict[str, bool]) -> str:
    if not flags:
        return "Chưa có xác nhận."
    active = [k for k, v in flags.items() if v]
    if not active:
        return "Chưa có xác nhận."
    mapping = {
        "wick_touch": "râu dài (thử phá vùng bị từ chối)",
        "sweep_reject": "quét rồi đóng lại",
        "structure_flip": "đổi cấu trúc nhỏ",
        "range_contraction": "co biên/ATR giảm",
        "compression": "độ nén thấp",
        "volume_spike": "spike volume/tick",
        "volume_fade": "volume giảm sau spike",
        "structure_break": "phá đáy/đỉnh vi mô",
        "trend_align": "bias vùng trùng EMA",
        "trend_counter": "bias vùng ngược EMA",
        "volume_reject": "giá quét biên Value Area rồi đóng lại trong value",
        "failed_break": "đóng ngoài vùng 1-2 nến",
        "reversal_signal": "nến đảo chiều",
        "retest_success": "retest mép thành công",
        "retest_fail": "retest mép thất bại",
        "bos_volume": "BOS + vol",
        "time_in_zone": "đứng vùng lâu",
        "confluence": "trùng Fib/OB",
        "liquidity_sweep": "quét thanh khoản (BSL/SSL)",
        "choch": "CHoCH/MSS (chưa rõ hướng)",
        "choch_bull": "CHoCH/MSS tăng",
        "choch_bear": "CHoCH/MSS giảm",
        "bos": "BOS",
        "displacement": "displacement (nến mạnh, để lại FVG)",
        "fvg_retest": "retest FVG",
        "ob_retest": "retest Order Block",
    }
    return "Tín hiệu: " + ", ".join(mapping.get(a, a) for a in active)


def compute_smc_alerts(
    *,
    price: Optional[float],
    reaction_flags: Optional[Dict[str, bool]] = None,
) -> List[str]:
    """Alert SMC: giá sát liquidity pool (BSL/SSL) kèm premium/discount và bias HTF.

    Hướng lệnh chỉ được gợi ý khi CHoCH/MSS ĐÚNG hướng với pool bị quét:
    quét BSL -> cần choch_bear (bán); quét SSL -> cần choch_bull (mua).
    Flag không hướng (choch / structure_flip / structure_break) chỉ nhắc xác nhận thêm.
    """
    if price is None:
        return []
    flags = reaction_flags or {}
    if not any(flags.values()):
        return []
    tol = max(price * 0.001, 0.5)
    swept = bool(flags.get("sweep_reject") or flags.get("liquidity_sweep"))
    choch_bull = bool(flags.get("choch_bull"))
    choch_bear = bool(flags.get("choch_bear"))
    choch_any = bool(flags.get("choch") or flags.get("structure_flip") or flags.get("structure_break"))
    pool_alerts: List[str] = []
    for kind, lvl, note in sorted(SMC_LIQUIDITY, key=lambda x: x[1]):
        if abs(price - lvl) > tol:
            continue
        if kind == "BSL":
            side, want_name = "bán", "giảm (bearish)"
            choch_ok, choch_opp = choch_bear, choch_bull
        else:
            side, want_name = "mua", "tăng (bullish)"
            choch_ok, choch_opp = choch_bull, choch_bear
        counter = (kind == "SSL" and SMC_HTF_BIAS == "bearish") or (kind == "BSL" and SMC_HTF_BIAS == "bullish")
        if swept and choch_ok:
            status = f"đã quét + CHoCH/MSS {want_name} đúng hướng: ưu tiên {side}"
        elif swept and choch_opp:
            status = f"đã quét nhưng CHoCH/MSS ngược hướng, chưa có cơ sở {side}; chờ thêm"
            counter = False
        elif swept and choch_any:
            status = f"đã quét + có đổi cấu trúc nhưng chưa rõ hướng: cần CHoCH/MSS {want_name} trước khi {side}"
        elif swept:
            status = f"đã quét, chờ CHoCH/MSS {want_name} LTF để {side}"
        else:
            status = "giá sát pool, chưa có quét xác nhận, chờ phản ứng"
        if counter:
            status += f" (ngược bias HTF {SMC_HTF_BIAS}, ưu tiên chốt sớm)"
        pool_alerts.append(f"[SMC {kind} {_fmt(lvl)}] {note}: {status}.")
    if not pool_alerts:
        return []
    ctx = get_smc_context(price)
    head = (
        f"[SMC XAU] Giá {price:.2f} đang ở vùng {str(ctx['price_zone']).upper()} "
        f"(EQ ~{ctx['equilibrium']}), bias HTF {SMC_HTF_BIAS}."
    )
    return [head] + pool_alerts


def compute_plan_alerts(
    *,
    price: Optional[float],
    reaction_flags: Optional[Dict[str, bool]] = None,
    now: Optional[datetime] = None,
) -> List[str]:
    # Cảnh báo tin tức không phụ thuộc giá/tín hiệu: luôn đứng đầu danh sách.
    alerts: List[str] = [
        f"⚠️ Rủi ro tin tức: {label} - né mở lệnh mới / giảm size."
        for label in get_active_event_risk(now)
    ]
    has_signal = any(reaction_flags.values()) if reaction_flags else False

    if price is None:
        return alerts
    tol = max(price * 0.001, 0.5)
    sig_txt = _signal_text(reaction_flags or {})

    def _check(zones: List[Tuple[float, float, str]], kind: str, bias: str) -> None:
        for lower, upper, label in zones:
            if not has_signal:
                continue
            if lower <= price <= upper:
                alerts.append(f"{kind} {label}: giá đang trong vùng ({price:.2f}). Ưu tiên {bias}. {sig_txt}")
            elif lower - tol <= price <= upper + tol:
                alerts.append(f"{kind} {label}: giá sát vùng ({price:.2f}), chờ phản ứng. {sig_txt}")

    _check(BUY_ZONES, "BUY", "mua")
    _check(SELL_ZONES, "SELL", "bán")
    for lower, upper, label in AVOID_ZONES:
        if not has_signal:
            continue
        if lower <= price <= upper:
            alerts.append(f"⚠️ Tránh giao dịch: {label}, giá đang trong vùng. {sig_txt}")
        elif lower - tol <= price <= upper + tol:
            alerts.append(f"⚠️ Cẩn trọng: sắp vào {label}, chờ nến xác nhận. {sig_txt}")

    # Key hit: chỉ key CHƯA có alert theo zone (key nằm trong base zone, hoặc key 'target').
    # Key đã sinh zone riêng thì note nằm sẵn trong label zone -> bỏ qua để khỏi trùng alert.
    key_hits = []
    tol_key = max(tol, PLAN_KEY_BUFFER)
    for kind, lvl, note in _iter_plan_keys():
        if not has_signal:
            continue
        if _is_zone_derived(kind, lvl):
            continue
        if abs(price - lvl) <= tol_key:
            key_hits.append((lvl, note, kind))
    key_hits = sorted(key_hits, key=lambda x: x[0])
    for lvl, note, kind in key_hits:
        alerts.append(f"[PLAN {kind.upper()} {_fmt(lvl)}] {note}")
    alerts.extend(compute_smc_alerts(price=price, reaction_flags=reaction_flags))
    return alerts


def compute_plan_alerts_all() -> List[str]:
    """Trả về toàn bộ plan notes (đã sắp xếp, đủ mọi key) để hiển thị UI."""
    notes_sorted = sorted(_iter_plan_keys(), key=lambda x: x[1])
    return [f"[PLAN {kind.upper()} {_fmt(lvl)}] {note}" for kind, lvl, note in notes_sorted]
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import List, Tuple, Optional, Dict

# ===========================================================================
# WEEKLY PLAN XAUUSD (SMC) - BẢN CẬP NHẬT: 16/11/2026 - 20/11/2026
# Cập nhật sau phiên ngày 17/11/2026. File này dành riêng cho XAUUSD (Vàng).
# Rà soát & chỉnh sửa ngày 18/11/2026 (xem GHI CHÚ RÀ SOÁT bên dưới).
#
# BỐI CẢNH THỊ TRƯỜNG & TIN TỨC VĨ MÔ (MACRO & NEWS):
# - Xu hướng HTF: D1/H4 BEARISH / ĐIỀU CHỈNH SÂU TỪ ĐỈNH.
#   + Giá vàng thế giới đang chịu áp lực điều chỉnh mạnh, dao động trong biên độ
#     $3,850 - $3,865/oz vào ngày 17/11 sau khi rơi xuống đáy thấp nhất 13 tháng
#     quanh $3,830 - $3,832/oz vào phiên thứ Hai 16/11.
#     (Một số nguồn ghi ~3,875 trong phiên 17/11 -> giá có thể đang nằm trong SUPPLY FLIP 3868-3890;
#     cập nhật lại giá thực khi vào phiên.)
#   + Nến tuần trước là Bearish Engulfing (-4.5%), cấu trúc nến đỉnh thấp dần
#     từ đỉnh chu kỳ: 4149 -> 4067 -> 4000 -> 3923.
# - Yếu tố Vĩ mô (Macro Drivers):
#   + Lạm phát sản xuất Mỹ (PPI) nóng ở mức 6.5% YoY, khiến thị trường định giá
#     Fed duy trì chính sách tiền tệ thắt chặt (Hawkish pause / khả năng tăng lãi suất).
#   + Lợi suất trái phiếu kho bạc 10 năm của Mỹ (US 10Y Yield) neo cao quanh 5.15%,
#     chỉ số đồng USD (DXY) duy trì ở mức cao nhiều tháng, gây áp lực trực tiếp lên vàng.
#   + Thị trường chứng khoán công nghệ sụt giảm (Nvidia và nhóm AI bị chốt lời lớn)
#     kích hoạt làn sóng thanh lý tài sản diện rộng để thu hồi tiền mặt.
#   + Thị trường vàng trong nước (SJC, DOJI) cũng liên tục điều chỉnh giảm giá theo thế giới.
# - Lịch tin tức kinh tế quan trọng trong tuần:
#   + T3 17/11: Doanh số bán lẻ Mỹ (Retail Sales) & Sản xuất công nghiệp.
#   + T4 18/11: Dữ liệu Khởi công nhà ở & BIÊN BẢN HỌP FOMC (~02:00 sáng T5 19/11 giờ VN).
#   + T5 19/11: Chỉ số sản xuất Philadelphia Fed (Philly Fed).
#   + T6 20/11: Tâm lý người tiêu dùng Đại học Michigan (UMich).
#   -> Quanh các mốc FOMC/Philly Fed/UMich né mở lệnh mới / giảm size (xem EVENT_RISK_WINDOWS; giờ VN, xác nhận lại trước phiên).
#
# KHUNG SMC (DEALING RANGE D1 4,149 -> 3,832):
# - Dealing range tuần: 4149 (BSL cụm đỉnh) -> 3832 (SSL đáy 13 tháng ngày 16/11).
#   Equilibrium (EQ) ~3990; Premium > 4006; Discount < 3975.
#   Giá hiện tại ~3855-3865 đang nằm ở vùng DISCOUNT sâu.
#   OTE Sell (62-79% Premium): ~4029 - 4082.
#   OTE Buy (21-38% từ đáy): ~3899 - 3952 (trùng SUPPLY LTF 3903-3930 -> chỉ để tham chiếu/đồng bộ schema với BTC,
#   không dùng làm vùng buy độc lập khi bias bearish).
#   LƯU Ý P/D: supply 3868-3890 và 3903-3930 nằm ở nửa DISCOUNT của range nên sell ở đó là bán tiếp diễn,
#   ngược nguyên tắc premium/discount -> cần sweep BSL + Bearish CHoCH rõ, giảm size, TP ngắn.
# - CHoCH/BOS (mốc xác nhận đảo cấu trúc):
#     + Nội bộ (M15/H1): đóng nến trên 3870 rồi 3903/3923 để xác nhận nhịp hồi kỹ thuật.
#     + Trung hạn: đóng nến D1 trên 4000.67 (đỉnh 12/11 + mốc số tròn) và 4020.
#     + Phá đỉnh swing: đóng nến D1 trên 4149 mới kết thúc nhịp giảm hiện tại (4149 là swing high 5-10/11,
#       KHÔNG phải đỉnh lịch sử; đảo chiều chu kỳ dài hạn cần thêm xác nhận).
#     + Bear BOS: đóng nến H4/D1 dưới 3832 -> mở rộng đà rơi tự do về 3823 / 3800 / 3790.
# GHI CHÚ RÀ SOÁT 18/11/2026 (so với bản 17/11):
# - Key "target" (mục tiêu TP / mở rộng) tách khỏi "buy": không còn phát alert "ưu tiên mua" ở mốc target.
# - Alert SMC có hướng: dùng flag choch_bull / choch_bear. CHoCH không rõ hướng chỉ cảnh báo, không gợi ý lệnh.
# - Thêm EVENT_RISK_WINDOWS + get_active_event_risk(now); compute_plan_alerts nhận thêm tham số now=.
# - Plan key nằm trong base zone vẫn có mặt ở get_plan_keys()/compute_plan_alerts_all() (không mất note).
# - Hết alert trùng (key vừa là zone vừa là key_hit); mức giá giữ số thập phân (3975.65 không còn thành 3976).
# ===========================================================================

# ---- Dealing range (SMC) ----
SMC_RANGE_HIGH = 4149.0   # BSL cụm 4147/4149 (5/11, 9/11, 10/11)
SMC_RANGE_LOW = 3832.0    # Đáy 13 tháng lập ngày 16/11
SMC_HTF_BIAS = "bearish"  # D1/H4

_RANGE = SMC_RANGE_HIGH - SMC_RANGE_LOW
SMC_EQUILIBRIUM = SMC_RANGE_LOW + 0.5 * _RANGE            # ~3990
SMC_EQ_BAND = 0.05 * _RANGE                               # ~±16
SMC_OTE_SELL = (SMC_RANGE_LOW + 0.62 * _RANGE, SMC_RANGE_LOW + 0.79 * _RANGE)  # ~4029-4082
SMC_OTE_BUY = (SMC_RANGE_LOW + 0.21 * _RANGE, SMC_RANGE_LOW + 0.38 * _RANGE)   # ~3899-3952

# Vùng gốc đọc từ key map (trên xuống)
BASE_SELL_ZONES: List[Tuple[float, float, str]] = [
    (
        4140, 4150,
        "SUPPLY LỚN / BSL 4150-4140: Cụm đỉnh swing 4147/4149 (5-10/11, không phải ATH) - ứng viên Bearish OB D1/H4; "
        "đóng nến D1 trên 4149 = phá đỉnh swing (Bullish CHoCH D1), hủy các vị thế bán theo nhịp giảm hiện tại",
    ),
    (
        round(SMC_OTE_SELL[0]), round(SMC_OTE_SELL[1]),
        f"PREMIUM OTE 62-79% ({SMC_OTE_SELL[0]:.0f}-{SMC_OTE_SELL[1]:.0f}): Vùng bán hồi đẹp nhất trong dealing range; "
        "chứa khối Bearish OB/FVG của nhịp giảm 10/11; cần quét BSL đỉnh 4067 + CHoCH LTF để vào lệnh",
    ),
    (
        3985, 4020,
        f"EQUILIBRIUM ~{SMC_EQUILIBRIUM:.0f} + BREAKER 4020-3985 (+BSL 4000.67 đỉnh 12/11, số tròn 4000): "
        "hỗ trợ cũ bị phá thủng nay chuyển thành kháng cự; quét BSL 4000 rồi từ chối là bán theo trend",
    ),
    (
        3903, 3930,
        "SUPPLY LTF 3930-3903 (+BSL đỉnh 13/11 3923, mốc bear 3903): POI bán gần; "
        "quét đỉnh 3923 rồi displacement xuống là tiếp diễn giảm; đóng H1/H4 trên 3930 = CHoCH tăng nội bộ",
    ),
    (
        3868, 3890,
        "SUPPLY FLIP 3890-3868 (vùng 3870 là kháng cự đầu tiên + đáy 3886 vừa thủng, SSL đổi vai trò): "
        "giá hồi lên vùng này bị từ chối là dấu hiệu bán ép xuống lại đáy 3832; đóng H1/H4 trên 3890 mới tính nhịp hồi mạnh",
    ),
]

BASE_BUY_ZONES: List[Tuple[float, float, str]] = [
    (
        3830, 3855,
        "SSL 3855-3830 (đáy 12/11 3852 và đáy 16/11 3832): Đã quét thanh khoản và xuất hiện nhịp rút chân; "
        "chỉ canh Buy hồi ngắn khi có Bullish CHoCH M5-M15 (đóng H1 trên 3870 rồi 3903) và giữ trên 3855; "
        "đóng nến H4/D1 dưới 3830 = Bear BOS, hủy bỏ kịch bản Buy",
    ),
    (
        3800, 3826,
        "SSL KẾ TIẾP 3826-3800 (mốc 3823 theo kịch bản mở rộng + số tròn tâm lý 3800): "
        "vùng đón thanh khoản nếu đáy 3832 bị phá vỡ; cần quét sâu rồi reclaim mới vào lệnh",
    ),
    (
        3704, 3730,
        "DISCOUNT SÂU 3730-3704: Fib 61.8% chu kỳ dài hạn ~3708 + đáy biên độ tuần ước tính; "
        "chỉ canh swing buy khi xuất hiện tín hiệu phân kỳ dương và rút râu mạnh",
    ),
]

BASE_AVOID_ZONES: List[Tuple[float, float, str]] = [
    (
        3856, 3867,
        "VÙNG NHIỄU GIỮA SSL 3855 VÀ SUPPLY FLIP 3868: Khoảng trống giữa hai POI, không có lợi thế R:R; "
        "chờ giá chạm một trong hai POI rồi mới xét lệnh",
    ),
]

# Key levels plan tuần Vàng, chia theo nhóm: buy/sell/avoid (vùng) và target (mục tiêu TP, không phải vùng vào lệnh)
PLAN_KEYS: Dict[str, List[Tuple[float, str]]] = {
    "sell": [
        (3975.65, "BSL swing 3975.65 + 3969 (test 12/11): Hồi quét đây rồi từ chối là bán theo bias giảm"),
        (3942.1, "BSL swing 3942.10: Quét đỉnh phụ rồi displacement xuống dễ về 3890/3870"),
        (3903, "Mốc Bear 3903: Ranh giới phe bán duy trì kiểm soát ngắn hạn"),
    ],
    "buy": [
        (3832, "SSL đáy tuần 3832: Mốc hỗ trợ kỹ thuật trọng yếu của tuần"),
    ],
    "avoid": [],
    "target": [
        (3790, "SSL mốc 3790: Mục tiêu mở rộng của Bear BOS (thủng sâu có thể kích hoạt rơi tự do); TP cho lệnh sell, KHÔNG phải vùng mua"),
        (3600, "SSL mục tiêu dài hạn 3600: Mốc TP/hỗ trợ lớn theo kịch bản vĩ mô; KHÔNG phải vùng mua"),
    ],
}

# Liquidity pools (SMC): (kind, level, note). BSL = buy-side (trên), SSL = sell-side (dưới)
SMC_LIQUIDITY: List[Tuple[str, float, str]] = [
    ("BSL", 4149, "Cụm đỉnh swing 4147/4149 (5-10/11); đóng D1 trên = phá đỉnh swing, kết thúc nhịp giảm hiện tại"),
    ("BSL", 4067.14, "Đỉnh 11/11 4067.14 (LH nội bộ sau dữ liệu PPI)"),
    ("BSL", 4020, "Biên trên Equilibrium / Breaker block 4020"),
    ("BSL", 4000.67, "Đỉnh 12/11 4000.67 + số tròn tâm lý 4000: đóng D1 trên = CHoCH trung hạn"),
    ("BSL", 3975.65, "Swing high 3975.65"),
    ("BSL", 3942.1, "Swing high 3942.10"),
    ("BSL", 3923.35, "Đỉnh 13/11 3923.35 (LH gần nhất khung H1/H4)"),
    ("BSL", 3903, "Mốc bear 3903 (bias giảm còn nguyên khi giá nằm dưới)"),
    ("BSL", 3886, "Đáy cũ 3886 vừa thủng, chuyển thành kháng cự"),
    ("BSL", 3870, "Kháng cự đầu tiên 3870"),
    ("SSL", 3852.47, "Đáy 12/11 3852.47 (đã quét sáng 16/11)"),
    ("SSL", 3832, "Đáy 13 tháng 16/11 ~3832 (thấp nhất hiện tại)"),
    ("SSL", 3823, "Mục tiêu thanh khoản nếu nến đóng dưới 3832"),
    ("SSL", 3800, "Số tròn tâm lý 3800"),
    ("SSL", 3790, "Mốc kích hoạt rơi tự do 3790"),
    ("SSL", 3708, "Fib thoái lui 61.8% ~3708"),
]

# Kịch bản SMC cho Vàng (Tuần 16/11 - 20/11)
SMC_SCENARIOS: List[str] = [
    "A) TIẾP DIỄN GIẢM THEO BIAS HTF: Giá hồi phục vào các vùng Supply (3868-3890 -> 3903-3930 -> EQ 3985-4020), quét BSL (3870/3923/4000) rồi xuất hiện nến Displacement giảm mạnh + Bearish CHoCH M5-M15 -> Vào lệnh Short, mục tiêu TP tại SSL 3852/3832 -> 3823 -> 3800 -> 3790. LƯU Ý P/D: supply 3868-3890 và 3903-3930 nằm ở nửa discount của range nên đây là bán tiếp diễn; chỉ vào khi có sweep BSL + Bearish CHoCH rõ, giảm size, TP1 ngắn (3852/3832); cẩn trọng relief rally / short-squeeze quanh biên bản FOMC.",
    "B) BUY HỒI NGẮN TỪ DISCOUNT / SWEEP SSL: Đã có nhịp quét đáy 3852 xuống 3832 và rút chân. Điểm vào chỉ hợp lệ khi giá quay lại vùng 3832-3860 và có Bullish CHoCH M5-M15 (giữ trên 3855) -> Scalp Buy, SL dưới râu quét (<3830), TP1 3870, TP2 3903 (dời SL về hòa vốn); TP3 3923 -> 3942 -> 3975 chỉ khi H1 đóng trên 3870 rồi 3903. KHÔNG dùng việc H1 đóng trên 3903 làm điểm vào: entry ~3903 với TP1 3923 (~20 điểm) so với SL ~50 điểm cho R:R < 0.5. Không bắt dao rơi khi chưa có xác nhận; nếu giá đang ở SUPPLY FLIP 3868-3890 thì chưa có entry buy hợp lệ.",
    "C) THỦNG ĐÁY MỞ RỘNG (BEAR BOS SÂU): Đóng nến H4/D1 dưới 3832 và retest Breaker 3832-3855 thất bại -> Bán theo quán tính giảm, mục tiêu hướng tới 3823 -> 3800 -> 3790 -> 3708.",
    "QUY TRÌNH GIAO DỊCH: Bám sát bias HTF Bearish -> Chờ giá test POI Supply/Demand -> Quét thanh khoản (BSL/SSL) -> Nến Displacement kèm CHoCH M5-M15 -> Vào lệnh ở OB/FVG -> SL ngoài đỉnh/đáy quét -> TP tại các pool thanh khoản đối diện.",
]

PLAN_KEY_BUFFER = 1.0

# Loại key trong PLAN_KEYS:
#   buy / sell / avoid = vùng vào lệnh hoặc vùng tránh (được sinh thành zone nếu chưa nằm trong base zone)
#   target             = mục tiêu TP / mở rộng, KHÔNG phải vùng vào lệnh (không sinh zone, không gợi ý mua/bán)
_ZONE_KINDS = ("buy", "sell", "avoid")

# ---- Rủi ro tin tức (giờ VN, UTC+7; xác nhận lại lịch trước phiên) ----
_VN_TZ = timezone(timedelta(hours=7))


def _vn(y: int, m: int, d: int, hh: int, mm: int) -> datetime:
    return datetime(y, m, d, hh, mm, tzinfo=_VN_TZ)


EVENT_RISK_WINDOWS: List[Tuple[str, datetime, datetime]] = [
    ("BIÊN BẢN FOMC (~02:00 T5 19/11 giờ VN)", _vn(2026, 11, 19, 1, 30), _vn(2026, 11, 19, 3, 0)),
    ("Philly Fed (~20:30 T5 19/11 giờ VN)", _vn(2026, 11, 19, 20, 15), _vn(2026, 11, 19, 21, 15)),
    ("UMich (~22:00 T6 20/11 giờ VN)", _vn(2026, 11, 20, 21, 45), _vn(2026, 11, 20, 22, 45)),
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
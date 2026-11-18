from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import List, Tuple, Optional, Dict

# ===========================================================================
# WEEKLY PLAN BTCUSD (SMC) - BẢN CẬP NHẬT: 16/11/2026 - 20/11/2026
# Cập nhật sau phiên ngày 17/11/2026. File này dành riêng cho BTCUSDc / Bitcoin.
# Rà soát & chỉnh sửa ngày 18/11/2026 (xem GHI CHÚ RÀ SOÁT bên dưới).
#
# BỐI CẢNH THỊ TRƯỜNG & TIN TỨC VĨ MÔ (MACRO & NEWS):
# - Xu hướng HTF: D1/H4 BEARISH / CONSOLIDATION Ở ĐÁY.
#   + Bitcoin đã có 6 tuần giảm liên tiếp (-13% đến -14% trong tuần trước),
#     bị bán tháo từ vùng đỉnh >$80,000 hồi đầu tháng 10 xuống mức thấp nhất
#     vào cuối tuần (15-16/11) quanh $62,000.
#   + Giá hiện đang tích lũy giằng co hẹp trong biên độ $64,000 - $65,000,
#     gặp cản cứng tại mốc kháng cự tâm lý và Fib 78.6% hồi phục ($65,100).
#   + Vốn hóa toàn thị trường crypto co hẹp về ~$1.3 nghìn tỷ.
# - Dòng tiền & Tổ chức (Institutional Flows):
#   + Quỹ US Spot Bitcoin ETF ghi nhận chuỗi rút ròng liên tiếp 7 phiên,
#     tuần qua rút ròng kỷ lục ~$1.07 tỷ; tổng rút ròng trong tháng vượt $1.9 tỷ.
#   + Đợt sập cuối tuần kích hoạt thanh lý đòn bẩy phái sinh (liquidations)
#     hơn $2 tỷ, quét sạch phần lớn vị thế Long đòn bẩy cao.
# - Áp lực Vĩ mô (Macro Pressure):
#   + Lạm phát sản xuất Mỹ (PPI) nóng ở mức 6.5% YoY, dập tắt kỳ vọng nới lỏng
#     tiền tệ của Fed.
#   + Lợi suất trái phiếu kho bạc Mỹ 10Y vượt 5.15%, chỉ số DXY neo ở đỉnh cao.
#   + Làn sóng bán tháo từ cổ phiếu công nghệ AI (Nvidia sụt giảm) lan sang crypto
#     buộc các tổ chức phải bán thanh lý tài sản để bổ sung ký quỹ (cash call).
# - LỊCH TIN ẢNH HƯỞNG (giờ VN, xác nhận lại trước phiên): BIÊN BẢN FOMC ~02:00 T5 19/11;
#   Philly Fed ~20:30 T5 19/11; UMich ~22:00 T6 20/11. Quanh các mốc này né mở lệnh mới / giảm size
#   (xem EVENT_RISK_WINDOWS).
# - Kịch bản cơ sở tuần (Consensus):
#   + Thị trường vận động chủ đạo trong biên độ $60,000 - $68,000.
#   + Thiếu vắng dòng tiền lớn mua đuổi, ưu tiên canh bán hồi ở vùng OTE Premium
#     và chỉ mua lướt ngắn (Scalp Buy) khi có tín hiệu quét thanh khoản đáy (SSL).
#
# KHUNG SMC (HTF DEALING RANGE 68,000 -> 62,000):
# - Dealing range tuần: 68,000 (BSL cựu 200-week MA) -> 62,000 (SSL đáy tuần).
#   Equilibrium (EQ) ~65,000; Premium > 65,300; Discount < 64,700.
#   OTE Sell (62-79% Premium): ~65,720 - 66,740.
#   OTE Buy (21-38% từ đáy): ~63,260 - 64,280; vùng đáy sâu hơn (61.8k-62.5k) xử lý riêng bằng SSL 62k.
#   LƯU Ý NEO RANGE: 68,000 là vùng hợp lưu 200W MA (indicator), KHÔNG phải swing high cấu trúc;
#   swing H4 gần nhất nằm cao hơn (BSL 72,500). Premium/Discount/OTE tính theo range thực dụng 62k-68k;
#   nếu neo vào 72.5k thì EQ ~67,250 và toàn bộ vùng sell phải dịch lên -> cần xác nhận lại neo.
# - CHoCH/BOS (để đổi bias):
#     + Nội bộ (M15/H1): đóng nến trên 65,300 rồi 66,500 để mở nhịp hồi lên 68k.
#     + Bear BOS: đóng nến H4/D1 dưới 62,000 -> mở rộng đà bán tháo về 60,000 / 58,500.
#     + Đảo cấu trúc HTF: đóng nến D1 trên 68,000 mới thoát khỏi xu hướng giảm dài hạn.
# GHI CHÚ RÀ SOÁT 18/11/2026 (so với bản 17/11):
# - Key "target" (mục tiêu TP / mở rộng) tách khỏi "buy": không còn phát alert "ưu tiên mua" ở mốc target.
# - Alert SMC có hướng: dùng flag choch_bull / choch_bear. CHoCH không rõ hướng chỉ cảnh báo, không gợi ý lệnh.
# - Thêm EVENT_RISK_WINDOWS + get_active_event_risk(now); compute_plan_alerts nhận thêm tham số now=.
# - Plan key nằm trong base zone vẫn có mặt ở get_plan_keys()/compute_plan_alerts_all() (không mất note).
# - Hết alert trùng (key vừa là zone vừa là key_hit); mức giá giữ số thập phân (3975.65 không còn thành 3976).
# ===========================================================================

# ---- Dealing range (SMC) ----
SMC_RANGE_HIGH = 68000.0  # Hợp lưu cựu 200W MA (indicator, không phải swing structure - xem LƯU Ý NEO RANGE)
SMC_RANGE_LOW = 62000.0   # SSL đáy tuần (15-16/11)
SMC_HTF_BIAS = "bearish"  # D1/H4

_RANGE = SMC_RANGE_HIGH - SMC_RANGE_LOW
SMC_EQUILIBRIUM = SMC_RANGE_LOW + 0.5 * _RANGE            # ~65000
SMC_EQ_BAND = 0.05 * _RANGE                               # ~±300
SMC_OTE_SELL = (SMC_RANGE_LOW + 0.62 * _RANGE, SMC_RANGE_LOW + 0.79 * _RANGE)  # ~65720 - 66740
SMC_OTE_BUY = (SMC_RANGE_LOW + 0.21 * _RANGE, SMC_RANGE_LOW + 0.38 * _RANGE)   # ~63260 - 64280

# Vùng gốc đọc từ key map (trên xuống)
BASE_SELL_ZONES: List[Tuple[float, float, str]] = [
    (
        67500, 68500,
        "SUPPLY HTF / CỰU 200W MA 68k (67.5k-68.5k): Mốc hỗ trợ chu kỳ nhiều năm vừa bị thủng, "
        "nay chuyển thành kháng cự cực mạnh; nếu giá hồi về đây từ chối là cơ hội bán theo trend lớn; "
        "đóng nến D1 trên 68,000 = Bullish CHoCH HTF, ngừng mọi lệnh bán",
    ),
    (
        round(SMC_OTE_SELL[0]), round(SMC_OTE_SELL[1]),
        f"PREMIUM OTE 62-79% ({SMC_OTE_SELL[0]:.0f}-{SMC_OTE_SELL[1]:.0f}): Vùng bán hồi đẹp nhất tuần; "
        "chứa khối Bearish OB và FVG khung H4 tạo ra sau cú sập cuối tuần; "
        "cần quét thanh khoản BSL đỉnh phụ + Bearish CHoCH M5-M15 để vào lệnh Short",
    ),
    (
        64800, 65300,
        f"EQUILIBRIUM ~{SMC_EQUILIBRIUM:.0f} (64.8k-65.3k): Vùng tranh chấp cân bằng và mốc cản Fib 78.6% hồi phục; "
        "nơi tập trung khối lượng giao dịch giằng co giữa phe Short chốt lời và phe bắt đáy; "
        "quét đỉnh 65.2k rồi rút râu là dấu hiệu tiếp diễn giảm",
    ),
]

BASE_BUY_ZONES: List[Tuple[float, float, str]] = [
    (
        round(SMC_OTE_BUY[0]), round(SMC_OTE_BUY[1]),
        f"DISCOUNT DEMAND ({SMC_OTE_BUY[0]:.0f}-{SMC_OTE_BUY[1]:.0f}): Vùng cầu hồi ngắn hạn trong dealing range; "
        "chỉ canh lướt ngắn (Scalp Buy) khi có tín hiệu phân kỳ hoặc rút chân mạnh",
    ),
    (
        61800, 62500,
        "SSL ĐÁY TUẦN 62k (61.8k-62.5k): Vùng đáy thấp nhất tuần đã lập ngày 15-16/11; "
        "nếu giá quay lại quét thanh khoản dưới 62k rồi bật tăng đóng cửa lại phía trên (reclaim) "
        "kèm Bullish CHoCH M5/M15 -> Vào lệnh Buy hồi, TP về EQ 65k; SL ngoài râu quét; đóng H4 dưới 62k = Bear BOS, hủy kịch bản Buy",
    ),
    (
        59500, 60500,
        "DISCOUNT SÂU / SỐ TRÒN TÂM LÝ 60k (59.5k-60.5k): Hỗ trợ cứng của chu kỳ; "
        "vùng phòng thủ lớn của các tổ chức và mỏ đào (miners); "
        "chỉ canh quét thanh khoản rồi reclaim, tuyệt đối không bắt dao rơi khi đang rơi tự do",
    ),
]

BASE_AVOID_ZONES: List[Tuple[float, float, str]] = [
    (
        64300, 64700,
        "VÙNG CHOPPY / NHIỄU GIỮA RANGE (64.3k-64.7k): Vùng không có lợi thế R:R; dễ bị quét 2 đầu",
    )
]

# Key levels plan tuần BTC, chia theo nhóm: buy/sell/avoid (vùng) và target (mục tiêu TP, không phải vùng vào lệnh)
PLAN_KEYS: Dict[str, List[Tuple[float, str]]] = {
    "sell": [
        (68000, "BSL mốc 200W MA 68k: Kháng cự kỹ thuật lớn nhất; đóng D1 trên mới xác nhận đảo chiều"),
        (66500, "BSL swing high 66.5k: Đỉnh FVG H4; quét râu rồi displacement xuống là cơ hội bán"),
        (65200, "Kháng cự ngắn hạn 65.2k: Đỉnh hồi phục phiên Á; mốc kích hoạt bán tiếp diễn"),
    ],
    "buy": [
        (62000, "SSL đáy tuần 62k: Canh sweep + reclaim nến M15/H1 để mua hồi"),
        (60000, "SSL mốc số tròn 60k: Chốt chặn tâm lý cực kỳ quan trọng của toàn thị trường"),
    ],
    "avoid": [
        (64500, "Mốc giữa 64.5k: Biên độ hẹp, không vào lệnh mới"),
    ],
    "target": [
        (58500, "SSL mở rộng 58.5k: Mục tiêu TP nếu thủng 60k (Bear BOS); KHÔNG phải vùng mua"),
    ],
}

# Liquidity pools (SMC): (kind, level, note). BSL = buy-side (trên), SSL = sell-side (dưới)
SMC_LIQUIDITY: List[Tuple[str, float, str]] = [
    ("BSL", 72500, "Đỉnh swing H4 / Cản SuperTrend 72.5k"),
    ("BSL", 68000, "Cựu 200-week MA 68k (đã thủng, đổi vai trò kháng cự mạnh)"),
    ("BSL", 66500, "Đỉnh FVG H4 66.5k (vùng OTE Sell sâu)"),
    ("BSL", 65200, "Đỉnh hồi phục ngắn hạn 65.2k"),
    ("SSL", 64000, "Biên dưới vùng đi ngang 64k"),
    ("SSL", 62000, "Đáy tuần 15-16/11 62k (thấp nhất nhiều tháng, tập trung nhiều Stop Loss)"),
    ("SSL", 60000, "Số tròn tâm lý 60k (hỗ trợ cứng của chu kỳ 2026)"),
    ("SSL", 58500, "Mốc Fib mở rộng 127.2% quanh 58.5k"),
]

# Kịch bản SMC cho BTC (Tuần 16/11 - 20/11)
SMC_SCENARIOS: List[str] = [
    "A) TIẾP DIỄN GIẢM THEO BIAS HTF: Giá hồi lên vùng Supply OTE (65.7k - 66.8k) hoặc quét BSL 65.2k rồi xuất hiện nến Displacement giảm mạnh để lại FVG + Bearish CHoCH M5-M15 -> Vào lệnh Short, mục tiêu TP tại SSL 64000 -> 62000 -> 60000.",
    "B) BUY HỒI TỪ DISCOUNT / SWEEP SSL ĐÁY: Giá kiểm tra lại hoặc quét thủng đáy 62000 lấy thanh khoản SSL rồi rút chân nhanh chóng (reclaim) kèm Bullish CHoCH M5/M15 -> Vào lệnh Scalp Buy hồi ngắn hạn về vùng EQ 65000 -> 66500 (chốt lời sớm, không gồng ngược bias HTF); nếu H4 đóng dưới 62000 -> hủy kịch bản này, chuyển sang C.",
    "C) THỦNG ĐÁY MỞ RỘNG (BEAR BOS SÂU): Đóng nến H4/D1 dứt khoát dưới 62000 và retest vùng breaker 62000-62500 thất bại -> Bán tiếp diễn theo cấu trúc giảm mới, hướng về vùng hỗ trợ số tròn 60000 và 58500.",
    "QUY TRÌNH GIAO DỊCH: Chờ giá tiếp cận POI Premium/Discount -> Xác nhận Liquidity Sweep (quét râu) -> Chờ nến Displacement (≥ 0.5x ATR) kèm CHoCH -> Vào lệnh tại OB/FVG hồi quy -> SL ngoài râu quét -> TP theo các mốc pool đối diện.",
]

PLAN_KEY_BUFFER = 20.0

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
    tol = max(price * 0.001, 15.0)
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
        f"[SMC BTC] Giá {price:.2f} đang ở vùng {str(ctx['price_zone']).upper()} "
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
    tol = max(price * 0.001, 15.0)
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
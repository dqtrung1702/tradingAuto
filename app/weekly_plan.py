from __future__ import annotations

from typing import List, Tuple, Optional, Dict

# ===========================================================================
# WEEKLY PLAN XAUUSD: 26/10/2026 - 31/10/2026
# Cập nhật file này mỗi tuần theo plan mới.
#
# Bối cảnh (tính đến 27-28/10/2026):
# - Vàng giảm mạnh tuần trước (19-23/10): thủng MA100/200 H1 vùng 4153 (19/10),
#   thủng đáy đầu tháng 4065.94 (22/10), quét xuống đáy 3974 (23/10) rồi bật.
# - 27/10: hồi lên test MA100 H1 ~4043 (barometer ngắn hạn).
# - Bias: SELL-ON-RALLY khi còn dưới 4043-4065 / 4096-4117; chỉ đổi sang buy
#   khi giữ được 4000 + lấy lại 4065.94 (đáy cũ bị phá).
# - Macro: Fed họp 27-28/10 (quyết định ~01:00 sáng 29/10 giờ VN), lợi suất
#   10Y quanh/trên 5%, căng thẳng Mỹ-Iran. Né vào lệnh sát giờ tin.
#
# LƯU Ý: các vùng dưới đây dựng từ level kỹ thuật công khai (swing, MA H1/D1,
# số tròn). Hãy đối chiếu/chỉnh lại theo key map & liquidity map của bạn.
# ===========================================================================

# Vùng gốc đọc từ key map (trên xuống)
BASE_SELL_ZONES: List[Tuple[float, float, str]] = [
    (
        4220, 4235,
        "KHÁNG CỰ LỚN 4235-4220: vùng bị bán chặn nhiều lần từ đầu tháng 10 + MA100 D1 ~4232; "
        "bị chặn thì quay về 4150/4100; phá và giữ được thì map 4300",
    ),
    (
        4096, 4117,
        "Thanh khoản BÁN 4117-4096: MA200 H1 ~4096 + vùng hỗ trợ 4100-4117 cũ đã bị phá (đảo vai trò); "
        "từ chối ở đây ưu tiên short về 4065/4043; phá được thì lên 4153",
    ),
    (
        4060, 4066,
        "Thanh khoản BÁN 4066-4060: đáy đầu tháng 4065.94 bị thủng -> thành kháng cự; "
        "hồi lên bị từ chối rồi thì về 4043/4023; reclaim và giữ được mới tính đảo bias",
    ),
]

BASE_BUY_ZONES: List[Tuple[float, float, str]] = [
    (
        3974, 4000,
        "Pivot 4000: vùng chú ý 4000-3974 (đáy 3974 ngày 23/10, bật từ 3986); "
        "quét 3974 rồi đóng lại trên 4000 ưu tiên buy hồi; cần trigger rõ vì xu hướng vẫn giảm",
    ),
    (
        3942, 3960,
        "Hỗ trợ lớn 3960-3942: swing low tháng 6-7 (đáy tháng 7 ~3960); "
        "quét không thấp hơn 3942 thì giữ buy; thủng và giữ dưới -> mở đường về sâu hơn",
    ),
    (
        3885, 3900,
        "Buy sâu 3900-3885 (mốc tâm lý 3900, KHÔNG có nguồn kỹ thuật cụ thể, tự cân nhắc): "
        "chỉ canh nếu 3942 thủng; cần sweep + đóng lại mới vào",
    ),
]

BASE_AVOID_ZONES: List[Tuple[float, float, str]] = []

# Key levels plan tuần, chia theo nhóm: buy/sell/avoid
PLAN_KEYS: Dict[str, List[Tuple[float, str]]] = {
    "sell": [
        (4300, "TP mở rộng/mục tiêu nếu phá và giữ KHÁNG CỰ LỚN 4235-4220"),
        (4200, "Kháng cự tâm lý 4200 (bị từ chối nhiều lần đầu tháng); hồi lên đây thiên về short nếu chưa phá"),
        (4153, "Vùng MA100/200 H1 bị thủng 19/10; hồi về đây bị từ chối là canh short"),
        (4043, "MA100 H1 (barometer): hồi lên rồi đóng lại dưới = failed break -> short về 4000/3974; Limit SELL 4043 SL 4048"),
        (4023, "Kháng cự nhỏ 4023 (swing 4018.79-4023.48); buy hồi mà không vượt được thì chuyển sang bán"),
    ],
    "buy": [
        (4019, "Giữ trên 4018.79 mới xây nền hồi; thủng lại thì quay về 4000/3974"),
        (3850, "Kịch bản thủng sâu 3942-3960/3900: canh sweep 3850 (mốc tâm lý, tự xác nhận)"),
    ],
    "avoid": [],
}

PLAN_KEY_BUFFER = 1.0  # biên ± quanh plan key để tạo zone


def _level_in_base_zones(level: float) -> bool:
    for lower, upper, _ in (BASE_BUY_ZONES + BASE_SELL_ZONES + BASE_AVOID_ZONES):
        if lower <= level <= upper:
            return True
    return False


def _iter_plan_keys_filtered() -> List[Tuple[str, float, str]]:
    """Trả về danh sách (kind, level, note) đã lọc bỏ key nằm trong zone sẵn có."""
    items: List[Tuple[str, float, str]] = []
    for kind, lst in PLAN_KEYS.items():
        for lvl, note in lst:
            if _level_in_base_zones(lvl):
                continue
            items.append((kind, lvl, note))
    return items

def get_plan_keys() -> List[Dict[str, object]]:
    """Trả về payload key levels cho snapshot/UI."""
    res: List[Dict[str, object]] = []
    for kind, lvl, note in _iter_plan_keys_filtered():
        res.append({"level": lvl, "note": note, "kind": kind})
    return res


def _zones_from_plan_keys(buffer: float = PLAN_KEY_BUFFER) -> Dict[str, List[Tuple[float, float, str]]]:
    """Chuyển PLAN_KEYS thành các zone hẹp để đưa vào BUY/SELL/AVOID."""
    zones: Dict[str, List[Tuple[float, float, str]]] = {"buy": [], "sell": [], "avoid": []}
    for kind, lvl, note in _iter_plan_keys_filtered():
        lower = lvl - buffer
        upper = lvl + buffer
        label = f"PLAN {kind.upper()} {lvl:.0f}: {note}"
        zones.setdefault(kind, []).append((lower, upper, label))
    return zones


_plan_zone_map = _zones_from_plan_keys()
BUY_ZONES: List[Tuple[float, float, str]] = BASE_BUY_ZONES + _plan_zone_map.get("buy", [])
SELL_ZONES: List[Tuple[float, float, str]] = BASE_SELL_ZONES + _plan_zone_map.get("sell", [])
AVOID_ZONES: List[Tuple[float, float, str]] = BASE_AVOID_ZONES + _plan_zone_map.get("avoid", [])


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
        "volume_reject": "giá quét lên trên Value Area High (VAH) hoặc xuống dưới Value Area Low (VAL) để lấy thanh khoản, sau đó nến đóng lại bên trong vùng giá trị (value area). Đây là tín hiệu từ chối/failed auction: thị trường thử phá biên của vùng giá trị nhưng không giữ được, thường gợi ý đảo chiều ngắn hạn về phía trong value.",
        "failed_break": "đóng ngoài vùng 1-2 nến",
        "reversal_signal": "nến đảo chiều",
        "retest_success": "retest mép thành công",
        "retest_fail": "retest mép thất bại",
        "bos_volume": "BOS + vol",
        "time_in_zone": "đứng vùng lâu",
        "confluence": "trùng Fib/OB",
    }
    return "Tín hiệu: " + ", ".join(mapping.get(a, a) for a in active)


def compute_plan_alerts(
    *,
    price: Optional[float],
    reaction_flags: Optional[Dict[str, bool]] = None,
) -> List[str]:
    alerts: List[str] = []
    has_signal = any(reaction_flags.values()) if reaction_flags else False

    if price is None:
        return []  # không alert nếu chưa có giá
    tol = max(price * 0.001, 0.5)  # 0.1% hoặc tối thiểu 0.5 giá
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
    # Chỉ thêm key/zone plan khi giá nằm trong/ sát mốc plan
    key_hits = []
    tol_key = max(tol, PLAN_KEY_BUFFER)
    for kind, lvl, note in _iter_plan_keys_filtered():
        if not has_signal:
            continue
        if abs(price - lvl) <= tol_key:
            key_hits.append((lvl, note, kind))
    key_hits = sorted(key_hits, key=lambda x: x[0])
    for lvl, note, kind in key_hits:
        alerts.append(f"[PLAN {kind.upper()} {lvl:.0f}] {note}")
    return alerts


def compute_plan_alerts_all() -> List[str]:
    """Trả về toàn bộ plan notes (đã sắp xếp) để hiển thị UI."""
    notes_sorted = sorted(_iter_plan_keys_filtered(), key=lambda x: x[1])
    return [f"[PLAN {kind.upper()} {lvl:.0f}] {note}" for kind, lvl, note in notes_sorted]
from __future__ import annotations

from typing import List, Tuple, Optional, Dict

# Cập nhật file này mỗi tuần theo plan mới.
# Vùng gốc đọc từ key map (trên xuống)
BASE_SELL_ZONES: List[Tuple[float, float, str]] = [
    (
        4745,4762,
        "SIÊU THANH KHOẢN 4762-4745: phá lên -> 4900/5000; bị chặn có thể chỉnh 4710→4664→4625→4610→4553→4485",
    ),
    (
        4647,4654,
        "Thanh khoản BÁN 4647-4654: lực bán khóa dưới 4654 (có wick 4666); phá được thì map 4673 rồi 4710",
    ),
    (
        4575,4586,
        "Thanh khoản BÁN 4586-4575: phản ứng mạnh khi rút râu 4586; đụng bật xuống hoặc phá qua chạy tiếp",
    ),
]

BASE_BUY_ZONES: List[Tuple[float, float, str]] = [
    (
        4513,4516,
        "Vùng chú ý 4516-4513: giữ được ưu tiên buy; quét 4497 dễ nhúng 4470-4475 rồi bật (limit BUY 4515, SL ghi 4612 có thể nhầm)",
    ),
    (
        4432,4443,
        "Thanh khoản MUA 4443-4432: support lớn, quét không thấp hơn vùng này thì giữ buy; limit BUY 4440 SL 4437",
    ),
    (
        4358,4367,
        "Thanh khoản MUA sâu 4367-4358: swing lên 4400/4500/4700 nếu giữ 4333; quét không sâu hơn 4331; thủng dễ về 4307/4274 (limit BUY 4366 SL 4362, 4333 SL 4330)",
    ),
]

BASE_AVOID_ZONES: List[Tuple[float, float, str]] = []

# Key levels plan tuần, chia theo nhóm: buy/sell/avoid
PLAN_KEYS: Dict[str, List[Tuple[float, str]]] = {
    "sell": [
        (5000, "TP mở rộng nếu phá SIÊU THANH KHOẢN 4762-4745"),
        (4900, "TP mở rộng nếu phá SIÊU THANH KHOẢN 4762-4745"),
        (4710, "Mốc chỉnh nếu 4762-4745 giữ; cũng là mục tiêu sau khi phá 4647-4654"),
        (4673, "Sau khi vượt 4647-4654 thường kiểm tra 4673 trước khi lên 4710"),
        (4664, "Limit SELL 4664 SL 4667, TP 10-15-20-40-80"),
        (4646, "Limit SELL 4646 SL 4649, TP 10-15-20-40-80"),
        (4625, "Nhịp chỉnh tiếp nếu 4762-4745 giữ; canh phản ứng/TP short"),
        (4610, "Limit SELL 4610 SL 4613, TP 10-15-20-40-80"),
        (4557, "Limit SELL 4557 SL 4560, TP 10-15-20-40-80"),
        (4553, "Limit SELL 4553 SL 4557, TP 10-15-20-40-80"),
        (4537, "Limit SELL 4537 SL 4542, TP 10-15-20-40-80"),
        (4485, "Target sâu nếu SIÊU THANH KHOẢN bị chặn"),
    ],
    "buy": [
        (4585, "Limit BUY 4585 SL 4582 (chỉ khi có trigger vì sát vùng bán)"),
        (4570, "Limit BUY 4570 SL 4567, sát vùng bán 4586-4575 cần tín hiệu rõ"),
        (4497, "Nếu thủng 4513: target đầu tiên; có thể nhúng tiếp 4470-4475 rồi bật"),
        (4473, "Vùng 4470-4475: chờ sweep + trigger buy sau khi mất 4513/4497"),
        (4416, "Limit BUY 4416 SL 4413, TP 10-15-20-40-80"),
        (4333, "Limit BUY 4333 SL 4330; giữ được 4333 bật mạnh (deep buy)"),
        (4331, "Mức quét tối đa deep buy; mất 4331 dễ về 4307/4274"),
        (4307, "Kịch bản thủng sâu 4367-4358/4331: canh sweep 4307"),
        (4274, "Kịch bản thủng sâu hơn nữa sau 4331/4307"),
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

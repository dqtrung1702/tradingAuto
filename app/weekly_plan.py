from __future__ import annotations

from typing import List, Tuple, Optional, Dict

# ===========================================================================
# WEEKLY PLAN XAUUSD: 09/11/2026 - 13/11/2026
# Cập nhật file này mỗi tuần theo plan mới.
# (Cập nhật giữa tuần, sau phiên CPI 10/11/2026.)
#
# Diễn biến:
# - Tuần 2-6/11: bật từ đáy năm 3870 (30/10), đỉnh 4146 (5/11); NFP mạnh 6/11
#   kéo kỳ vọng Fed tăng lãi suất 9/12, đóng tuần ~4070.
# - T2 9/11: +1.5-2%, chạm 4149 (đỉnh 3 tuần) rồi bị bán chặn (USD yếu, dầu giảm
#   vì kỳ vọng thỏa thuận Mỹ-Iran, PBoC mua thêm vàng).
# - T3 10/11: CPI tháng 10 nóng (+0.4% m/m vs 0.3%; core +0.3% vs 0.2%), lợi suất
#   10Y >5%, Waller/Logan ủng hộ thắt chặt (có nhắc khả năng 50bp). Vàng giảm
#   ~3% từ 4146 xuống ~4020.
# - Kỹ thuật: dưới MA50/100/200 D1 (~4201/4191/~4455); 4056-4070 (MA20 D1/
#   Bollinger giữa) đã bị thủng; hỗ trợ 4000-4020, tiếp theo 3910-3886.
# - Bias: SELL-ON-RALLY dưới 4100 khi chưa lấy lại 4056-4070. Chỉ buy khi có
#   sweep + trigger rõ ở 4000-4020 / vùng sâu, không bắt dao rơi.
# - Lịch: dữ liệu 12-13/11 (PPI, bán lẻ, Fed speakers) mình CHƯA xác nhận lịch,
#   hãy kiểm tra. Fed họp 8-9/12 vẫn là trục chính của thị trường.
#
# LƯU Ý: các vùng dựng từ level kỹ thuật công khai (swing, MA, Fib, số tròn).
# Hãy đối chiếu với key map và liquidity map của bạn.
# ===========================================================================

# Vùng gốc đọc từ key map (trên xuống)
BASE_SELL_ZONES: List[Tuple[float, float, str]] = [
    (
        4140, 4150,
        "KHÁNG CỰ LỚN 4150-4140: đỉnh 3 tuần (4146 ngày 5/11, 4149 ngày 9/11) bị từ chối 2 lần; "
        "bị chặn lại thì quay về 4100/4060; phá và giữ trên 4150 thì map 4191-4201 (MA50/100 D1)",
    ),
    (
        4085, 4100,
        "Thanh khoản BÁN 4100-4085: mốc tròn 4100 + hỗ trợ 4088 trước CPI vừa bị thủng (đảo vai trò); "
        "hồi lên bị từ chối ưu tiên short về 4056/4020",
    ),
    (
        4056, 4070,
        "Kháng cự gần 4070-4056: MA20 D1/Bollinger giữa ~4061 + đóng tuần 6/11 ~4070 bị thủng sau CPI; "
        "hồi yếu không lấy lại được là tiếp diễn giảm; lấy lại và giữ được thì nghiêng sang hồi kỹ thuật",
    ),
]

BASE_BUY_ZONES: List[Tuple[float, float, str]] = [
    (
        4000, 4020,
        "Vùng chú ý 4020-4000: hỗ trợ ngay sau CPI + mốc tâm lý 4000; "
        "giữ được và đóng lại trên 4020 mới tính buy hồi về 4056; "
        "đóng H4/D1 dưới 4000 thì bỏ kịch bản buy, chuyển sang bán hồi",
    ),
    (
        3886, 3910,
        "Hỗ trợ lớn 3910-3886: vùng hỗ trợ kế tiếp nếu thủng 4000 + đáy 28/10/2025 (3886.46); "
        "quét không sâu hơn 3886 rồi đóng lại thì buy bật; cần trigger",
    ),
    (
        3860, 3872,
        "Buy sâu 3872-3860: đáy năm 3870 (30/10); thủng và giữ dưới thì mở đường về 3708; "
        "chỉ canh sweep + đóng lại, không bắt đáy",
    ),
]

BASE_AVOID_ZONES: List[Tuple[float, float, str]] = []

# Key levels plan tuần, chia theo nhóm: buy/sell/avoid
PLAN_KEYS: Dict[str, List[Tuple[float, str]]] = {
    "sell": [
        (4220, "Biên trên Bollinger D1 ~4220: trần hồi mở rộng nếu phá 4150; chưa phá thì vẫn canh bán hồi"),
        (4201, "Hợp lưu MA50/100 D1 (~4191-4201): đóng D1 trên đây mới đổi cấu trúc sang hồi mạnh"),
    ],
    "buy": [
        (3975, "Mốc 3975 (swing đã thủng, đáy 23/10): thủng 4000 thì canh phản ứng; cần trigger rõ"),
        (3942, "Swing 3942.10: hỗ trợ giữa 3975 và 3910, thủng thì về 3886"),
        (3708, "Fib 61.8% dài hạn ~3707.8: mục tiêu sâu nếu thủng đáy 3870; chỉ theo dõi, không bắt đáy"),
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
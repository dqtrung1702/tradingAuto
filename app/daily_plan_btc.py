from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import List, Tuple, Optional, Dict

# ===========================================================================
# DAILY PLAN BTCUSDc (SMC) - PHIÊN MỸ THỨ NĂM 26/11/2026 (19:00 VN)
# Cập nhật dòng tiền & phái sinh Phiên Mỹ 26/11: Spot BTC ETF Mỹ (Farside
# Investors) tiếp tục rút ròng -$453M (riêng IBIT rút ~$329.7M), đánh dấu
# chuỗi 7 ngày rút ròng liên tiếp và đẩy tổng mức rút tháng 11 vượt $5.3B-
# $5.4B (kỷ lục lịch sử, vượt kỷ lục $4.51B tháng 6/2026). Trên CoinGlass
# (26/11), Open Interest giữ quanh ~$38.6B-$38.9B (đã flush bớt đòn bẩy),
# Funding Rate (OI-weighted) hạ nhiệt sát nền trung tính ~0.0018%-0.009%
# (không còn quá nóng Long). Thanh lý 24h đạt ~$264M riêng BTC (~$143M Short
# vs ~$120M Long; toàn thị trường ~$691M) sau cú short-covering từ $57.2k.
# Tâm điểm lớn ngày mai là đáo hạn Options tháng 11 trên Deribit lúc 15:00 VN
# Thứ Sáu 27/11 (~$6.5B-$7.0B BTC OI, tổng ~$7.0B-$7.6B BTC+ETH), Put/Call OI
# ratio 0.85-0.89 với khối lượng Put phòng thủ tập trung cực dày tại $60,000
# (~$900M OI). Vĩ mô: Mỹ đóng cửa nghỉ lễ Thanksgiving cả ngày 26/11 (thanh
# khoản mỏng), US 10Y Yield hạ nhiệt nhẹ về ~4.81%-4.84% và DXY ~103.61;
# lúc 19:30 VN có ECB Monetary Policy Accounts.
# Diễn biến giá thực tế BTCUSDc (26/11 tính đến 19:02 VN): Sau pha quét SSL
# 57,196.31 (21:45 VN 25/11), rạng sáng-đầu Phiên Á lúc 07:16 VN BTC tăng
# vọt lên 61,539.69 (quét lấp hoàn toàn Bearish FVG H4/H1 24/11 vùng 60.7k-
# 60.98k và tiệm cận đỉnh 61,599.38) rồi bị từ chối tạo chuỗi Lower High:
# 61,050.23 (11:00 VN) -> 60,991.04 (15:45 VN) -> 60,929.46 (17:00 VN).
# Phía dưới, Phiên Âu giữ vững hỗ trợ tại 60,286.46 (13:15 VN) và 60,380.28
# (17:45 VN), rồi bật lại quanh ~60,804-60,844 lúc 19:02 VN.
# ===========================================================================

# ---- Dealing range (SMC) ----
SMC_RANGE_HIGH = 64540.1  # Đỉnh Phiên Mỹ 23/11 (64,540.06 / D1 64,543.26) sau pha BSL sweep đỉnh 64,018.13 rồi xả ngược
SMC_RANGE_LOW = 55060.4   # SSL đáy Capitulation 21/11 (55,060.43)
SMC_HTF_BIAS = "bearish"  # Cấu trúc D1/H4 giữ Lower High (61,599 / 64,540) dưới áp lực Spot ETF 7 ngày rút ròng (-$453M, tổng T11 >$5.3B) & FedWatch hike T12; pha spike 07:16 VN lên 61,539.69 đã lấp FVG H4/H1 24/11 và bị từ chối về vùng 60.3k-61.0k trước đáo hạn Options $60k Put

_RANGE = SMC_RANGE_HIGH - SMC_RANGE_LOW
SMC_EQUILIBRIUM = SMC_RANGE_LOW + 0.5 * _RANGE            # ~59800.3
SMC_EQ_BAND = 0.05 * _RANGE                               # ~±474.0
SMC_OTE_SELL = (SMC_RANGE_LOW + 0.62 * _RANGE, SMC_RANGE_LOW + 0.79 * _RANGE)  # ~60938 - 62550
SMC_OTE_BUY = (SMC_RANGE_LOW + 0.21 * _RANGE, SMC_RANGE_LOW + 0.38 * _RANGE)   # ~57051 - 58663

# Vùng gốc đọc từ key map (trên xuống)
BASE_SELL_ZONES: List[Tuple[float, float, str]] = [
    (
        61540, 62565,
        "ĐỈNH Á 61.54k & ĐỈNH 24/11 61.60k / BEARISH FVG H1 23-24/11 / OTE SELL (61.54k-62.565k): Hợp lưu đỉnh Phiên Á "
        "07:16 VN 26/11 (61,539.69), đỉnh D1/24/11 (61,599.38), Bearish FVG H1 00:00 VN 24/11 (61,697.58-61,724.62), "
        "Bearish FVG H1 23:00 VN 23/11 (62,189.40-62,564.48) và dải trên OTE Sell (60,938-62,550); vùng Short swing bảo vệ cấu trúc giảm D1",
    ),
    (
        60880, 61120,
        "CỤM BSL NỘI NGÀY 60.93k-61.05k & OTE SELL (60.88k-61.12k): Vùng canh Short phản ứng ưu tiên đầu Phiên Mỹ; "
        "hợp lưu cụm đỉnh Lower High từ chối liên tiếp 60,929.46 (17:00 VN), 60,991.04 (15:45 VN), 61,050.23 (11:00 VN), "
        "số tròn $61,000 và ngưỡng mở OTE Sell (60,938); chờ quét râu nhẹ trên 60,930-61,050 rồi rút râu đóng dưới 60.9k + Bearish MSS M3-M5",
    ),
]

BASE_BUY_ZONES: List[Tuple[float, float, str]] = [
    (
        60185, 60465,
        "BULLISH FVG H1 06:00 VN & ĐÁY PHIÊN ÂU 60.29k-60.38k (60.185k-60.465k): Hợp lưu Bullish FVG H1 06:00 VN "
        "(60,187.61-60,288.70), đáy Âu 13:15 VN (60,286.46), đáy 17:45 VN (60,380.28) và mép dưới Bullish FVG M15 "
        "18:00 VN (60,465.77-60,513.37); chỉ Scalp Buy khi quét nhẹ 60.28k-60.38k rút chân + Bullish MSS M3-M5 (giảm size, chốt sớm 60.85k-61.0k)",
    ),
    (
        58915, 59420,
        "BULLISH FVG H1/H4 00:00 VN & FLIP SUPPORT 59.40k (58.915k-59.42k): Vùng canh Buy pullback đẹp nhất Phiên Mỹ; "
        "hợp lưu Bullish FVG H1 00:00 VN (58,918.93-59,406.34), Bullish FVG H4 00:00 VN (58,918.93-59,855.67) và đỉnh Âu "
        "25/11 (59,402.29) chuyển thành hỗ trợ; vào Buy khi giữ trên 58.85k + Bullish MSS M3-M5 (chốt sớm 60.2k-60.8k)",
    ),
    (
        57190, 58050,
        "SSL ĐÁY ĐÊM 25/11 57.20k & ĐÁY D1 20/11 57.65k (57.19k-58.05k): Hợp lưu đáy quét thanh khoản 21:45 VN 25/11 "
        "(57,196.31), đáy H4 21/11 (57,262.88 / 58,029.54), đáy D1 20/11 (57,648.58) và số tròn $58,000 trong OTE Buy; "
        "vùng canh Scalp Long phản ứng nếu thị trường xả sâu test lại đáy đêm 25/11 + Bullish MSS",
    ),
    (
        55000, 55450,
        "SSL ĐÁY CAPITULATION 55.06k / PUT WALL $55k (55.0k-55.45k): Đáy thấp nhất tuần (55,060.43) trùng cụm "
        "Options Put phòng thủ $55k-$56k trên Deribit; chỉ Buy phản ứng khi quét râu dưới 55.06k rồi Reclaim trên 55.3k + Bullish MSS; "
        "đóng nến H1 dưới 54.95k = Bear BOS, hủy toàn bộ lệnh Buy",
    ),
]

BASE_AVOID_ZONES: List[Tuple[float, float, str]] = [
    (
        60515, 60875,
        "VÙNG GIẰNG CO ĐẦU PHIÊN MỸ 26/11 (60.515k-60.875k): Giá 19:02 VN (~60,804-60,844) đang dao động giữa biên Phiên Âu "
        "(60,380-60,991) trong ngày Mỹ nghỉ lễ Thanksgiving thanh khoản mỏng & sát tin ECB 19:30 VN; tránh mua đuổi sát "
        "vùng cung 60.88k-61.05k hoặc Short sớm giữa biên, chờ quét đỉnh 60.93k-61.05k để Short hoặc lùi về 60.19k-60.46k / 58.92k-59.42k để Buy",
    ),
    (
        59500, 60180,
        "VÙNG NHIỄU EQUILIBRIUM & PUT WALL $60,000 (59.50k-60.18k): Kẹp quanh Equilibrium (~59,800) và cụm Put Option $60,000 "
        "(~$900M OI Deribit đáo hạn 27/11) rất dễ quét hai đầu trước giờ đáo hạn; tránh vào lệnh lửng lơ quanh $60k",
    ),
]

# Key levels plan BTC: buy/sell/avoid và target (mục tiêu TP)
PLAN_KEYS: Dict[str, List[Tuple[float, str]]] = {
    "sell": [
        (64540.1, "BSL đỉnh Phiên Mỹ 23/11 (64,540.06): Đỉnh Dealing Range sau cú short-squeeze"),
        (62189.4, "Mép dưới Bearish FVG H1 23:00 VN 23/11 (62,189.40-62,564.48) & OTE Sell"),
        (61599.4, "BSL đỉnh D1/Phiên Á 24/11 (61,599.38): Đỉnh bảo vệ cấu trúc giảm H4/D1"),
        (61539.7, "BSL đỉnh spike Phiên Á 07:16 VN 26/11 (61,539.69): Mốc quét lấp FVG H4/H1 24/11"),
        (61050.2, "BSL đỉnh trưa Phiên Á 11:00 VN 26/11 (61,050.23): Mốc chặn trên vùng Short Phiên Mỹ"),
        (60991.0, "BSL đỉnh Phiên Âu 15:45 VN 26/11 (60,991.04) sát số tròn $61,000"),
        (60929.5, "BSL đỉnh 17:00 VN 26/11 (60,929.46) & sát ngưỡng mở OTE Sell (60,938)"),
    ],
    "buy": [
        (60465.8, "Mép dưới Bullish FVG M15 18:00 VN 26/11 (60,465.77-60,513.37)"),
        (60286.5, "SSL đáy Phiên Âu 13:15 VN 26/11 (60,286.46) & mép trên Bullish FVG H1 06:00 VN (60,288.70)"),
        (60187.6, "Mép dưới Bullish FVG H1 06:00 VN 26/11 (60,187.61-60,288.70)"),
        (59406.3, "Mép trên Bullish FVG H1 00:00 VN 26/11 (58,918.93-59,406.34) & đỉnh Âu 25/11 (59,402.29)"),
        (58918.9, "Mép dưới Bullish FVG H1/H4 00:00 VN 26/11 (58,918.93)"),
        (57648.6, "SSL đáy D1 20/11 (57,648.58): Điểm tựa cầu trọng yếu vùng 57.19k-58.05k"),
        (57196.3, "SSL đáy thấp nhất đêm 25/11 lúc 21:45 VN (57,196.31): Đáy quét thanh khoản gần nhất"),
        (55060.4, "SSL đáy Capitulation 21/11 (55,060.43) / mốc Put Wall $55k: Điểm quét đáy trọng yếu"),
    ],
    "avoid": [
        (60700.0, "Giữa vùng giằng co Phiên Mỹ 26/11 (60.515k-60.875k): Mỹ nghỉ lễ Thanksgiving thanh khoản mỏng, né vào đuổi giữa biên"),
        (60000.0, "Vùng nhiễu số tròn $60,000 (~$900M Put OI Deribit) & Equilibrium 59.8k (59.50k-60.18k): Dễ quét 2 đầu trước đáo hạn 27/11"),
    ],
    "target": [
        (64540.1, "BSL đỉnh Phiên Mỹ 23/11 (64,540.06): Mục tiêu mở rộng phía trên nếu H4 đóng vượt 61,600"),
        (61539.7, "BSL đỉnh sáng 26/11 (61,539.69): Mục tiêu TP nếu H1 đóng vượt dứt khoát 61,080"),
        (60286.5, "Mục tiêu Short TP1 tại SSL đáy Âu 13:15 VN (60,286.5) khi giá bị từ chối ở 60.88k-61.05k"),
        (59406.3, "Mục tiêu Short TP2 tại Bullish FVG H1 00:00 VN (58.92k-59.41k) nếu gãy hỗ trợ 60,185"),
        (57196.3, "Mục tiêu Short TP3 tại SSL đáy đêm 25/11 (57,196.3) nếu gãy hỗ trợ 58,900"),
        (55060.4, "Mục tiêu mở rộng 55.06k nếu gãy đáy 57.19k trước đáo hạn Options Deribit 27/11"),
    ],
}

# Liquidity pools (SMC):
SMC_LIQUIDITY: List[Tuple[str, float, str]] = [
    ("BSL", 64540.1, "Đỉnh Phiên Mỹ 21:15 VN 23/11 (64,540.06 - đỉnh Dealing Range)"),
    ("BSL", 62564.5, "Mép trên Bearish FVG H1 23:00 VN 23/11 (62,564.48 - OTE Sell)"),
    ("BSL", 61599.4, "Đỉnh D1/Phiên Á 24/11 (61,599.38 - đỉnh bảo vệ cấu trúc giảm H4)"),
    ("BSL", 61539.7, "Đỉnh spike Phiên Á 07:16 VN 26/11 (61,539.69 - đã quét FVG H4/H1 24/11)"),
    ("BSL", 61050.2, "Đỉnh trưa Phiên Á 11:00 VN 26/11 (61,050.23 - BSL cụm cung 60.9k-61.05k)"),
    ("BSL", 60991.0, "Đỉnh Phiên Âu 15:45 VN 26/11 (60,991.04 - sát mốc tâm lý $61,000)"),
    ("BSL", 60929.5, "Đỉnh Phiên Âu 17:00 VN 26/11 (60,929.46 - BSL gần nhất)"),
    ("SSL", 60380.3, "Đáy Phiên Âu 17:45 VN 26/11 (60,380.28 - SSL gần nhất)"),
    ("SSL", 60286.5, "Đáy đầu Phiên Âu 13:15 VN 26/11 (60,286.46 - mép trên FVG H1 06:00 VN)"),
    ("SSL", 59855.7, "Đáy H1 06:00 VN 26/11 (59,855.67 - đáy tích lũy gần $60k)"),
    ("SSL", 59406.3, "Mép trên Bullish FVG H1 00:00 VN 26/11 (59,406.34 - trùng đỉnh Âu 25/11 59,402.3)"),
    ("SSL", 58918.9, "Mép dưới Bullish FVG H1 00:00 VN 26/11 (58,918.93)"),
    ("SSL", 58377.4, "Đáy ngày 00:00 VN 26/11 (58,377.37) & đáy Âu 25/11 (58,367.37)"),
    ("SSL", 57648.6, "Đáy D1 20/11 (57,648.58)"),
    ("SSL", 57196.3, "Đáy quét thanh khoản Phiên Mỹ 21:45 VN 25/11 (57,196.31 - SSL trọng yếu)"),
    ("SSL", 55060.4, "Đáy Capitulation 21/11 (55,060.43 - tập trung Stop Loss & Put Wall $55k)"),
]

# Kịch bản SMC cho BTC (Phiên Mỹ Thứ Năm 26/11/2026)
SMC_SCENARIOS: List[str] = [
    "A) SHORT PHẢN ỨNG TẠI CỤM BSL NỘI NGÀY & OTE SELL (60.88k-61.12k) (ƯU TIÊN): Sau đỉnh sáng 61,539.69, BTC tạo chuỗi Lower High tại 61,050.23 -> 60,991.04 -> 60,929.46; đầu Phiên Mỹ chờ giá kéo quét râu lên 60,930-61,050 rồi rút râu từ chối + Bearish MSS M3-M5 -> Short thuận cấu trúc giảm D1/H4 & áp lực Spot ETF 7 ngày rút ròng (-$453M, tổng T11 >$5.3B), SL trên 61.18k, TP1 60.46k, TP2 60.28k, TP3 59.40k.",
    "B) SCALP BUY PULLBACK TẠI FVG H1 06:00 VN (60.185k-60.465k) HOẶC FVG H1 00:00 VN (58.915k-59.42k): Nếu BTC điều chỉnh về test đáy Âu 60,286-60,380 (hoặc gãy $60k về lấp Bullish FVG H1 58,918.9-59,406.3) mà giữ được cấu trúc + rút chân + Bullish MSS M3-M5 -> Scalp Buy nhịp hồi (giảm size & chốt sớm vì ngược bias D1/H4 & thanh khoản lễ Thanksgiving; ưu tiên vùng dưới 58.92k-59.42k để có R:R tốt hơn).",
    "C) PHÁ VỠ CẤU TRÚC MỞ RỘNG (BOS): (1) Nến H1/H4 đóng dứt khoát trên 61,120 -> Kích hoạt short-squeeze hướng lên đỉnh sáng 61,539.7 - 61,599.4 và vùng OTE Sell 61.54k-62.56k; (2) Nến H1/H4 đóng dưới 60,185 -> Mở đường xuyên mốc Put Wall $60k về test lại FVG H1 58.92k-59.41k và xa hơn là 57,196.3 trước đáo hạn Options Deribit 27/11.",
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
    ("ECB Monetary Policy Accounts (19:30 VN) & EU Summit (T5 26/11)", _vn(2026, 11, 26, 19, 15), _vn(2026, 11, 26, 20, 15)),
    ("Mỹ đóng cửa nghỉ lễ Thanksgiving Day (thanh khoản mỏng Phiên Mỹ T5 26/11)", _vn(2026, 11, 26, 20, 30), _vn(2026, 11, 27, 1, 0)),
    ("Đáo hạn Options tháng 11 Deribit ($6.5B-$7.0B BTC OI, Put $60k ~$900M OI, 15:00 VN T6 27/11)", _vn(2026, 11, 27, 14, 45), _vn(2026, 11, 27, 15, 30)),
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
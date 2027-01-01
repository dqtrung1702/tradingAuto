"""Cấu hình Lịch Kinh Tế Vĩ Mô Tier-1, Ngân Hàng Trung Ương (`Fed / BoE / ECB / BoJ`) & Khiên Chắn Tin Đỏ Kép.

Tách biệt hoàn toàn danh mục từ khóa sự kiện, tiền tệ theo dõi và tham số đệm thời gian khỏi logic tải mạng
trong `app/econ_calendar.py` và `app/liquidity_context.py`.
"""

from __future__ import annotations

from decimal import Decimal

# Nguồn dữ liệu lịch kinh tế JSON chuẩn quốc tế
CALENDAR_FEED_URLS: tuple[str, ...] = (
    "https://nfs.faireconomy.media/ff_calendar_thisweek.json",
    "https://nfs.faireconomy.media/ff_calendar_nextweek.json",
)

# Danh sách tiền tệ vĩ mô theo dõi trực tiếp cho đội hình 7 mã (BTCUSDc, XAUUSDc, GBPUSDc, EURUSDc, USDJPYc, USTECc, USOILc)
WATCHED_CURRENCIES: frozenset[str] = frozenset({"USD", "GBP", "EUR", "JPY", "XAU", "BTC", "ALL"})

MAJOR_HOLIDAY_BLACKOUT_CURRENCIES: frozenset[str] = frozenset({"USD", "GBP", "EUR", "JPY"})
MULTI_BANK_HOLIDAY_MIN_CURRENCIES: int = 2
RED_HOLIDAY_TARGET_CURRENCIES: tuple[str, ...] = ("EUR", "GBP", "JPY", "USD", "XAU")

# Thời lượng đệm khóa mở lệnh mới quanh thời điểm công bố tin đỏ Tier-1
STANDARD_PRE_NEWS_MINUTES: int = 20
STANDARD_POST_NEWS_MINUTES: int = 25
EXTENDED_POST_NEWS_MINUTES: int = 45  # Áp dụng cho Họp báo Lãi suất NHTW & NFP

# Ngưỡng lợi nhuận nổi tối thiểu để Pre-News Shield tự động kéo SL về Hòa vốn trước giờ ra tin
PRE_NEWS_SHIELD_MIN_PROFIT_R: Decimal = Decimal("0.35")

# Danh sách từ khóa sự kiện vĩ mô Tier-1 đầy đủ cho Mỹ (Fed), Anh (BoE), Châu Âu (ECB), Nhật Bản (BoJ)
TIER1_KEYWORDS: tuple[str, ...] = (
    # Mỹ (USD — ảnh hưởng cả 7 mã)
    "cpi",
    "core pce",
    "pce price",
    "non-farm",
    "nonfarm",
    "unemployment rate",
    "unemployment claims",
    "fomc",
    "federal funds rate",
    "fed chair",
    "powell",
    "gdp",
    "ism manufacturing",
    "ism services",
    "retail sales",
    "jolts",
    "crude oil inventories",
    # Vương quốc Anh (GBP — ảnh hưởng trực tiếp GBPUSDc / Cable)
    "boe",
    "bank of england",
    "official bank rate",
    "mpc",
    "monetary policy summary",
    "bailey",
    "claimant count",
    # Châu Âu (EUR — ảnh hưởng trực tiếp EURUSDc)
    "ecb",
    "main refinancing rate",
    "monetary policy statement",
    "press conference",
    "lagarde",
    # Nhật Bản (JPY — ảnh hưởng trực tiếp USDJPYc 5min Smart Scalp)
    "boj",
    "bank of japan",
    "policy rate",
    "ueda",
    "tokyo core cpi",
)

# Các sự kiện siêu bão (kéo dài đuôi khóa sau tin lên 45 phút thay vì 25 phút)
EXTENDED_BLACKOUT_KEYWORDS: tuple[str, ...] = (
    "fomc",
    "federal funds rate",
    "non-farm",
    "nonfarm",
    "press conference",
    "monetary policy statement",
    "monetary policy summary",
    "official bank rate",
    "policy rate",
    "powell",
    "bailey",
    "ueda",
    "lagarde",
)

ALL_CURRENCY_CODES: tuple[str, ...] = (
    "BTC", "ETH", "XAU", "EUR", "GBP", "AUD", "NZD", "USD", "JPY", "CHF", "CAD"
)


def resolve_symbol_currencies(symbol: str) -> set[str]:
    """Trả về tập mã tiền tệ / tài sản vĩ mô tác động trực tiếp lên symbol."""
    s = (symbol or "").strip().upper()
    out: set[str] = set()
    for code in ALL_CURRENCY_CODES:
        if code in s:
            out.add(code)
    if "GOLD" in s:
        out.add("XAU")
        out.add("USD")
    if not out:
        out.add("USD")
    return out

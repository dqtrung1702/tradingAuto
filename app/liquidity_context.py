"""Quản lý Bản đồ Key Liquidity Đích danh (D1/W1/M1) & Bộ chắn Tin Đỏ / Thanh khoản Mỏng (Trụ cột 2).

Đọc trực tiếp file cấu trúc `data/daily_liquidity_map.json` với cơ chế hot-reload theo `mtime` (0ms I/O khi file không đổi).
Phục vụ cả 5 mã giao dịch (`BTCUSDc`, `XAUUSDc`, `EURUSDc`, `USDJPYc`, `EURJPYc`):
  1. `get_external_liquidity_pools(symbol)`: Cấp các mốc Key Liquidity khung lớn (`PMH/PML`, `PWH/PWL`, `D1 Swing`,
     `D1 FVG/OB Edge`) cho Luồng 2 (`find_standalone_sfp_sweep`).
  2. `check_news_blackout(symbol, at_time)`: Chặn mở vị thế mới trong cửa sổ tin tức vĩ mô High-Impact
     theo đúng đồng tiền cấu thành (`USD`, `EUR`, `JPY`, `XAU`, `BTC`).
  3. `get_effective_min_pool_score(symbol, price, at_time, base_score)`: Tự động nâng ngưỡng điểm hợp lưu Luồng 2
     khi thị trường rơi vào phiên nghỉ lễ thanh khoản mỏng (`thin_liquidity_windows`) hoặc vùng nhiễu giữa biên (`avoid_zones`).
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
from typing import Any

import pandas as pd

from .smc_strategy import LiquidityPool

logger = logging.getLogger(__name__)

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_MAP_PATH = ROOT_DIR / "data" / "daily_liquidity_map.json"

_CACHE_PATH: Path | None = None
_CACHE_MTIME: float = -1.0
_CACHE_DATA: dict[str, Any] = {}


def symbol_currencies(symbol: str) -> set[str]:
    """Trả về tập mã tiền tệ / tài sản vĩ mô tác động trực tiếp lên symbol."""
    s = symbol.strip().upper()
    out: set[str] = set()
    for code in ("BTC", "ETH", "XAU", "EUR", "GBP", "AUD", "NZD", "USD", "JPY", "CHF", "CAD"):
        if code in s:
            out.add(code)
    if "GOLD" in s:
        out.add("XAU")
        out.add("USD")
    if not out:
        out.add("USD")
    return out


def _to_utc_dt(ts: datetime | pd.Timestamp | str | None) -> datetime | None:
    if ts is None:
        return None
    if isinstance(ts, pd.Timestamp):
        dt = ts.to_pydatetime()
    elif isinstance(ts, str):
        s = ts.strip()
        if not s:
            return None
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(s)
        except ValueError:
            return None
    elif isinstance(ts, datetime):
        dt = ts
    else:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def load_liquidity_map(map_path: Path | None = None, *, force: bool = False) -> dict[str, Any]:
    """Đọc `daily_liquidity_map.json` với cache theo `mtime` (an toàn tuyệt đối, lỗi trả dict rỗng)."""
    global _CACHE_PATH, _CACHE_MTIME, _CACHE_DATA
    target = Path(map_path) if map_path is not None else DEFAULT_MAP_PATH
    try:
        if not target.exists():
            if _CACHE_PATH == target:
                _CACHE_MTIME = -1.0
                _CACHE_DATA = {}
            return {}
        mtime = os.path.getmtime(target)
        if not force and _CACHE_PATH == target and mtime == _CACHE_MTIME:
            return _CACHE_DATA
        raw = json.loads(target.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return {}
        _CACHE_PATH = target
        _CACHE_MTIME = mtime
        _CACHE_DATA = raw
        logger.info("Đã nạp bản đồ thanh khoản & lịch tin tức từ %s (generated_at=%s)", target.name, raw.get("generated_at"))
        return raw
    except Exception as exc:
        logger.warning("Không đọc được %s: %s", target, exc)
        return {}


def reset_liquidity_map_cache() -> None:
    """Xóa cache phục vụ unit test."""
    global _CACHE_PATH, _CACHE_MTIME, _CACHE_DATA
    _CACHE_PATH = None
    _CACHE_MTIME = -1.0
    _CACHE_DATA = {}


def _find_symbol_entry(data: dict[str, Any], symbol: str) -> dict[str, Any]:
    symbols_map = data.get("symbols")
    if not isinstance(symbols_map, dict):
        return {}
    sym_up = symbol.strip().upper()
    for k, v in symbols_map.items():
        if k.strip().upper() == sym_up and isinstance(v, dict):
            return v
    return {}


def get_external_liquidity_pools(
    symbol: str,
    *,
    map_path: Path | None = None,
) -> list[LiquidityPool]:
    """Chuyển các mốc Key Liquidity HTF (`PMH/PML`, `PWH/PWL`, `D1 Swing`, `D1 FVG/OB`) của symbol thành `LiquidityPool`."""
    data = load_liquidity_map(map_path)
    entry = _find_symbol_entry(data, symbol)
    raw_levels = entry.get("key_levels")
    if not isinstance(raw_levels, list):
        return []

    pools: list[LiquidityPool] = []
    for item in raw_levels:
        if not isinstance(item, dict):
            continue
        try:
            price = float(item["price"])
            side = str(item["side"]).strip().lower()
            kind = str(item.get("kind", "htf_key")).strip().lower()
            if side not in ("buy", "sell") or price <= 0:
                continue
            formed_dt = _to_utc_dt(item.get("formed_at"))
            formed_ts = pd.Timestamp(formed_dt) if formed_dt is not None else None
            score = float(item.get("base_score", 3.2))
            source_tf = str(item.get("source_tf", "1d"))
            label = str(item.get("label") or f"{kind.upper()} ({price:g})")
            pools.append(
                LiquidityPool(
                    kind=kind,
                    price=price,
                    side=side,  # type: ignore[arg-type]
                    formed_at=formed_ts,
                    touch_count=int(item.get("touch_count", 1)),
                    tolerance=0.0,
                    priority=1,
                    tier="major",
                    name=label,
                    score=score,
                    confluence_tags=(f"ext:{kind}",),
                    source_tf=source_tf,
                )
            )
        except Exception:
            continue
    return pools


def check_news_blackout(
    symbol: str,
    at_time: datetime | pd.Timestamp | str | None = None,
    *,
    map_path: Path | None = None,
) -> str | None:
    """Trả về chuỗi lý do chặn nếu `at_time` rơi vào khung giờ tin đỏ High-Impact của đồng tiền liên quan."""
    data = load_liquidity_map(map_path)
    windows = data.get("news_blackout_windows")
    if not isinstance(windows, list) or not windows:
        return None

    ref = _to_utc_dt(at_time) or datetime.now(timezone.utc)
    sym_ccys = symbol_currencies(symbol)
    sym_up = symbol.strip().upper()

    for win in windows:
        if not isinstance(win, dict):
            continue
        start_dt = _to_utc_dt(win.get("start_utc") or win.get("start"))
        end_dt = _to_utc_dt(win.get("end_utc") or win.get("end"))
        if start_dt is None or end_dt is None or not (start_dt <= ref <= end_dt):
            continue
        currencies = {str(c).strip().upper() for c in (win.get("currencies") or []) if str(c).strip()}
        symbols_target = {str(s).strip().upper() for s in (win.get("symbols") or []) if str(s).strip()}
        applies = (
            "ALL" in currencies
            or bool(sym_ccys & currencies)
            or sym_up in symbols_target
        )
        if applies:
            title = str(win.get("title") or win.get("label") or "High-Impact Macro Event").strip()
            return (
                f"News blackout active for {symbol}: {title} "
                f"({start_dt.strftime('%H:%M')}–{end_dt.strftime('%H:%M')} UTC)."
            )
    return None


def get_effective_min_pool_score(
    symbol: str,
    price: float | None,
    at_time: datetime | pd.Timestamp | str | None = None,
    *,
    base_score: float = 2.5,
    map_path: Path | None = None,
) -> tuple[float, str | None]:
    """Tính ngưỡng điểm tối thiểu của Luồng 2 dựa trên phiên thanh khoản mỏng (Bank Holiday) và vùng nhiễu giữa biên."""
    data = load_liquidity_map(map_path)
    if not data:
        return base_score, None

    req = float(base_score)
    reasons: list[str] = []
    ref = _to_utc_dt(at_time) or datetime.now(timezone.utc)
    sym_ccys = symbol_currencies(symbol)
    sym_up = symbol.strip().upper()

    # 1. Kiểm tra cửa sổ thanh khoản mỏng (Bank Holiday / Early Close)
    thin_windows = data.get("thin_liquidity_windows")
    if isinstance(thin_windows, list):
        for win in thin_windows:
            if not isinstance(win, dict):
                continue
            start_dt = _to_utc_dt(win.get("start_utc") or win.get("start"))
            end_dt = _to_utc_dt(win.get("end_utc") or win.get("end"))
            if start_dt is None or end_dt is None or not (start_dt <= ref <= end_dt):
                continue
            currencies = {str(c).strip().upper() for c in (win.get("currencies") or []) if str(c).strip()}
            if "ALL" in currencies or bool(sym_ccys & currencies):
                min_sc = float(win.get("min_pool_score", 3.5))
                if min_sc > req:
                    req = min_sc
                reasons.append(f"thin_liquidity:{win.get('title', 'holiday')}")

    # 2. Kiểm tra vùng nhiễu giữa biên (Avoid Zones của symbol)
    if price is not None and price > 0:
        entry = _find_symbol_entry(data, sym_up)
        avoid_zones = entry.get("avoid_zones")
        if isinstance(avoid_zones, list):
            for az in avoid_zones:
                if not isinstance(az, dict):
                    continue
                try:
                    lo = float(az["lower"])
                    hi = float(az["upper"])
                    if lo <= float(price) <= hi:
                        min_sc = float(az.get("min_pool_score", 3.5))
                        if min_sc > req:
                            req = min_sc
                        reasons.append(f"avoid_zone:[{lo:g}-{hi:g}]")
                        break
                except Exception:
                    continue

    return req, (", ".join(reasons) if reasons else None)

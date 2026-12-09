"""Quản lý Bản đồ Key Liquidity Đích danh (D1/W1/M1) & Bộ chắn Tin Đỏ / Thanh khoản Mỏng (Trụ cột 2).

Đọc trực tiếp file cấu trúc `data/daily_liquidity_map.json` với cơ chế hot-reload theo `mtime` (0ms I/O khi file không đổi).
Phục vụ cả 7 mã giao dịch (`BTCUSDc`, `XAUUSDc`, `GBPUSDc`, `EURUSDc`, `USDJPYc`, `USTECc`, `USOILc`):
  1. `get_external_liquidity_pools(symbol)`: Cấp các mốc Key Liquidity khung lớn (`PMH/PML`, `PWH/PWL`, `D1 Swing`,
     `D1 FVG/OB Edge`) cho Luồng 2 (`find_standalone_sfp_sweep`).
  2. `check_news_blackout(symbol, at_time)`: Chặn mở vị thế mới trong cửa sổ tin tức vĩ mô High-Impact
     theo đúng đồng tiền cấu thành (`USD`, `EUR`, `GBP`, `JPY`, `XAU`, `BTC`).
  3. `get_effective_min_pool_score(symbol, price, at_time, base_score)`: Tự động nâng ngưỡng điểm hợp lưu Luồng 2
     khi thị trường rơi vào phiên nghỉ lễ thanh khoản mỏng (`thin_liquidity_windows`) hoặc vùng nhiễu giữa biên (`avoid_zones`).
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import json
import logging
import os
from pathlib import Path
import sys
from typing import Any

import pandas as pd

from .configs import (
    PRE_NEWS_SHIELD_MIN_PROFIT_R,
    get_plan_profile,
    resolve_symbol_currencies,
)
from .smc_strategy import LiquidityPool

logger = logging.getLogger(__name__)

ROOT_DIR = (
    Path(os.getenv("RADAR_WORKSPACE_DIR")).resolve()
    if os.getenv("RADAR_WORKSPACE_DIR")
    else Path(__file__).resolve().parent.parent
)
DEFAULT_MAP_PATH = ROOT_DIR / "data" / "daily_liquidity_map.json"

_CACHE_PATH: Path | None = None
_CACHE_MTIME: float = -1.0
_CACHE_DATA: dict[str, Any] = {}


def symbol_currencies(symbol: str) -> set[str]:
    """Trả về tập mã tiền tệ / tài sản vĩ mô tác động trực tiếp lên symbol."""
    return resolve_symbol_currencies(symbol)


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


def get_symbol_regime_volatility(
    symbol: str,
    *,
    current_price: float | None = None,
    map_path: Path | None = None,
) -> dict[str, float | None]:
    """Đọc thống kê Rolling ATR_15m (25d) từ `daily_liquidity_map.json` (0ms hot-reload qua mtime).

    Nếu truyền `current_price`, hàm kiểm tra tính nhất quán mặt bằng giá (`0.55x .. 1.80x` so với `last_price`
    của bản đồ) để tránh áp nhầm dữ liệu bản đồ thực vào các bài unit test dùng chuỗi giá giả lập khác hẳn.
    """
    data = load_liquidity_map(map_path)
    entry = _find_symbol_entry(data, symbol)
    if not entry:
        return {"atr_15m_med": None, "atr_15m_p85": None, "regime_scale": 1.0, "last_price": None}
    rv = entry.get("regime_volatility")
    if not isinstance(rv, dict):
        return {"atr_15m_med": None, "atr_15m_p85": None, "regime_scale": 1.0, "last_price": None}
    try:
        med_v = float(rv["atr_15m_med"]) if rv.get("atr_15m_med") is not None else None
        p85_v = float(rv["atr_15m_p85"]) if rv.get("atr_15m_p85") is not None else None
        map_px = float(rv.get("last_price") or entry.get("last_price") or 0.0) or None
        sc_v = float(rv.get("regime_scale") or 1.0)
    except (TypeError, ValueError):
        return {"atr_15m_med": None, "atr_15m_p85": None, "regime_scale": 1.0, "last_price": None}

    if (
        current_price is not None
        and current_price > 0
        and map_px is not None
        and map_px > 0
    ):
        ratio_px = float(current_price) / float(map_px)
        if ratio_px < 0.55 or ratio_px > 1.80:
            return {"atr_15m_med": None, "atr_15m_p85": None, "regime_scale": 1.0, "last_price": map_px}
    return {
        "atr_15m_med": med_v if (med_v is not None and med_v > 0) else None,
        "atr_15m_p85": p85_v if (p85_v is not None and p85_v > 0) else None,
        "regime_scale": sc_v,
        "last_price": map_px,
    }


def get_symbol_regime_atr_15m(
    symbol: str,
    *,
    current_price: float | None = None,
    map_path: Path | None = None,
) -> float | None:
    """Trả về Median ATR_15m (25d) của `symbol` từ Bản đồ Thanh khoản (hoặc None nếu chưa có)."""
    return get_symbol_regime_volatility(
        symbol,
        current_price=current_price,
        map_path=map_path,
    ).get("atr_15m_med")


def _is_level_intact_on_frame(
    price: float,
    side: str,
    formed_at: pd.Timestamp | None,
    htf_frame: pd.DataFrame | None,
) -> bool:
    """Live Invalidation: loại bỏ tức thì mốc HTF nếu nến đã đóng trên `htf_frame` xuyên thủng sau `formed_at`."""
    if htf_frame is None or htf_frame.empty or "close" not in htf_frame.columns:
        return True
    closed = htf_frame.iloc[:-1] if len(htf_frame) > 2 else htf_frame
    if closed.empty:
        return True
    if formed_at is not None and "datetime" in closed.columns:
        try:
            dt_col = pd.to_datetime(closed["datetime"], utc=True)
            ref_ts = pd.Timestamp(formed_at)
            ref_ts = ref_ts.tz_localize("UTC") if ref_ts.tzinfo is None else ref_ts.tz_convert("UTC")
            closed = closed[dt_col > ref_ts]
        except Exception:
            pass
    if closed.empty:
        return True
    closes = closed["close"].to_numpy(float)
    if side == "sell":
        return not bool((closes > price).any())
    return not bool((closes < price).any())


def get_external_liquidity_pools(
    symbol: str,
    *,
    htf_frame: pd.DataFrame | None = None,
    map_path: Path | None = None,
) -> list[LiquidityPool]:
    """Chuyển các mốc Key Liquidity HTF (`PMH/PML`, `PWH/PWL`, `PDH/PDL`, `Weekly S/R Anchor`, `Daily Intact S/R Anchor`,
    `Climax Wick H1`, `D1/4H Swing`, `D1 FVG/OB`, `Session H/L`) thành `LiquidityPool` kèm kiểm tra Live Invalidation
    theo `htf_frame` (tự động vô hiệu hóa các mốc `persistent_sr=False` như `daily_sr_anchor` khi nến đóng xuyên thủng)."""
    data = load_liquidity_map(map_path)
    entry = _find_symbol_entry(data, symbol)
    raw_levels = entry.get("key_levels")
    if not isinstance(raw_levels, list):
        return []

    pools: list[LiquidityPool] = []
    for item in raw_levels:
        if not isinstance(item, dict):
            continue
        if item.get("enabled", True) is False:
            continue
        try:
            price = float(item["price"])
            side = str(item["side"]).strip().lower()
            kind = str(item.get("kind", "htf_key")).strip().lower()
            if side not in ("buy", "sell") or price <= 0:
                continue
            formed_dt = _to_utc_dt(item.get("formed_at"))
            formed_ts = pd.Timestamp(formed_dt) if formed_dt is not None else None
            if not item.get("persistent_sr") and not item.get("manual"):
                if not _is_level_intact_on_frame(price, side, formed_ts, htf_frame):
                    continue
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
        if win.get("enabled", True) is False:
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
    base_score: float | None = None,
    map_path: Path | None = None,
) -> tuple[float, str | None]:
    """Tính ngưỡng điểm tối thiểu của Luồng 2 dựa trên `SymbolPlanProfile` riêng từng mã,
    phiên cuối tuần Crypto, phiên thanh khoản mỏng (Bank Holiday) và vùng nhiễu giữa biên."""
    plan_prof = get_plan_profile(symbol)
    req = float(base_score) if base_score is not None else float(plan_prof.base_min_pool_score)
    reasons: list[str] = []
    ref = _to_utc_dt(at_time) or datetime.now(timezone.utc)

    # 0. Nâng ngưỡng lọc cuối tuần Thứ Bảy - Chủ Nhật cho tài sản 24/7 (khi gọi ở chế độ mặc định không ép base_score cứng)
    if base_score is None and plan_prof.weekend_min_pool_score > req and ref.weekday() >= 5:
        req = float(plan_prof.weekend_min_pool_score)
        reasons.append("weekend_thin_book")

    data = load_liquidity_map(map_path)
    if not data:
        return req, (", ".join(reasons) if reasons else None)

    sym_ccys = symbol_currencies(symbol)
    sym_up = symbol.strip().upper()

    # 1. Kiểm tra cửa sổ thanh khoản mỏng (Bank Holiday / Early Close)
    thin_windows = data.get("thin_liquidity_windows")
    if isinstance(thin_windows, list):
        for win in thin_windows:
            if not isinstance(win, dict):
                continue
            if win.get("enabled", True) is False:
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
                if az.get("enabled", True) is False:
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


MAJOR_BARRIER_KINDS: frozenset[str] = frozenset(
    {"pdh", "pdl", "pwh", "pwl", "pmh", "pml", "d1_high", "d1_low"}
)
# Đối với cổng chặn tường vĩ mô (nếu bật), chỉ giữ cực trị Tháng (PMH/PML);
# các mốc PDH/PDL, PWH/PWL, D1 High/Low là mục tiêu hút thanh khoản (Draw on Liquidity) khi Luồng 1 đánh thuận xu hướng.
MACRO_WALL_KINDS: frozenset[str] = frozenset({"pmh", "pml"})


def adjust_tp_for_htf_barriers(
    symbol: str,
    side: str,
    entry: Decimal,
    planned_tp: Decimal,
    atr_val: float,
    *,
    min_reward: Decimal | None = None,
    front_run_atr_mult: float = 0.15,
    magnet_atr_mult: float = 0.25,
    htf_frame: pd.DataFrame | None = None,
    map_path: Path | None = None,
) -> Decimal:
    """Tinh chỉnh TP đón đầu (front-run) trước cản thanh khoản HTF lớn (`PDH/PDL`, `PWH/PWL`, `PMH/PML`, `D1 High/Low`):
    - Nếu trên đường từ `entry` tới `planned_tp` (hoặc nhỉnh qua `planned_tp` <= `0.25x ATR`) có cản cứng HTF đối diện,
      tự kéo TP đặt TRƯỚC cản một khoảng đệm `0.15x ATR` để khớp chắc chắn trước khi lực cản phản ứng đảo chiều.
    - Chỉ áp dụng nếu TP sau khi điều chỉnh vẫn bảo đảm khoảng lãi tối thiểu `min_reward` (mặc định >= 1.2R).
    """
    if atr_val is None or atr_val <= 0:
        return planned_tp
    side_norm = str(side).strip().lower()
    if side_norm not in ("buy", "sell"):
        return planned_tp

    pools = get_external_liquidity_pools(symbol, htf_frame=htf_frame, map_path=map_path)
    if not pools:
        return planned_tp

    opp_pool_side = "sell" if side_norm == "buy" else "buy"
    barriers: list[Decimal] = []
    for p in pools:
        if p.side != opp_pool_side:
            continue
        if str(p.kind).lower() not in MAJOR_BARRIER_KINDS:
            continue
        try:
            barriers.append(Decimal(str(p.price)))
        except Exception:
            continue

    if not barriers:
        return planned_tp

    front_pad = Decimal(str(round(float(atr_val) * front_run_atr_mult, 5)))
    magnet_pad = Decimal(str(round(float(atr_val) * magnet_atr_mult, 5)))

    if side_norm == "buy":
        if planned_tp <= entry:
            return planned_tp
        relevant = [b for b in barriers if entry < b <= planned_tp + magnet_pad]
        if not relevant:
            return planned_tp
        nearest_wall = min(relevant)
        candidate_tp = nearest_wall - front_pad
        if candidate_tp <= entry:
            return planned_tp
        if min_reward is not None and (candidate_tp - entry) < min_reward:
            return planned_tp
        return candidate_tp

    if planned_tp >= entry:
        return planned_tp
    relevant = [b for b in barriers if planned_tp - magnet_pad <= b < entry]
    if not relevant:
        return planned_tp
    nearest_wall = max(relevant)
    candidate_tp = nearest_wall + front_pad
    if candidate_tp >= entry:
        return planned_tp
    if min_reward is not None and (entry - candidate_tp) < min_reward:
        return planned_tp
    return candidate_tp


def check_htf_wall_room_gate(
    symbol: str,
    side: str,
    entry: Decimal,
    risk: Decimal,
    *,
    min_room_rr: Decimal = Decimal("0.6"),
    htf_frame: pd.DataFrame | None = None,
    map_path: Path | None = None,
) -> str | None:
    """Chặn tín hiệu Luồng 1 (POI Retest) chỉ khi hướng vào lệnh đâm sát bức tường cực trị Tháng
    (`PMH/PML` còn nguyên vẹn trong `MACRO_WALL_KINDS`) ở khoảng cách quá hẹp `< min_room_rr * risk`.
    Các mốc `PDH/PDL`, `PWH/PWL`, `D1 High/Low` được giải phóng làm mục tiêu hút thanh khoản (Breakout).”"""
    if risk <= Decimal("0"):
        return None
    side_norm = str(side).strip().lower()
    if side_norm not in ("buy", "sell"):
        return None
    pools = get_external_liquidity_pools(symbol, htf_frame=htf_frame, map_path=map_path)
    if not pools:
        return None

    opp_pool_side = "sell" if side_norm == "buy" else "buy"
    min_dist = risk * min_room_rr
    closest_wall: tuple[Decimal, LiquidityPool] | None = None

    for p in pools:
        if p.side != opp_pool_side or str(p.kind).lower() not in MACRO_WALL_KINDS:
            continue
        try:
            wall_px = Decimal(str(p.price))
        except Exception:
            continue
        dist = (wall_px - entry) if side_norm == "buy" else (entry - wall_px)
        if Decimal("0") < dist < min_dist:
            if closest_wall is None or dist < closest_wall[0]:
                closest_wall = (dist, p)

    if closest_wall is None:
        return None
    dist_val, wall = closest_wall
    room_r = float(dist_val / risk)
    return (
        f"HTF wall room too tight for {symbol} {side_norm.upper()}: "
        f"{wall.name} at {wall.price:g} leaves only {room_r:.2f}R (< {float(min_room_rr):.1f}R)."
    )


def check_pre_news_shield(
    symbol: str,
    side: str,
    entry: Decimal,
    current_sl: Decimal,
    current_price: Decimal,
    initial_risk: Decimal | None,
    be_offset: Decimal,
    *,
    min_favorable_rr: Decimal = Decimal("0.35"),
    at_time: datetime | pd.Timestamp | str | None = None,
    map_path: Path | None = None,
) -> tuple[bool, Decimal | None, str | None]:
    """Khiên chắn Tin Đỏ (Pre-News Shield): Khi tài sản bước vào cửa sổ `news_blackout_windows`
    (bắt đầu 20 phút trước giờ công bố tin Tier-1), nếu vị thế đang có đệm lãi nhẹ `>= 0.35R`
    nhưng SL vẫn đang nằm vùng âm, tự động dời SL về Hòa vốn (`entry ± be_offset`) ngay trước giờ bão tin."""
    news_reason = check_news_blackout(symbol, at_time, map_path=map_path)
    if not news_reason:
        return False, None, None


    side_norm = str(side).strip().lower()
    if side_norm not in ("buy", "sell"):
        return False, None, None


    eff_risk = initial_risk if (initial_risk is not None and initial_risk > Decimal("0")) else abs(entry - current_sl)
    if eff_risk <= Decimal("0"):
        return False, None, None


    if side_norm == "buy":
        if current_sl >= entry:
            return False, None, None

        favorable = current_price - entry
        new_sl = entry + be_offset
        if favorable >= eff_risk * min_favorable_rr and current_price > new_sl:
            return True, new_sl, news_reason
    else:
        if current_sl <= entry:
            return False, None, None

        favorable = entry - current_price
        new_sl = entry - be_offset
        if favorable >= eff_risk * min_favorable_rr and current_price < new_sl:
            return True, new_sl, news_reason

    return False, None, None


def merge_preserving_manual_plan(
    existing_map: dict[str, Any] | None,
    fresh_auto_map: dict[str, Any],
    *,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Hợp nhất thông minh (Smart Merge): Khi Automation hoặc nút 'Tính lại Plan' cập nhật bản đồ mới,
    giữ nguyên 100% các mốc `key_levels`, `avoid_zones`, `news_blackout_windows` có cờ `manual=True`
    do người dùng tự thêm/sửa trên App 1 (cùng danh sách `hidden_auto_keys` đã ẩn trong ngày)."""
    if not existing_map or not isinstance(existing_map, dict):
        return fresh_auto_map

    ref_now = now_utc or datetime.now(timezone.utc)
    merged = json.loads(json.dumps(fresh_auto_map))

    # 1. Hợp nhất news_blackout_windows & thin_liquidity_windows có cờ manual=True còn hạn
    for win_key in ("news_blackout_windows", "thin_liquidity_windows"):
        old_wins = existing_map.get(win_key) or []
        new_wins = list(merged.get(win_key) or [])
        seen_sigs = {
            (str(w.get("title", "")).strip().lower(), str(w.get("start_utc", ""))[:16])
            for w in new_wins if isinstance(w, dict)
        }
        for ow in old_wins:
            if not isinstance(ow, dict) or not ow.get("manual"):
                continue
            end_dt = _to_utc_dt(ow.get("end_utc") or ow.get("end"))
            if end_dt is not None and end_dt < ref_now:
                continue
            sig = (str(ow.get("title", "")).strip().lower(), str(ow.get("start_utc", ""))[:16])
            if sig not in seen_sigs:
                new_wins.append(ow)
                seen_sigs.add(sig)
        new_wins.sort(key=lambda x: str(x.get("start_utc", "")))
        merged[win_key] = new_wins

    # 2. Hợp nhất key_levels, avoid_zones & hidden_auto_keys cho từng symbol
    old_syms = existing_map.get("symbols") or {}
    new_syms = merged.setdefault("symbols", {})
    if isinstance(old_syms, dict) and isinstance(new_syms, dict):
        for sym, old_entry in old_syms.items():
            if not isinstance(old_entry, dict):
                continue
            target_sym = sym
            for k in new_syms:
                if k.strip().upper() == sym.strip().upper():
                    target_sym = k
                    break
            new_entry = new_syms.setdefault(target_sym, {
                "symbol": target_sym,
                "key_levels": [],
                "avoid_zones": [],
            })

            hidden_raw = old_entry.get("hidden_auto_keys") or []
            # Giới hạn tối đa 60 mục ẩn gần nhất để không phình to vô hạn qua nhiều tuần
            hidden_trimmed = [h for h in hidden_raw if isinstance(h, dict) and "price" in h][-60:]
            hidden_set = {
                (str(h.get("kind", "")).lower(), round(float(h.get("price", 0.0)), 5))
                for h in hidden_trimmed
            }
            if hidden_trimmed:
                new_entry["hidden_auto_keys"] = hidden_trimmed

            # Xác định đầu tuần hiện tại của bản đồ mới để dọn dẹp các weekly_sr_anchor cũ đã sang tuần mới
            fresh_wk_dts = [
                _to_utc_dt(kl.get("formed_at"))
                for kl in (new_entry.get("key_levels") or [])
                if isinstance(kl, dict) and str(kl.get("kind", "")).lower() == "weekly_sr_anchor"
            ]
            latest_wk_dt = max((d for d in fresh_wk_dts if d is not None), default=None)

            # Lọc bỏ các mốc auto mà user đã chủ động xóa/ẩn, sau đó ghép toàn bộ mốc manual=True lên đầu
            auto_kls = [
                kl for kl in (new_entry.get("key_levels") or [])
                if isinstance(kl, dict)
                and (str(kl.get("kind", "")).lower(), round(float(kl.get("price", 0.0)), 5)) not in hidden_set
            ]
            manual_kls = []
            for kl in (old_entry.get("key_levels") or []):
                if not isinstance(kl, dict) or not kl.get("manual"):
                    continue
                # Nếu là weekly_sr_anchor tự sinh của tuần cũ chỉ bị user bấm bật/tắt tạm thời, sang tuần mới tự dọn sạch
                if str(kl.get("kind", "")).lower() == "weekly_sr_anchor" and str(kl.get("source_tf", "")) != "manual" and latest_wk_dt is not None:
                    old_dt = _to_utc_dt(kl.get("formed_at"))
                    if old_dt is not None and old_dt < latest_wk_dt:
                        continue
                manual_kls.append(kl)
            manual_prices = {(str(m.get("side", "")).lower(), round(float(m.get("price", 0.0)), 5)) for m in manual_kls}
            dedup_auto = [
                kl for kl in auto_kls
                if (str(kl.get("side", "")).lower(), round(float(kl.get("price", 0.0)), 5)) not in manual_prices
            ]
            new_entry["key_levels"] = manual_kls + dedup_auto

            # Ghép các avoid_zones manual=True
            manual_az = [
                az for az in (old_entry.get("avoid_zones") or [])
                if isinstance(az, dict) and az.get("manual")
            ]
            auto_az = [
                az for az in (new_entry.get("avoid_zones") or [])
                if isinstance(az, dict) and not az.get("manual")
            ]
            new_entry["avoid_zones"] = manual_az + auto_az

    return merged




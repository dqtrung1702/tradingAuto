from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
import math
from typing import Any, Literal
from uuid import uuid4
from zoneinfo import ZoneInfo

import pandas as pd
from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict

from . import liquidity_context
from .config import get_settings
from .configs import LIVE_SYMBOLS
from .notifier import notify_liquidity_map_updated
from .ohlcv_store import ParquetOHLCVStore

router = APIRouter(prefix="/api/plan", tags=["plan"])
HCM = ZoneInfo("Asia/Ho_Chi_Minh")
_REAL_MAP_PATH = liquidity_context.DEFAULT_MAP_PATH.resolve()
_MAP_DIGEST_STATE_PATH = _REAL_MAP_PATH.parent / ".last_notified_map_plan.json"


def _safe_level_price(kl: Any) -> float:
    if not isinstance(kl, dict):
        return 0.0
    try:
        val = float(kl.get("price") or 0.0)
        return val if math.isfinite(val) else 0.0
    except (TypeError, ValueError):
        return 0.0


def _atomic_save_map(
    data: dict[str, Any],
    *,
    notify_source: str | None = None,
    archive_source: str | None = None,
    changed_symbol: str | None = None,
    skip_if_unchanged: bool = False,
) -> dict[str, Any]:
    data.setdefault("schema_version", 1)
    for sym_bucket in (data.get("symbols") or {}).values():
        if isinstance(sym_bucket, dict) and isinstance(sym_bucket.get("key_levels"), list):
            sym_bucket["key_levels"].sort(key=_safe_level_price, reverse=True)
    target = liquidity_context.DEFAULT_MAP_PATH
    if skip_if_unchanged and target.exists():
        try:
            from .map_plan_archive import _compute_snapshot_id

            cur_existing = liquidity_context.load_liquidity_map()
            if cur_existing and _compute_snapshot_id(cur_existing) == _compute_snapshot_id(data):
                return cur_existing
        except Exception:
            pass
    data["updated_at"] = datetime.now(timezone.utc).isoformat()
    if not data.get("generated_at"):
        data["generated_at"] = data["updated_at"]
    target.parent.mkdir(parents=True, exist_ok=True)
    liquidity_context.atomic_write_json(target, data)
    loaded = liquidity_context.load_liquidity_map(force=True)
    if target.resolve() == _REAL_MAP_PATH:
        try:
            from .map_plan_archive import append_map_plan_snapshot

            append_map_plan_snapshot(loaded, source=archive_source or notify_source or "plan_api")
        except Exception:
            pass
    if notify_source and target.resolve() == _REAL_MAP_PATH:
        notify_liquidity_map_updated(
            get_settings(),
            loaded,
            source=notify_source,
            changed_symbol=changed_symbol,
            sync=False,
            digest_state_path=_MAP_DIGEST_STATE_PATH,
        )
    return loaded


def _ensure_symbol_bucket(data: dict[str, Any], symbol: str) -> tuple[str, dict[str, Any]]:
    syms = data.setdefault("symbols", {})
    for k, v in syms.items():
        if k.strip().upper() == symbol.strip().upper() and isinstance(v, dict):
            v.setdefault("key_levels", [])
            v.setdefault("avoid_zones", [])
            return k, v
    syms[symbol] = {"symbol": symbol, "key_levels": [], "avoid_zones": []}
    return symbol, syms[symbol]


def _round_for_symbol(symbol: str, price: float) -> float:
    s = symbol.upper()
    if any(k in s for k in ("BTC", "XAU", "GOLD", "USTEC", "NAS100")):
        return round(float(price), 2)
    if any(k in s for k in ("JPY", "USOIL", "WTI")):
        return round(float(price), 3)
    return round(float(price), 5)


class UpsertKeyLevelRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str
    index: int | None = None
    kind: str = "custom_key"
    side: Literal["buy", "sell"]
    price: float
    base_score: float = 3.3
    label: str = ""
    enabled: bool = True
    persistent_sr: bool | None = None
    touch_count: int | None = None


class LevelIndexRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str
    index: int
    enabled: bool | None = None


class UpsertAvoidZoneRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str
    lower: float
    upper: float
    min_pool_score: float = 3.5
    reason: str = "Vùng hạn chế giao dịch thủ công"


class DeleteAvoidZoneRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str
    index: int


class AddNewsBlackoutRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: str = "Khóa Tin Đỏ Thủ Công"
    currencies: list[str] = ["USD"]
    duration_minutes: int | None = None
    start_vn: str | None = None
    end_vn: str | None = None


class DeleteNewsIndexRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    window_type: Literal["news", "thin"] = "news"
    index: int


@router.get("")
def get_plan(symbol: str = Query(default="BTCUSDc")) -> dict[str, Any]:
    data = liquidity_context.load_liquidity_map()
    if not data:
        data = {
            "schema_version": 1,
            "generated_at": None,
            "macro_summary": "Chưa có dữ liệu Plan. Bấm 'Tự tính lại Plan 7 mã' hoặc thêm mốc thủ công.",
            "news_blackout_windows": [],
            "thin_liquidity_windows": [],
            "symbols": {},
        }
    sym_key, bucket = _ensure_symbol_bucket(data, symbol.strip())
    now_utc = datetime.now(timezone.utc)

    def _decorate_windows(wins: list[dict[str, Any]]) -> list[dict[str, Any]]:
        out = []
        for idx, w in enumerate(wins):
            if not isinstance(w, dict):
                continue
            s_dt = liquidity_context._to_utc_dt(w.get("start_utc") or w.get("start"))
            e_dt = liquidity_context._to_utc_dt(w.get("end_utc") or w.get("end"))
            active = bool(s_dt and e_dt and s_dt <= now_utc <= e_dt and w.get("enabled", True) is not False)
            out.append({
                **w,
                "_index": idx,
                "active_now": active,
                "start_vn": s_dt.astimezone(HCM).strftime("%Y-%m-%d %H:%M") if s_dt else "-",
                "end_vn": e_dt.astimezone(HCM).strftime("%Y-%m-%d %H:%M") if e_dt else "-",
            })
        return out

    return {
        "symbol": sym_key,
        "generated_at": data.get("generated_at"),
        "updated_at": data.get("updated_at"),
        "macro_summary": data.get("macro_summary", ""),
        "symbol_plan": bucket,
        "hidden_count": len(bucket.get("hidden_auto_keys") or []),
        "news_blackout_windows": _decorate_windows(data.get("news_blackout_windows") or []),
        "thin_liquidity_windows": _decorate_windows(data.get("thin_liquidity_windows") or []),
    }


def _load_map_for_mutation() -> dict[str, Any]:
    try:
        return json.loads(json.dumps(liquidity_context.load_map_or_raise()))
    except liquidity_context.LiquidityMapReadError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


def _require_symbol(symbol: str) -> str:
    clean = str(symbol or "").strip()
    if not clean:
        raise HTTPException(status_code=400, detail="Symbol không được để trống.")
    return clean


@router.post("/key-level")
def upsert_key_level(req: UpsertKeyLevelRequest) -> dict[str, Any]:
    sym_req = _require_symbol(req.symbol)
    if not math.isfinite(req.price) or req.price <= 0:
        raise HTTPException(status_code=400, detail="Mức giá Key Level phải là số hữu hạn và lớn hơn 0.")
    if not math.isfinite(req.base_score) or req.base_score < 0:
        raise HTTPException(status_code=400, detail="Điểm base_score phải là số hữu hạn không âm.")
    with liquidity_context._MAP_WRITE_LOCK:
        data = _load_map_for_mutation()
        sym_key, bucket = _ensure_symbol_bucket(data, sym_req)
        kls: list[dict[str, Any]] = bucket.setdefault("key_levels", [])

        px = _round_for_symbol(sym_key, req.price)
        req_kind = req.kind.strip().lower() or "custom_key"
        is_pers = bool(req.persistent_sr) if req.persistent_sr is not None else (req_kind == "weekly_sr_anchor")
        side_tag = "BSL Kháng cự" if req.side == "sell" else "SSL Hỗ trợ"
        if is_pers:
            default_prefix = "🎯 Điểm Tựa Tuần"
        elif req_kind == "daily_sr_anchor":
            default_prefix = "🎯 Điểm Tựa Ngày"
        else:
            default_prefix = "📌 Thủ công"
        lbl = req.label.strip() or f"{default_prefix} {side_tag} ({px:g})"
        item: dict[str, Any] = {
            "id": str(uuid4())[:8],
            "kind": req_kind,
            "side": req.side,
            "price": px,
            "source_tf": "manual",
            "base_score": round(max(1.0, min(5.0, float(req.base_score))), 2),
            "formed_at": datetime.now(timezone.utc).isoformat(),
            "label": lbl,
            "manual": True,
            "enabled": bool(req.enabled),
            "persistent_sr": is_pers,
            "touch_count": max(1, int(req.touch_count)) if req.touch_count is not None else (2 if is_pers else 1),
        }

        if req.index is not None and 0 <= req.index < len(kls):
            old = kls[req.index]
            item["id"] = old.get("id") or item["id"]
            if req.kind == "custom_key" and old.get("kind") and old.get("kind") != "custom_key":
                item["kind"] = old["kind"]
            if req.persistent_sr is None and "persistent_sr" in old:
                item["persistent_sr"] = bool(old["persistent_sr"])
            if req.touch_count is None and "touch_count" in old:
                try:
                    item["touch_count"] = max(1, int(old["touch_count"]))
                except (TypeError, ValueError):
                    pass
            if old.get("source_tf") and old.get("source_tf") != "manual" and not old.get("manual"):
                item["source_tf"] = old["source_tf"]
            if not old.get("manual") and _round_for_symbol(sym_key, _safe_level_price(old)) != px:
                hidden = bucket.setdefault("hidden_auto_keys", [])
                hidden.append({"kind": old.get("kind", ""), "price": _safe_level_price(old)})
            kls[req.index] = item
        else:
            kls.insert(0, item)

        _atomic_save_map(data, notify_source="Chỉnh sửa Key Level (Web UI)", changed_symbol=sym_key)
    return get_plan(sym_key)


@router.post("/key-level/toggle")
def toggle_key_level(req: LevelIndexRequest) -> dict[str, Any]:
    sym_req = _require_symbol(req.symbol)
    with liquidity_context._MAP_WRITE_LOCK:
        data = _load_map_for_mutation()
        sym_key, bucket = _ensure_symbol_bucket(data, sym_req)
        kls: list[dict[str, Any]] = bucket.setdefault("key_levels", [])
        if not (0 <= req.index < len(kls)):
            raise HTTPException(status_code=404, detail="Không tìm thấy mốc thanh khoản cần bật/tắt.")
        cur = bool(kls[req.index].get("enabled", True))
        kls[req.index]["enabled"] = (not cur) if req.enabled is None else bool(req.enabled)
        kls[req.index]["manual"] = True
        _atomic_save_map(data, notify_source="Bật/Tắt Key Level (Web UI)", changed_symbol=sym_key)
    return get_plan(sym_key)


@router.post("/key-level/delete")
def delete_key_level(req: LevelIndexRequest) -> dict[str, Any]:
    sym_req = _require_symbol(req.symbol)
    with liquidity_context._MAP_WRITE_LOCK:
        data = _load_map_for_mutation()
        sym_key, bucket = _ensure_symbol_bucket(data, sym_req)
        kls: list[dict[str, Any]] = bucket.setdefault("key_levels", [])
        if not (0 <= req.index < len(kls)):
            raise HTTPException(status_code=404, detail="Không tìm thấy mốc thanh khoản cần xóa.")
        removed = kls.pop(req.index)
        if not removed.get("manual"):
            hidden = bucket.setdefault("hidden_auto_keys", [])
            hidden.append({"kind": removed.get("kind", ""), "price": removed.get("price", 0.0)})
        _atomic_save_map(data, notify_source="Xóa Key Level (Web UI)", changed_symbol=sym_key)
    return get_plan(sym_key)


def _restore_hidden_sync(symbol: str) -> str:
    sym_req = _require_symbol(symbol)
    with liquidity_context._MAP_WRITE_LOCK:
        data = _load_map_for_mutation()
        sym_key, bucket = _ensure_symbol_bucket(data, sym_req)
        bucket["hidden_auto_keys"] = []
        _atomic_save_map(data)
        return sym_key


@router.post("/restore-hidden")
async def restore_hidden_auto_levels(request: Request, symbol: str = Query(...)) -> dict[str, Any]:
    sym_key = await asyncio.to_thread(_restore_hidden_sync, symbol)
    return await _do_rebuild_plan(
        sym_key,
        getattr(request.app.state, "market_data", None),
        notify_source="Khôi phục & Tính lại Plan (Web UI)",
    )


@router.post("/avoid-zone")
def add_avoid_zone(req: UpsertAvoidZoneRequest) -> dict[str, Any]:
    sym_req = _require_symbol(req.symbol)
    if not math.isfinite(req.lower) or not math.isfinite(req.upper):
        raise HTTPException(status_code=400, detail="Khoảng giá Avoid Zone phải là số hữu hạn.")
    if not math.isfinite(req.min_pool_score) or req.min_pool_score < 0:
        raise HTTPException(status_code=400, detail="Điểm min_pool_score phải là số hữu hạn không âm.")
    lo, hi = min(req.lower, req.upper), max(req.lower, req.upper)
    if lo <= 0 or hi <= lo:
        raise HTTPException(status_code=400, detail="Khoảng giá Avoid Zone không hợp lệ (cần Giá dưới < Giá trên).")
    with liquidity_context._MAP_WRITE_LOCK:
        data = _load_map_for_mutation()
        sym_key, bucket = _ensure_symbol_bucket(data, sym_req)
        r_lo = _round_for_symbol(sym_key, lo)
        r_hi = _round_for_symbol(sym_key, hi)
        if r_lo <= 0 or r_hi <= r_lo:
            raise HTTPException(status_code=400, detail="Khoảng giá Avoid Zone sau làm tròn không hợp lệ (cần Giá dưới < Giá trên).")
        az_list: list[dict[str, Any]] = bucket.setdefault("avoid_zones", [])
        az_list.insert(0, {
            "lower": r_lo,
            "upper": r_hi,
            "min_pool_score": round(float(req.min_pool_score), 2),
            "reason": req.reason.strip() or "📌 Vùng hạn chế thủ công",
            "manual": True,
            "enabled": True,
        })
        _atomic_save_map(data, notify_source="Thêm Vùng Avoid Zone (Web UI)", changed_symbol=sym_key)
    return get_plan(sym_key)


@router.post("/avoid-zone/delete")
def delete_avoid_zone(req: DeleteAvoidZoneRequest) -> dict[str, Any]:
    sym_req = _require_symbol(req.symbol)
    with liquidity_context._MAP_WRITE_LOCK:
        data = _load_map_for_mutation()
        sym_key, bucket = _ensure_symbol_bucket(data, sym_req)
        az_list: list[dict[str, Any]] = bucket.setdefault("avoid_zones", [])
        if 0 <= req.index < len(az_list):
            az_list.pop(req.index)
            _atomic_save_map(data, notify_source="Xóa Vùng Avoid Zone (Web UI)", changed_symbol=sym_key)
    return get_plan(sym_key)


@router.post("/news-blackout")
def add_news_blackout(req: AddNewsBlackoutRequest, symbol: str = Query(default="BTCUSDc")) -> dict[str, Any]:
    now_utc = datetime.now(timezone.utc)
    if req.duration_minutes is not None and req.duration_minutes > 0:
        dur = int(req.duration_minutes)
        if dur > 525_600:
            raise HTTPException(status_code=400, detail="Thời lượng khóa tin không được vượt quá 525600 phút (1 năm).")
        start_dt = now_utc - timedelta(seconds=30)
        end_dt = now_utc + timedelta(minutes=dur)
    elif req.start_vn and req.end_vn:
        try:
            s_parsed = datetime.fromisoformat(req.start_vn.strip())
            e_parsed = datetime.fromisoformat(req.end_vn.strip())
            s_local = s_parsed.replace(tzinfo=HCM) if s_parsed.tzinfo is None else s_parsed
            e_local = e_parsed.replace(tzinfo=HCM) if e_parsed.tzinfo is None else e_parsed
            start_dt = s_local.astimezone(timezone.utc)
            end_dt = e_local.astimezone(timezone.utc)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"Định dạng ngày giờ không hợp lệ: {exc}") from exc
    else:
        raise HTTPException(status_code=400, detail="Cần chọn thời lượng khóa nhanh hoặc nhập Giờ bắt đầu / Giờ kết thúc.")

    if end_dt <= start_dt:
        raise HTTPException(status_code=400, detail="Giờ kết thúc phải lớn hơn Giờ bắt đầu.")

    ccys = sorted({c.strip().upper() for c in req.currencies if c.strip()}) or ["ALL"]
    with liquidity_context._MAP_WRITE_LOCK:
        data = _load_map_for_mutation()
        wins: list[dict[str, Any]] = data.setdefault("news_blackout_windows", [])
        wins.append({
            "title": req.title.strip() or f"📌 Khóa Tin Thủ Công ({','.join(ccys)})",
            "currencies": ccys,
            "start_utc": start_dt.isoformat(),
            "end_utc": end_dt.isoformat(),
            "source": "manual_user_pin",
            "manual": True,
            "enabled": True,
        })
        wins.sort(key=lambda x: str(x.get("start_utc", "")))
        _atomic_save_map(data, notify_source="Thêm Khóa Tin Đỏ (Web UI)", changed_symbol="NEWS")
    return get_plan(symbol)


@router.post("/news-blackout/delete")
def delete_news_blackout(req: DeleteNewsIndexRequest, symbol: str = Query(default="BTCUSDc")) -> dict[str, Any]:
    with liquidity_context._MAP_WRITE_LOCK:
        data = _load_map_for_mutation()
        field = "thin_liquidity_windows" if req.window_type == "thin" else "news_blackout_windows"
        wins: list[dict[str, Any]] = data.setdefault(field, [])
        if 0 <= req.index < len(wins):
            wins.pop(req.index)
            _atomic_save_map(data, notify_source="Xóa Khóa Tin Đỏ (Web UI)", changed_symbol="NEWS")
    return get_plan(symbol)


@router.post("/rebuild")
async def rebuild_plan(request: Request, symbol: str = Query(default="BTCUSDc")) -> dict[str, Any]:
    return await _do_rebuild_plan(symbol, getattr(request.app.state, "market_data", None))


def _keep_unexpired_windows(windows: Any, ref_now: datetime) -> list[dict[str, Any]]:
    if not isinstance(windows, list):
        return []
    kept: list[dict[str, Any]] = []
    for w in windows:
        if not isinstance(w, dict):
            continue
        e_dt = liquidity_context._to_utc_dt(w.get("end_utc") or w.get("end"))
        if e_dt is not None and e_dt < ref_now:
            continue
        kept.append(dict(w))
    return kept


def rebuild_all_symbols_plan_sync(
    market_data: Any = None,
    *,
    notify_source: str | None = "Tính lại Plan 7 mã (Web UI)",
    archive_source: str | None = None,
    as_of_utc: datetime | None = None,
    refresh_calendar: bool = True,
    skip_if_unchanged: bool = False,
) -> dict[str, Any]:
    from .econ_calendar import fetch_and_update_events
    from scripts.build_daily_liquidity_map import _to_utc, extract_symbol_map, required_tf_counts_for_symbol

    ref_now = as_of_utc or datetime.now(timezone.utc)
    settings = get_settings()
    feed = getattr(market_data, "feed", None) if market_data is not None else None
    data_dir = liquidity_context.DEFAULT_MAP_PATH.parent
    existing = liquidity_context.load_liquidity_map(force=True)
    if refresh_calendar:
        try:
            ev_info = fetch_and_update_events(data_dir, now_utc=ref_now)
        except TypeError:
            ev_info = fetch_and_update_events(data_dir)
        if isinstance(ev_info, dict) and ev_info.get("ok") is False and isinstance(existing, dict):
            preserved_news = _keep_unexpired_windows(existing.get("news_blackout_windows"), ref_now)
            preserved_thin = _keep_unexpired_windows(existing.get("thin_liquidity_windows"), ref_now)
            ev_info = {
                **ev_info,
                "macro_summary": existing.get("macro_summary") or ev_info.get("macro_summary", ""),
                "news_blackout_windows": preserved_news or list(ev_info.get("news_blackout_windows") or []),
                "thin_liquidity_windows": preserved_thin or list(ev_info.get("thin_liquidity_windows") or []),
            }
    else:
        ev_info = {
            "macro_summary": existing.get("macro_summary", ""),
            "news_blackout_windows": existing.get("news_blackout_windows", []),
            "thin_liquidity_windows": existing.get("thin_liquidity_windows", []),
        }
    live_store = ParquetOHLCVStore(settings.ohlcv_dir)
    tuning_store = ParquetOHLCVStore(str(data_dir / "tuning" / "ohlcv"))
    symbols_data: dict[str, Any] = {}
    for sym in LIVE_SYMBOLS:
        frames: dict[str, pd.DataFrame] = {}
        key = sym.upper()
        for tf, cnt in required_tf_counts_for_symbol(sym).items():
            parts: list[pd.DataFrame] = []
            dft = tuning_store.load_frame(tf, key)
            if dft is not None and not dft.empty:
                parts.append(_to_utc(dft))
            dfl = live_store.load_frame(tf, key)
            if dfl is not None and not dfl.empty:
                parts.append(_to_utc(dfl))
            if feed is not None and callable(getattr(feed, "fetch_rates", None)) and getattr(market_data, "connected", False):
                try:
                    dfm = feed.fetch_rates(sym, tf, count=cnt)
                    if dfm is not None and not dfm.empty:
                        parts.append(_to_utc(dfm))
                        live_store.merge_frame(tf, key, dfm)
                except Exception:
                    pass
            frames[tf] = _to_utc(pd.concat(parts, ignore_index=True)) if parts else pd.DataFrame()
        symbols_data[sym] = extract_symbol_map(sym, frames, as_of_utc=ref_now)

    fresh = {
        "schema_version": 1,
        "generated_at": ref_now.isoformat(),
        "macro_summary": ev_info.get("macro_summary", ""),
        "news_blackout_windows": ev_info.get("news_blackout_windows", []),
        "thin_liquidity_windows": ev_info.get("thin_liquidity_windows", []),
        "symbols": symbols_data,
    }
    with liquidity_context._MAP_WRITE_LOCK:
        existing = liquidity_context.load_map_or_raise()
        merged = liquidity_context.merge_preserving_manual_plan(existing, fresh, now_utc=ref_now)
        return _atomic_save_map(
            merged,
            notify_source=notify_source,
            archive_source=archive_source,
            skip_if_unchanged=skip_if_unchanged,
        )


async def _do_rebuild_plan(
    symbol: str,
    market_data: Any = None,
    *,
    notify_source: str = "Tính lại Plan 7 mã (Web UI)",
) -> dict[str, Any]:
    try:
        await asyncio.to_thread(
            rebuild_all_symbols_plan_sync,
            market_data,
            notify_source=notify_source,
        )
    except liquidity_context.LiquidityMapReadError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return await asyncio.to_thread(get_plan, symbol)

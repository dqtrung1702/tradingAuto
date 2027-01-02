
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
import math
from pathlib import Path
from typing import Any
import urllib.request

from .configs import (
    CALENDAR_FEED_URLS as CALENDAR_URLS,
    EXTENDED_BLACKOUT_KEYWORDS,
    EXTENDED_POST_NEWS_MINUTES,
    MAJOR_HOLIDAY_BLACKOUT_CURRENCIES,
    MULTI_BANK_HOLIDAY_MIN_CURRENCIES,
    RED_HOLIDAY_TARGET_CURRENCIES,
    STANDARD_POST_NEWS_MINUTES,
    STANDARD_PRE_NEWS_MINUTES,
    TIER1_KEYWORDS,
    WATCHED_CURRENCIES,
)

logger = logging.getLogger(__name__)


def _parse_event_dt(date_str: str) -> datetime | None:
    s = str(date_str or "").strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def is_tier1_high_impact(title: str, impact: str, currency: str) -> bool:
    ccy = str(currency or "").strip().upper()
    imp = str(impact or "").strip().lower()
    if ccy not in WATCHED_CURRENCIES or ccy == "ALL":
        return False
    if imp != "high":
        return False
    t_low = str(title or "").strip().lower()
    return bool(t_low) and (any(k in t_low for k in TIER1_KEYWORDS) or imp == "high")


def _iter_currency_tags(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        return [p.strip().upper() for p in raw.split(",") if p.strip()]
    if isinstance(raw, (list, tuple, set, frozenset)):
        return [str(c).strip().upper() for c in raw if str(c).strip()]
    return []


def _window_slot_sig(w: dict[str, Any]) -> tuple[str, str]:
    ccy_sig = ",".join(sorted(set(_iter_currency_tags(w.get("currencies")))))
    start_raw = str(w.get("start_utc") or w.get("start") or "")
    parsed_dt = _parse_event_dt(start_raw)
    slot_key = parsed_dt.strftime("%Y-%m-%dT%H:%M") if parsed_dt is not None else start_raw[:16]
    return (ccy_sig, slot_key)


def _merge_same_slot_window(existing: dict[str, Any], cand: dict[str, Any]) -> dict[str, Any]:
    out = dict(existing)
    ex_start_raw = str(existing.get("start_utc") or existing.get("start") or "")
    ca_start_raw = str(cand.get("start_utc") or cand.get("start") or "")
    ex_start = _parse_event_dt(ex_start_raw)
    ca_start = _parse_event_dt(ca_start_raw)
    if ex_start is not None and ca_start is not None and ca_start < ex_start:
        out["start_utc"] = cand.get("start_utc") or ca_start.isoformat()
        out.pop("start", None)
        if "start_vn" in cand:
            out["start_vn"] = cand["start_vn"]

    ex_end_raw = str(existing.get("end_utc") or existing.get("end") or "")
    ca_end_raw = str(cand.get("end_utc") or cand.get("end") or "")
    ex_end = _parse_event_dt(ex_end_raw)
    ca_end = _parse_event_dt(ca_end_raw)
    cand_extends = (
        (ca_end is not None and (ex_end is None or ca_end > ex_end))
        or (ca_end is None and ex_end is None and ca_end_raw > ex_end_raw)
    )
    if cand_extends:
        out["end_utc"] = cand.get("end_utc") or cand.get("end")
        out.pop("end", None)
        if "end_vn" in cand:
            out["end_vn"] = cand["end_vn"]

    ex_src = str(existing.get("source") or "")
    ca_src = str(cand.get("source") or "")
    ex_is_manual = bool(ex_src and ex_src != "auto_economic_calendar")
    ca_is_manual = bool(ca_src and ca_src != "auto_economic_calendar")
    if ca_is_manual and not ex_is_manual:
        out["source"] = cand["source"]

    ex_title = str(existing.get("title") or "").strip()
    ca_title = str(cand.get("title") or "").strip()
    if ex_is_manual and not ca_is_manual:
        out["title"] = ex_title or ca_title
    elif ca_is_manual and not ex_is_manual:
        out["title"] = ca_title or ex_title
    elif cand_extends:
        if ca_title and ex_title and ex_title.lower() not in ca_title.lower() and ca_title.lower() not in ex_title.lower():
            out["title"] = f"{ca_title} / {ex_title}"
        else:
            out["title"] = ca_title or ex_title
    elif ca_title and ex_title and ca_title.lower() not in ex_title.lower() and ex_title.lower() not in ca_title.lower():
        out["title"] = f"{ex_title} / {ca_title}"

    merged_ccys = sorted(
        set(_iter_currency_tags(existing.get("currencies")))
        | set(_iter_currency_tags(cand.get("currencies")))
    )
    if merged_ccys:
        out["currencies"] = merged_ccys
    ex_excl = set(_iter_currency_tags(existing.get("exclude_currencies")))
    ca_excl = set(_iter_currency_tags(cand.get("exclude_currencies")))
    common_excl = sorted(ex_excl & ca_excl)
    if common_excl:
        out["exclude_currencies"] = common_excl
    else:
        out.pop("exclude_currencies", None)
    if "min_pool_score" in existing or "min_pool_score" in cand:
        scores: list[float] = []
        for raw_sc in (existing.get("min_pool_score"), cand.get("min_pool_score")):
            if raw_sc is None or isinstance(raw_sc, bool):
                continue
            try:
                f_sc = float(raw_sc)
            except (TypeError, ValueError):
                continue
            if math.isfinite(f_sc):
                scores.append(f_sc)
        out["min_pool_score"] = max(scores) if scores else 0.0
    ex_tier = str(existing.get("holiday_tier") or "").strip().lower()
    ca_tier = str(cand.get("holiday_tier") or "").strip().lower()
    if ex_tier == "red" or ca_tier == "red":
        out["holiday_tier"] = "red"
    elif ca_tier and not ex_tier:
        out["holiday_tier"] = ca_tier
    return out


def transform_raw_calendar_events(
    raw_events: list[dict[str, Any]],
    *,
    now_utc: datetime | None = None,
    horizon_hours: int | None = None,
) -> dict[str, Any]:
    if now_utc is None:
        ref_now = datetime.now(timezone.utc)
    elif now_utc.tzinfo is None:
        ref_now = now_utc.replace(tzinfo=timezone.utc)
    else:
        ref_now = now_utc.astimezone(timezone.utc)
    if horizon_hours is None:
        horizon_hours = 60 if ref_now.weekday() in (5, 6) else 48
    horizon_end = ref_now + timedelta(hours=horizon_hours)

    news_windows: list[dict[str, Any]] = []
    thin_windows: list[dict[str, Any]] = []
    seen_news: set[tuple[str, str]] = set()
    holidays_by_day: dict[str, dict[str, Any]] = {}

    for item in raw_events:
        if not isinstance(item, dict):
            continue
        title = str(item.get("title") or "").strip()
        ccy = str(item.get("country") or item.get("currency") or "").strip().upper()
        impact = str(item.get("impact") or "").strip()
        ev_dt = _parse_event_dt(str(item.get("date") or ""))
        if not title or not ccy or ev_dt is None:
            continue
        if ev_dt > horizon_end:
            continue

        imp_low = impact.lower()
        if imp_low == "holiday" and ccy in MAJOR_HOLIDAY_BLACKOUT_CURRENCIES:
            day_start = ev_dt.replace(hour=0, minute=0, second=0, microsecond=0)
            day_end = day_start + timedelta(hours=23, minutes=59, seconds=59)
            if day_end < ref_now:
                continue
            day_key = day_start.date().isoformat()
            bucket = holidays_by_day.setdefault(
                day_key,
                {
                    "day_start": day_start,
                    "day_end": day_end,
                    "ccys": {},
                },
            )
            if ccy not in bucket["ccys"]:
                bucket["ccys"][ccy] = title
            continue

        if is_tier1_high_impact(title, impact, ccy):
            t_low = title.lower()
            post_mins = (
                EXTENDED_POST_NEWS_MINUTES
                if any(k in t_low for k in EXTENDED_BLACKOUT_KEYWORDS)
                else STANDARD_POST_NEWS_MINUTES
            )
            w_start = ev_dt - timedelta(minutes=STANDARD_PRE_NEWS_MINUTES)
            w_end = ev_dt + timedelta(minutes=post_mins)
            if w_end < ref_now:
                continue
            key_n = (title, w_start.isoformat())
            if key_n in seen_news:
                continue
            seen_news.add(key_n)
            news_windows.append({
                "title": f"{ccy} {title}" if not title.upper().startswith(ccy) else title,
                "currencies": [ccy],
                "start_utc": w_start.isoformat(),
                "end_utc": w_end.isoformat(),
                "source": "auto_economic_calendar",
            })

    for day_key in sorted(holidays_by_day):
        bucket = holidays_by_day[day_key]
        day_start = bucket["day_start"]
        day_end = bucket["day_end"]
        ccy_map: dict[str, str] = bucket["ccys"]
        sorted_ccys = sorted(ccy_map.keys())
        if len(sorted_ccys) >= MULTI_BANK_HOLIDAY_MIN_CURRENCIES:
            label_parts = [f"{c}: {ccy_map[c]}" for c in sorted_ccys[:3]]
            extra_lbl = f" +{len(sorted_ccys) - 3}" if len(sorted_ccys) > 3 else ""
            news_windows.append({
                "title": f"Multi-Bank Holiday Blackout ({'/'.join(sorted_ccys)}): {', '.join(label_parts)}{extra_lbl}",
                "currencies": list(RED_HOLIDAY_TARGET_CURRENCIES),
                "exclude_currencies": ["BTC", "ETH"],
                "start_utc": day_start.isoformat(),
                "end_utc": day_end.isoformat(),
                "source": "auto_economic_calendar",
                "holiday_tier": "red",
            })
        else:
            for ccy in sorted_ccys:
                title = ccy_map[ccy]
                mapped_ccys = [ccy] + (["XAU"] if ccy == "USD" else [])
                thin_windows.append({
                    "title": f"{ccy} Holiday: {title}",
                    "currencies": sorted(set(mapped_ccys)),
                    "start_utc": day_start.isoformat(),
                    "end_utc": day_end.isoformat(),
                    "min_pool_score": 3.5,
                    "source": "auto_economic_calendar",
                    "holiday_tier": "yellow",
                })

    dedup_news: dict[tuple[str, str], dict[str, Any]] = {}
    for w in news_windows:
        sig = _window_slot_sig(w)
        if sig in dedup_news:
            dedup_news[sig] = _merge_same_slot_window(dedup_news[sig], w)
        else:
            dedup_news[sig] = dict(w)
    news_windows = sorted(dedup_news.values(), key=lambda x: str(x.get("start_utc") or ""))
    thin_windows.sort(key=lambda x: x["start_utc"])

    if news_windows or thin_windows:
        top_titles = ", ".join(w["title"] for w in news_windows[:4])
        extra = f" (+{len(news_windows) - 4} tin khác)" if len(news_windows) > 4 else ""
        summary = (
            f"Tự động quét lịch kinh tế ({horizon_hours}h tới): "
            f"{len(news_windows)} cửa sổ Tin Đỏ ({top_titles}{extra}) | "
            f"{len(thin_windows)} phiên nghỉ lễ thanh khoản mỏng."
        )
    else:
        summary = f"Tự động quét lịch kinh tế ({horizon_hours}h tới): Không có sự kiện High-Impact Tier-1 hay ngày nghỉ lễ ngân hàng."

    return {
        "macro_summary": summary,
        "news_blackout_windows": news_windows,
        "thin_liquidity_windows": thin_windows,
    }


def fetch_and_update_events(
    data_dir: Path,
    *,
    cache_ttl_minutes: int = 90,
    timeout_sec: int = 8,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    data_dir.mkdir(parents=True, exist_ok=True)
    cache_path = data_dir / "econ_calendar_cache.json"
    events_path = data_dir / "today_events.json"
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)
    elif now_utc.tzinfo is None:
        now_utc = now_utc.replace(tzinfo=timezone.utc)
    else:
        now_utc = now_utc.astimezone(timezone.utc)

    raw_events: list[dict[str, Any]] = []
    stale_cached_events: list[dict[str, Any]] = []
    used_cache = False

    if cache_path.exists():
        try:
            cached = json.loads(cache_path.read_text(encoding="utf-8"))
            raw_cached_ev = cached.get("events") if isinstance(cached, dict) else None
            cached_list = list(raw_cached_ev) if isinstance(raw_cached_ev, list) else []
            fetched_at = _parse_event_dt(str(cached.get("fetched_at") or "")) if isinstance(cached, dict) else None
            if fetched_at and (now_utc - fetched_at) <= timedelta(minutes=cache_ttl_minutes):
                raw_events = cached_list
                used_cache = True
            elif cached_list:
                stale_cached_events = cached_list
        except Exception:
            raw_events = []

    partial_live_feed = False
    if not used_cache:
        fetched_all: list[dict[str, Any]] = []
        succeeded_urls = 0
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) RadarTradingWeb/3.6",
            "Accept": "application/json",
        }
        for url in CALENDAR_URLS:
            try:
                req = urllib.request.Request(url, headers=headers, method="GET")
                with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
                    if resp.status == 200:
                        arr = json.loads(resp.read().decode("utf-8"))
                        if isinstance(arr, list):
                            fetched_all.extend(arr)
                            succeeded_urls += 1
            except Exception as exc:
                logger.warning("Không tải được nguồn lịch %s: %s", url, exc)

        if fetched_all:
            raw_events = fetched_all
            partial_live_feed = succeeded_urls < len(CALENDAR_URLS)
            if not partial_live_feed:
                try:
                    from .liquidity_context import atomic_write_json

                    atomic_write_json(cache_path, {"fetched_at": now_utc.isoformat(), "events": raw_events})
                except Exception:
                    pass

    if raw_events:
        payload = transform_raw_calendar_events(raw_events, now_utc=now_utc)
        if events_path.exists():
            try:
                prev_ev = json.loads(events_path.read_text(encoding="utf-8"))
            except Exception:
                prev_ev = {}
            if isinstance(prev_ev, dict):
                for field in ("news_blackout_windows", "thin_liquidity_windows"):
                    merged_by_sig: dict[tuple[str, str], dict[str, Any]] = {}
                    for w in (prev_ev.get(field) or []):
                        if not isinstance(w, dict):
                            continue
                        start_dt = _parse_event_dt(str(w.get("start_utc") or w.get("start") or ""))
                        end_dt = _parse_event_dt(str(w.get("end_utc") or w.get("end") or ""))
                        if end_dt is None or end_dt < now_utc:
                            continue
                        is_auto_src = str(w.get("source") or "") == "auto_economic_calendar"
                        if is_auto_src and not partial_live_feed and not (start_dt is not None and start_dt <= now_utc <= end_dt):
                            continue
                        sig = _window_slot_sig(w)
                        if sig in merged_by_sig:
                            merged_by_sig[sig] = _merge_same_slot_window(merged_by_sig[sig], w)
                        else:
                            merged_by_sig[sig] = dict(w)
                    for w in (payload.get(field) or []):
                        if not isinstance(w, dict):
                            continue
                        sig = _window_slot_sig(w)
                        if sig in merged_by_sig:
                            merged_by_sig[sig] = _merge_same_slot_window(merged_by_sig[sig], w)
                        else:
                            merged_by_sig[sig] = dict(w)
                    merged_w = sorted(merged_by_sig.values(), key=lambda x: str(x.get("start_utc") or ""))
                    payload[field] = merged_w
                prev_sum = str(prev_ev.get("macro_summary") or "").strip()
                if (
                    prev_sum
                    and not prev_sum.startswith(("Tự động quét lịch kinh tế", "Chế độ Offline:"))
                    and payload.get("news_blackout_windows")
                ):
                    payload["macro_summary"] = prev_sum
        from .liquidity_context import atomic_write_json

        atomic_write_json(events_path, payload)
        return {"ok": True, "source": "cache" if used_cache else "live_feed", **payload}

    if events_path.exists():
        try:
            existing = json.loads(events_path.read_text(encoding="utf-8"))
            if isinstance(existing, dict):
                pruned = dict(existing)
                changed = False
                for field in ("news_blackout_windows", "thin_liquidity_windows"):
                    raw_wins = existing.get(field)
                    if not isinstance(raw_wins, list):
                        continue
                    kept: list[dict[str, Any]] = []
                    for w in raw_wins:
                        if not isinstance(w, dict):
                            changed = True
                            continue
                        end_dt = _parse_event_dt(str(w.get("end_utc") or w.get("end") or ""))
                        if end_dt is not None and end_dt < now_utc:
                            changed = True
                            continue
                        kept.append(w)
                    pruned[field] = kept
                if changed:
                    from .liquidity_context import atomic_write_json

                    atomic_write_json(events_path, pruned)
                return {"ok": True, "source": "offline_existing", **pruned}
        except Exception:
            pass

    if stale_cached_events:
        payload = transform_raw_calendar_events(stale_cached_events, now_utc=now_utc)
        from .liquidity_context import atomic_write_json

        atomic_write_json(events_path, payload)
        return {"ok": True, "source": "stale_cache", **payload}

    empty_payload = {
        "macro_summary": "Chế độ Offline: Chưa kết nối được nguồn lịch kinh tế trực tuyến, giữ nguyên trạng thái an toàn.",
        "news_blackout_windows": [],
        "thin_liquidity_windows": [],
    }
    from .liquidity_context import atomic_write_json

    atomic_write_json(events_path, empty_payload)
    return {"ok": False, "source": "offline_empty", **empty_payload}

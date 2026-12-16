"""Bộ thu thập Lịch Tin Đỏ High-Impact & Ngày Nghỉ Lễ Ngân Hàng cho RadarTrading WebApp.

Nguồn chính: Nguồn dữ liệu JSON lịch kinh tế tuần chuẩn quốc tế (`nfs.faireconomy.media` — ForexFactory feed)
kèm bộ nhớ đệm cục bộ (`data/econ_calendar_cache.json`) chống giới hạn tần suất và fallback an toàn khi đứt mạng.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
from typing import Any
import urllib.request

from .configs import (
    CALENDAR_FEED_URLS as CALENDAR_URLS,
    EXTENDED_BLACKOUT_KEYWORDS,
    EXTENDED_POST_NEWS_MINUTES,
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


def transform_raw_calendar_events(
    raw_events: list[dict[str, Any]],
    *,
    now_utc: datetime | None = None,
    horizon_hours: int | None = None,
) -> dict[str, Any]:
    """Chuyển danh sách sự kiện JSON thô thành cấu trúc chuẩn `today_events.json` (`news_blackout_windows` + `thin_liquidity_windows`)."""
    ref_now = now_utc or datetime.now(timezone.utc)
    if horizon_hours is None:
        horizon_hours = 60 if ref_now.weekday() in (5, 6) else 48
    horizon_end = ref_now + timedelta(hours=horizon_hours)
    keep_past = ref_now - timedelta(hours=1)

    news_windows: list[dict[str, Any]] = []
    thin_windows: list[dict[str, Any]] = []
    seen_news: set[tuple[str, str]] = set()
    seen_thin: set[tuple[str, str]] = set()

    for item in raw_events:
        if not isinstance(item, dict):
            continue
        title = str(item.get("title") or "").strip()
        ccy = str(item.get("country") or item.get("currency") or "").strip().upper()
        impact = str(item.get("impact") or "").strip()
        ev_dt = _parse_event_dt(str(item.get("date") or ""))
        if not title or not ccy or ev_dt is None:
            continue
        if ev_dt < keep_past or ev_dt > horizon_end:
            continue

        imp_low = impact.lower()
        if imp_low == "holiday" and ccy in ("USD", "GBP", "JPY", "EUR"):
            day_start = ev_dt.replace(hour=0, minute=0, second=0, microsecond=0)
            day_end = day_start + timedelta(hours=23, minutes=59)
            if day_end < ref_now:
                continue
            key_h = (ccy, day_start.date().isoformat())
            if key_h in seen_thin:
                continue
            seen_thin.add(key_h)
            mapped_ccys = [ccy] + (["XAU"] if ccy == "USD" else [])
            thin_windows.append({
                "title": f"{ccy} Holiday: {title}",
                "currencies": sorted(set(mapped_ccys)),
                "start_utc": day_start.isoformat(),
                "end_utc": day_end.isoformat(),
                "min_pool_score": 3.5,
                "source": "auto_economic_calendar",
            })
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

    news_windows.sort(key=lambda x: x["start_utc"])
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
) -> dict[str, Any]:
    """Tải lịch kinh tế trực tuyến (có cache 90 phút chống rate-limit) và lưu `data/today_events.json`.
    Nếu mất mạng, giữ nguyên các cửa sổ sự kiện chưa hết hạn đang có trên đĩa."""
    data_dir.mkdir(parents=True, exist_ok=True)
    cache_path = data_dir / "econ_calendar_cache.json"
    events_path = data_dir / "today_events.json"
    now_utc = datetime.now(timezone.utc)

    raw_events: list[dict[str, Any]] = []
    used_cache = False

    if cache_path.exists():
        try:
            cached = json.loads(cache_path.read_text(encoding="utf-8"))
            fetched_at = _parse_event_dt(str(cached.get("fetched_at") or ""))
            if fetched_at and (now_utc - fetched_at) <= timedelta(minutes=cache_ttl_minutes):
                raw_events = list(cached.get("events") or [])
                used_cache = True
        except Exception:
            raw_events = []

    if not used_cache:
        fetched_all: list[dict[str, Any]] = []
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
            except Exception as exc:
                logger.warning("Không tải được nguồn lịch %s: %s", url, exc)

        if fetched_all:
            raw_events = fetched_all
            try:
                cache_path.write_text(
                    json.dumps({"fetched_at": now_utc.isoformat(), "events": raw_events}, ensure_ascii=False),
                    encoding="utf-8",
                )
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
                    merged_w: list[dict[str, Any]] = []
                    seen_sig: set[tuple[str, str]] = set()
                    for w in (prev_ev.get(field) or []):
                        if not isinstance(w, dict):
                            continue
                        if str(w.get("source") or "") == "auto_economic_calendar":
                            continue
                        end_dt = _parse_event_dt(str(w.get("end_utc") or w.get("end") or ""))
                        if end_dt is None or end_dt < now_utc:
                            continue
                        ccy_sig = ",".join(sorted(str(c).strip().upper() for c in (w.get("currencies") or []) if str(c).strip()))
                        sig = (ccy_sig, str(w.get("start_utc") or "")[:16])
                        if sig not in seen_sig:
                            seen_sig.add(sig)
                            merged_w.append(w)
                    for w in (payload.get(field) or []):
                        if not isinstance(w, dict):
                            continue
                        ccy_sig = ",".join(sorted(str(c).strip().upper() for c in (w.get("currencies") or []) if str(c).strip()))
                        sig = (ccy_sig, str(w.get("start_utc") or "")[:16])
                        if sig not in seen_sig:
                            seen_sig.add(sig)
                            merged_w.append(w)
                    merged_w.sort(key=lambda x: str(x.get("start_utc") or ""))
                    payload[field] = merged_w
                prev_sum = str(prev_ev.get("macro_summary") or "").strip()
                if prev_sum and not prev_sum.startswith("Tự động quét lịch kinh tế") and payload.get("news_blackout_windows"):
                    payload["macro_summary"] = prev_sum
        events_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        return {"ok": True, "source": "cache" if used_cache else "live_feed", **payload}

    if events_path.exists():
        try:
            existing = json.loads(events_path.read_text(encoding="utf-8"))
            return {"ok": True, "source": "offline_existing", **existing}
        except Exception:
            pass

    empty_payload = {
        "macro_summary": "Chế độ Offline: Chưa kết nối được nguồn lịch kinh tế trực tuyến, giữ nguyên trạng thái an toàn.",
        "news_blackout_windows": [],
        "thin_liquidity_windows": [],
    }
    events_path.write_text(json.dumps(empty_payload, indent=2, ensure_ascii=False), encoding="utf-8")
    return {"ok": False, "source": "offline_empty", **empty_payload}

from __future__ import annotations

import asyncio
import json
import logging
import re
import threading
import time
from datetime import datetime, timezone
from typing import Optional, Dict, Any
from urllib import parse, request

from .analyzer import snapshot_from_store
from .config import Settings
from .models import AnalysisSnapshot

logger = logging.getLogger(__name__)


def _format_zones(snap: AnalysisSnapshot, limit: int = 6) -> str:
    zones_sorted = sorted(snap.zones, key=lambda z: z.lower)
    lines = []
    for z in zones_sorted[:limit]:
        bias_vi = {"buy": "mua", "sell": "bán"}.get(z.bias, z.bias)
        lines.append(f"- {z.lower:.2f}–{z.upper:.2f}: {z.label or z.kind} ({bias_vi})")
    return "\n".join(lines) if lines else "Không có vùng giá."


def _format_fibs(snap: AnalysisSnapshot, limit: int = 6) -> str:
    if not snap.fib_levels:
        return "Không có mức Fibonacci."
    fibs_sorted = sorted(snap.fib_levels, key=lambda f: f.price)
    lines = []
    for f in fibs_sorted[:limit]:
        reason = f.reason or ""
        if reason:
            lines.append(f"- {f.label} ({f.kind}): {f.price:.2f} – {reason}")
        else:
            lines.append(f"- {f.label} ({f.kind}): {f.price:.2f}")
    return "\n".join(lines)


def build_message(snap: AnalysisSnapshot) -> str:
    return ""

# Lưu trạng thái tín hiệu phản ứng để gửi khi thay đổi
_prev_reaction: Dict[str, bool] = {}
_prev_reaction_zone: Optional[str] = None
_last_plan_sent_ts: Optional[float] = None
_last_plan_payload: Optional[tuple] = None
_last_reaction_sent_ts: Optional[float] = None
_last_rev_ts: Dict[str, float] = {}
_last_mt_trigger_ts: Optional[float] = None
_price_watch_until: Optional[float] = None
_price_watch_source: Optional[str] = None

# Chỉ bật theo dõi giá khi có reversal khung ≥20m, theo dõi trong một khoảng thời gian giới hạn
_PRICE_WATCH_MIN_TF_MINUTES = 20
_PRICE_WATCH_TTL_MINUTES_SHORT = 120  # cho khung 20m–45m
_PRICE_WATCH_TTL_MINUTES_LONG = 240  # cho khung >=1h


def _tf_to_minutes(tf: str) -> Optional[int]:
    txt = (tf or "").strip().lower()
    m = re.match(r"(\d+)\s*(min|m)$", txt)
    if m:
        return int(m.group(1))
    m = re.match(r"(\d+)\s*h", txt)
    if m:
        return int(m.group(1)) * 60
    if txt in {"1d", "1day", "d"}:
        return 1440
    if txt in {"1w", "w", "1week"}:
        return 10080
    return None


def _is_price_watch_active() -> bool:
    global _price_watch_until, _price_watch_source
    if _price_watch_until is None:
        return False
    now_ts = time.time()
    if now_ts <= _price_watch_until:
        return True
    _price_watch_until = None
    _price_watch_source = None
    return False


def _activate_price_watch(tf: str, rev: object, *, tf_minutes: Optional[int] = None) -> None:
    global _price_watch_until, _price_watch_source
    minutes = tf_minutes or _tf_to_minutes(tf) or _PRICE_WATCH_MIN_TF_MINUTES
    ttl_minutes = _PRICE_WATCH_TTL_MINUTES_LONG if minutes >= 60 else _PRICE_WATCH_TTL_MINUTES_SHORT
    try:
        rev_ts = rev.time.timestamp()  # type: ignore[attr-defined]
    except Exception:
        rev_ts = time.time()
    expire_ts = rev_ts + ttl_minutes * 60
    _price_watch_until = max(_price_watch_until or 0.0, expire_ts)
    price_txt = getattr(rev, "price", None)
    try:
        price_txt = f"{float(price_txt):.2f}"
    except Exception:
        price_txt = "?"
    _price_watch_source = f"reversal {tf} @ {price_txt}"
    logger.info(
        "Bật theo dõi giá do %s, hiệu lực tới %s",
        _price_watch_source,
        datetime.fromtimestamp(_price_watch_until).astimezone().strftime("%Y-%m-%d %H:%M"),
    )


def _update_price_watch_from_reversals(snap: AnalysisSnapshot) -> bool:
    """Kích hoạt theo dõi giá khi có reversal mới trên khung >=20m."""
    global _last_rev_ts
    activated = False
    rev_by_tf = snap.last_reversals_by_tf or {}
    for tf, revs in rev_by_tf.items():
        tf_minutes = _tf_to_minutes(tf)
        if tf_minutes is None or tf_minutes < _PRICE_WATCH_MIN_TF_MINUTES:
            continue
        if not revs:
            continue
        latest = max(revs, key=lambda r: getattr(r, "time", None) or datetime.min)
        try:
            latest_ts = latest.time.timestamp()
        except Exception:
            continue
        prev_ts = _last_rev_ts.get(tf)
        _last_rev_ts[tf] = latest_ts
        # Bỏ qua lần đầu để tránh kích hoạt từ dữ liệu cũ khi khởi động
        if prev_ts is None or latest_ts <= prev_ts:
            continue
        _activate_price_watch(tf, latest, tf_minutes=tf_minutes)
        activated = True
    return activated


def _format_reaction_change(
    snap: AnalysisSnapshot, *, allow_send: bool = True, force_first: bool = False
) -> Optional[str]:
    global _prev_reaction, _prev_reaction_zone, _last_reaction_sent_ts
    curr_flags = snap.reaction_flags or {}
    weights = {
        "wick_touch": 1.4,
        "sweep_reject": 1.6,
        "structure_flip": 1.2,
        "range_contraction": 0.8,
        "volume_spike": 1.0,
        "failed_break": 0.8,
        "reversal_signal": 1.4,
        "retest_success": 1.0,
        "retest_fail": 1.0,
        "bos_volume": 1.2,
        "time_in_zone": 0.6,
        "confluence": 1.0,
    }
    friendly = {
        "wick_touch": "Râu dài: thử phá vùng nhưng bị từ chối",
        "sweep_reject": "Quét rồi đóng lại",
        "structure_flip": "Đổi cấu trúc khung nhỏ",
        "range_contraction": "Co biên/ATR giảm",
        "compression": "Độ nén thấp, dễ nhảy mạnh",
        "volume_fade": "Volume hạ nhiệt sau spike",
        "structure_break": "Phá đáy/đỉnh vi mô nhịp trước",
        "volume_spike": "Spike volume/tick",
        "failed_break": "Đóng ngoài vùng 1-2 nến",
        "reversal_signal": "Nến đảo chiều",
        "retest_success": "Retest mép vùng thành công",
        "retest_fail": "Retest mép vùng thất bại",
        "bos_volume": "Break cấu trúc kèm vol",
        "time_in_zone": "Ở trong vùng lâu",
        "confluence": "Trùng Fib/Order Block",
        "trend_align": "Bias vùng trùng hướng EMA",
        "trend_counter": "Bias vùng ngược hướng EMA",
        "volume_reject": "Quét VAH/VAL rồi đóng trong value area",
    }
    directional_keys = {
        "wick_touch",
        "structure_flip",
        "sweep_reject",
        "range_contraction",
        "volume_spike",
        "failed_break",
        "reversal_signal",
        "retest_success",
        "retest_fail",
        "bos_volume",
        "time_in_zone",
        "confluence",
        "trend_align",
        "trend_counter",
        "volume_reject",
    }
    zone = getattr(snap, "reaction_zone", None)
    zone_label = None
    score_line = None
    score_total = None
    score_buy = None
    score_sell = None
    readiness_line = None
    if zone:
        bias_vi = {"buy": "mua", "sell": "bán", "neutral": "trung lập"}.get(
            getattr(zone, "bias", None), getattr(zone, "bias", "trung lập")
        )
        zone_label = f"{getattr(zone, 'lower', 0):.2f}-{getattr(zone, 'upper', 0):.2f} ({zone.label} | bias {bias_vi})"
        score_total = getattr(zone, "score_total", None)
        score_buy = getattr(zone, "score_buy", None)
        score_sell = getattr(zone, "score_sell", None)
        rpct = getattr(zone, "readiness_pct", None)
        ready_flag = getattr(zone, "entry_ready", None)
        if rpct is not None:
            readiness_line = f"Đạt tiêu chí vào lệnh: {rpct:.1f}%{' ✅' if ready_flag else ''}"
    else:
        # Không có vùng đang theo dõi nhưng vẫn kèm bias hiện tại để dễ bối cảnh
        bias_vi = getattr(snap, "bias", "trung lập") or "trung lập"
        zone_label = f"Bias hiện tại: {bias_vi}"
    # fallback tính điểm nếu chưa có trong snapshot
    if score_total is None:
        score_total = sum(weights.get(k, 1.0) for k, v in curr_flags.items() if v)
        bias = getattr(zone, "bias", None) if zone else None
        if bias == "buy":
            score_buy, score_sell = score_total, 0.0
        elif bias == "sell":
            score_buy, score_sell = 0.0, score_total
        else:  # trung lập
            score_buy = score_sell = score_total
    score_parts = []
    if score_total is not None:
        score_parts.append(f"Điểm tổng {score_total:.1f}")
    if score_buy:
        score_parts.append(f"mua {score_buy:.1f}")
    if score_sell:
        score_parts.append(f"bán {score_sell:.1f}")
    if score_parts:
        score_line = " • ".join(score_parts)
    if not _prev_reaction:
        now_ts = time.time()
        if force_first and allow_send and any(curr_flags.values()):
            changes = []
            for k, v in curr_flags.items():
                if not v:
                    continue
                label = friendly.get(k, k)
                if bias_vi and k in directional_keys:
                    label = f"{label} (nghiêng {bias_vi})"
                changes.append(f"- {label}: ❌ → ✅")
            now_txt = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M")
            lines = [f"⏰ {now_txt}", f"Tín hiệu phản ứng vùng thay đổi ({snap.symbol})"]
            if zone_label:
                lines.append(f"Vùng đang quan sát: {zone_label}")
            if score_line:
                lines.append(score_line)
            if readiness_line:
                lines.append(readiness_line)
            if changes:
                lines.append("Thay đổi:")
                lines.extend(changes)
            _prev_reaction = dict(curr_flags)
            _prev_reaction_zone = zone_label
            _last_reaction_sent_ts = now_ts
            return "\n".join(lines)
        _prev_reaction = dict(curr_flags)
        _prev_reaction_zone = zone_label
        return None
    if curr_flags == _prev_reaction and zone_label == _prev_reaction_zone:
        return None
    keys = set(curr_flags.keys()).union(_prev_reaction.keys())
    changes = []
    for k in sorted(keys):
        prev = _prev_reaction.get(k)
        cur = curr_flags.get(k)
        if prev != cur:
            prev_txt = "✅" if prev else "❌"
            cur_txt = "✅" if cur else "❌"
            label = friendly.get(k, k)
            if bias_vi and k in directional_keys:
                label = f"{label} (nghiêng {bias_vi})"
            changes.append(f"- {label}: {prev_txt} → {cur_txt}")
    # throttle gửi để tránh spam khi flag dao động
    now_ts = time.time()
    if not allow_send:
        _prev_reaction = dict(curr_flags)
        _prev_reaction_zone = zone_label
        return None
    if _last_reaction_sent_ts is not None and now_ts - _last_reaction_sent_ts < 10:
        return None
    _prev_reaction = dict(curr_flags)
    _prev_reaction_zone = zone_label
    _last_reaction_sent_ts = now_ts
    now = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M")
    lines = [f"⏰ {now}", f"Tín hiệu phản ứng vùng thay đổi ({snap.symbol})"]
    if zone_label:
        lines.append(f"Vùng đang quan sát: {zone_label}")
    if score_line:
        lines.append(score_line)
    if readiness_line:
        lines.append(readiness_line)
    if changes:
        lines.append("Thay đổi:")
        lines.extend(changes)
    else:
        lines.append("Flag không đổi, chỉ đổi vùng.")
    return "\n".join(lines)


def _format_plan_alert_change(snap: AnalysisSnapshot, *, include_score: bool = False) -> Optional[str]:
    """Gửi alert khi giá đang trùng zone/key plan (kiểm tra mỗi vòng 5s)."""
    global _last_plan_sent_ts, _last_plan_payload
    alerts = tuple(snap.plan_alerts or [])
    if not alerts:
        return None
    # Chuẩn hoá để tránh spam khi giá thay đổi nhỏ trong cùng zone
    def _normalize(msg: str) -> str:
        # bỏ phần trong ngoặc (thường chứa giá), bỏ khoảng trắng thừa
        no_paren = re.sub(r"\([^)]*\)", "", msg)
        return " ".join(no_paren.strip().split())

    norm_alerts = tuple(sorted(_normalize(a) for a in alerts))
    if _last_plan_payload is not None and norm_alerts == _last_plan_payload:
        return None
    now_ts = time.time()
    _last_plan_sent_ts = now_ts
    _last_plan_payload = norm_alerts
    lines = list(alerts[:10])
    if include_score:
        lines.extend(_score_lines(snap.reaction_zone))
    return "\n".join([l for l in lines if l])


def _parse_vi_bias(txt: str) -> str:
    m = {"tăng": "buy", "giảm": "sell", "trung lập": "neutral", "mua": "buy", "bán": "sell"}
    return m.get((txt or "").strip().lower(), "neutral")


def _pick_recent_reversal(rev_list, max_age_minutes: int) -> Optional[object]:
    if not rev_list:
        return None
    now_ts = datetime.now(timezone.utc).timestamp()
    cand = max(rev_list, key=lambda r: getattr(r, "time", None) or datetime.min)
    try:
        ts = cand.time.timestamp()
    except Exception:
        return None
    if now_ts - ts > max_age_minutes * 60:
        return None
    return cand


def _format_multi_tf_trigger(snap: AnalysisSnapshot) -> Optional[str]:
    """Bias H1/H4 -> setup (m45/m20) -> trigger (m9)."""
    global _last_mt_trigger_ts
    bias_dir = _parse_vi_bias(snap.bias)
    if bias_dir not in ("buy", "sell"):
        return None
    setup_tfs = ["45min", "20min"]
    trigger_tf = "9min"
    rev_by_tf = snap.last_reversals_by_tf or {}
    setup = None
    for tf in setup_tfs:
        r = _pick_recent_reversal(rev_by_tf.get(tf), 180 if tf == "45min" else 90)
        if r and r.direction == bias_dir:
            setup = (tf, r)
            break
    trigger = _pick_recent_reversal(rev_by_tf.get(trigger_tf), 40)
    if not setup or not trigger:
        return None
    if trigger.direction != bias_dir:
        return None
    try:
        trig_ts = trigger.time.timestamp()
    except Exception:
        trig_ts = None
    if _last_mt_trigger_ts is not None and trig_ts is not None and trig_ts <= _last_mt_trigger_ts:
        return None
    if trig_ts is not None:
        _last_mt_trigger_ts = trig_ts
    now_txt = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M")
    def fmt_rev(tf: str, r: object) -> str:
        ttxt = getattr(r, "time", None)
        if ttxt:
            try:
                ttxt = ttxt.astimezone().strftime("%H:%M")
            except Exception:
                ttxt = str(ttxt)
        return f"{tf}: {r.pattern} @ {getattr(r, 'price', '?'):.2f} ({ttxt})"
    lines = [
        f"⏰ {now_txt}",
        f"Trigger {bias_dir.upper()} đa khung (H4/H1 bias: {snap.trend_h4}/{snap.trend_h1})",
        f"- Setup: {fmt_rev(setup[0], setup[1])}",
        f"- Trigger: {fmt_rev(trigger_tf, trigger)}",
    ]
    return "\n".join(lines)


async def send_telegram(settings: Settings, text: str, parse_mode: str | None = None) -> None:
    token = getattr(settings, "telegram_bot_token", None)
    chat_id = getattr(settings, "telegram_chat_id", None)
    if not token or not chat_id:
        return
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {"chat_id": str(chat_id), "text": text}
    if parse_mode:
        payload["parse_mode"] = parse_mode
    data = parse.urlencode(payload).encode()
    try:
        await asyncio.to_thread(request.urlopen, request.Request(url, data=data, method="POST"))
        logger.info("Đã gửi thông báo Telegram.")
    except Exception as exc:  # pragma: no cover - best effort
        logger.warning("Gửi Telegram thất bại: %s", exc)


def send_telegram_sync(settings: Settings, text: str, parse_mode: str | None = "HTML") -> None:
    """Gửi tin nhắn Telegram đồng bộ (dùng trong background thread để không chặn tick loop)."""
    token = getattr(settings, "telegram_bot_token", None)
    chat_id = getattr(settings, "telegram_chat_id", None)
    if not token or not chat_id:
        return
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {"chat_id": str(chat_id), "text": text}
    if parse_mode:
        payload["parse_mode"] = parse_mode
    data = parse.urlencode(payload).encode()
    try:
        req = request.Request(url, data=data, method="POST")
        with request.urlopen(req, timeout=10):
            pass
        logger.info("Đã gửi thông báo Telegram thành công.")
    except Exception as exc:  # pragma: no cover - best effort
        logger.warning("Gửi Telegram thất bại: %s", exc)


def dispatch_telegram_notify(settings: Settings, text: str, parse_mode: str | None = "HTML") -> None:
    """Gửi tin nhắn Telegram bất đồng bộ qua daemon thread."""
    token = getattr(settings, "telegram_bot_token", None)
    chat_id = getattr(settings, "telegram_chat_id", None)
    if not token or not chat_id:
        return
    threading.Thread(
        target=send_telegram_sync,
        args=(settings, text, parse_mode),
        name="telegram-notify-worker",
        daemon=True,
    ).start()


def format_position_opened_message(position: Any, origin: str = "manual") -> str:
    """Định dạng tin nhắn Telegram khi vị thế được mở."""
    side = str(getattr(position, "side", "")).upper()
    side_icon = "🟢" if side == "BUY" else "🔴"
    symbol = getattr(position, "symbol", "N/A")
    volume = getattr(position, "volume", 0)
    entry_price = getattr(position, "entry_price", 0)
    stop_loss = getattr(position, "stop_loss", 0)
    take_profit = getattr(position, "take_profit", 0)
    opened_at_msc = getattr(position, "opened_at_msc", 0)

    try:
        dt = datetime.fromtimestamp(opened_at_msc / 1000).astimezone()
        time_str = dt.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        time_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    origin_label = (
        "🤖 SMC Auto Trading"
        if str(origin).startswith("auto")
        else "👤 Thủ công (Manual)"
    )

    try:
        risk = abs(float(entry_price) - float(stop_loss))
        reward = abs(float(take_profit) - float(entry_price))
        rr_str = f"1 : {reward / risk:.2f}" if risk > 0 else "N/A"
    except Exception:
        rr_str = "N/A"

    lines = [
        f"🔔 <b>MỞ VỊ THẾ MỚI</b> ({origin_label})",
        "",
        f"• <b>Cặp tiền:</b> <code>{symbol}</code>",
        f"• <b>Lệnh:</b> {side_icon} <b>{side}</b>",
        f"• <b>Khối lượng:</b> <code>{volume} lot</code>",
        f"• <b>Giá vào (Entry):</b> <code>{entry_price}</code>",
        f"• <b>Cắt lỗ (SL):</b> <code>{stop_loss}</code>",
        f"• <b>Chốt lời (TP):</b> <code>{take_profit}</code>",
        f"• <b>Tỷ lệ R:R:</b> <code>{rr_str}</code>",
        f"• <b>Thời gian:</b> {time_str}",
    ]
    return "\n".join(lines)


def format_position_closed_message(trade: Any) -> str:
    """Định dạng tin nhắn Telegram khi vị thế được đóng."""
    pos = getattr(trade, "position", None)
    symbol = getattr(pos, "symbol", "N/A") if pos else "N/A"
    side = str(getattr(pos, "side", "")).upper() if pos else ""
    side_icon = "🟢" if side == "BUY" else "🔴"
    volume = getattr(pos, "volume", 0) if pos else 0
    entry_price = getattr(pos, "entry_price", 0) if pos else 0
    exit_price = getattr(trade, "exit_price", 0)
    pnl = getattr(trade, "realized_pnl", 0)
    reason = str(getattr(trade, "reason", "manual"))
    closed_at_msc = getattr(trade, "closed_at_msc", 0)

    try:
        dt = datetime.fromtimestamp(closed_at_msc / 1000).astimezone()
        time_str = dt.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        time_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    reasons = {
        "take_profit": "🎯 Chốt lời (Take Profit)",
        "stop_loss": "🛑 Cắt lỗ (Stop Loss)",
        "manual": "✋ Đóng thủ công (Manual Close)",
    }
    reason_label = reasons.get(reason, reason)

    try:
        pnl_val = float(pnl)
    except Exception:
        pnl_val = 0.0

    if pnl_val > 0:
        header_icon = "🎯"
        pnl_icon = "🟢"
        pnl_str = f"+${pnl_val:.2f}"
    elif pnl_val < 0:
        header_icon = "🛑"
        pnl_icon = "🔴"
        pnl_str = f"-${abs(pnl_val):.2f}"
    else:
        header_icon = "🏁"
        pnl_icon = "⚪"
        pnl_str = "$0.00"

    lines = [
        f"{header_icon} <b>ĐÓNG VỊ THẾ</b> ({reason_label})",
        "",
        f"• <b>Cặp tiền:</b> <code>{symbol}</code>",
        f"• <b>Lệnh:</b> {side_icon} <b>{side}</b>",
        f"• <b>Khối lượng:</b> <code>{volume} lot</code>",
        f"• <b>Giá vào (Entry):</b> <code>{entry_price}</code>",
        f"• <b>Giá đóng (Exit):</b> <code>{exit_price}</code>",
        f"• <b>Lợi nhuận (P&L):</b> {pnl_icon} <b>{pnl_str}</b>",
        f"• <b>Lý do đóng:</b> {reason_label}",
        f"• <b>Thời gian đóng:</b> {time_str}",
    ]
    return "\n".join(lines)


def notify_position_opened(settings: Settings, position: Any, origin: str = "manual") -> None:
    """Gửi thông báo Telegram khi mở vị thế."""
    try:
        text = format_position_opened_message(position, origin)
        dispatch_telegram_notify(settings, text, parse_mode="HTML")
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo mở vị thế Telegram: %s", exc)


def notify_position_closed(settings: Settings, trade: Any) -> None:
    """Gửi thông báo Telegram khi đóng vị thế."""
    try:
        text = format_position_closed_message(trade)
        dispatch_telegram_notify(settings, text, parse_mode="HTML")
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo đóng vị thế Telegram: %s", exc)


def _score_lines(zone: Optional[ReactionInfo]) -> list[str]:
    if not zone:
        return []
    parts = []
    if zone.score_total is not None:
        parts.append(f"Điểm tổng {zone.score_total:.1f}")
    if zone.score_buy:
        parts.append(f"mua {zone.score_buy:.1f}")
    if zone.score_sell:
        parts.append(f"bán {zone.score_sell:.1f}")
    line = " • ".join(parts) if parts else None
    res: list[str] = []
    if line:
        res.append(f"Điểm vùng hiện tại: {line}")
    if zone.readiness_pct is not None:
        ready_flag = "✅" if zone.entry_ready else "❌"
        res.append(f"Đạt tiêu chí vào lệnh: {zone.readiness_pct:.1f}% {ready_flag}")
    return res


async def periodic_notify(settings: Settings) -> None:
    """Vòng lặp gửi snapshot ra Telegram mỗi notify_minutes."""
    global _last_plan_payload
    if not settings.telegram_bot_token or not settings.telegram_chat_id:
        logger.info("Telegram token/chat_id chưa cấu hình, bỏ qua notify.")
        return
    if getattr(settings, "notify_seconds", None) is not None:
        interval = max(5, int(settings.notify_seconds))
        interval_txt = f"{interval} giây"
    else:
        interval = max(5, int(getattr(settings, "notify_minutes", 45) * 60))
        interval_txt = f"{interval/60:.1f} phút"
    logger.info("Bật watcher Telegram mỗi %s (chỉ gửi khi có thay đổi tín hiệu/plan)", interval_txt)
    while True:
        try:
            snap = await asyncio.to_thread(snapshot_from_store, settings)
            if snap:
                msg = build_message(snap)
                if msg:
                    await send_telegram(settings, msg)
                activated = _update_price_watch_from_reversals(snap)
                watch_active = _is_price_watch_active()
                if activated and watch_active:
                    _last_plan_payload = None  # reset để gửi lại khi vừa bật theo dõi giá
                react_msg = _format_reaction_change(
                    snap, allow_send=watch_active, force_first=activated and watch_active
                )
                if react_msg:
                    await send_telegram(settings, react_msg)
                plan_msg = _format_plan_alert_change(snap, include_score=watch_active) if watch_active else None
                if plan_msg:
                    await send_telegram(settings, plan_msg)
                mt_msg = _format_multi_tf_trigger(snap)
                if mt_msg:
                    await send_telegram(settings, mt_msg)
        except Exception:
            logger.exception(
                "Telegram notification cycle failed; retrying in %s seconds.",
                interval,
            )
        await asyncio.sleep(interval)

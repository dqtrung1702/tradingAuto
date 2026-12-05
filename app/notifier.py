from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import threading
from datetime import datetime
from pathlib import Path
from typing import Any, Optional
from urllib import parse, request

from .config import Settings
from .models import AnalysisSnapshot

logger = logging.getLogger(__name__)


# ===========================================================================
# NHÓM 2: KẾ HOẠCH GIÁ (SMC AUTO PASS LAYER 3 -> LAYER 4 & KHỚP PLAN)
# ===========================================================================
_last_sent_smc_plan_key: Optional[tuple] = None
_last_sent_smc_plan_keys: dict[str, tuple] = {}
_last_sent_smc_plan_times: dict[str, float] = {}
_last_sent_cb_blocked_keys: dict[str, tuple] = {}
_notified_closed_position_ids: set[str] = set()


def reset_smc_plan_alert_cache() -> None:
    """Xóa bộ đệm chống spam (phục vụ test hoặc khi người dùng reset)."""
    global _last_sent_smc_plan_key
    _last_sent_smc_plan_key = None
    _last_sent_smc_plan_keys.clear()
    _last_sent_smc_plan_times.clear()
    _last_sent_cb_blocked_keys.clear()
    _notified_closed_position_ids.clear()


def _get_active_retest_setup(settings: Settings, symbol: Optional[str] = None) -> Optional[dict[str, Any]]:
    """Kiểm tra trạng thái Auto Trading trong PaperStore.

    Chỉ trả về dict setup nếu bộ lọc SMC Auto đã pass Layer 3 (Retest)
    và đang bắt đầu Layer 4 (stage == 'retest').
    """
    try:
        from .paper_store import PaperStore

        db_path = getattr(settings, "paper_db_path", "data/paper_trading.sqlite3")
        store = PaperStore(Path(db_path))
        auto_state = store.get_auto_state(symbol=symbol)
        if not auto_state or not auto_state.setup_json:
            return None

        setup_data = json.loads(auto_state.setup_json)
        if not isinstance(setup_data, dict):
            return None

        # Bộ lọc SMC Auto pass Layer 3 khi stage == "retest"
        if setup_data.get("stage") != "retest":
            return None

        # Đính kèm thêm thông số cấu hình từ auto_state
        setup_data["trigger_tf"] = getattr(auto_state, "trigger_tf", "3min")
        setup_data["setup_tf"] = getattr(auto_state, "setup_tf", "9min")
        setup_data["macro_tf"] = getattr(auto_state, "macro_tf", "4h")
        setup_data["displacement_mult"] = getattr(auto_state, "displacement_mult", 0.5)

        return setup_data
    except Exception as exc:
        logger.debug("Không thể đọc active retest setup: %s", exc)
        return None


def _default_plan_buffer_for_symbol(symbol: Optional[str], fallback: float = 1.0) -> float:
    s = str(symbol or "").strip().upper()
    if "BTC" in s:
        return max(fallback, 120.0)
    if "XAU" in s or "GOLD" in s:
        return max(fallback, 2.5)
    if "JPY" in s:
        return 0.08
    if any(fx in s for fx in ("EUR", "GBP", "AUD", "CAD", "CHF", "NZD")):
        return 0.0008
    return max(fallback, 1.0)


def _find_matching_plan_items(
    price: Optional[float],
    setup_zone: Optional[dict[str, Any]] = None,
    buffer: float = 1.0,
    symbol: Optional[str] = None,
) -> list[dict[str, Any]]:
    """Kiểm tra xem giá hiện tại (hoặc vùng setup) có khớp mốc `key_levels` hoặc vùng `avoid_zones`
    trong bản đồ động `data/daily_liquidity_map.json` của đúng `symbol` hay không.
    """
    if price is None and not setup_zone:
        return []

    from . import liquidity_context

    data = liquidity_context.load_liquidity_map()
    sym_entry = liquidity_context._find_symbol_entry(data, symbol or "XAUUSDc")
    if not sym_entry:
        return []

    eff_buffer = _default_plan_buffer_for_symbol(symbol, fallback=buffer)
    matches: list[dict[str, Any]] = []

    prices_to_check: list[float] = []
    if price is not None:
        prices_to_check.append(float(price))

    z_lower: Optional[float] = None
    z_upper: Optional[float] = None
    if setup_zone:
        z_lower = setup_zone.get("lower") if setup_zone.get("lower") is not None else setup_zone.get("bottom")
        z_upper = setup_zone.get("upper") if setup_zone.get("upper") is not None else setup_zone.get("top")
        if z_lower is not None and z_upper is not None:
            z_lower = float(z_lower)
            z_upper = float(z_upper)

    # 1. Kiểm tra nằm trong vùng Avoid / Plan Zone của daily_liquidity_map
    for az in sym_entry.get("avoid_zones") or []:
        if not isinstance(az, dict) or az.get("enabled", True) is False:
            continue
        try:
            lower = float(az["lower"])
            upper = float(az["upper"])
        except (KeyError, TypeError, ValueError):
            continue
        z_type = str(az.get("zone_type") or az.get("side") or "avoid").lower()
        label = str(az.get("label") or az.get("reason") or "Vùng lưu ý trên bản đồ thanh khoản")
        matched = any(lower <= p <= upper for p in prices_to_check)
        if not matched and z_lower is not None and z_upper is not None:
            matched = max(lower, z_lower) <= min(upper, z_upper)
        if matched:
            matches.append({
                "type": "zone",
                "zone_type": z_type,
                "range": (lower, upper),
                "label": label,
            })

    # 2. Kiểm tra chạm các mốc Key Liquidity của daily_liquidity_map
    for kl in sym_entry.get("key_levels") or []:
        if not isinstance(kl, dict) or kl.get("enabled", True) is False:
            continue
        try:
            lvl = float(kl["price"])
        except (KeyError, TypeError, ValueError):
            continue
        key_type = str(kl.get("side") or kl.get("kind") or "key").lower()
        note = str(kl.get("label") or kl.get("kind") or f"Key {lvl:g}")
        matched = any(abs(p - lvl) <= eff_buffer for p in prices_to_check)
        if not matched and z_lower is not None and z_upper is not None:
            matched = (z_lower - eff_buffer) <= lvl <= (z_upper + eff_buffer)
        if matched:
            matches.append({
                "type": "key",
                "key_type": key_type,
                "level": lvl,
                "note": note,
            })

    return matches


def format_smc_plan_alert_message(
    setup: dict[str, Any],
    snap: Optional[AnalysisSnapshot],
    matched_plans: list[dict[str, Any]],
    last_price: Optional[float] = None,
) -> str:
    """Định dạng tin nhắn Telegram gửi kế hoạch giá khi:

    - Auto trade filter pass L3 (Retest) bắt đầu L4.
    - Giá chạm mốc key hoặc nằm trong zone ở plan.
    """
    symbol = setup.get("symbol") or (getattr(snap, "symbol", "XAUUSD") if snap else "XAUUSD")
    zone_data = setup.get("zone") or {}
    side = str(zone_data.get("side", "")).upper()
    side_icon = "🟢" if side == "BUY" else "🔴"
    side_vi = "MUA" if side == "BUY" else "BÁN"
    kind = str(zone_data.get("kind", "OB/FVG")).upper()

    z_low = zone_data.get("lower") if zone_data.get("lower") is not None else zone_data.get("bottom")
    z_high = zone_data.get("upper") if zone_data.get("upper") is not None else zone_data.get("top")
    zone_str = f"[{z_low:.2f} – {z_high:.2f}]" if (z_low is not None and z_high is not None) else "N/A"

    price_val = last_price if last_price is not None else (getattr(snap, "last_price", None) if snap else None)
    price_str = f"{price_val:.2f}" if price_val is not None else "N/A"

    trigger_tf = setup.get("trigger_tf", "3min")
    setup_tf = setup.get("setup_tf", "9min")
    macro_tf = setup.get("macro_tf", "4h")
    disp_mult = setup.get("displacement_mult", 0.5)

    retest_at = setup.get("retest_at")
    time_str = datetime.now().strftime("%H:%M:%S %d/%m/%Y")
    if retest_at:
        try:
            dt = datetime.fromisoformat(retest_at).astimezone()
            time_str = dt.strftime("%H:%M:%S %d/%m/%Y")
        except Exception:
            time_str = str(retest_at)

    lines = [
        "🎯 <b>KẾ HOẠCH GIÁ (SMC AUTO - PASS L3 ➔ CHỜ L4)</b>",
        "",
        f"• <b>Cặp tiền:</b> <code>{symbol}</code>",
        f"• <b>Giá hiện tại:</b> <code>{price_str}</code>",
        f"• <b>Trạng thái lọc:</b> ✅ <b>Pass Layer 3 (Retest)</b> ➔ Bắt đầu <b>Layer 4</b>",
        f"• <b>Thiết lập SMC:</b> {side_icon} <b>{side_vi} ({side})</b> ({kind} khung {setup_tf})",
        f"• <b>Vùng Setup ({setup_tf}):</b> <code>{zone_str}</code>",
        f"• <b>Thời điểm Retest:</b> {time_str}",
        f"• <b>Khung giao dịch:</b> Trigger {trigger_tf} | Setup {setup_tf} | Macro {macro_tf}",
        "",
        "📌 <b>Khớp Kế Hoạch Ngày (Daily Plan):</b>",
    ]

    for item in matched_plans[:4]:
        if item["type"] == "zone":
            r = item["range"]
            lines.append(f"  ▫️ <b>Zone {item['zone_type'].upper()}:</b> [{r[0]:.2f} – {r[1]:.2f}]")
            if item.get("label"):
                text = html.escape(str(item["label"]).strip())
                lines.append(f"     <i>{text}</i>")
        elif item["type"] == "key":
            lines.append(f"  ▫️ <b>Mốc Key {item['key_type'].upper()}:</b> <code>{item['level']:.2f}</code>")
            if item.get("note"):
                text = html.escape(str(item["note"]).strip())
                lines.append(f"     <i>{text}</i>")

    lines.extend([
        "",
        "⚡ <b>Điều kiện kích hoạt lệnh L4:</b>",
        f"  Chờ nến {trigger_tf} đóng cửa tạo MSS cùng chiều + nến xung lực Displacement (≥ {disp_mult}x ATR) để tự động vào vị thế.",
    ])

    return "\n".join(lines)


def _get_latest_price_fast(settings: Settings, symbol: Optional[str] = None) -> Optional[float]:
    """Lấy giá thị trường gần nhất nhanh chóng từ tick store theo symbol."""
    try:
        from .parquet_store import ParquetTickStore

        sym = symbol or getattr(settings, "symbol", "XAUUSD")
        store = ParquetTickStore(Path(settings.parquet_dir))
        ticks = store.load_recent_sync(sym, 1)
        if not ticks.empty:
            last = ticks.iloc[-1]
            bid = last.get("bid")
            ask = last.get("ask")
            if bid is not None and ask is not None:
                return round((float(bid) + float(ask)) / 2.0, 3)
            if bid is not None:
                return float(bid)
            if "price" in last:
                return float(last["price"])
    except Exception as exc:
        logger.debug("Không thể đọc latest tick price: %s", exc)
    return None


def _check_and_format_smc_plan_alert(
    settings: Settings,
    snap: Optional[AnalysisSnapshot] = None,
    setup: Optional[dict[str, Any]] = None,
    last_price: Optional[float] = None,
) -> Optional[str]:
    """Kiểm tra điều kiện:

    1. Filter ở auto trade pass L3 bắt đầu L4 (stage == 'retest').
    2. Giá chạm mốc key hoặc nằm trong zone ở plan theo từng symbol riêng (BTC / XAU).
    Chống spam: chỉ gửi 1 lần cho mỗi sự kiện retest setup.
    """
    global _last_sent_smc_plan_key, _last_sent_smc_plan_keys, _last_sent_smc_plan_times

    if setup is None:
        setup = _get_active_retest_setup(settings)
    if not setup:
        return None

    sym_name = str(setup.get("symbol") or (getattr(snap, "symbol", "") if snap else "") or getattr(settings, "symbol", "") or "DEFAULT").strip().upper()

    if last_price is None:
        last_price = getattr(snap, "last_price", None) if snap else None
    if last_price is None:
        last_price = _get_latest_price_fast(settings, symbol=sym_name)

    zone_data = setup.get("zone") or {}
    matched_plans = _find_matching_plan_items(last_price, zone_data, symbol=sym_name)
    if not matched_plans:
        return None
    z_low = zone_data.get("lower") if zone_data.get("lower") is not None else zone_data.get("bottom")
    z_high = zone_data.get("upper") if zone_data.get("upper") is not None else zone_data.get("top")
    retest_sig = (
        sym_name,
        zone_data.get("side"),
        z_low,
        z_high,
        setup.get("retest_at"),
    )

    # Nếu biến toàn cục bị reset về None (ví dụ qua test case), đồng bộ xóa cache per-symbol
    if _last_sent_smc_plan_key is None:
        _last_sent_smc_plan_keys.clear()
        _last_sent_smc_plan_times.clear()

    now_ts = datetime.now().timestamp()
    last_sent_for_sym = _last_sent_smc_plan_keys.get(sym_name)
    last_time_for_sym = _last_sent_smc_plan_times.get(sym_name, 0.0)

    # Chống spam cho từng symbol:
    # 1. Cùng một retest setup -> không gửi lại.
    # 2. Setup mới nhưng chưa qua thời gian hồi (cooldown 300s) -> không gửi để tránh nhồi tin.
    if last_sent_for_sym is not None:
        if last_sent_for_sym == retest_sig:
            return None
        if (now_ts - last_time_for_sym) < 300.0:
            return None

    _last_sent_smc_plan_keys[sym_name] = retest_sig
    _last_sent_smc_plan_times[sym_name] = now_ts
    _last_sent_smc_plan_key = retest_sig
    return format_smc_plan_alert_message(setup, snap, matched_plans, last_price=last_price)


def check_and_dispatch_l4_plan_alert(
    settings: Settings,
    setup: Optional[dict[str, Any]] = None,
    last_price: Optional[float] = None,
) -> Optional[str]:
    """Kiểm tra sự kiện L3 -> L4 (Retest) và gửi Telegram tức thời nếu khớp daily plan."""
    plan_msg = _check_and_format_smc_plan_alert(settings, setup=setup, last_price=last_price)
    if plan_msg:
        symbol = setup.get("symbol") if setup else None
        target_chat_id = get_chat_id_for_symbol(settings, symbol)
        target_token = get_bot_token_for_symbol(settings, symbol)
        dispatch_telegram_notify(settings, plan_msg, parse_mode="HTML", chat_id=target_chat_id, token=target_token)
    return plan_msg


def get_bot_token_for_symbol(settings: Settings, symbol: str | None = None) -> str | None:
    """Xác định Bot Token tương ứng theo symbol (BTC, XAU/Gold) hoặc fallback về token mặc định."""
    if symbol:
        sym_clean = str(symbol).strip().upper()
        if "BTC" in sym_clean:
            tok = getattr(settings, "telegram_bot_token_btc", None)
            if tok:
                return tok
        elif "XAU" in sym_clean or "GOLD" in sym_clean or "PAXG" in sym_clean:
            tok = getattr(settings, "telegram_bot_token_xau", None)
            if tok:
                return tok
    return getattr(settings, "telegram_bot_token", None)


def get_chat_id_for_symbol(settings: Settings, symbol: str | None = None) -> str | int | None:
    """Xác định Chat ID tương ứng theo symbol (BTC, ETH, XAU/Gold, EUR, JPY) hoặc fallback về chat_id mặc định."""
    if symbol:
        sym_clean = str(symbol).strip().upper()
        if "BTC" in sym_clean:
            cid = getattr(settings, "telegram_chat_id_btc", None)
            if cid:
                return cid
        elif "XAU" in sym_clean or "GOLD" in sym_clean or "PAXG" in sym_clean:
            cid = getattr(settings, "telegram_chat_id_xau", None)
            if cid:
                return cid
        elif "JPY" in sym_clean and "EUR" not in sym_clean:
            cid = getattr(settings, "telegram_chat_id_jpy", None) or getattr(settings, "telegram_chat_id_eur", None)
            if cid:
                return cid
        elif "GBP" in sym_clean:
            cid = getattr(settings, "telegram_chat_id_gbp", None) or getattr(settings, "telegram_chat_id_eur", None)
            if cid:
                return cid
        elif "EUR" in sym_clean:
            cid = getattr(settings, "telegram_chat_id_eur", None) or (getattr(settings, "telegram_chat_id_jpy", None) if "JPY" in sym_clean else None)
            if cid:
                return cid
    return getattr(settings, "telegram_chat_id", None)


# ===========================================================================
# NHÓM 1: THÔNG BÁO VỊ THẾ (MỞ / ĐÓNG VỊ THẾ)
# ===========================================================================
async def send_telegram(
    settings: Settings,
    text: str,
    parse_mode: str | None = None,
    chat_id: str | int | None = None,
    token: str | None = None,
) -> None:
    target_token = token or getattr(settings, "telegram_bot_token", None)
    target_chat_id = chat_id or getattr(settings, "telegram_chat_id", None)
    if not target_token or not target_chat_id:
        return
    url = f"https://api.telegram.org/bot{target_token}/sendMessage"
    payload = {"chat_id": str(target_chat_id), "text": text}
    if parse_mode:
        payload["parse_mode"] = parse_mode
    data = parse.urlencode(payload).encode()
    try:
        def _post() -> None:
            req = request.Request(url, data=data, method="POST")
            with request.urlopen(req, timeout=10):
                pass
        await asyncio.to_thread(_post)
        logger.info("Đã gửi thông báo Telegram.")
    except Exception as exc:  # pragma: no cover - best effort
        logger.warning("Gửi Telegram thất bại: %s", exc)


def send_telegram_sync(
    settings: Settings,
    text: str,
    parse_mode: str | None = "HTML",
    chat_id: str | int | None = None,
    token: str | None = None,
) -> None:
    """Gửi tin nhắn Telegram đồng bộ (dùng trong background thread để không chặn tick loop)."""
    target_token = token or getattr(settings, "telegram_bot_token", None)
    target_chat_id = chat_id or getattr(settings, "telegram_chat_id", None)
    if not target_token or not target_chat_id:
        return
    url = f"https://api.telegram.org/bot{target_token}/sendMessage"
    payload = {"chat_id": str(target_chat_id), "text": text}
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


def dispatch_telegram_notify(
    settings: Settings,
    text: str,
    parse_mode: str | None = "HTML",
    chat_id: str | int | None = None,
    token: str | None = None,
) -> None:
    """Gửi tin nhắn Telegram bất đồng bộ qua daemon thread."""
    target_token = token or getattr(settings, "telegram_bot_token", None)
    target_chat_id = chat_id or getattr(settings, "telegram_chat_id", None)
    if not target_token or not target_chat_id:
        return
    threading.Thread(
        target=send_telegram_sync,
        args=(settings, text, parse_mode, target_chat_id, target_token),
        name="telegram-notify-worker",
        daemon=True,
    ).start()


def _format_origin_label(origin: str | None, symbol: str | None = None) -> str:
    orig_s = str(origin or "manual").strip()
    orig_low = orig_s.lower()
    is_btc = "BTC" in str(symbol or "").upper()
    if orig_low.startswith("paper_"):
        raw_lbl = orig_s.split("_", 1)[1].strip()
        up_lbl = raw_lbl.upper()
        if up_lbl.startswith("B2") or (up_lbl.startswith("L2") and (is_btc or "BTC" in up_lbl)):
            flow_tag = "BTC B2"
        elif up_lbl.startswith("L2"):
            flow_tag = "L2"
        elif up_lbl.startswith("B") and up_lbl[1:].isdigit():
            flow_tag = f"BTC {up_lbl}"
        else:
            flow_tag = up_lbl
        return f"🧪 Paper Trade • {flow_tag}"
    if orig_low == "auto_smc":
        if is_btc:
            return "🚀 LIVE MT5 • BTC B1 (SMC Auto Trading)"
        return "🚀 LIVE MT5 • L1 (SMC Auto Trading)"
    if orig_low.startswith("auto_"):
        flow_tag = orig_s.split("_", 1)[1].strip().upper()
        if flow_tag == "L2" and is_btc:
            return "🚀 LIVE MT5 • BTC B2 (SMC Auto Trading)"
        if flow_tag.startswith("B") and flow_tag[1:].isdigit():
            return f"🚀 LIVE MT5 • BTC {flow_tag} (SMC Auto Trading)"
        if flow_tag.startswith("L") and flow_tag[1:].isdigit() and int(flow_tag[1:]) >= 3:
            return f"🚀 LIVE MT5 • XAU {flow_tag} (SMC Auto Trading)"
        return f"🚀 LIVE MT5 • {flow_tag} (SMC Auto Trading)"
    return "👤 Thủ công (Manual)"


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

    origin_label = _format_origin_label(origin, symbol=str(symbol))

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


def format_position_closed_message(trade: Any, origin: str | None = None) -> str:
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

    try:
        pnl_val = float(pnl)
    except Exception:
        pnl_val = 0.0

    from .smc_risk import classify_close_outcome

    outcome = classify_close_outcome(
        reason,
        pnl_val,
        side=side,
        entry_price=entry_price,
        stop_loss=getattr(pos, "stop_loss", None) if pos else None,
    )
    reasons = {
        "take_profit": "🎯 Chốt lời (Take Profit)",
        "trailing_profit": "🛡️ Khóa lãi (Trailing SL)",
        "break_even": "⚖️ Hòa vốn (Break-Even)",
        "stop_loss": "🛑 Cắt lỗ (Stop Loss)",
        "manual": "✋ Đóng thủ công (Manual Close)",
    }
    reason_label = reasons.get(outcome, reasons.get(reason, reason))

    if outcome == "trailing_profit":
        header_icon = "🛡️"
        pnl_icon = "🟢"
        pnl_str = f"+${pnl_val:.2f}"
    elif outcome == "break_even":
        header_icon = "⚖️"
        pnl_icon = "⚪" if pnl_val == 0 else "🟢"
        pnl_str = "$0.00" if pnl_val == 0 else f"+${pnl_val:.2f}"
    elif pnl_val > 0:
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

    origin_suffix = f" • {_format_origin_label(origin, symbol=str(symbol))}" if origin else ""
    lines = [
        f"{header_icon} <b>ĐÓNG VỊ THẾ</b> ({reason_label}{origin_suffix})",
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
        symbol = getattr(position, "symbol", None)
        target_chat_id = get_chat_id_for_symbol(settings, symbol)
        target_token = get_bot_token_for_symbol(settings, symbol)
        dispatch_telegram_notify(settings, text, parse_mode="HTML", chat_id=target_chat_id, token=target_token)
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo mở vị thế Telegram: %s", exc)


def notify_position_closed(settings: Settings, trade: Any, origin: str | None = None) -> None:
    """Gửi thông báo Telegram khi đóng vị thế (chống gửi trùng theo position_id)."""
    try:
        pos = getattr(trade, "position", None)
        pos_id = getattr(pos, "position_id", None) if pos is not None else None
        if pos_id:
            pid_str = f"{origin or ''}:{str(pos_id).strip()}"
            if pid_str in _notified_closed_position_ids:
                return
            _notified_closed_position_ids.add(pid_str)
            if len(_notified_closed_position_ids) > 2000:
                _notified_closed_position_ids.clear()
                _notified_closed_position_ids.add(pid_str)
        text = format_position_closed_message(trade, origin=origin)
        symbol = getattr(pos, "symbol", None) if pos else None
        target_chat_id = get_chat_id_for_symbol(settings, symbol)
        target_token = get_bot_token_for_symbol(settings, symbol)
        dispatch_telegram_notify(settings, text, parse_mode="HTML", chat_id=target_chat_id, token=target_token)
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo đóng vị thế Telegram: %s", exc)


def format_break_even_message(
    position: Any,
    new_sl: Any,
    *,
    reason_note: str | None = None,
    origin: str | None = None,
) -> str:
    """Định dạng tin nhắn thông báo khi dời Stop Loss về hòa vốn (Break-Even hoặc Khiên Tin Đỏ)."""
    symbol = getattr(position, "symbol", "UNKNOWN")
    side = str(getattr(position, "side", "")).upper()
    side_icon = "🟢" if side == "BUY" else "🔴"
    entry_price = getattr(position, "entry_price", 0)
    time_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    orig_tag = f" ({_format_origin_label(origin, symbol=str(symbol))})" if origin else ""
    header = (
        f"🛡️ <b>KHIÊN CHẮN TIN ĐỎ — KHÓA HÒA VỐN SỚM</b>{orig_tag}"
        if reason_note
        else f"🛡️ <b>DỜI SL VỀ HÒA VỐN (BREAK-EVEN)</b>{orig_tag}"
    )
    status_txt = (
        html.escape(str(reason_note))
        if reason_note
        else "Giá đã chạy đạt 1.2R lợi nhuận, bảo vệ vị thế an toàn!"
    )

    lines = [
        header,
        "",
        f"• <b>Cặp tiền:</b> <code>{symbol}</code>",
        f"• <b>Lệnh:</b> {side_icon} <b>{side}</b>",
        f"• <b>Giá vào (Entry):</b> <code>{entry_price}</code>",
        f"• <b>Stop Loss mới:</b> <code>{new_sl}</code> (Risk-Free)",
        f"• <b>Trạng thái:</b> {status_txt}",
        f"• <b>Thời gian:</b> {time_str}",
    ]
    return "\n".join(lines)


def notify_break_even_triggered(
    settings: Settings,
    position: Any,
    new_sl: Any,
    *,
    reason_note: str | None = None,
    origin: str | None = None,
) -> None:
    """Gửi thông báo Telegram khi dời Stop Loss về hòa vốn."""
    try:
        text = format_break_even_message(position, new_sl, reason_note=reason_note, origin=origin)
        symbol = getattr(position, "symbol", None)
        target_chat_id = get_chat_id_for_symbol(settings, symbol)
        target_token = get_bot_token_for_symbol(settings, symbol)
        dispatch_telegram_notify(settings, text, parse_mode="HTML", chat_id=target_chat_id, token=target_token)
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo Break-Even Telegram: %s", exc)


def format_circuit_breaker_blocked_message(
    *,
    symbol: str,
    side: str,
    entry_price: Any,
    stop_loss: Any,
    take_profit: Any,
    reason: str,
    flow: str | None = None,
    bar_time: str | None = None,
    context: dict[str, Any] | None = None,
) -> str:
    """Định dạng tin nhắn Telegram khi phát hiện tín hiệu Entry nhưng bị Circuit Breaker chặn."""
    side_upper = str(side or "").upper()
    side_icon = "🟢" if side_upper == "BUY" else "🔴"
    ctx = context or {}

    flow_up = str(flow or "").upper()
    is_btc = "BTC" in str(symbol or "").upper()
    if flow_up in ("L1", "B1"):
        f_pfx = "BTC B1" if (is_btc or flow_up == "B1") else "Luồng 1"
        z_kind = str(ctx.get("zone_kind") or "OB/FVG").upper()
        z_low = ctx.get("zone_lower")
        z_high = ctx.get("zone_upper")
        if z_low is not None and z_high is not None:
            try:
                flow_label = f"{f_pfx} - POI Retest ({z_kind} [{float(z_low):.2f} – {float(z_high):.2f}])"
            except Exception:
                flow_label = f"{f_pfx} - POI Retest ({z_kind})"
        else:
            flow_label = f"{f_pfx} - POI Retest ({z_kind})"
    elif flow_up in ("L2", "B2"):
        f_pfx = "BTC B2" if (is_btc or flow_up == "B2") else "Luồng 2"
        p_kind = str(ctx.get("pool_kind") or "SFP").upper()
        p_score = ctx.get("pool_score")
        score_txt = f" {float(p_score):.1f}đ" if p_score is not None else ""
        flow_label = f"{f_pfx} - Liquidity Sweep ({p_kind}{score_txt})"
    else:
        flow_label = "SMC Auto Signal"

    try:
        risk = abs(float(entry_price) - float(stop_loss))
        reward = abs(float(take_profit) - float(entry_price))
        rr_str = f"1 : {reward / risk:.2f}" if risk > 0 else "N/A"
    except Exception:
        rr_str = "N/A"

    time_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    if bar_time:
        try:
            dt = datetime.fromisoformat(str(bar_time)).astimezone()
            time_str = dt.strftime("%Y-%m-%d %H:%M:%S")
        except Exception:
            pass

    params = ctx.get("params") if isinstance(ctx.get("params"), dict) else {}
    trig_tf = params.get("trigger_tf")
    setup_tf = params.get("setup_tf")
    macro_tf = params.get("macro_tf")
    tf_line = (
        f"• <b>Khung thời gian:</b> <code>{trig_tf} / {setup_tf} / {macro_tf}</code>"
        if (trig_tf and setup_tf and macro_tf)
        else None
    )

    lines = [
        "🚧 <b>PHÁT HIỆN ENTRY NHƯNG BỊ CIRCUIT BREAKER CHẶN</b>",
        "",
        f"• <b>Cặp tiền:</b> <code>{html.escape(str(symbol))}</code>",
        f"• <b>Tín hiệu:</b> {side_icon} <b>{side_upper}</b> ({html.escape(flow_label)})",
        f"• <b>Giá Entry dự kiến:</b> <code>{entry_price}</code>",
        f"• <b>Cắt lỗ (SL):</b> <code>{stop_loss}</code>",
        f"• <b>Chốt lời (TP):</b> <code>{take_profit}</code>",
        f"• <b>Tỷ lệ R:R:</b> <code>{rr_str}</code>",
    ]
    if tf_line:
        lines.append(tf_line)
    lines.extend([
        f"• <b>Lý do chặn:</b> ⚠️ <i>{html.escape(str(reason))}</i>",
        f"• <b>Thời gian:</b> {time_str}",
        "",
        "💡 <i>Bot đã tự động bỏ qua lệnh này do đang trong thời gian Cooldown bảo vệ chuỗi thua. Bạn có thể kiểm tra biểu đồ nếu muốn cân nhắc vào tay.</i>",
    ])
    return "\n".join(lines)


def notify_circuit_breaker_blocked(
    settings: Settings,
    *,
    symbol: str,
    side: str,
    entry_price: Any,
    stop_loss: Any,
    take_profit: Any,
    reason: str,
    flow: str | None = None,
    bar_time: str | None = None,
    context: dict[str, Any] | None = None,
) -> Optional[str]:
    """Gửi thông báo Telegram khi phát hiện tín hiệu Entry nhưng bị Circuit Breaker chặn (chống gửi trùng trên cùng nến)."""
    try:
        sym_key = str(symbol or "DEFAULT").strip().upper()
        if bar_time:
            dedup_sig = (sym_key, str(side or "").upper(), str(bar_time))
            if _last_sent_cb_blocked_keys.get(sym_key) == dedup_sig:
                return None
            _last_sent_cb_blocked_keys[sym_key] = dedup_sig

        text = format_circuit_breaker_blocked_message(
            symbol=symbol,
            side=side,
            entry_price=entry_price,
            stop_loss=stop_loss,
            take_profit=take_profit,
            reason=reason,
            flow=flow,
            bar_time=bar_time,
            context=context,
        )
        target_chat_id = get_chat_id_for_symbol(settings, symbol)
        target_token = get_bot_token_for_symbol(settings, symbol)
        dispatch_telegram_notify(
            settings,
            text,
            parse_mode="HTML",
            chat_id=target_chat_id,
            token=target_token,
        )
        return text
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo Circuit Breaker chặn Entry Telegram: %s", exc)
        return None


def format_auto_sltp_guard_message(
    position: Any,
    *,
    auto_sl: bool = False,
    auto_tp: bool = False,
) -> str:
    """Định dạng tin nhắn Telegram khi hệ thống tự động gắn SL/TP chuẩn ATR Swing cho lệnh mở tay."""
    symbol = getattr(position, "symbol", "UNKNOWN")
    side = str(getattr(position, "side", "")).upper()
    side_icon = "🟢" if side == "BUY" else "🔴"
    volume = getattr(position, "volume", 0)
    entry_price = getattr(position, "entry_price", 0)
    stop_loss = getattr(position, "stop_loss", 0)
    take_profit = getattr(position, "take_profit", 0)
    time_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    tags = []
    if auto_sl:
        tags.append("SL")
    if auto_tp:
        tags.append("TP")
    tag_str = "/".join(tags) if tags else "SL/TP"

    lines = [
        f"🛡️ <b>TỰ ĐỘNG GẮN {tag_str} CHUẨN ATR SWING</b> (Lệnh thủ công)",
        "",
        f"• <b>Cặp tiền:</b> <code>{html.escape(str(symbol))}</code>",
        f"• <b>Lệnh:</b> {side_icon} <b>{side}</b> (<code>{volume} lot</code>)",
        f"• <b>Giá vào (Entry):</b> <code>{entry_price}</code>",
        f"• <b>Cắt lỗ (SL):</b> <code>{stop_loss}</code>{' <i>(Auto ATR)</i>' if auto_sl else ''}",
        f"• <b>Chốt lời (TP):</b> <code>{take_profit}</code>{' <i>(Auto 1.6R)</i>' if auto_tp else ''}",
        "• <b>Cơ chế bảo vệ:</b> Tự động dời SL về Hòa vốn (Break-Even) khi đạt 1.2R.",
        f"• <b>Thời gian:</b> {time_str}",
    ]
    return "\n".join(lines)


def notify_auto_sltp_attached(
    settings: Settings,
    position: Any,
    *,
    auto_sl: bool = False,
    auto_tp: bool = False,
) -> None:
    """Gửi thông báo Telegram khi hệ thống tự gắn SL/TP cho lệnh mở tay chưa có bảo vệ."""
    try:
        text = format_auto_sltp_guard_message(position, auto_sl=auto_sl, auto_tp=auto_tp)
        symbol = getattr(position, "symbol", None)
        target_chat_id = get_chat_id_for_symbol(settings, symbol)
        target_token = get_bot_token_for_symbol(settings, symbol)
        dispatch_telegram_notify(settings, text, parse_mode="HTML", chat_id=target_chat_id, token=target_token)
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo Auto SL/TP Guard Telegram: %s", exc)


def format_tp_extended_message(
    position: Any,
    *,
    old_tp: Any,
    new_tp: Any,
    new_sl: Any,
    step_note: str = "",
    partial_closed_vol: Any = None,
    remaining_vol: Any = None,
    origin: str | None = None,
) -> str:
    """Định dạng tin nhắn Telegram khi nới TP & khóa lãi SL theo Momentum mạnh."""
    symbol = getattr(position, "symbol", "UNKNOWN")
    side = str(getattr(position, "side", "")).upper()
    side_icon = "🟢" if side == "BUY" else "🔴"
    entry_price = getattr(position, "entry_price", 0)
    time_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    orig_tag = f" ({_format_origin_label(origin, symbol=str(symbol))})" if origin else ""

    lines = [
        f"🚀 <b>NỚI TP &amp; KHÓA LÃI SL THEO MOMENTUM</b>{orig_tag}",
        "",
        f"• <b>Cặp tiền:</b> <code>{html.escape(str(symbol))}</code>",
        f"• <b>Lệnh:</b> {side_icon} <b>{side}</b> (Entry: <code>{entry_price}</code>)",
    ]
    if partial_closed_vol is not None and remaining_vol is not None:
        lines.append(
            f"• <b>Chốt lời 50% TP1:</b> Đã chốt <code>{partial_closed_vol} lot</code>, giữ <code>{remaining_vol} lot</code> gồng sóng"
        )
    lines.extend([
        f"• <b>Take Profit:</b> <code>{old_tp}</code> ➔ <b><code>{new_tp}</code></b>",
        f"• <b>Stop Loss khóa lãi:</b> <code>{new_sl}</code>",
    ])
    if step_note:
        lines.append(f"• <b>Động lượng:</b> <code>{html.escape(step_note)}</code>")
    lines.append(f"• <b>Thời gian:</b> {time_str}")
    return "\n".join(lines)


def notify_tp_extended(
    settings: Settings,
    position: Any,
    *,
    old_tp: Any,
    new_tp: Any,
    new_sl: Any,
    step_note: str = "",
    partial_closed_vol: Any = None,
    remaining_vol: Any = None,
    origin: str | None = None,
) -> None:
    """Gửi thông báo Telegram khi lệnh Auto được nới TP & kéo khóa lãi SL."""
    try:
        text = format_tp_extended_message(
            position,
            old_tp=old_tp,
            new_tp=new_tp,
            new_sl=new_sl,
            step_note=step_note,
            partial_closed_vol=partial_closed_vol,
            remaining_vol=remaining_vol,
            origin=origin,
        )
        symbol = getattr(position, "symbol", None)
        target_chat_id = get_chat_id_for_symbol(settings, symbol)
        target_token = get_bot_token_for_symbol(settings, symbol)
        dispatch_telegram_notify(settings, text, parse_mode="HTML", chat_id=target_chat_id, token=target_token)
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo nới TP Telegram: %s", exc)


def notify_defensive_profit_lock(
    settings: Settings,
    position: Any,
    *,
    new_sl: Any,
    note: str = "",
    origin: str | None = None,
) -> None:
    """Gửi thông báo Telegram khi lệnh Auto sát TP nhưng hụt xung lực nên kéo SL khóa lãi phòng thủ."""
    try:
        symbol = getattr(position, "symbol", "UNKNOWN")
        side = str(getattr(position, "side", "")).upper()
        side_icon = "🟢" if side == "BUY" else "🔴"
        entry_price = getattr(position, "entry_price", 0)
        tp_price = getattr(position, "take_profit", 0)
        time_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        orig_tag = f" ({_format_origin_label(origin, symbol=str(symbol))})" if origin else ""
        lines = [
            f"🛡️ <b>KHÓA LÃI PHÒNG THỦ KHI SÁT TP</b>{orig_tag}",
            "",
            f"• <b>Cặp tiền:</b> <code>{html.escape(str(symbol))}</code>",
            f"• <b>Lệnh:</b> {side_icon} <b>{side}</b> (Entry: <code>{entry_price}</code>)",
            f"• <b>Stop Loss khóa lãi:</b> <code>{new_sl}</code>",
            f"• <b>Take Profit giữ nguyên:</b> <code>{tp_price}</code>",
        ]
        if note:
            lines.append(f"• <b>Ghi chú:</b> <i>{html.escape(note)}</i>")
        lines.append(f"• <b>Thời gian:</b> {time_str}")
        text = "\n".join(lines)
        target_chat_id = get_chat_id_for_symbol(settings, symbol)
        target_token = get_bot_token_for_symbol(settings, symbol)
        dispatch_telegram_notify(settings, text, parse_mode="HTML", chat_id=target_chat_id, token=target_token)
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo khóa lãi phòng thủ Telegram: %s", exc)


def notify_sltp_modified(
    settings: Settings,
    position: Any,
    *,
    old_sl: Any,
    old_tp: Any,
    origin: str | None = None,
) -> None:
    """Gửi thông báo Telegram khi SL hoặc TP của vị thế được dời/cập nhật."""
    try:
        symbol = getattr(position, "symbol", "UNKNOWN")
        side = str(getattr(position, "side", "")).upper()
        side_icon = "🟢" if side == "BUY" else "🔴"
        entry_price = getattr(position, "entry_price", 0)
        new_sl = getattr(position, "stop_loss", 0)
        new_tp = getattr(position, "take_profit", 0)
        time_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        orig_tag = f" ({_format_origin_label(origin, symbol=str(symbol))})" if origin else ""
        lines = [
            f"🔧 <b>CẬP NHẬT SL / TP VỊ THẾ</b>{orig_tag}",
            "",
            f"• <b>Cặp tiền:</b> <code>{html.escape(str(symbol))}</code>",
            f"• <b>Lệnh:</b> {side_icon} <b>{side}</b> (Entry: <code>{entry_price}</code>)",
            f"• <b>Stop Loss:</b> <code>{old_sl}</code> ➔ <b><code>{new_sl}</code></b>",
            f"• <b>Take Profit:</b> <code>{old_tp}</code> ➔ <b><code>{new_tp}</code></b>",
            f"• <b>Thời gian:</b> {time_str}",
        ]
        text = "\n".join(lines)
        target_chat_id = get_chat_id_for_symbol(settings, symbol)
        target_token = get_bot_token_for_symbol(settings, symbol)
        dispatch_telegram_notify(settings, text, parse_mode="HTML", chat_id=target_chat_id, token=target_token)
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo dời SL/TP Telegram: %s", exc)

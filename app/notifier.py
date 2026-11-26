from __future__ import annotations

import asyncio
import html
import json
import logging
import threading
from datetime import datetime
from pathlib import Path
from typing import Any, Optional
from urllib import parse, request

from .analyzer import snapshot_from_store
from .config import Settings
from .models import AnalysisSnapshot

logger = logging.getLogger(__name__)


def build_message(snap: AnalysisSnapshot) -> str:
    """Giữ tương thích ngược nếu có module gọi."""
    return ""


# ===========================================================================
# NHÓM 2: KẾ HOẠCH GIÁ (SMC AUTO PASS LAYER 3 -> LAYER 4 & KHỚP PLAN)
# ===========================================================================
_last_sent_smc_plan_key: Optional[tuple] = None
_last_sent_smc_plan_keys: dict[str, tuple] = {}
_last_sent_smc_plan_times: dict[str, float] = {}
def reset_smc_plan_alert_cache() -> None:
    """Xóa bộ đệm chống spam (phục vụ test hoặc khi người dùng reset)."""
    global _last_sent_smc_plan_key
    _last_sent_smc_plan_key = None
    _last_sent_smc_plan_keys.clear()
    _last_sent_smc_plan_times.clear()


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


def _find_matching_plan_items(
    price: Optional[float],
    setup_zone: Optional[dict[str, Any]] = None,
    buffer: float = 1.0,
    symbol: Optional[str] = None,
) -> list[dict[str, Any]]:
    """Kiểm tra xem giá hiện tại (hoặc vùng setup) có:

    1. Chạm mốc key level trong plan (PLAN_KEYS).
    2. Nằm trong vùng zone của plan (BUY_ZONES, SELL_ZONES, AVOID_ZONES).
    Trả về danh sách các mục kế hoạch khớp theo đúng symbol (BTC hoặc XAU).
    """
    if price is None and not setup_zone:
        return []

    from .daily_plan import get_plan_zones, get_plan_keys_dict, get_plan_module, PLAN_KEY_BUFFER

    mod = get_plan_module(symbol)
    plan_buffer = getattr(mod, "PLAN_KEY_BUFFER", PLAN_KEY_BUFFER)
    eff_buffer = max(buffer, plan_buffer)
    buy_zones, sell_zones, avoid_zones = get_plan_zones(symbol)
    plan_keys = get_plan_keys_dict(symbol)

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

    # 1. Kiểm tra nằm trong Zone ở Plan
    all_plan_zones = [
        ("buy", buy_zones),
        ("sell", sell_zones),
        ("avoid", avoid_zones),
    ]
    for zone_type, z_list in all_plan_zones:
        for lower, upper, label in z_list:
            matched = False
            for p in prices_to_check:
                if lower <= p <= upper:
                    matched = True
                    break
            if not matched and z_lower is not None and z_upper is not None:
                if max(lower, z_lower) <= min(upper, z_upper):
                    matched = True

            if matched:
                matches.append({
                    "type": "zone",
                    "zone_type": zone_type,
                    "range": (lower, upper),
                    "label": label,
                })

    # 2. Kiểm tra chạm mốc Key ở Plan
    for key_type, key_list in plan_keys.items():
        for lvl, note in key_list:
            matched = False
            for p in prices_to_check:
                if abs(p - lvl) <= eff_buffer:
                    matched = True
                    break
            if not matched and z_lower is not None and z_upper is not None:
                if (z_lower - eff_buffer) <= lvl <= (z_upper + eff_buffer):
                    matched = True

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
        elif "ETH" in sym_clean:
            cid = getattr(settings, "telegram_chat_id_eth", None)
            if cid:
                return cid
        elif "XAU" in sym_clean or "GOLD" in sym_clean or "PAXG" in sym_clean:
            cid = getattr(settings, "telegram_chat_id_xau", None)
            if cid:
                return cid
        elif "EUR" in sym_clean:
            cid = getattr(settings, "telegram_chat_id_eur", None)
            if cid:
                return cid
        elif "JPY" in sym_clean:
            cid = getattr(settings, "telegram_chat_id_jpy", None) or getattr(settings, "telegram_chat_id_eur", None)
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
        symbol = getattr(position, "symbol", None)
        target_chat_id = get_chat_id_for_symbol(settings, symbol)
        target_token = get_bot_token_for_symbol(settings, symbol)
        dispatch_telegram_notify(settings, text, parse_mode="HTML", chat_id=target_chat_id, token=target_token)
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo mở vị thế Telegram: %s", exc)


def notify_position_closed(settings: Settings, trade: Any) -> None:
    """Gửi thông báo Telegram khi đóng vị thế."""
    try:
        text = format_position_closed_message(trade)
        pos = getattr(trade, "position", None)
        symbol = getattr(pos, "symbol", None) if pos else None
        target_chat_id = get_chat_id_for_symbol(settings, symbol)
        target_token = get_bot_token_for_symbol(settings, symbol)
        dispatch_telegram_notify(settings, text, parse_mode="HTML", chat_id=target_chat_id, token=target_token)
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo đóng vị thế Telegram: %s", exc)


def format_break_even_message(position: Any, new_sl: Any) -> str:
    """Định dạng tin nhắn thông báo khi dời Stop Loss về hòa vốn (Break-Even)."""
    symbol = getattr(position, "symbol", "UNKNOWN")
    side = str(getattr(position, "side", "")).upper()
    side_icon = "🟢" if side == "BUY" else "🔴"
    entry_price = getattr(position, "entry_price", 0)
    time_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    lines = [
        "🛡️ <b>DỜI SL VỀ HÒA VỐN (BREAK-EVEN)</b>",
        "",
        f"• <b>Cặp tiền:</b> <code>{symbol}</code>",
        f"• <b>Lệnh:</b> {side_icon} <b>{side}</b>",
        f"• <b>Giá vào (Entry):</b> <code>{entry_price}</code>",
        f"• <b>Stop Loss mới:</b> <code>{new_sl}</code> (Risk-Free)",
        "• <b>Trạng thái:</b> Giá đã chạy đạt 1R lợi nhuận, bảo vệ vị thế an toàn!",
        f"• <b>Thời gian:</b> {time_str}",
    ]
    return "\n".join(lines)


def notify_break_even_triggered(settings: Settings, position: Any, new_sl: Any) -> None:
    """Gửi thông báo Telegram khi dời Stop Loss về hòa vốn."""
    try:
        text = format_break_even_message(position, new_sl)
        symbol = getattr(position, "symbol", None)
        target_chat_id = get_chat_id_for_symbol(settings, symbol)
        target_token = get_bot_token_for_symbol(settings, symbol)
        dispatch_telegram_notify(settings, text, parse_mode="HTML", chat_id=target_chat_id, token=target_token)
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo Break-Even Telegram: %s", exc)


# ===========================================================================
# PERIODIC NOTIFY LOOP
# ===========================================================================
def _get_active_symbols_list(settings: Settings) -> list[str]:
    active_env = os.getenv("ACTIVE_SYMBOLS", "")
    if active_env:
        return [s.strip() for s in active_env.split(",") if s.strip()]
    return ["BTCUSDc", "XAUUSDc"]


async def notify_cycle_step(settings: Settings, symbol: Optional[str] = None) -> Optional[str]:
    """Thực hiện một chu kỳ kiểm tra và gửi kế hoạch giá nếu đủ điều kiện cho từng symbol."""
    try:
        active_symbols = [symbol] if symbol else _get_active_symbols_list(settings)
        messages: list[str] = []
        for sym in active_symbols:
            setup = await asyncio.to_thread(_get_active_retest_setup, settings, symbol=sym)
            if not setup:
                continue

            last_price = await asyncio.to_thread(_get_latest_price_fast, settings, symbol=sym)
            plan_msg = _check_and_format_smc_plan_alert(settings, setup=setup, last_price=last_price)
            if plan_msg:
                target_chat_id = get_chat_id_for_symbol(settings, sym)
                target_token = get_bot_token_for_symbol(settings, sym)
                if target_token and target_chat_id:
                    await send_telegram(settings, plan_msg, parse_mode="HTML", chat_id=target_chat_id, token=target_token)
                else:
                    await send_telegram(settings, plan_msg, parse_mode="HTML")
                messages.append(plan_msg)
        return "\n\n".join(messages) if messages else None
    except Exception:
        logger.exception("Telegram notification cycle failed.")
        return None


async def periodic_notify(settings: Settings) -> None:
    """Vòng lặp gửi thông báo Telegram định kỳ:

    Chỉ gửi kế hoạch giá khi bộ lọc SMC Auto pass L3 (Retest) bắt đầu L4
    và giá chạm mốc key hoặc nằm trong zone ở daily plan của symbol tương ứng.
    """
    has_any_token = bool(
        getattr(settings, "telegram_bot_token", None)
        or getattr(settings, "telegram_bot_token_btc", None)
        or getattr(settings, "telegram_bot_token_xau", None)
    )
    if not has_any_token:
        logger.info("Telegram token chưa cấu hình, bỏ qua notify.")
        return
    if getattr(settings, "notify_seconds", None) is not None:
        interval = max(5, int(settings.notify_seconds))
        interval_txt = f"{interval} giây"
    else:
        interval = max(5, int(getattr(settings, "notify_minutes", 45) * 60))
        interval_txt = f"{interval/60:.1f} phút"
    logger.info("Bật watcher Telegram mỗi %s (chỉ gửi khi pass L3->L4 & khớp plan)", interval_txt)
    while True:
        try:
            await notify_cycle_step(settings)
        except Exception:
            logger.exception(
                "Telegram notification cycle failed; retrying in %s seconds.",
                interval,
            )
        await asyncio.sleep(interval)

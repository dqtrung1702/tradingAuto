from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import hashlib
import html
import json
import logging
import math
import os
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional
from urllib import parse, request
from zoneinfo import ZoneInfo

from .config import Settings
from .configs import core_slot_flow_id, normalize_closed_trade_pnl

logger = logging.getLogger(__name__)
HCM = ZoneInfo("Asia/Ho_Chi_Minh")
TELEGRAM_SAFE_MAX_CHARS = 3850

_CACHE_LOCK = threading.Lock()
_DIGEST_FILE_LOCK = threading.Lock()
_NOTIFY_EXECUTOR = ThreadPoolExecutor(max_workers=2, thread_name_prefix="telegram-notify")
_last_sent_cb_blocked_keys: dict[str, tuple] = {}
_notified_closed_position_ids: dict[str, None] = {}
_last_notified_map_plan_digests: dict[str, str] = {}


def reset_smc_plan_alert_cache() -> None:
    with _CACHE_LOCK:
        _last_sent_cb_blocked_keys.clear()
        _notified_closed_position_ids.clear()
        _last_notified_map_plan_digests.clear()


def _split_telegram_html_chunks(text: str, max_len: int = TELEGRAM_SAFE_MAX_CHARS) -> list[str]:
    clean = str(text or "").strip()
    if not clean:
        return []
    if len(clean) <= max_len:
        return [clean]

    chunks: list[str] = []
    cur_blocks: list[str] = []
    cur_len = 0
    for block in clean.split("\n\n"):
        blk = block.strip()
        if not blk:
            continue
        if len(blk) > max_len:
            if cur_blocks:
                chunks.append("\n\n".join(cur_blocks).strip())
                cur_blocks, cur_len = [], 0
            cur_lines: list[str] = []
            line_len = 0
            for ln in blk.split("\n"):
                if len(ln) > max_len:
                    if cur_lines:
                        chunks.append("\n".join(cur_lines).strip())
                        cur_lines, line_len = [], 0
                    for start_idx in range(0, len(ln), max_len):
                        piece = ln[start_idx : start_idx + max_len].strip()
                        if piece:
                            chunks.append(piece)
                    continue
                add_ln = len(ln) + (1 if cur_lines else 0)
                if cur_lines and line_len + add_ln > max_len:
                    chunks.append("\n".join(cur_lines).strip())
                    cur_lines, line_len = [ln], len(ln)
                else:
                    cur_lines.append(ln)
                    line_len += add_ln
            if cur_lines:
                chunks.append("\n".join(cur_lines).strip())
            continue

        add_blk = len(blk) + (2 if cur_blocks else 0)
        if cur_blocks and cur_len + add_blk > max_len:
            chunks.append("\n\n".join(cur_blocks).strip())
            cur_blocks, cur_len = [blk], len(blk)
        else:
            cur_blocks.append(blk)
            cur_len += add_blk
    if cur_blocks:
        chunks.append("\n\n".join(cur_blocks).strip())
    return [c for c in chunks if c]


def compute_liquidity_map_digest(
    map_data: dict[str, Any],
    *,
    scope_key: str = "ALL",
) -> str:
    scope_up = str(scope_key or "ALL").strip().upper()
    syms_raw = map_data.get("symbols") or {}
    norm_syms: dict[str, Any] = {}
    for sym_k in sorted(syms_raw.keys()):
        if scope_up not in ("ALL", "NEWS") and sym_k.strip().upper() != scope_up:
            continue
        b = syms_raw.get(sym_k)
        if not isinstance(b, dict):
            continue
        dr = b.get("dealing_range_4h") or {}
        kls = [
            {
                "kind": kl.get("kind"),
                "side": kl.get("side"),
                "price": kl.get("price"),
                "base_score": kl.get("base_score"),
                "label": kl.get("label"),
                "manual": bool(kl.get("manual", False)),
                "enabled": kl.get("enabled", True) is not False,
            }
            for kl in (b.get("key_levels") or [])
            if isinstance(kl, dict)
        ]
        azs = [
            {
                "lower": az.get("lower"),
                "upper": az.get("upper"),
                "min_pool_score": az.get("min_pool_score"),
                "reason": az.get("reason") or az.get("label"),
                "enabled": az.get("enabled", True) is not False,
            }
            for az in (b.get("avoid_zones") or [])
            if isinstance(az, dict)
        ]
        norm_syms[sym_k] = {
            "bias_4h": dr.get("bias_4h"),
            "bias_1h": dr.get("bias_1h"),
            "base_min_pool_score": b.get("base_min_pool_score"),
            "key_levels": kls,
            "avoid_zones": azs,
        }

    if scope_up == "NEWS":
        canonical_obj: dict[str, Any] = {
            "scope": "NEWS",
            "macro_summary": str(map_data.get("macro_summary") or "").strip(),
            "news_blackout_windows": map_data.get("news_blackout_windows") or [],
            "thin_liquidity_windows": map_data.get("thin_liquidity_windows") or [],
        }
    elif scope_up == "ALL":
        canonical_obj = {
            "scope": "ALL",
            "macro_summary": str(map_data.get("macro_summary") or "").strip(),
            "news_blackout_windows": map_data.get("news_blackout_windows") or [],
            "thin_liquidity_windows": map_data.get("thin_liquidity_windows") or [],
            "symbols": norm_syms,
        }
    else:
        canonical_obj = {
            "scope": scope_up,
            "symbols": norm_syms,
        }
    raw_bytes = json.dumps(canonical_obj, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw_bytes).hexdigest()[:20]


_KIND_SHORT_LABELS: dict[str, str] = {
    "weekly_sr_anchor": "OB Tuần",
    "daily_sr_anchor": "OB Ngày",
    "d1_order_block": "D1 OB",
    "d1_fvg": "D1 FVG",
    "d1_high": "Đỉnh D1",
    "d1_low": "Đáy D1",
    "pdh": "PDH",
    "pdl": "PDL",
    "pwh": "PWH",
    "pwl": "PWL",
    "pmh": "PMH",
    "pml": "PML",
    "london_high": "Đỉnh Âu",
    "london_low": "Đáy Âu",
    "asia_high": "Đỉnh Á",
    "asia_low": "Đáy Á",
    "ny_high": "Đỉnh Mỹ",
    "ny_low": "Đáy Mỹ",
    "climax_high": "Râu 1H",
    "climax_low": "Râu 1H",
    "4h_high": "Đỉnh 4H",
    "4h_low": "Đáy 4H",
    "3h_high": "Đỉnh 3H",
    "3h_low": "Đáy 3H",
    "1h_high": "Đỉnh 1H",
    "1h_low": "Đáy 1H",
}


def _short_level_label(kl: dict[str, Any], max_len: int = 14) -> str:
    pin = "📌" if kl.get("manual") else ""
    kind_key = str(kl.get("kind") or "").strip().lower()
    if kind_key in _KIND_SHORT_LABELS:
        return f"{pin}{_KIND_SHORT_LABELS[kind_key]}"
    raw_lbl = str(kl.get("label") or kl.get("kind") or "Key").strip()
    if " [Hợp lưu:" in raw_lbl:
        raw_lbl = raw_lbl.split(" [Hợp lưu:", 1)[0].strip()
    if "(" in raw_lbl and raw_lbl.endswith(")"):
        head = raw_lbl.rsplit("(", 1)[0].strip()
        if head:
            raw_lbl = head
    for prefix in ("📌", "🎯", "💥"):
        raw_lbl = raw_lbl.lstrip(prefix).strip()
    txt = f"{pin}{raw_lbl}".strip()
    if len(txt) > max_len:
        txt = txt[: max_len - 1].rstrip() + "…"
    return txt


def _fmt_plan_price(val: Any, sym_name: str = "") -> str:
    try:
        num = float(val)
    except (TypeError, ValueError):
        return str(val)
    if not math.isfinite(num):
        return str(val)
    sym_up = sym_name.upper()
    if "BTC" in sym_up or "USTEC" in sym_up or "NAS" in sym_up or abs(num) >= 10000:
        return f"{num:.0f}"
    if "XAU" in sym_up or "GOLD" in sym_up or abs(num) >= 500:
        return f"{num:.1f}".rstrip("0").rstrip(".")
    if "JPY" in sym_up or abs(num) >= 50:
        return f"{num:.2f}".rstrip("0").rstrip(".") if abs(num - round(num)) < 1e-6 else f"{num:.2f}"
    return f"{num:.4f}".rstrip("0").rstrip(".") if abs(num - round(num, 2)) < 1e-6 else f"{num:.4f}"


def _short_tf_tag(tf: Any, default_tag: str) -> str:
    s = str(tf or default_tag).strip()
    low = s.lower()
    if low.endswith("min") and low[:-3].isdigit():
        return f"{low[:-3]}m"
    return s.upper()


def _format_window_item(w: dict[str, Any], *, is_thin: bool = False) -> Optional[str]:
    if not isinstance(w, dict) or w.get("enabled", True) is False:
        return None
    from . import liquidity_context

    now_utc = datetime.now(timezone.utc)
    s_dt = liquidity_context._to_utc_dt(w.get("start_utc") or w.get("start"))
    e_dt = liquidity_context._to_utc_dt(w.get("end_utc") or w.get("end"))
    if e_dt is not None and e_dt < now_utc:
        return None
    if s_dt and e_dt:
        s_vn = s_dt.astimezone(HCM)
        e_vn = e_dt.astimezone(HCM)
        win_txt = f"{s_vn.strftime('%d/%m %H:%M')}–{e_vn.strftime('%H:%M')}"
    elif s_dt:
        win_txt = s_dt.astimezone(HCM).strftime("%d/%m %H:%M")
    else:
        win_txt = "N/A"
    ccys = ",".join(str(c).upper() for c in (w.get("currencies") or []) if str(c).strip()) or "ALL"
    raw_title = str(w.get("title") or ("Thanh khoản mỏng" if is_thin else "Tin Đỏ")).strip()
    for pfx in ("USD ", "EUR ", "GBP ", "JPY ", "BTC ", "XAU "):
        if raw_title.upper().startswith(pfx):
            raw_title = raw_title[len(pfx):].strip()
            break
    if "(" in raw_title and raw_title.endswith(")"):
        short_head = raw_title.split("(", 1)[0].strip()
        if len(short_head) >= 8:
            raw_title = short_head
    if is_thin:
        raw_title = f"Thin Liq: {raw_title}"
    if len(raw_title) > 30:
        raw_title = raw_title[:29].rstrip() + "…"
    return f"<b>{html.escape(ccys)}</b> • <code>{html.escape(win_txt)}</code> ({html.escape(raw_title)})"


def _format_symbol_plan_block(sym_name: str, bucket: dict[str, Any], *, detailed: bool = False) -> str:
    last_px_raw = bucket.get("last_price")
    if last_px_raw is None:
        rv = bucket.get("regime_volatility") or {}
        last_px_raw = rv.get("last_price")
    try:
        parsed_px = float(last_px_raw) if last_px_raw is not None else None
        last_px = parsed_px if (parsed_px is not None and math.isfinite(parsed_px)) else None
    except (TypeError, ValueError):
        last_px = None

    dr = bucket.get("dealing_range_4h") or {}
    m_tf = _short_tf_tag(dr.get("macro_tf"), "4H")
    s_tf = _short_tf_tag(dr.get("setup_tf"), "1H")
    b_m = str(dr.get("bias_4h") or "").strip().upper()
    b_s = str(dr.get("bias_1h") or "").strip().upper()
    m_valid = b_m in ("BUY", "SELL")
    s_valid = b_s in ("BUY", "SELL")
    if m_valid and s_valid:
        if b_m == b_s:
            icon = "🟢" if b_m == "BUY" else "🔴"
            bias_txt = f"{icon} Đồng thuận {b_m}"
        else:
            bias_txt = f"🟡 {html.escape(m_tf)}={b_m} / {html.escape(s_tf)}={b_s}"
    elif m_valid:
        icon = "🟢" if b_m == "BUY" else "🔴"
        bias_txt = f"{icon} {html.escape(m_tf)}={b_m}"
    elif s_valid:
        icon = "🟢" if b_s == "BUY" else "🔴"
        bias_txt = f"{icon} {html.escape(s_tf)}={b_s}"
    else:
        bias_txt = "⚪ Trung tính"

    px_txt = f" (<code>{_fmt_plan_price(last_px, sym_name)}</code>)" if last_px is not None else ""

    def _finite_num(val: Any) -> float | None:
        if val is None or isinstance(val, bool):
            return None
        try:
            f = float(val)
        except (TypeError, ValueError):
            return None
        return f if math.isfinite(f) else None

    enabled_kls: list[tuple[float, dict[str, Any]]] = []
    for kl in (bucket.get("key_levels") or []):
        if not isinstance(kl, dict) or kl.get("enabled", True) is False:
            continue
        kl_px = _finite_num(kl.get("price"))
        if kl_px is not None:
            enabled_kls.append((kl_px, kl))
    bsl_pairs = [(px, kl) for px, kl in enabled_kls if str(kl.get("side") or "").lower() == "sell"]
    ssl_pairs = [(px, kl) for px, kl in enabled_kls if str(kl.get("side") or "").lower() == "buy"]

    if last_px is not None:
        bsl_pairs.sort(key=lambda item: (item[0] < last_px, abs(item[0] - last_px)))
        ssl_pairs.sort(key=lambda item: (item[0] > last_px, abs(item[0] - last_px)))
    else:
        bsl_pairs.sort(key=lambda item: item[0])
        ssl_pairs.sort(key=lambda item: item[0], reverse=True)

    bsl_all = [kl for _, kl in bsl_pairs]
    ssl_all = [kl for _, kl in ssl_pairs]

    max_per_side = 6 if detailed else 2
    bsl_pick = list(bsl_all[:max_per_side])
    ssl_pick = list(ssl_all[:max_per_side])
    if not detailed:
        for pool_all, pool_pick in ((bsl_all, bsl_pick), (ssl_all, ssl_pick)):
            for kl_m in pool_all[max_per_side:]:
                if kl_m.get("manual") and len(pool_pick) < 3:
                    pool_pick.append(kl_m)

    def _fmt_level_list(items: list[dict[str, Any]]) -> str:
        if not items:
            return "<i>Trống</i>"
        parts = []
        for kl in items:
            px_s = html.escape(_fmt_plan_price(kl.get("price"), sym_name))
            lbl_s = html.escape(_short_level_label(kl))
            parts.append(f"<code>{px_s}</code> ({lbl_s})")
        return " • ".join(parts)

    lines = [
        f"🔹 <b>{html.escape(sym_name)}</b>{px_txt} • {bias_txt}",
        f"  🔼 Trên: {_fmt_level_list(bsl_pick)}",
        f"  🔽 Dưới: {_fmt_level_list(ssl_pick)}",
    ]

    enabled_az_pairs: list[tuple[float, dict[str, Any]]] = []
    for az in (bucket.get("avoid_zones") or []):
        if not isinstance(az, dict) or az.get("enabled", True) is False:
            continue
        lo_v = _finite_num(az.get("lower"))
        hi_v = _finite_num(az.get("upper"))
        if lo_v is not None and hi_v is not None:
            enabled_az_pairs.append(((lo_v + hi_v) / 2.0, az))
    if last_px is not None and len(enabled_az_pairs) > 1:
        enabled_az_pairs.sort(key=lambda item: abs(item[0] - last_px))
    for _, az in enabled_az_pairs[: (4 if detailed else 1)]:
        lo_s = html.escape(_fmt_plan_price(az.get("lower"), sym_name))
        hi_s = html.escape(_fmt_plan_price(az.get("upper"), sym_name))
        lines.append(f"  ⚠️ Né: <code>[{lo_s} – {hi_s}]</code>")
    return "\n".join(lines)


def format_liquidity_map_updated_message(
    map_data: dict[str, Any],
    *,
    source: str = "Cập nhật Map Plan",
    changed_symbol: str | None = None,
    include_macro_section: bool = True,
) -> str:
    now_vn = datetime.now(HCM).strftime("%d/%m %H:%M (GMT+7)")
    scope_up = str(changed_symbol or "").strip().upper()
    title_suffix = f" • {html.escape(scope_up)}" if (scope_up and scope_up != "NEWS") else (" • LỊCH TIN ĐỎ" if scope_up == "NEWS" else "")

    lines: list[str] = [
        f"🗺️ <b>CẬP NHẬT BẢN ĐỒ PLAN{title_suffix}</b> • <code>{now_vn}</code>",
    ]
    if source and source.strip() not in ("Cập nhật Map Plan", "Automation"):
        lines.append(f"<i>Nguồn: {html.escape(source.strip())}</i>")

    if include_macro_section or scope_up in ("", "NEWS"):
        news_rows = [
            ln for ln in (_format_window_item(w, is_thin=False) for w in (map_data.get("news_blackout_windows") or []))
            if ln is not None
        ]
        thin_rows = [
            ln for ln in (_format_window_item(w, is_thin=True) for w in (map_data.get("thin_liquidity_windows") or []))
            if ln is not None
        ]
        all_win_rows = news_rows[:6] + thin_rows[:3]
        if len(all_win_rows) == 1:
            lines.append(f"🛡️ <b>Khiên Tin Đỏ:</b> {all_win_rows[0]}")
        elif len(all_win_rows) > 1:
            lines.append("🛡️ <b>Khiên Tin Đỏ (GMT+7):</b>")
            for row in all_win_rows:
                lines.append(f"  • {row}")
        else:
            lines.append("🛡️ <b>Khiên Tin Đỏ:</b> 🟢 Không có cửa sổ khóa sắp tới")

    if scope_up != "NEWS":
        syms_dict = map_data.get("symbols") or {}
        if isinstance(syms_dict, dict) and syms_dict:
            from .configs import LIVE_SYMBOLS

            ordered_keys: list[str] = []
            seen_upper: set[str] = set()
            for live_s in LIVE_SYMBOLS:
                for k in syms_dict:
                    if k.strip().upper() == live_s.strip().upper() and k.strip().upper() not in seen_upper:
                        ordered_keys.append(k)
                        seen_upper.add(k.strip().upper())
            for k in syms_dict:
                if k.strip().upper() not in seen_upper and syms_dict.get(k, {}).get("key_levels"):
                    ordered_keys.append(k)
                    seen_upper.add(k.strip().upper())

            if scope_up:
                ordered_keys = [k for k in ordered_keys if k.strip().upper() == scope_up]

            if ordered_keys:
                is_single = len(ordered_keys) == 1
                for sym_k in ordered_keys:
                    bucket = syms_dict.get(sym_k)
                    if not isinstance(bucket, dict):
                        continue
                    lines.append("")
                    lines.append(_format_symbol_plan_block(sym_k, bucket, detailed=is_single))

    return "\n".join(lines)


def _load_persisted_map_digest(state_path: Path, scope_key: str) -> Optional[str]:
    try:
        if state_path.exists():
            obj = json.loads(state_path.read_text(encoding="utf-8"))
            if isinstance(obj, dict):
                return obj.get(scope_key)
    except Exception:
        pass
    return None


def _save_persisted_map_digest(state_path: Path, scope_key: str, digest: str) -> None:
    with _DIGEST_FILE_LOCK:
        tmp_path: str | None = None
        try:
            existing: dict[str, Any] = {}
            if state_path.exists():
                try:
                    raw = json.loads(state_path.read_text(encoding="utf-8"))
                    if isinstance(raw, dict):
                        existing = raw
                except Exception:
                    existing = {}
            existing[scope_key] = digest
            existing["updated_at"] = datetime.now(timezone.utc).isoformat()
            state_path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=str(state_path.parent),
                prefix=f".{state_path.stem}.",
                suffix=".tmp",
                delete=False,
            ) as fh:
                tmp_path = fh.name
                json.dump(existing, fh, indent=2, ensure_ascii=False)
                fh.flush()
            os.replace(tmp_path, state_path)
            tmp_path = None
        except Exception as exc:
            logger.debug("Không thể lưu trạng thái digest Map Plan: %s", exc)
        finally:
            if tmp_path is not None:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass


def notify_liquidity_map_updated(
    settings: Settings,
    map_data: dict[str, Any],
    *,
    source: str = "Cập nhật Map Plan",
    changed_symbol: str | None = None,
    sync: bool = False,
    force: bool = False,
    digest_state_path: Path | None = None,
) -> list[str]:
    if not isinstance(map_data, dict) or not map_data:
        return []

    scope_key = str(changed_symbol or "ALL").strip().upper()
    digest = compute_liquidity_map_digest(map_data, scope_key=scope_key)
    if not force:
        with _CACHE_LOCK:
            if _last_notified_map_plan_digests.get(scope_key) == digest:
                return []
            if digest_state_path is not None and _load_persisted_map_digest(digest_state_path, scope_key) == digest:
                _last_notified_map_plan_digests[scope_key] = digest
                return []

    send_fn = send_telegram_sync if sync else dispatch_telegram_notify
    sent_messages: list[str] = []
    delivered_ok = False

    def _emit_chunk(chunk_text: str, cid_val: str | int, tok_val: str) -> None:
        nonlocal delivered_ok
        res = send_fn(settings, chunk_text, parse_mode="HTML", chat_id=cid_val, token=tok_val)
        if not sync or res is not False:
            delivered_ok = True
            sent_messages.append(chunk_text)

    try:
        if scope_key not in ("ALL", "NEWS"):
            tok = get_bot_token_for_symbol(settings, scope_key)
            cid = get_chat_id_for_symbol(settings, scope_key)
            text = format_liquidity_map_updated_message(
                map_data,
                source=source,
                changed_symbol=scope_key,
                include_macro_section=False,
            )
            if tok and cid:
                for chunk in _split_telegram_html_chunks(text):
                    _emit_chunk(chunk, cid, tok)
        else:
            dispatched_routes: set[tuple[str, str]] = set()
            def_tok = getattr(settings, "telegram_bot_token", None)
            def_cid = getattr(settings, "telegram_chat_id", None)
            full_text = format_liquidity_map_updated_message(
                map_data,
                source=source,
                changed_symbol=("NEWS" if scope_key == "NEWS" else None),
                include_macro_section=True,
            )
            if def_tok and def_cid:
                route_def = (str(def_tok), str(def_cid))
                dispatched_routes.add(route_def)
                for chunk in _split_telegram_html_chunks(full_text):
                    _emit_chunk(chunk, def_cid, def_tok)

            syms_dict = map_data.get("symbols") or {}
            for sym_k in (syms_dict.keys() if isinstance(syms_dict, dict) else ()):
                s_tok = get_bot_token_for_symbol(settings, sym_k)
                s_cid = get_chat_id_for_symbol(settings, sym_k)
                if not s_tok or not s_cid:
                    continue
                route_sym = (str(s_tok), str(s_cid))
                if route_sym in dispatched_routes:
                    continue
                dispatched_routes.add(route_sym)
                sym_text = format_liquidity_map_updated_message(
                    map_data,
                    source=source,
                    changed_symbol=("NEWS" if scope_key == "NEWS" else sym_k),
                    include_macro_section=True,
                )
                for chunk in _split_telegram_html_chunks(sym_text):
                    _emit_chunk(chunk, s_cid, s_tok)

        if delivered_ok and sent_messages:
            with _CACHE_LOCK:
                _last_notified_map_plan_digests[scope_key] = digest
            if digest_state_path is not None:
                _save_persisted_map_digest(digest_state_path, scope_key, digest)
    except Exception as exc:
        logger.warning("Lỗi gửi thông báo cập nhật Map Plan qua Telegram: %s", exc)

    return sent_messages


def get_bot_token_for_symbol(settings: Settings, symbol: str | None = None) -> str | None:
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
        elif "USTEC" in sym_clean or "NAS100" in sym_clean:
            cid = getattr(settings, "telegram_chat_id_ustec", None)
            if cid:
                return cid
        elif "USOIL" in sym_clean or "WTI" in sym_clean:
            cid = getattr(settings, "telegram_chat_id_usoil", None)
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
    except Exception as exc:
        logger.warning("Gửi Telegram thất bại: %s", exc)


def send_telegram_sync(
    settings: Settings,
    text: str,
    parse_mode: str | None = "HTML",
    chat_id: str | int | None = None,
    token: str | None = None,
) -> bool:
    target_token = token or getattr(settings, "telegram_bot_token", None)
    target_chat_id = chat_id or getattr(settings, "telegram_chat_id", None)
    if not target_token or not target_chat_id:
        return False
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
        return True
    except Exception as exc:
        logger.warning("Gửi Telegram thất bại: %s", exc)
        return False


def dispatch_telegram_notify(
    settings: Settings,
    text: str,
    parse_mode: str | None = "HTML",
    chat_id: str | int | None = None,
    token: str | None = None,
) -> None:
    target_token = token or getattr(settings, "telegram_bot_token", None)
    target_chat_id = chat_id or getattr(settings, "telegram_chat_id", None)
    if not target_token or not target_chat_id:
        return
    _NOTIFY_EXECUTOR.submit(
        send_telegram_sync,
        settings,
        text,
        parse_mode,
        target_chat_id,
        target_token,
    )


def _flow_display_tag(flow_id: str) -> str:
    fid = str(flow_id or "").strip().upper()
    if len(fid) >= 2 and fid[1:].isdigit():
        pfx_map = {
            "X": "XAU",
            "B": "BTC",
            "J": "JPY",
            "G": "GBP",
            "E": "EUR",
            "T": "USTEC",
            "O": "USOIL",
            "U": "USOIL",
        }
        if fid[0] in pfx_map:
            return f"{pfx_map[fid[0]]} {fid}"
    return fid


def _resolve_flow_id_from_origin(origin: str | None, symbol: str | None = None) -> str | None:
    orig_s = str(origin or "").strip()
    orig_low = orig_s.lower()
    sym_up = str(symbol or "").strip().upper()
    if orig_low.startswith("paper_"):
        raw_lbl = orig_s.split("_", 1)[1].strip()
        first_tok = raw_lbl.split("_", 1)[0].strip().upper()
        sym_ctx = sym_up or raw_lbl.upper()
        if first_tok == "L1":
            return core_slot_flow_id(sym_ctx, 1)
        if first_tok == "L2":
            return core_slot_flow_id(sym_ctx, 2)
        return first_tok
    if orig_low in ("auto_smc", "auto_l1"):
        return core_slot_flow_id(sym_up, 1)
    if orig_low == "auto_l2":
        return core_slot_flow_id(sym_up, 2)
    if orig_low.startswith("auto_"):
        return orig_s.split("_", 1)[1].strip().upper()
    return None


def _format_origin_label(origin: str | None, symbol: str | None = None) -> str:
    orig_s = str(origin or "manual").strip()
    orig_low = orig_s.lower()
    if orig_low == "flow_boss":
        return "🧠 LIVE MT5 • BOSS AI Setup"
    flow_id = _resolve_flow_id_from_origin(orig_s, symbol=symbol)
    if orig_low.startswith("paper_") and flow_id:
        return f"🧪 Paper Trade • {_flow_display_tag(flow_id)}"
    if flow_id and (orig_low == "auto_smc" or orig_low.startswith("auto_")):
        return f"🚀 LIVE MT5 • {_flow_display_tag(flow_id)} (SMC Auto Trading)"
    return "👤 Thủ công (Manual)"


_STRATEGY_ARCHETYPE_LABELS: dict[str, str] = {
    "smc_poi_stack": "Institutional POI Stack Retest",
    "strong_ob": "Strong Order Block Retest",
    "ob_and_fvg": "Institutional OB + FVG Retest",
    "composite_poi": "Composite Institutional POI Retest",
    "order_block": "Order Block Retest",
    "displacement_ob": "Displacement Order Block Retest",
    "fvg": "Fair Value Gap Retest",
    "ifvg": "Inversion FVG Retest",
    "bpr_fvg": "Balanced Price Range (BPR) Retest",
    "displacement_fvg": "Displacement FVG Retest",
    "breaker_ob": "OB Breaker Retest",
    "unicorn": "Unicorn (Breaker + FVG) Retest",
    "ict_2022": "2022 ICT Liquidity Sweep + FVG",
    "silver_bullet": "ICT Silver Bullet Killzone Raid + FVG",
    "ote_confluence": "ICT OTE (0.62-0.79) + POI Confluence",
    "sfp_sweep": "Key Liquidity SFP (Quét rút râu)",
    "key_liquidity_sfp": "Key Liquidity SFP (Quét rút râu)",
    "swing_sweep_div": "Swing-Sweep + Phân kỳ RSI",
    "ema_pullback": "EMA21 Trend Pullback",
    "liq_flip_retest": "Phá Mỏ S/R Flip Retest",
    "liq_breakout": "Phá Mỏ Đi Luôn (Liquidity Breakout)",
    "range_breakout": "Phá Hộp Xu Hướng (Range Breakout)",
    "v_reversal_breakout": "Đảo Chiều Chữ V (V-Reversal)",
    "range_mean_reversion": "Range Mean-Reversion (Hồi Biên Độ)",
}


def _tf_to_minutes(tf: str) -> int:
    s = str(tf or "").strip()
    low = s.lower()
    if low.endswith("min") and low[:-3].isdigit():
        return int(low[:-3])
    if low.endswith("m") and s != "1M" and low[:-1].isdigit():
        return int(low[:-1])
    if low.endswith("h") and low[:-1].isdigit():
        return int(low[:-1]) * 60
    if low.endswith("d") and low[:-1].isdigit():
        return int(low[:-1]) * 1440
    return 15


def _resolve_flow_entry_profile(origin: str | None, symbol: str | None = None) -> tuple[str, str, str] | None:
    flow_id = _resolve_flow_id_from_origin(origin, symbol=symbol)
    if not flow_id:
        return None
    sym_up = str(symbol or "").strip().upper()
    is_btc = "BTC" in sym_up
    is_jpy = "USDJPY" in sym_up
    is_xau = "XAU" in sym_up or "GOLD" in sym_up

    poi_kind: str | None = None
    trig_tf = ""
    setup_tf = ""
    macro_tf = ""

    try:
        from .experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, resolve_effective_flow_configs

        eff_fid = flow_id.strip().upper()
        if eff_fid == "L1" and sym_up:
            eff_fid = core_slot_flow_id(sym_up, 1).upper()
        elif eff_fid == "L2" and sym_up:
            eff_fid = core_slot_flow_id(sym_up, 2).upper()

        for cfg in resolve_effective_flow_configs():
            if cfg.flow_id.upper() == eff_fid:
                trig_tf, setup_tf, macro_tf = cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf
                if cfg.poi_kind == "smc_poi_stack":
                    if cfg.ob_only:
                        poi_kind = "strong_ob"
                    elif cfg.composite_poi:
                        poi_kind = "composite_poi"
                    else:
                        poi_kind = "ob_and_fvg"
                else:
                    poi_kind = cfg.poi_kind
                break

        if not poi_kind or not trig_tf:
            from .configs.symbol_profiles import SYMBOL_STRATEGY_PROFILES

            prof = SYMBOL_STRATEGY_PROFILES.get(sym_up)
            if prof is None and len(sym_up) >= 6:
                prefix = sym_up[:6]
                for k, v in SYMBOL_STRATEGY_PROFILES.items():
                    if k.upper().startswith(prefix):
                        prof = v
                        break
            if prof is None:
                for k, v in SYMBOL_STRATEGY_PROFILES.items():
                    if (is_btc and "BTC" in k) or (is_xau and "XAU" in k) or (is_jpy and "USDJPY" in k):
                        prof = v
                        break

            if eff_fid in ("L1", "X1", "B1", "G1") and prof is not None:
                trig_tf, setup_tf, macro_tf = prof.trigger_tf, prof.setup_tf, prof.macro_tf
                if prof.l1_ob_only:
                    poi_kind = "strong_ob"
                elif getattr(prof, "l1_composite_poi", False):
                    poi_kind = "composite_poi"
                else:
                    poi_kind = "ob_and_fvg"
            elif eff_fid in ("L2", "X5", "E1") and prof is not None:
                trig_tf = prof.l2_trigger_tf or prof.trigger_tf
                setup_tf = prof.l2_setup_tf or prof.setup_tf
                macro_tf = prof.l2_macro_tf or prof.macro_tf
                poi_kind = "sfp_sweep"
            else:
                for cfg in DEFAULT_EXPERIMENTAL_FLOWS:
                    if cfg.flow_id.upper() == eff_fid:
                        poi_kind = cfg.poi_kind
                        trig_tf, setup_tf, macro_tf = cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf
                        break
    except Exception:
        return None

    if not poi_kind or not trig_tf:
        return None

    strat_lbl = _STRATEGY_ARCHETYPE_LABELS.get(poi_kind, poi_kind)
    tf_combo = f"{trig_tf}/{setup_tf}/{macro_tf}"
    tf_min = _tf_to_minutes(trig_tf)
    impulse_kinds = {"liq_breakout", "range_breakout", "v_reversal_breakout"}
    if tf_min <= 5:
        parity_group = "⚡ Nhạy trượt Entry đầu nến (Scalp 3m–5m • Tốc độ cao)"
    elif tf_min >= 15 and poi_kind not in impulse_kinds:
        parity_group = "🛡️ Chuẩn sát Backtest 1:1 (Swing 15m–30m • Ít lệch Entry)"
    else:
        parity_group = "⚖️ Độ nhạy Trung bình (Khung 9m–15m • Nến đóng xung lực)"

    return strat_lbl, tf_combo, parity_group


def format_position_opened_message(position: Any, origin: str = "manual") -> str:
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
    flow_profile = _resolve_flow_entry_profile(origin, symbol=str(symbol))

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
    ]
    if flow_profile is not None:
        strat_lbl, tf_combo, parity_group = flow_profile
        lines.append(f"• <b>Chiến lược:</b> {strat_lbl} • <code>{tf_combo}</code>")
        lines.append(f"• <b>Nhóm khớp lệnh:</b> {parity_group}")
    lines.extend([
        f"• <b>Lệnh:</b> {side_icon} <b>{side}</b>",
        f"• <b>Khối lượng:</b> <code>{volume} lot</code>",
        f"• <b>Giá vào (Entry):</b> <code>{entry_price}</code>",
        f"• <b>Cắt lỗ (SL):</b> <code>{stop_loss}</code>",
        f"• <b>Chốt lời (TP):</b> <code>{take_profit}</code>",
        f"• <b>Tỷ lệ R:R:</b> <code>{rr_str}</code>",
        f"• <b>Thời gian:</b> {time_str}",
    ])
    return "\n".join(lines)


def format_position_closed_message(
    trade: Any,
    origin: str | None = None,
    *,
    close_note: str | None = None,
    close_source: str | None = None,
    pnl_currency: str | None = None,
) -> str:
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

    is_iso_paper = bool(origin and str(origin).strip().lower().startswith("paper_"))
    raw_pnl_ccy = pnl_currency or getattr(trade, "pnl_currency", None)
    try:
        pnl_usd_dec, _, _ = normalize_closed_trade_pnl(
            pnl,
            pnl_currency=raw_pnl_ccy,
            symbol=str(symbol or ""),
            entry_price=entry_price,
            exit_price=exit_price,
            volume=volume,
            is_isolated_paper=is_iso_paper,
        )
        pnl_val = float(pnl_usd_dec)
    except Exception:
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
        symbol=getattr(pos, "symbol", "") if pos else "",
        exit_price=exit_price,
        close_note=close_note,
    )
    reasons = {
        "take_profit": "🎯 Chốt lời (Take Profit)",
        "trailing_profit": "🛡️ Khóa lãi (Trailing SL)",
        "break_even": "⚖️ Hòa vốn (Break-Even)",
        "stop_loss": "🛑 Cắt lỗ (Stop Loss)",
        "manual": "✋ Đóng thủ công (Manual Close)",
    }
    if str(close_source or "").strip().lower() == "agy_ai":
        reason_label = "🤖 Đóng theo đánh giá AI (agy)"
    else:
        reason_label = reasons.get(outcome, reasons.get(reason, reason))

    if outcome == "trailing_profit":
        header_icon = "🛡️"
        pnl_icon = "🟢"
        pnl_str = f"+${pnl_val:.2f}"
    elif outcome == "break_even":
        header_icon = "⚖️"
        pnl_icon = "⚪" if pnl_val <= 0 else "🟢"
        pnl_str = "$0.00" if pnl_val == 0 else (f"-${abs(pnl_val):.2f}" if pnl_val < 0 else f"+${pnl_val:.2f}")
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
        *(
            [f"• <b>Chi tiết lý do:</b> {html.escape(str(close_note).strip())}"]
            if close_note and str(close_note).strip()
            else []
        ),
        f"• <b>Thời gian đóng:</b> {time_str}",
    ]
    return "\n".join(lines)


def notify_position_opened(settings: Settings, position: Any, origin: str = "manual") -> None:
    try:
        text = format_position_opened_message(position, origin)
        symbol = getattr(position, "symbol", None)
        target_chat_id = get_chat_id_for_symbol(settings, symbol)
        target_token = get_bot_token_for_symbol(settings, symbol)
        dispatch_telegram_notify(settings, text, parse_mode="HTML", chat_id=target_chat_id, token=target_token)
    except Exception as exc:
        logger.warning("Lỗi tạo thông báo mở vị thế Telegram: %s", exc)


def notify_position_closed(
    settings: Settings,
    trade: Any,
    origin: str | None = None,
    *,
    close_note: str | None = None,
    close_source: str | None = None,
    pnl_currency: str | None = None,
) -> None:
    try:
        pos = getattr(trade, "position", None)
        pos_id = getattr(pos, "position_id", None) if pos is not None else None
        if pos_id:
            pid_str = f"{origin or ''}:{str(pos_id).strip()}"
            with _CACHE_LOCK:
                if pid_str in _notified_closed_position_ids:
                    return
                _notified_closed_position_ids[pid_str] = None
                while len(_notified_closed_position_ids) > 2000:
                    _notified_closed_position_ids.pop(next(iter(_notified_closed_position_ids)))
        text = format_position_closed_message(
            trade,
            origin=origin,
            close_note=close_note,
            close_source=close_source,
            pnl_currency=pnl_currency,
        )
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
    side_upper = str(side or "").upper()
    side_icon = "🟢" if side_upper == "BUY" else "🔴"
    ctx = context or {}

    flow_up = str(flow or "").strip().upper()
    sym_up = str(symbol or "").strip().upper()
    eff_cfg = None
    resolved_fid = flow_up
    if flow_up == "L1" and sym_up:
        resolved_fid = core_slot_flow_id(sym_up, 1).upper()
    elif flow_up == "L2" and sym_up:
        resolved_fid = core_slot_flow_id(sym_up, 2).upper()
    if resolved_fid:
        try:
            from .experimental_flows import resolve_effective_flow_configs

            eff_cfg = next(
                (c for c in resolve_effective_flow_configs() if c.flow_id.upper() == resolved_fid),
                None,
            )
        except Exception:
            eff_cfg = None

    eff_poi_kind = getattr(eff_cfg, "poi_kind", None)
    if flow_up in ("L1", "B1", "X1", "G1") or eff_poi_kind == "smc_poi_stack":
        f_pfx = "Luồng 1" if resolved_fid == "L1" else _flow_display_tag(resolved_fid)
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
    elif flow_up in ("L2", "X5", "E1") or eff_poi_kind in ("key_liquidity_sfp", "sfp_sweep"):
        f_pfx = "Luồng 2" if resolved_fid == "L2" else _flow_display_tag(resolved_fid)
        p_kind = str(ctx.get("pool_kind") or "SFP").upper()
        p_score = ctx.get("pool_score")
        score_txt = ""
        if p_score is not None and not isinstance(p_score, bool):
            try:
                f_score = float(p_score)
                if math.isfinite(f_score):
                    score_txt = f" {f_score:.1f}đ"
            except (TypeError, ValueError):
                score_txt = ""
        flow_label = f"{f_pfx} - Liquidity Sweep ({p_kind}{score_txt})"
    elif eff_cfg is not None and eff_poi_kind:
        f_pfx = _flow_display_tag(resolved_fid)
        strat_name = _STRATEGY_ARCHETYPE_LABELS.get(str(eff_poi_kind), str(eff_poi_kind))
        flow_label = f"{f_pfx} - {strat_name}"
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
    trig_tf = params.get("trigger_tf") or getattr(eff_cfg, "trigger_tf", None)
    setup_tf = params.get("setup_tf") or getattr(eff_cfg, "setup_tf", None)
    macro_tf = params.get("macro_tf") or getattr(eff_cfg, "macro_tf", None)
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
    try:
        sym_key = str(symbol or "DEFAULT").strip().upper()
        flow_key = str(flow or "").strip().upper()
        cb_key = f"{sym_key}:{flow_key}"
        if bar_time:
            dedup_sig = (sym_key, flow_key, str(side or "").upper(), str(bar_time))
            with _CACHE_LOCK:
                if _last_sent_cb_blocked_keys.get(cb_key) == dedup_sig:
                    return None
                _last_sent_cb_blocked_keys[cb_key] = dedup_sig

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

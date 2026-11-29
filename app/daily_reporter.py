"""Module tổng hợp và xuất báo cáo giao dịch cuối ngày cho RadarTrading."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date, datetime, time, timezone
from decimal import Decimal
from typing import Any, Optional
from zoneinfo import ZoneInfo

from .config import Settings, get_settings
from .paper_store import PaperStore
from .notifier import (
    dispatch_telegram_notify,
    get_bot_token_for_symbol,
    get_chat_id_for_symbol,
)

logger = logging.getLogger(__name__)
HCM = ZoneInfo("Asia/Ho_Chi_Minh")
ALL_ACTIVE_SYMBOLS = ("BTCUSDc", "XAUUSDc", "EURUSDc", "USDJPYc", "EURJPYc")


@dataclass
class DailyReportData:
    report_date: str
    balance: Decimal
    total_pnl: Decimal
    win_count: int
    loss_count: int
    winrate: float
    by_symbol: dict[str, dict[str, Any]]
    closed_trades: list[dict[str, Any]]
    open_positions: list[dict[str, Any]]
    symbol_configs: dict[str, dict[str, Any]]
    session_breakdown: dict[str, dict[str, Any]] = field(default_factory=dict)
    volatility_stats: dict[str, dict[str, Any]] = field(default_factory=dict)
    macro_events: list[dict[str, Any]] = field(default_factory=list)


def _compute_session_breakdown(today_trades: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Phân loại và tính hiệu suất giao dịch theo 3 phiên: Á, Âu, Mỹ."""
    sessions = {
        "asian": {"name": "Phiên Á (06:00 - 14:00)", "wins": 0, "losses": 0, "pnl": 0.0, "trades": []},
        "european": {"name": "Phiên Âu (14:00 - 19:00)", "wins": 0, "losses": 0, "pnl": 0.0, "trades": []},
        "us": {"name": "Phiên Mỹ (19:00 - 06:00)", "wins": 0, "losses": 0, "pnl": 0.0, "trades": []},
    }

    for t in today_trades:
        try:
            t_hour = int(t["open_time"].split(":")[0])
        except Exception:
            t_hour = 12

        if 6 <= t_hour < 14:
            s_key = "asian"
        elif 14 <= t_hour < 19:
            s_key = "european"
        else:
            s_key = "us"

        pnl = float(t.get("realized_pnl", 0.0))
        sessions[s_key]["pnl"] += pnl
        if pnl > 0:
            sessions[s_key]["wins"] += 1
        elif pnl < 0:
            sessions[s_key]["losses"] += 1
        sessions[s_key]["trades"].append(t)

    for s in sessions.values():
        total = s["wins"] + s["losses"]
        s["winrate"] = round(s["wins"] / total * 100, 1) if total > 0 else 0.0
        s["pnl"] = round(s["pnl"], 2)

    return sessions


def _round_atr(val: Any, symbol: str) -> float | None:
    if val is None:
        return None
    try:
        import math
        f_val = float(val)
        if math.isnan(f_val):
            return None
    except Exception:
        return None
    s = symbol.upper()
    if any(c in s for c in ("EUR", "GBP", "USD")) and "JPY" not in s and "BTC" not in s and "XAU" not in s:
        return round(f_val, 5)
    if "JPY" in s:
        return round(f_val, 3)
    return round(f_val, 2)


def _compute_volatility_and_displacement(
    settings: Optional[Settings],
    target_date: date,
    symbol_configs: dict[str, dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Tính toán ATR trung bình & phân phối nến Displacement từ dữ liệu Parquet OHLCV."""
    if not settings:
        return {}

    try:
        import pandas as pd
        from .ohlcv_store import ParquetOHLCVStore
    except Exception:
        return {}

    ohlcv_dir = getattr(settings, "ohlcv_dir", "data/ohlcv")
    store = ParquetOHLCVStore(ohlcv_dir)
    results = {}

    for sym in ALL_ACTIVE_SYMBOLS:
        cfg = symbol_configs.get(sym, {})
        trigger_tf = cfg.get("trigger_tf", "3min")
        default_setup = "15min" if any(c in sym.upper() for c in ("EUR", "JPY")) else "9min"
        setup_tf = cfg.get("setup_tf", default_setup)

        stat: dict[str, Any] = {
            "trigger_tf": trigger_tf,
            "setup_tf": setup_tf,
            "trigger_avg_atr": None,
            "trigger_cur_atr": None,
            "setup_avg_atr": None,
            "setup_cur_atr": None,
            "bars_count": 0,
            "displacement_distribution": {},
        }

        # Tính toán Trigger TF
        df_trig = store.load_frame(trigger_tf, sym)
        if not df_trig.empty and "datetime" in df_trig.columns and len(df_trig) >= 15:
            df_trig["dt_hcm"] = pd.to_datetime(df_trig["datetime"]).dt.tz_convert(HCM)
            today_df = df_trig[df_trig["dt_hcm"].dt.date == target_date]

            # Tính ATR(14)
            tr = pd.concat([
                df_trig["high"] - df_trig["low"],
                (df_trig["high"] - df_trig["close"].shift()).abs(),
                (df_trig["low"] - df_trig["close"].shift()).abs(),
            ], axis=1).max(axis=1)
            atr_series = tr.rolling(14).mean()

            if not today_df.empty:
                today_atr = atr_series.loc[today_df.index]
                stat["trigger_avg_atr"] = _round_atr(today_atr.mean(), sym)
                stat["trigger_cur_atr"] = _round_atr(today_atr.iloc[-1], sym)
                stat["bars_count"] = len(today_df)

                body = (today_df["close"] - today_df["open"]).abs()
                ratio = body / today_atr
                for mult in (0.5, 0.6, 0.8, 1.0, 1.2):
                    cnt = int((ratio >= mult).sum())
                    pct = round(cnt / len(today_df) * 100, 1) if len(today_df) > 0 else 0.0
                    stat["displacement_distribution"][f">={mult:g}x"] = {
                        "pct": pct,
                        "count": cnt,
                    }

        # Tính toán Setup TF
        df_setup = store.load_frame(setup_tf, sym)
        if not df_setup.empty and "datetime" in df_setup.columns and len(df_setup) >= 15:
            df_setup["dt_hcm"] = pd.to_datetime(df_setup["datetime"]).dt.tz_convert(HCM)
            today_setup = df_setup[df_setup["dt_hcm"].dt.date == target_date]
            tr_s = pd.concat([
                df_setup["high"] - df_setup["low"],
                (df_setup["high"] - df_setup["close"].shift()).abs(),
                (df_setup["low"] - df_setup["close"].shift()).abs(),
            ], axis=1).max(axis=1)
            atr_s = tr_s.rolling(14).mean()
            if not today_setup.empty:
                stat["setup_avg_atr"] = _round_atr(atr_s.loc[today_setup.index].mean(), sym)
                stat["setup_cur_atr"] = _round_atr(atr_s.loc[today_setup.index].iloc[-1], sym)

        results[sym] = stat

    return results


def _compute_trade_quality_and_events(
    today_trades: list[dict[str, Any]],
    raw_trades: list[Any],
    settings: Optional[Settings],
    target_date: date,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Tính MFE/MAE cho từng lệnh và đối chiếu với các sự kiện tin tức vĩ mô."""
    # 1. Thu thập danh sách tin vĩ mô từ daily_plan_xau và daily_plan_btc
    macro_events = []
    seen_labels = set()
    raw_windows = []

    try:
        from .daily_plan_xau import EVENT_RISK_WINDOWS as XAU_EVENTS
        raw_windows.extend(XAU_EVENTS)
    except Exception:
        pass

    try:
        from .daily_plan_btc import EVENT_RISK_WINDOWS as BTC_EVENTS
        raw_windows.extend(BTC_EVENTS)
    except Exception:
        pass

    from datetime import timedelta
    next_date = target_date + timedelta(days=1)

    for item in raw_windows:
        label, start_dt, end_dt = item[0], item[1], item[2]
        if label in seen_labels:
            continue
        seen_labels.add(label)

        s_local = start_dt.astimezone(HCM) if start_dt.tzinfo else start_dt.replace(tzinfo=HCM)
        e_local = end_dt.astimezone(HCM) if end_dt.tzinfo else end_dt.replace(tzinfo=HCM)

        if s_local.date() == target_date or s_local.date() == next_date:
            macro_events.append({
                "label": label,
                "start": s_local.strftime("%H:%M"),
                "end": e_local.strftime("%H:%M"),
                "date": s_local.date().isoformat(),
                "is_today": (s_local.date() == target_date),
                "start_dt": s_local,
                "end_dt": e_local,
            })

    macro_events.sort(key=lambda x: x["start_dt"])

    # 2. Chuẩn bị OHLCV DataFrame để đo MFE/MAE
    df_cache: dict[str, Any] = {}
    if settings:
        try:
            import pandas as pd
            from .ohlcv_store import ParquetOHLCVStore
            store = ParquetOHLCVStore(getattr(settings, "ohlcv_dir", "data/ohlcv"))
            for sym in ALL_ACTIVE_SYMBOLS:
                df_1m = store.load_frame("1min", sym)
                if df_1m.empty:
                    df_1m = store.load_frame("3min", sym)
                if not df_1m.empty and "datetime" in df_1m.columns:
                    df_1m["ts_ms"] = pd.to_datetime(df_1m["datetime"]).astype("int64") // 10**6
                    df_cache[sym] = df_1m
        except Exception:
            pass

    for idx, t in enumerate(today_trades):
        entry_p = float(t["entry_price"])
        exit_p = float(t["exit_price"])
        sl_p = float(t["stop_loss"])
        tp_p = float(t["take_profit"])
        sl_dist = abs(entry_p - sl_p)
        side = t["side"].lower()
        sym = t["symbol"]

        open_dt_val = None
        close_dt_val = None
        raw_trade = raw_trades[idx] if idx < len(raw_trades) else None

        if raw_trade:
            open_msc = raw_trade.position.opened_at_msc
            close_msc = raw_trade.closed_at_msc
            open_dt_val = datetime.fromtimestamp(open_msc / 1000, timezone.utc).astimezone(HCM)
            close_dt_val = datetime.fromtimestamp(close_msc / 1000, timezone.utc).astimezone(HCM)
        else:
            open_msc = 0
            close_msc = 0

        df_sym = df_cache.get(sym)
        if df_sym is not None and not df_sym.empty and open_msc > 0 and close_msc > 0:
            bars = df_sym[(df_sym["ts_ms"] >= open_msc - 60000) & (df_sym["ts_ms"] <= close_msc + 60000)]
        else:
            bars = None

        if bars is not None and not bars.empty:
            highest = float(bars["high"].max())
            lowest = float(bars["low"].min())
        else:
            highest = max(entry_p, exit_p)
            lowest = min(entry_p, exit_p)

        if side == "buy":
            mfe_pts = max(0.0, highest - entry_p)
            mae_pts = max(0.0, entry_p - lowest)
        else:
            mfe_pts = max(0.0, entry_p - lowest)
            mae_pts = max(0.0, highest - entry_p)

        sym_u = sym.upper()
        if "BTC" in sym_u:
            min_sl_dist = 50.0
        elif "XAU" in sym_u or "GOLD" in sym_u:
            min_sl_dist = 1.0
        elif "JPY" in sym_u:
            min_sl_dist = 0.050
        elif any(c in sym_u for c in ("EUR", "GBP", "AUD", "USD")):
            min_sl_dist = 0.00030
        else:
            min_sl_dist = 0.1
        if sl_dist >= min_sl_dist:
            mfe_r = round(mfe_pts / sl_dist, 2)
            mae_r = round(mae_pts / sl_dist, 2)
        else:
            mfe_r = None
            mae_r = None

        t["mfe_pts"] = round(mfe_pts, 2)
        t["mae_pts"] = round(mae_pts, 2)
        t["mfe_r"] = mfe_r
        t["mae_r"] = mae_r

        event_flags = []
        if open_dt_val or close_dt_val:
            for ev in macro_events:
                s_ev, e_ev = ev["start_dt"], ev["end_dt"]
                if (open_dt_val and s_ev <= open_dt_val <= e_ev) or (close_dt_val and s_ev <= close_dt_val <= e_ev):
                    event_flags.append(ev["label"])
        t["event_flags"] = event_flags

    for ev in macro_events:
        ev.pop("start_dt", None)
        ev.pop("end_dt", None)

    return today_trades, macro_events


def collect_daily_report_data(
    store: PaperStore,
    target_date: Optional[date] = None,
    settings: Optional[Settings] = None,
) -> DailyReportData:
    """Thu thập toàn bộ dữ liệu giao dịch trong ngày từ PaperStore."""
    if target_date is None:
        target_date = datetime.now(timezone.utc).astimezone(HCM).date()
    target_date_str = target_date.isoformat()

    if settings is None:
        try:
            settings = get_settings()
        except Exception:
            settings = None

    account = store.get_account()
    trades = store.get_history(limit=500)
    open_pos = store.get_open_positions()

    today_trades = []
    today_raw_trades = []
    total_pnl = Decimal("0")
    win_count = 0
    loss_count = 0
    by_symbol: dict[str, dict[str, Any]] = {}

    for trade in trades:
        closed_dt = datetime.fromtimestamp(
            trade.closed_at_msc / 1000, timezone.utc
        ).astimezone(HCM)
        if closed_dt.date() == target_date:
            today_raw_trades.append(trade)
            open_dt = datetime.fromtimestamp(
                trade.position.opened_at_msc / 1000, timezone.utc
            ).astimezone(HCM)
            pnl = trade.realized_pnl
            total_pnl += pnl
            if pnl > 0:
                win_count += 1
            elif pnl < 0:
                loss_count += 1

            sym = trade.position.symbol
            if sym not in by_symbol:
                by_symbol[sym] = {"pnl": Decimal("0"), "wins": 0, "losses": 0}
            by_symbol[sym]["pnl"] += pnl
            if pnl > 0:
                by_symbol[sym]["wins"] += 1
            elif pnl < 0:
                by_symbol[sym]["losses"] += 1

            duration_min = round(
                (closed_dt - open_dt).total_seconds() / 60, 1
            )
            sl_dist = abs(trade.position.entry_price - trade.position.stop_loss)
            tp_dist = abs(trade.position.entry_price - trade.position.take_profit)
            rr = round(float(tp_dist / sl_dist), 2) if sl_dist > 0 else 1.0
            raw_reason = trade.reason.value if hasattr(trade.reason, 'value') else str(trade.reason)
            from .smc_risk import classify_close_outcome

            outcome = classify_close_outcome(
                raw_reason,
                pnl,
                side=trade.position.side,
                entry_price=trade.position.entry_price,
                stop_loss=trade.position.stop_loss,
            )

            today_trades.append(
                {
                    "open_time": open_dt.strftime("%H:%M:%S"),
                    "close_time": closed_dt.strftime("%H:%M:%S"),
                    "duration_min": duration_min,
                    "symbol": sym,
                    "side": trade.position.side.upper() if hasattr(trade.position.side, 'upper') else str(trade.position.side).upper(),
                    "reason": raw_reason,
                    "outcome": outcome,
                    "volume": str(trade.position.volume),
                    "entry_price": str(trade.position.entry_price),
                    "exit_price": str(trade.exit_price),
                    "stop_loss": str(trade.position.stop_loss),
                    "take_profit": str(trade.position.take_profit),
                    "realized_pnl": float(pnl),
                    "rr": rr,
                }
            )

    # Sort theo thời gian đóng lệnh
    if today_trades and today_raw_trades:
        combined = sorted(
            zip(today_trades, today_raw_trades),
            key=lambda pair: pair[0]["close_time"],
        )
        today_trades = [c[0] for c in combined]
        today_raw_trades = [c[1] for c in combined]

    total_closed = win_count + loss_count
    winrate = round((win_count / total_closed * 100), 1) if total_closed > 0 else 0.0

    formatted_by_symbol = {
        sym: {
            "pnl": float(stat["pnl"]),
            "wins": stat["wins"],
            "losses": stat["losses"],
        }
        for sym, stat in by_symbol.items()
    }

    # Lấy thông số đang cấu hình của các symbol
    symbol_configs: dict[str, dict[str, Any]] = {}
    for sym in ALL_ACTIVE_SYMBOLS:
        try:
            state = store.get_auto_state(sym)
            default_setup = "15min" if any(c in sym.upper() for c in ("EUR", "JPY")) else "9min"
            symbol_configs[sym] = {
                "enabled": state.enabled,
                "trigger_tf": getattr(state, "trigger_tf", "3min"),
                "setup_tf": getattr(state, "setup_tf", default_setup),
                "macro_tf": getattr(state, "macro_tf", "1h"),
                "displacement_mult": getattr(state, "displacement_mult", 0.5),
                "buffer_atr_mult": getattr(state, "buffer_atr_mult", 0.8),
                "swing_left": getattr(state, "swing_left", 2),
                "max_penetration_atr": getattr(state, "max_penetration_atr", 1.0),
                "min_wick_body_ratio": getattr(state, "min_wick_body_ratio", 1.2),
                "eqh_tolerance_atr": getattr(state, "eqh_tolerance_atr", 0.12),
            }
        except Exception:
            pass

    # Thu thập vị thế đang mở
    open_positions_data = []
    for pos in open_pos:
        pos_open_dt = datetime.fromtimestamp(
            pos.opened_at_msc / 1000, timezone.utc
        ).astimezone(HCM)
        open_positions_data.append(
            {
                "symbol": pos.symbol,
                "side": pos.side.upper() if hasattr(pos.side, 'upper') else str(pos.side).upper(),
                "volume": str(pos.volume),
                "open_time": pos_open_dt.strftime("%H:%M:%S"),
                "entry_price": str(pos.entry_price),
                "stop_loss": str(pos.stop_loss),
                "take_profit": str(pos.take_profit),
            }
        )

    # Tính toán các chỉ số bổ trợ chuyên sâu (MFE/MAE, Session, Volatility & Events)
    today_trades, macro_events = _compute_trade_quality_and_events(
        today_trades=today_trades,
        raw_trades=today_raw_trades,
        settings=settings,
        target_date=target_date,
    )
    session_breakdown = _compute_session_breakdown(today_trades)
    volatility_stats = _compute_volatility_and_displacement(
        settings=settings,
        target_date=target_date,
        symbol_configs=symbol_configs,
    )

    return DailyReportData(
        report_date=target_date_str,
        balance=Decimal(str(account.balance)),
        total_pnl=total_pnl,
        win_count=win_count,
        loss_count=loss_count,
        winrate=winrate,
        by_symbol=formatted_by_symbol,
        closed_trades=today_trades,
        open_positions=open_positions_data,
        symbol_configs=symbol_configs,
        session_breakdown=session_breakdown,
        volatility_stats=volatility_stats,
        macro_events=macro_events,
    )


def format_daily_telegram_report(data: DailyReportData) -> str:
    """Định dạng báo cáo cuối ngày thành văn bản HTML đẹp cho Telegram."""
    pnl_sign = "+" if data.total_pnl >= 0 else ""
    pnl_emoji = "🟢" if data.total_pnl >= 0 else "🔴"

    lines = [
        f"📊 <b>BÁO CÁO GIAO DỊCH CUỐI NGÀY ({data.report_date})</b>",
        "─────────────────────────",
        f"💰 <b>Số dư tài khoản:</b> <code>${data.balance:.2f}</code>",
        f"{pnl_emoji} <b>PnL hôm nay:</b> <b>{pnl_sign}{data.total_pnl:.2f} USD</b>",
        f"🎯 <b>Hiệu suất:</b> <b>{data.win_count}W - {data.loss_count}L</b> (Winrate: <b>{data.winrate}%</b>)",
    ]

    if data.by_symbol:
        lines.append("\n📈 <b>Phân bổ theo cặp giao dịch:</b>")
        for sym, stat in data.by_symbol.items():
            sym_pnl_sign = "+" if stat["pnl"] >= 0 else ""
            total_sym = stat["wins"] + stat["losses"]
            sym_wr = round(stat["wins"] / total_sym * 100, 1) if total_sym > 0 else 0.0
            lines.append(
                f"• <b>{sym}</b>: {sym_pnl_sign}{stat['pnl']:.2f}$ | {stat['wins']}W - {stat['losses']}L (WR: {sym_wr}%)"
            )

    if data.session_breakdown:
        lines.append("\n🕒 <b>Hiệu suất theo phiên:</b>")
        for s_stat in data.session_breakdown.values():
            tot = s_stat["wins"] + s_stat["losses"]
            if tot > 0:
                s_sign = "+" if s_stat["pnl"] >= 0 else ""
                lines.append(
                    f"• {s_stat['name']}: <b>{s_sign}{s_stat['pnl']:.2f}$</b> ({s_stat['wins']}W - {s_stat['losses']}L)"
                )

    if data.closed_trades:
        lines.append(f"\n📋 <b>Nhật ký lệnh đã đóng ({len(data.closed_trades)} lệnh):</b>")
        outcome_map = {
            "take_profit": ("✅", "TP"),
            "trailing_profit": ("🛡️", "Trailing SL"),
            "break_even": ("⚖️", "BE"),
            "manual": ("✋", "Manual"),
            "stop_loss": ("❌", "SL"),
        }
        for idx, t in enumerate(data.closed_trades, 1):
            out_key = t.get("outcome") or t["reason"]
            res_emoji, res_text = outcome_map.get(out_key, ("❌", "SL"))
            pnl_val = t["realized_pnl"]
            if out_key == "manual" and pnl_val > 0:
                res_emoji = "🟢"
            sign = "+" if pnl_val >= 0 else ""
            lines.append(
                f"{idx}. {res_emoji} [<code>{t['open_time']} ➔ {t['close_time']}</code>] "
                f"<b>{t['symbol']} {t['side']}</b>: {res_text} "
                f"({sign}{pnl_val:.2f}$ | R:R 1:{t['rr']})"
            )
    else:
        lines.append("\n📋 <i>Hôm nay không có lệnh nào được đóng.</i>")

    if data.open_positions:
        lines.append(f"\n⏳ <b>Vị thế đang treo qua đêm ({len(data.open_positions)} vị thế):</b>")
        for p in data.open_positions:
            lines.append(
                f"• <b>{p['symbol']} {p['side']}</b> vol {p['volume']} @ {p['entry_price']} | SL: {p['stop_loss']} | TP: {p['take_profit']}"
            )

    # Đánh giá nhanh & Gợi ý AI
    lines.append("\n💡 <b>Đánh giá & Khuyến nghị tự động:</b>")
    if data.winrate < 40 and data.loss_count >= 3:
        lines.append("• <i>Cảnh báo:</i> Tỷ lệ SL cao (>60%). Xem xét kiểm tra khung Macro để tránh đánh ngược xu hướng phiên Mỹ.")
        lines.append("• <i>Gợi ý:</i> Đưa Macro TF về 1h và nâng Displacement lên 0.6x - 0.7x để lọc nến giật.")
    elif data.winrate >= 50:
        lines.append("• <i>Tích cực:</i> Tỷ lệ Winrate tốt (>50%). Cơ chế R:R 1:1.3 - 1:2.0 đang phát huy hiệu quả.")
    else:
        lines.append("• Duy trì kỷ luật quản lý vốn và theo dõi phản ứng giá tại các vùng FVG.")

    lines.append("─────────────────────────")
    lines.append("🤖 <i>Hệ thống tự động tổng hợp lúc 04:00 (GMT+7)</i>")
    return "\n".join(lines)


def save_daily_report_file(
    data: DailyReportData,
    summary_text: str,
    ai_review: Optional[str] = None,
    ai_model: Optional[str] = None,
    reports_dir: Optional[Path] = None,
) -> Path:
    """Lưu toàn bộ nội dung báo cáo ngày (thống kê + bài phân tích AI) vào thư mục reports."""
    from pathlib import Path
    target_dir = reports_dir or (Path(__file__).resolve().parent.parent / "reports")
    target_dir.mkdir(parents=True, exist_ok=True)
    file_path = target_dir / f"daily_report_{data.report_date}.txt"

    content_lines = [
        "=" * 60,
        f"BÁO CÁO GIAO DỊCH CUỐI NGÀY: {data.report_date}",
        "=" * 60,
        "",
        "[1] TỔNG QUAN HIỆU SUẤT",
        f"- Số dư tài khoản: ${data.balance:.2f}",
        f"- PnL hôm nay: {data.total_pnl:+.2f} USD",
        f"- Kết quả: {data.win_count} Thắng (TP) - {data.loss_count} Thua (SL)",
        f"- Tỷ lệ thắng (Winrate): {data.winrate}%",
        "",
        "[2] PHÂN BỔ THEO CẶP GIAO DỊCH",
    ]
    for sym, stat in data.by_symbol.items():
        total = stat["wins"] + stat["losses"]
        wr = round(stat["wins"] / total * 100, 1) if total > 0 else 0.0
        content_lines.append(
            f"• {sym}: PnL {stat['pnl']:+.2f} USD | {stat['wins']}W - {stat['losses']}L (Winrate: {wr}%)"
        )

    content_lines.extend([
        "",
        f"[3] NHẬT KÝ LỆNH ĐÃ ĐÓNG ({len(data.closed_trades)} lệnh)",
    ])
    if data.closed_trades:
        txt_outcome_map = {
            "take_profit": "TP",
            "trailing_profit": "Trailing SL",
            "break_even": "Hòa vốn (BE)",
            "manual": "Thủ công",
            "stop_loss": "SL",
        }
        for idx, t in enumerate(data.closed_trades, 1):
            out_key = t.get("outcome") or t["reason"]
            res_text = txt_outcome_map.get(out_key, "SL")
            content_lines.append(
                f"{idx}. [{t['open_time']} -> {t['close_time']} ({t['duration_min']}m)] "
                f"{t['symbol']} {t['side']} | {res_text} ({t['realized_pnl']:+.2f} USD) | "
                f"Entry: {t['entry_price']} | Exit: {t['exit_price']} | SL: {t['stop_loss']} | TP: {t['take_profit']} | R:R 1:{t['rr']}"
            )
    else:
        content_lines.append("Không có lệnh nào được đóng trong ngày.")

    content_lines.extend([
        "",
        f"[4] VỊ THẾ ĐANG TREO QUA ĐÊM ({len(data.open_positions)} vị thế)",
    ])
    if data.open_positions:
        for p in data.open_positions:
            content_lines.append(
                f"• {p['symbol']} {p['side']} vol {p['volume']} @ {p['entry_price']} | SL: {p['stop_loss']} | TP: {p['take_profit']}"
            )
    else:
        content_lines.append("Không có vị thế nào đang mở.")

    content_lines.extend([
        "",
        "[5] CẤU HÌNH THAM SỐ SMC HIỆN TẠI",
    ])
    for sym, cfg in data.symbol_configs.items():
        content_lines.append(
            f"• {sym}: Trigger={cfg.get('trigger_tf')} | Setup={cfg.get('setup_tf')} | Macro={cfg.get('macro_tf')} | "
            f"Displacement={cfg.get('displacement_mult')} | SL_Buffer={cfg.get('buffer_atr_mult')} | Swing_Left={cfg.get('swing_left')} | "
            f"MaxPen={cfg.get('max_penetration_atr', 1.0)} | MinWick={cfg.get('min_wick_body_ratio', 1.2)} | EqhTol={cfg.get('eqh_tolerance_atr', 0.12)} | Enabled={cfg.get('enabled')}"
        )

    # [6] THỐNG KÊ BIẾN ĐỘNG & TỶ LỆ QUA CỬA CỦA DISPLACEMENT
    content_lines.extend([
        "",
        "[6] THỐNG KÊ BIẾN ĐỘNG & TỶ LỆ QUA CỬA CỦA DISPLACEMENT (MARKET VOLATILITY)",
    ])
    if data.volatility_stats:
        for sym, v in data.volatility_stats.items():
            content_lines.append(f"• {sym} (Trigger: {v.get('trigger_tf')} | Setup: {v.get('setup_tf')}):")
            t_avg = v.get("trigger_avg_atr")
            t_cur = v.get("trigger_cur_atr")
            s_avg = v.get("setup_avg_atr")
            s_cur = v.get("setup_cur_atr")
            bars = v.get("bars_count", 0)
            content_lines.append(
                f"  - ATR(14): Trigger TF = {t_avg} (hiện tại: {t_cur}) | Setup TF = {s_avg} (hiện tại: {s_cur})"
            )
            d_dist = v.get("displacement_distribution", {})
            if d_dist and bars > 0:
                dist_str = " | ".join(
                    f"{k}: {item['pct']}% ({item['count']}/{bars} nến)"
                    for k, item in d_dist.items()
                )
                content_lines.append(f"  - Phân phối nến xung lực (Body / ATR): {dist_str}")
    else:
        content_lines.append("Không có dữ liệu biến động.")

    # [7] ĐÁNH GIÁ CHẤT LƯỢNG LỆNH (MFE / MAE) & PHÂN BỔ THEO PHIÊN
    content_lines.extend([
        "",
        "[7] ĐÁNH GIÁ CHẤT LƯỢNG LỆNH (MFE / MAE) & PHÂN BỔ THEO PHIÊN",
    ])
    if data.session_breakdown:
        content_lines.append("• Phân bổ theo phiên giao dịch:")
        for s_key, s_stat in data.session_breakdown.items():
            tot = s_stat["wins"] + s_stat["losses"]
            sign = "+" if s_stat["pnl"] >= 0 else ""
            content_lines.append(
                f"  - {s_stat['name']}: {tot} lệnh ({s_stat['wins']}W - {s_stat['losses']}L | WR: {s_stat['winrate']}%) | PnL: {sign}{s_stat['pnl']:.2f} USD"
            )

    if data.closed_trades:
        content_lines.append("• Thống kê MFE (đỉnh lãi đạt được) & MAE (độ dạt lỗ) từng lệnh:")
        for idx, t in enumerate(data.closed_trades, 1):
            r_info = ""
            if t.get("mfe_r") is not None:
                r_info = f" (+{t['mfe_r']}R)"
            mae_r_info = ""
            if t.get("mae_r") is not None:
                mae_r_info = f" (-{t['mae_r']}R)"

            ev_warn = ""
            if t.get("event_flags"):
                ev_warn = f" ⚠️ [Trùng tin: {'; '.join(t['event_flags'])}]"

            res_tag = "TP" if t["reason"] == "take_profit" else "SL"
            content_lines.append(
                f"  {idx}. [{t['symbol']} {t['side']} {res_tag}] MFE: +{t.get('mfe_pts', 0)} pts{r_info} | MAE: -{t.get('mae_pts', 0)} pts{mae_r_info}{ev_warn}"
            )

    # [8] SỰ KIỆN KINH TẾ TRỌNG YẾU (MACRO & EVENT RISK)
    content_lines.extend([
        "",
        "[8] SỰ KIỆN KINH TẾ TRỌNG YẾU (MACRO & EVENT RISK)",
    ])
    if data.macro_events:
        today_evs = [e for e in data.macro_events if e.get("is_today")]
        tomorrow_evs = [e for e in data.macro_events if not e.get("is_today")]
        if today_evs:
            content_lines.append("• Sự kiện kinh tế hôm nay:")
            for ev in today_evs:
                content_lines.append(f"  - [{ev['start']} - {ev['end']} GMT+7] {ev['label']}")
        if tomorrow_evs:
            content_lines.append("• Khung giờ rủi ro cao ngày mai (khuyến nghị né giao dịch):")
            for ev in tomorrow_evs:
                content_lines.append(f"  - [{ev['start']} - {ev['end']} GMT+7] {ev['label']}")
    else:
        content_lines.append("Không có sự kiện rủi ro cao nào được ghi nhận.")

    if ai_review:
        content_lines.extend([
            "",
            "=" * 60,
            f"PHÂN TÍCH CHUYÊN SÂU & KẾ HOẠCH GIAO DỊCH ({ai_model or 'ANTIGRAVITY'})",
            "=" * 60,
            ai_review,
            "",
            "=" * 60,
        ])

    full_text = "\n".join(content_lines)
    file_path.write_text(full_text, encoding="utf-8")
    md_file_path = target_dir / f"daily_report_{data.report_date}.md"
    md_file_path.write_text(full_text, encoding="utf-8")
    logger.info("Đã lưu báo cáo ngày đầy đủ tại: %s và %s", file_path, md_file_path)
    return file_path


def dispatch_daily_report(
    settings: Settings,
    store: PaperStore,
    target_date: Optional[date] = None,
    send_telegram: bool = False,
) -> tuple[str, Path]:
    """Tổng hợp số liệu giao dịch trong ngày và lưu báo cáo vào thư mục reports/.
    Mặc định chỉ xuất file cho Antigravity phân tích, KHÔNG gửi vào Telegram."""
    data = collect_daily_report_data(store, target_date, settings=settings)
    message = format_daily_telegram_report(data)

    # Lưu báo cáo số liệu vào C:\Users\trung\Desktop\tradingAuto\reports
    saved_file = save_daily_report_file(data, message)

    # Tùy chọn gửi tóm tắt qua Telegram nếu bật send_telegram=True
    if send_telegram:
        dispatch_telegram_notify(settings, message, parse_mode="HTML")

        btc_chat_id = get_chat_id_for_symbol(settings, "BTCUSDc")
        default_chat_id = getattr(settings, "telegram_chat_id", None)
        if btc_chat_id and str(btc_chat_id) != str(default_chat_id):
            btc_tok = get_bot_token_for_symbol(settings, "BTCUSDc")
            dispatch_telegram_notify(
                settings, message, parse_mode="HTML", chat_id=btc_chat_id, token=btc_tok
            )

        xau_chat_id = get_chat_id_for_symbol(settings, "XAUUSDc")
        if xau_chat_id and str(xau_chat_id) != str(default_chat_id) and str(xau_chat_id) != str(btc_chat_id):
            xau_tok = get_bot_token_for_symbol(settings, "XAUUSDc")
            dispatch_telegram_notify(
                settings, message, parse_mode="HTML", chat_id=xau_chat_id, token=xau_tok
            )

    logger.info(
        "Báo cáo ngày %s hoàn tất: đã lưu file tại %s (gửi Tele: %s).",
        data.report_date, saved_file, send_telegram,
    )
    return message, saved_file

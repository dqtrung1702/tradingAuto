"""Module tổng hợp và xuất báo cáo giao dịch cuối ngày cho RadarTrading."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from decimal import Decimal
from typing import Any, Optional
from zoneinfo import ZoneInfo

from .config import Settings
from .paper_store import PaperStore
from .notifier import (
    dispatch_telegram_notify,
    get_bot_token_for_symbol,
    get_chat_id_for_symbol,
)

logger = logging.getLogger(__name__)
HCM = ZoneInfo("Asia/Ho_Chi_Minh")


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


def collect_daily_report_data(
    store: PaperStore,
    target_date: Optional[date] = None,
) -> DailyReportData:
    """Thu thập toàn bộ dữ liệu giao dịch trong ngày từ PaperStore."""
    if target_date is None:
        target_date = datetime.now(timezone.utc).astimezone(HCM).date()
    target_date_str = target_date.isoformat()

    account = store.get_account()
    trades = store.get_history(limit=500)
    open_pos = store.get_open_positions()

    today_trades = []
    total_pnl = Decimal("0")
    win_count = 0
    loss_count = 0
    by_symbol: dict[str, dict[str, Any]] = {}

    for trade in trades:
        closed_dt = datetime.fromtimestamp(
            trade.closed_at_msc / 1000, timezone.utc
        ).astimezone(HCM)
        if closed_dt.date() == target_date:
            open_dt = datetime.fromtimestamp(
                trade.position.opened_at_msc / 1000, timezone.utc
            ).astimezone(HCM)
            pnl = trade.realized_pnl
            total_pnl += pnl
            if pnl > 0:
                win_count += 1
            else:
                loss_count += 1

            sym = trade.position.symbol
            if sym not in by_symbol:
                by_symbol[sym] = {"pnl": Decimal("0"), "wins": 0, "losses": 0}
            by_symbol[sym]["pnl"] += pnl
            if pnl > 0:
                by_symbol[sym]["wins"] += 1
            else:
                by_symbol[sym]["losses"] += 1

            duration_min = round(
                (closed_dt - open_dt).total_seconds() / 60, 1
            )
            sl_dist = abs(trade.position.entry_price - trade.position.stop_loss)
            tp_dist = abs(trade.position.entry_price - trade.position.take_profit)
            rr = round(float(tp_dist / sl_dist), 2) if sl_dist > 0 else 1.0

            today_trades.append(
                {
                    "open_time": open_dt.strftime("%H:%M:%S"),
                    "close_time": closed_dt.strftime("%H:%M:%S"),
                    "duration_min": duration_min,
                    "symbol": sym,
                    "side": trade.position.side.upper(),
                    "reason": trade.reason,
                    "volume": str(trade.position.volume),
                    "entry_price": str(trade.position.entry_price),
                    "exit_price": str(trade.exit_price),
                    "stop_loss": str(trade.position.stop_loss),
                    "take_profit": str(trade.position.take_profit),
                    "realized_pnl": float(pnl),
                    "rr": rr,
                }
            )

    today_trades.sort(key=lambda t: t["close_time"])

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
    for sym in ("BTCUSDc", "XAUUSDc"):
        try:
            state = store.get_auto_state(sym)
            symbol_configs[sym] = {
                "enabled": state.enabled,
                "trigger_tf": getattr(state, "trigger_tf", "3min"),
                "setup_tf": getattr(state, "setup_tf", "9min"),
                "macro_tf": getattr(state, "macro_tf", "1h"),
                "displacement_mult": getattr(state, "displacement_mult", 0.5),
                "buffer_atr_mult": getattr(state, "buffer_atr_mult", 0.8),
                "swing_left": getattr(state, "swing_left", 2),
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
                "side": pos.side.upper(),
                "volume": str(pos.volume),
                "open_time": pos_open_dt.strftime("%H:%M:%S"),
                "entry_price": str(pos.entry_price),
                "stop_loss": str(pos.stop_loss),
                "take_profit": str(pos.take_profit),
            }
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

    if data.closed_trades:
        lines.append(f"\n📋 <b>Nhật ký lệnh đã đóng ({len(data.closed_trades)} lệnh):</b>")
        for idx, t in enumerate(data.closed_trades, 1):
            res_emoji = "✅" if t["reason"] == "take_profit" else "❌"
            res_text = "TP" if t["reason"] == "take_profit" else "SL"
            pnl_val = t["realized_pnl"]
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
    lines.append("🤖 <i>Hệ thống tự động tổng hợp lúc 22:00 (GMT+7)</i>")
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
        for idx, t in enumerate(data.closed_trades, 1):
            res_text = "TP" if t["reason"] == "take_profit" else "SL"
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
            f"Displacement={cfg.get('displacement_mult')} | SL_Buffer={cfg.get('buffer_atr_mult')} | Swing_Left={cfg.get('swing_left')} | Enabled={cfg.get('enabled')}"
        )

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
    data = collect_daily_report_data(store, target_date)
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

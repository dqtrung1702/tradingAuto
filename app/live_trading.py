from __future__ import annotations

from decimal import Decimal
import logging
import threading
import time
from typing import Any, Literal

try:
    import MetaTrader5 as mt5
except Exception:  # pragma: no cover
    mt5 = None

from .config import Settings
from .market_data import MT5MarketDataService
from .notifier import (
    notify_break_even_triggered,
    notify_position_closed,
    notify_position_opened,
)
from .paper_api import (
    PaperTradingService,
    PositionAlreadyClosedError,
    PositionNotFoundError,
)
from .paper_store import PaperStore
from .paper_trading import (
    PaperAccountSummary,
    PaperPosition,
    PaperTrade,
    PaperTradingError,
    Quote,
    Side,
    SymbolSpec,
)
from .smc_risk import (
    check_break_even_trigger,
    daily_loss_reached,
    get_current_session_checkpoint,
    size_volume_for_risk,
)

logger = logging.getLogger(__name__)


def _snap_price(value: Decimal, spec: SymbolSpec) -> Decimal:
    steps = (value / spec.tick_size).quantize(Decimal("1"))
    return (steps * spec.tick_size).quantize(spec.tick_size)


class LiveMT5TradingService(PaperTradingService):
    """Dịch vụ thực thi và quản lý giao dịch THẬT trên MetaTrader 5 (Live Trading).

    Kế thừa PaperTradingService để tương thích 100% với Web UI, đồng thời gửi lệnh thật
    vào sàn qua MT5 API và thiết lập SL/TP trực tiếp trên máy chủ broker (Exness).
    """

    def __init__(
        self,
        market_data: MT5MarketDataService,
        settings: Settings,
        store: PaperStore,
    ) -> None:
        super().__init__(store, market_data)
        self.settings = settings
        self.magic: int = getattr(settings, "live_magic_number", 888999)
        self.bypass_daily_loss: bool = False
        self._lock = threading.RLock()
        self._tracked_positions: dict[int, dict[str, Any]] = {}
        self._initialized = False

    def _account_currency(self) -> str:
        if mt5 is not None:
            account = mt5.account_info()
            if account is not None:
                return str(getattr(account, "currency", "USD") or "USD").strip().upper()
        return "USD"

    def _convert_deal_profit_to_usd(self, profit: Decimal | float | int) -> Decimal:
        val = Decimal(str(profit))
        if self._account_currency() in ("USC", "CENT", "CENTS", "EUC"):
            return val / Decimal("100")
        return val

    def initialize(self) -> None:
        with self._lock:
            if self._initialized:
                return
            if mt5 is None:
                raise RuntimeError("MetaTrader5 library chưa được cài đặt để chạy Live Trading.")
            account = mt5.account_info()
            if account is None:
                kwargs = {}
                if getattr(self.settings, "mt5_login", None):
                    kwargs["login"] = self.settings.mt5_login
                if getattr(self.settings, "mt5_password", None):
                    kwargs["password"] = self.settings.mt5_password
                if getattr(self.settings, "mt5_server", None):
                    kwargs["server"] = self.settings.mt5_server
                if getattr(self.settings, "mt5_terminal_path", None):
                    kwargs["path"] = self.settings.mt5_terminal_path
                mt5.initialize(**kwargs)
                account = mt5.account_info()
            if account is None:
                code, msg = mt5.last_error() if hasattr(mt5, "last_error") else (-1, "Unknown")
                raise RuntimeError(
                    f"Chưa đăng nhập MT5 terminal hoặc terminal chưa được kết nối broker (mã {code}: {msg})."
                )

            logger.info(
                "🚀 [LIVE MT5] Dịch vụ Live Trading đã sẵn sàng! TK: #%s (%s), Equity: %s, Đòn bẩy: 1:%s, Magic: %s",
                account.login,
                account.company,
                account.equity,
                account.leverage,
                self.magic,
            )

            # Khôi phục các vị thế đang chạy trên MT5 với Magic Number của bot
            try:
                self.sync_positions_with_mt5()
                logger.info("🛡️ [LIVE MT5] Đã phục hồi %s vị thế đang mở từ MT5.", len(self._tracked_positions))
            except Exception as rec_err:
                logger.warning("Không thể đọc danh sách vị thế MT5 hiện tại: %s", rec_err)

            self._initialized = True

    def sync_positions_with_mt5(self) -> None:
        """Đồng bộ hai chiều trạng thái vị thế giữa SQLite DB và MT5 terminal.
        - Khôi phục vị thế mới mở trên MT5 vào SQLite nếu chưa có.
        - Phát hiện và đóng ngay các vị thế trong SQLite mà MT5 đã đóng (do SL/TP hoặc đóng thủ công ngoài sàn/app).
        """
        if mt5 is None:
            return
        with self._lock:
            try:
                open_deals = mt5.positions_get()
                if open_deals is None:
                    open_deals = ()

                live_tickets: dict[int, Any] = {}
                for p in open_deals:
                    p_magic = getattr(p, "magic", None)
                    if p_magic is not None and p_magic != self.magic:
                        continue
                    ticket = int(p.ticket)
                    live_tickets[ticket] = p
                    side: Side = "buy" if p.type == getattr(mt5, "ORDER_TYPE_BUY", 0) else "sell"
                    pos_obj = PaperPosition(
                        position_id=str(ticket),
                        symbol=p.symbol,
                        side=side,
                        volume=Decimal(str(p.volume)),
                        entry_price=Decimal(str(p.price_open)),
                        stop_loss=Decimal(str(p.sl)),
                        take_profit=Decimal(str(p.tp)),
                        opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else int(time.time() * 1000),
                        margin_used=Decimal("0"),
                    )
                    if ticket not in self._tracked_positions:
                        self._tracked_positions[ticket] = {
                            "position": pos_obj,
                            "be_done": False,
                        }
                    else:
                        self._tracked_positions[ticket]["position"] = pos_obj

                    try:
                        existing_ids = {item.position_id for item in self.store.get_open_positions()}
                        if str(ticket) not in existing_ids:
                            self.store.open_position(pos_obj, origin="auto_smc")
                    except Exception:
                        pass

                # Đồng bộ đóng các vị thế trong SQLite mà MT5 không còn mở
                open_in_store = self.store.get_open_positions()
                for pos in open_in_store:
                    ticket_id = int(pos.position_id) if pos.position_id.isdigit() else None
                    if ticket_id is not None and ticket_id not in live_tickets:
                        deals = mt5.history_deals_get(position=ticket_id)
                        exit_price = pos.entry_price
                        realized_pnl = Decimal("0")
                        reason = "manual"
                        closed_at_msc = int(time.time() * 1000)
                        if deals and len(deals) >= 2:
                            close_deal = deals[-1]
                            exit_price = Decimal(str(close_deal.price))
                            realized_pnl = self._convert_deal_profit_to_usd(close_deal.profit)
                            closed_at_msc = (
                                int(close_deal.time_msc)
                                if hasattr(close_deal, "time_msc")
                                else int(time.time() * 1000)
                            )
                            deal_reason = getattr(close_deal, "reason", -1)
                            if deal_reason == getattr(mt5, "DEAL_REASON_SL", 4):
                                reason = "stop_loss"
                            elif deal_reason == getattr(mt5, "DEAL_REASON_TP", 5):
                                reason = "take_profit"
                            elif deal_reason in (
                                getattr(mt5, "DEAL_REASON_CLIENT", 0),
                                getattr(mt5, "DEAL_REASON_MOBILE", 1),
                                getattr(mt5, "DEAL_REASON_WEB", 2),
                            ):
                                reason = "manual"
                            else:
                                if pos.side == "buy":
                                    if exit_price >= pos.take_profit:
                                        reason = "take_profit"
                                    elif exit_price <= pos.stop_loss:
                                        reason = "stop_loss"
                                else:
                                    if exit_price <= pos.take_profit:
                                        reason = "take_profit"
                                    elif exit_price >= pos.stop_loss:
                                        reason = "stop_loss"

                        trade = PaperTrade(
                            position=pos,
                            exit_price=exit_price,
                            closed_at_msc=closed_at_msc,
                            reason=reason,
                            realized_pnl=realized_pnl,
                        )
                        self._tracked_positions.pop(ticket_id, None)
                        self.store.close_position(pos.position_id, trade)
                        notify_position_closed(self.settings, trade)
                        logger.info(
                            "🛡️ [LIVE MT5] Tự động đồng bộ đóng vị thế ngoài sàn #%s trong SQLite: Exit=%s, PnL=%s USD, Lý do=%s",
                            ticket_id,
                            exit_price,
                            realized_pnl,
                            reason,
                        )
            except Exception as sync_err:
                logger.warning("Không thể đồng bộ vị thế với MT5: %s", sync_err)

    def current_equity(self, quote_override: Quote | None = None) -> Decimal:
        if mt5 is None:
            return Decimal("0")
        account = mt5.account_info()
        if account is not None:
            return Decimal(str(account.equity))
        return Decimal("0")

    def equity_at(self, timestamp_msc: int) -> Decimal:
        """Lấy mốc equity tại thời điểm boundary phiên."""
        return self.current_equity()

    def account_summary(self) -> PaperAccountSummary:
        if mt5 is not None:
            account = mt5.account_info()
            if account is not None:
                balance = Decimal(str(account.balance))
                equity = Decimal(str(account.equity))
                margin = Decimal(str(account.margin))
                free_margin = Decimal(str(account.margin_free))
                leverage = Decimal(str(getattr(account, "leverage", 100)))
                return PaperAccountSummary(
                    balance=balance,
                    equity=equity,
                    margin_used=margin,
                    margin_available=free_margin,
                    leverage=leverage,
                )
        return super().account_summary()

    def status(self) -> dict[str, Any]:
        base = super().status()
        base["trading_mode"] = "live"
        if mt5 is not None:
            account = mt5.account_info()
            if account is not None:
                base["account_login"] = account.login
                base["account_company"] = account.company
                base["account_currency"] = getattr(account, "currency", "USD")
                base["account_leverage"] = account.leverage
                base["account_equity"] = float(account.equity)
                base["account_balance"] = float(account.balance)
        return base

    def set_bypass_daily_loss(self, bypass: bool, reset_capital: bool = True) -> None:
        with self._lock:
            self.bypass_daily_loss = bool(bypass)

    def _get_filling_mode(self, symbol: str) -> int:
        if mt5 is None:
            return 1
        info = mt5.symbol_info(symbol)
        if info is None:
            return getattr(mt5, "ORDER_FILLING_IOC", 1)
        modes = getattr(info, "filling_mode", 0)
        if modes & 2:  # ORDER_FILLING_IOC
            return getattr(mt5, "ORDER_FILLING_IOC", 1)
        elif modes & 1:  # ORDER_FILLING_FOK
            return getattr(mt5, "ORDER_FILLING_FOK", 0)
        elif modes & 4:  # ORDER_FILLING_RETURN
            return getattr(mt5, "ORDER_FILLING_RETURN", 2)
        return getattr(mt5, "ORDER_FILLING_IOC", 1)

    def open_position_with_risk(
        self,
        symbol: str,
        side: Side,
        stop_loss: Decimal,
        take_profit: Decimal,
        origin: Literal["manual", "auto_smc"] = "auto_smc",
    ) -> PaperPosition:
        with self._lock:
            self.initialize()
            spec = self._get_supported_spec(symbol)
            quote = self.market_data.get_latest_quote(symbol)
            if quote is None:
                raise PaperTradingError(f"Không có báo giá cho symbol {symbol}.")

            snapped_sl = _snap_price(stop_loss, spec)
            snapped_tp = _snap_price(take_profit, spec)
            price = quote.ask if side == "buy" else quote.bid
            entry = _snap_price(price, spec)

            equity = self.current_equity()
            acc_currency = self._account_currency()

            # Với tài khoản Cent (USC/EUC), số dư equity tính bằng cents (1 USD = 100 USC).
            # Cần quy đổi equity sang USD để tính volume chuẩn xác, tránh bị phóng đại 100 lần.
            risk_equity = equity
            if acc_currency in ("USC", "CENT", "CENTS", "EUC"):
                risk_equity = equity / Decimal("100")

            profit_to_usd = Decimal("1.0")
            if hasattr(self.market_data, "_currency_to_usd"):
                profit_to_usd = self.market_data._currency_to_usd(spec.currency_profit, quote.time_msc)

            volume = size_volume_for_risk(
                side=side,
                entry=entry,
                stop_loss=snapped_sl,
                equity=risk_equity,
                risk_fraction=Decimal("0.02"),
                spec=spec,
                profit_to_usd=profit_to_usd,
            )

            order_type = getattr(mt5, "ORDER_TYPE_BUY", 0) if side == "buy" else getattr(mt5, "ORDER_TYPE_SELL", 1)
            filling = self._get_filling_mode(symbol)

            request = {
                "action": getattr(mt5, "TRADE_ACTION_DEAL", 1),
                "symbol": symbol,
                "volume": float(volume),
                "type": order_type,
                "price": float(entry),
                "sl": float(snapped_sl),
                "tp": float(snapped_tp),
                "deviation": 20,
                "magic": self.magic,
                "comment": f"SMC_{origin}",
                "type_time": getattr(mt5, "ORDER_TIME_GTC", 0),
                "type_filling": filling,
            }

            logger.info(
                "🚀 [LIVE MT5] Gửi lệnh THẬT vào sàn Exness: %s %s, Lot=%s, Entry=%s, SL=%s, TP=%s",
                side.upper(),
                symbol,
                volume,
                entry,
                snapped_sl,
                snapped_tp,
            )

            result = mt5.order_send(request)
            if result is None or getattr(result, "retcode", -1) != getattr(mt5, "TRADE_RETCODE_DONE", 10009):
                retcode = getattr(result, "retcode", -1) if result else -1
                comment = getattr(result, "comment", "Unknown MT5 error") if result else "mt5.order_send trả về None"
                logger.error("❌ [LIVE MT5] Gửi lệnh thất bại: Retcode=%s, Lỗi: %s", retcode, comment)
                raise PaperTradingError(f"Gửi lệnh MT5 thất bại: {comment} (mã {retcode})")

            ticket = int(result.order)
            fill_price = Decimal(str(result.price)) if getattr(result, "price", None) else entry
            now_msc = int(time.time() * 1000)

            position = PaperPosition(
                position_id=str(ticket),
                symbol=symbol,
                side=side,
                volume=volume,
                entry_price=fill_price,
                stop_loss=snapped_sl,
                take_profit=snapped_tp,
                opened_at_msc=now_msc,
                margin_used=Decimal("0"),
            )

            # Đồng bộ vào SQLite store để hiển thị trên web & báo cáo
            try:
                self.store.open_position(position, origin=origin)
            except Exception as store_err:
                logger.warning("Không thể lưu vị thế Live vào SQLite: %s", store_err)

            self._tracked_positions[ticket] = {
                "position": position,
                "be_done": False,
            }

            logger.info("✅ [LIVE MT5] Khớp lệnh thật thành công! Ticket #%s, Giá: %s", ticket, fill_price)
            notify_position_opened(self.settings, position, origin=origin)
            return position

    def open_positions(self) -> list[dict[str, Any]]:
        self.sync_positions_with_mt5()
        return super().open_positions()

    def close_position(self, position_id: str) -> PaperTrade:
        with self._lock:
            ticket = int(position_id)
            if mt5 is None:
                raise PaperTradingError("MetaTrader5 không khả dụng.")

            positions = mt5.positions_get(ticket=ticket)
            if not positions:
                # 1. Kiểm tra xem vị thế đã đóng trên sàn MT5 (bằng điện thoại hoặc click trực tiếp MT5) chưa
                deals = mt5.history_deals_get(position=ticket)
                if deals and len(deals) >= 2:
                    close_deal = deals[-1]
                    exit_price = Decimal(str(close_deal.price))
                    realized_pnl = self._convert_deal_profit_to_usd(close_deal.profit)
                    closed_at_msc = (
                        int(close_deal.time_msc)
                        if hasattr(close_deal, "time_msc")
                        else int(time.time() * 1000)
                    )
                    reason = "manual"
                    deal_reason = getattr(close_deal, "reason", -1)
                    if deal_reason == getattr(mt5, "DEAL_REASON_SL", 4):
                        reason = "stop_loss"
                    elif deal_reason == getattr(mt5, "DEAL_REASON_TP", 5):
                        reason = "take_profit"
                    elif deal_reason in (
                        getattr(mt5, "DEAL_REASON_CLIENT", 0),
                        getattr(mt5, "DEAL_REASON_MOBILE", 1),
                        getattr(mt5, "DEAL_REASON_WEB", 2),
                    ):
                        reason = "manual"

                    open_in_db = {p.position_id: p for p in self.store.get_open_positions()}
                    pos = open_in_db.get(str(ticket))
                    if pos is None and ticket in self._tracked_positions:
                        pos = self._tracked_positions[ticket]["position"]

                    if pos is not None:
                        trade = PaperTrade(
                            position=pos,
                            exit_price=exit_price,
                            closed_at_msc=closed_at_msc,
                            reason=reason,
                            realized_pnl=realized_pnl,
                        )
                        self._tracked_positions.pop(ticket, None)
                        self.store.close_position(str(ticket), trade)
                        notify_position_closed(self.settings, trade)
                        logger.info("🛡️ [LIVE MT5] Vị thế #%s đã đóng trước đó trên MT5 -> Đã đồng bộ đóng thành công!", ticket)
                        return trade

                closed = self.store.get_history()
                for c in closed:
                    if c.position.position_id == position_id:
                        return c

                # Nếu vị thế vẫn còn trong open_positions của SQLite nhưng không còn trên MT5
                open_in_db = {p.position_id: p for p in self.store.get_open_positions()}
                if str(ticket) in open_in_db:
                    pos = open_in_db[str(ticket)]
                    trade = PaperTrade(
                        position=pos,
                        exit_price=pos.entry_price,
                        closed_at_msc=int(time.time() * 1000),
                        reason="manual",
                        realized_pnl=Decimal("0"),
                    )
                    self._tracked_positions.pop(ticket, None)
                    self.store.close_position(str(ticket), trade)
                    return trade

                raise PositionNotFoundError(f"Không tìm thấy vị thế Live #{ticket}")

            p = positions[0]
            order_type = (
                getattr(mt5, "ORDER_TYPE_SELL", 1)
                if p.type == getattr(mt5, "ORDER_TYPE_BUY", 0)
                else getattr(mt5, "ORDER_TYPE_BUY", 0)
            )
            quote = self.market_data.get_latest_quote(p.symbol)
            price = quote.bid if order_type == getattr(mt5, "ORDER_TYPE_SELL", 1) else quote.ask

            req = {
                "action": getattr(mt5, "TRADE_ACTION_DEAL", 1),
                "position": ticket,
                "symbol": p.symbol,
                "volume": float(p.volume),
                "type": order_type,
                "price": float(price),
                "deviation": 20,
                "magic": self.magic,
                "comment": "Manual Close Live",
                "type_time": getattr(mt5, "ORDER_TIME_GTC", 0),
                "type_filling": self._get_filling_mode(p.symbol),
            }

            res = mt5.order_send(req)
            if res is None or getattr(res, "retcode", -1) != getattr(mt5, "TRADE_RETCODE_DONE", 10009):
                err = getattr(res, "comment", "Lỗi gửi lệnh đóng MT5") if res else "order_send trả về None"
                raise PaperTradingError(f"Không thể đóng vị thế #{ticket} trên MT5: {err}")

            now_msc = int(time.time() * 1000)
            exit_price = Decimal(str(res.price)) if getattr(res, "price", None) else price
            deals = mt5.history_deals_get(position=ticket)
            realized_pnl = Decimal("0")
            if deals and len(deals) >= 2:
                realized_pnl = self._convert_deal_profit_to_usd(deals[-1].profit)

            pos_obj = PaperPosition(
                position_id=str(ticket),
                symbol=p.symbol,
                side="buy" if p.type == getattr(mt5, "ORDER_TYPE_BUY", 0) else "sell",
                volume=Decimal(str(p.volume)),
                entry_price=Decimal(str(p.price_open)),
                stop_loss=Decimal(str(p.sl)),
                take_profit=Decimal(str(p.tp)),
                opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else now_msc,
                margin_used=Decimal("0"),
            )
            trade = PaperTrade(
                position=pos_obj,
                exit_price=exit_price,
                closed_at_msc=now_msc,
                reason="manual",
                realized_pnl=realized_pnl,
            )
            self._tracked_positions.pop(ticket, None)
            try:
                self.store.close_position(str(ticket), trade)
            except Exception:
                pass
            notify_position_closed(self.settings, trade)
            return trade

    def process_tick(self, quote: Quote) -> None:
        """Theo dõi vị thế Live trên MT5, quản lý Auto Break-Even và phát hiện đóng lệnh."""
        with self._lock:
            self._quotes[quote.symbol.casefold()] = quote
            if mt5 is None or not self._initialized:
                return

            live_positions = mt5.positions_get()
            if live_positions is None:
                live_positions = ()

            # Lọc chỉ các vị thế do bot quản lý (theo Magic Number)
            live_tickets = {
                p.ticket: p
                for p in live_positions
                if getattr(p, "magic", None) is None or getattr(p, "magic", None) == self.magic
            }

            # 1. Quản lý Auto Break-Even Trailing cho các lệnh đang mở
            for ticket, p in live_tickets.items():
                if p.symbol.casefold() != quote.symbol.casefold():
                    continue

                side: Side = "buy" if p.type == getattr(mt5, "ORDER_TYPE_BUY", 0) else "sell"
                entry = Decimal(str(p.price_open))
                current_sl = Decimal(str(p.sl))
                current_tp = Decimal(str(p.tp))
                current_price = quote.bid if side == "buy" else quote.ask

                # Bỏ qua nếu lệnh không có SL hợp lệ (ví dụ SL = 0 trên lệnh thủ công)
                if current_sl <= Decimal("0"):
                    continue

                sym_up = p.symbol.strip().upper()
                if "BTC" in sym_up:
                    be_offset = Decimal("25.0")
                elif "XAU" in sym_up or "GOLD" in sym_up:
                    be_offset = Decimal("0.60")
                elif "JPY" in sym_up:
                    be_offset = Decimal("0.025")
                elif any(c in sym_up for c in ("EUR", "GBP", "AUD", "NZD", "USD")):
                    be_offset = Decimal("0.00020")
                else:
                    spec = self._get_supported_spec(p.symbol)
                    be_offset = max(spec.tick_size * Decimal("20"), Decimal("0.00020"))

                triggered, new_sl = check_break_even_trigger(
                    side=side,
                    entry=entry,
                    stop_loss=current_sl,
                    current_price=current_price,
                    offset=be_offset,
                )

                if triggered and new_sl is not None:
                    # Sửa trực tiếp SL trên máy chủ MT5 Exness
                    req_modify = {
                        "action": getattr(mt5, "TRADE_ACTION_SLTP", 6),
                        "position": ticket,
                        "symbol": p.symbol,
                        "sl": float(new_sl),
                        "tp": float(current_tp),
                    }
                    res_mod = mt5.order_send(req_modify)
                    if res_mod and getattr(res_mod, "retcode", -1) == getattr(mt5, "TRADE_RETCODE_DONE", 10009):
                        logger.info("🛡️ [LIVE MT5] Đã dời SL về hòa vốn cho Ticket #%s: SL mới = %s", ticket, new_sl)
                        pos_obj = PaperPosition(
                            position_id=str(ticket),
                            symbol=p.symbol,
                            side=side,
                            volume=Decimal(str(p.volume)),
                            entry_price=entry,
                            stop_loss=new_sl,
                            take_profit=current_tp,
                            opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else int(time.time() * 1000),
                            margin_used=Decimal("0"),
                        )
                        notify_break_even_triggered(self.settings, pos_obj, new_sl)
                        try:
                            self.store.update_position_stop_loss(str(ticket), new_sl)
                        except Exception as sl_err:
                            logger.warning("Không thể cập nhật SL mới vào SQLite: %s", sl_err)
                        if ticket in self._tracked_positions:
                            self._tracked_positions[ticket]["position"] = pos_obj
                            self._tracked_positions[ticket]["be_done"] = True
                        else:
                            self._tracked_positions[ticket] = {
                                "position": pos_obj,
                                "be_done": True,
                            }

            # 2. Phát hiện vị thế đã đóng (chạm SL hoặc TP trên sàn)
            closed_tickets = [t for t in list(self._tracked_positions) if t not in live_tickets]
            for ticket in closed_tickets:
                tracked = self._tracked_positions.pop(ticket, None)
                if tracked is None:
                    continue
                pos = tracked["position"]
                # Ưu tiên lấy bản ghi từ SQLite store để đồng bộ tuyệt đối về stop_loss
                open_in_db = {p.position_id: p for p in self.store.get_open_positions()}
                if str(ticket) in open_in_db:
                    pos = open_in_db[str(ticket)]

                deals = mt5.history_deals_get(position=ticket) if mt5 is not None else None
                exit_price = pos.entry_price
                realized_pnl = Decimal("0")
                reason = "manual"
                closed_at_msc = int(time.time() * 1000)

                if deals and len(deals) >= 2:
                    close_deal = deals[-1]
                    exit_price = Decimal(str(close_deal.price))
                    realized_pnl = self._convert_deal_profit_to_usd(close_deal.profit)
                    closed_at_msc = (
                        int(close_deal.time_msc)
                        if hasattr(close_deal, "time_msc")
                        else int(time.time() * 1000)
                    )
                    deal_reason = getattr(close_deal, "reason", -1)
                    if deal_reason == getattr(mt5, "DEAL_REASON_SL", 4):
                        reason = "stop_loss"
                    elif deal_reason == getattr(mt5, "DEAL_REASON_TP", 5):
                        reason = "take_profit"
                    elif deal_reason in (
                        getattr(mt5, "DEAL_REASON_CLIENT", 0),
                        getattr(mt5, "DEAL_REASON_MOBILE", 1),
                        getattr(mt5, "DEAL_REASON_WEB", 2),
                    ):
                        reason = "manual"
                    else:
                        if pos.side == "buy":
                            if exit_price >= pos.take_profit:
                                reason = "take_profit"
                            elif exit_price <= pos.stop_loss:
                                reason = "stop_loss"
                        else:
                            if exit_price <= pos.take_profit:
                                reason = "take_profit"
                            elif exit_price >= pos.stop_loss:
                                reason = "stop_loss"

                trade = PaperTrade(
                    position=pos,
                    exit_price=exit_price,
                    closed_at_msc=closed_at_msc,
                    reason=reason,
                    realized_pnl=realized_pnl,
                )
                logger.info(
                    "🏁 [LIVE MT5] Vị thế #%s đã đóng! Exit: %s, PnL: %s USD, Lý do: %s",
                    ticket,
                    exit_price,
                    realized_pnl,
                    reason,
                )
                try:
                    self.store.close_position(str(ticket), trade)
                except Exception as close_err:
                    logger.error("Không thể lưu vị thế #%s đã đóng vào SQLite: %s", ticket, close_err)
                notify_position_closed(self.settings, trade)

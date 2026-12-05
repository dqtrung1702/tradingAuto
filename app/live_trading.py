from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import logging
import threading
import time
from typing import Any, Literal

try:
    import MetaTrader5 as mt5
except Exception:  # pragma: no cover
    mt5 = None

from . import liquidity_context
from .config import Settings
from .indicators import atr
from .market_data import MT5MarketDataService
from .notifier import (
    notify_auto_sltp_attached,
    notify_break_even_triggered,
    notify_defensive_profit_lock,
    notify_position_closed,
    notify_position_opened,
    notify_sltp_modified,
    notify_tp_extended,
)
from .ohlcv_store import ParquetOHLCVStore
from .paper_api import (
    PaperTradingService,
    PositionAlreadyClosedError,
    PositionNotFoundError,
    export_trade_history_md,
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
    MAX_TP_EXTENSIONS,
    NEAR_TP_TRIGGER_FRACTION,
    check_break_even_trigger,
    check_defensive_profit_lock,
    check_momentum_tp_extension,
    compute_partial_close_volume,
    get_current_session_checkpoint,
    size_volume_for_risk,
)

logger = logging.getLogger(__name__)


def _snap_price(value: Decimal, spec: SymbolSpec) -> Decimal:
    steps = (value / spec.tick_size).quantize(Decimal("1"))
    return (steps * spec.tick_size).quantize(spec.tick_size)


_DATA_ERROR_COUNTS: dict[str, int] = {}
_DATA_ERROR_LAST_WARN: dict[str, float] = {}
_DATA_ERROR_WARN_INTERVAL_SECONDS = 300.0


def _note_data_error(kind: str, detail: object) -> None:
    """Ghi nhận lỗi ở nhóm dữ liệu quyết định (khung nến, ATR, cản HTF...) vốn được nuốt để bot không sập.

    Luôn đếm; cảnh báo mức WARNING tối đa 1 lần / 5 phút cho mỗi loại để không im lặng nhưng cũng không spam log.
    """
    _DATA_ERROR_COUNTS[kind] = _DATA_ERROR_COUNTS.get(kind, 0) + 1
    now = time.monotonic()
    if now - _DATA_ERROR_LAST_WARN.get(kind, -1e9) >= _DATA_ERROR_WARN_INTERVAL_SECONDS:
        _DATA_ERROR_LAST_WARN[kind] = now
        logger.warning(
            "[DATA ERROR] %s: %s (đã gặp %d lần từ khi khởi động; log này giới hạn 1 lần/5 phút)",
            kind, detail, _DATA_ERROR_COUNTS[kind],
        )


def get_data_error_counts() -> dict[str, int]:
    return dict(_DATA_ERROR_COUNTS)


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
        self._sltp_guard_attempts: dict[int, int] = {}
        self._tp_ext_attempts: dict[int, int] = {}
        self._cached_15m_frames: dict[str, tuple[float, Any]] = {}
        self._cached_live_pos_burst: tuple[float, int, Any] | None = None
        self._last_mt5_sync_mono: float = 0.0
        self._initial_sync_done = False
        self._initialized = False

    def _get_cached_15m_frame(self, symbol: str, origin: str = "manual") -> Any:
        sym_key = symbol.strip().casefold()
        now_mono = time.monotonic()

        # Tương thích trực tiếp nếu đã có sẵn cache theo key symbol (ví dụ từ test hoặc lệnh manual 15m)
        direct_cached = self._cached_15m_frames.get(sym_key)
        if direct_cached is not None and (now_mono - direct_cached[0]) < 15.0:
            return direct_cached[1]

        # Với vị thế Auto: ưu tiên đọc đúng khung Trigger thực tế của từng luồng (XAU L1, L2, L4..L10 & BTC B1..B5)
        target_tf = "15min"
        orig_low = str(origin or "").strip().lower()
        if orig_low.startswith("auto"):
            try:
                if orig_low in ("auto_l2", "auto_b2"):
                    st = self.store.get_auto_state(symbol)
                    cand_tf = str(getattr(st, "l2_trigger_tf", None) or getattr(st, "trigger_tf", "") or "").strip()
                    if cand_tf:
                        target_tf = cand_tf
                elif orig_low.startswith("auto_") and orig_low not in ("auto_smc", "auto_l2", "auto_b1", "auto_b2"):
                    from .experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, load_all_flow_overrides

                    fid_up = orig_low[5:].upper()
                    exp_tf = ""
                    raw_exp = load_all_flow_overrides()
                    if isinstance(raw_exp.get(fid_up), dict):
                        exp_tf = str(raw_exp[fid_up].get("trigger_tf") or "").strip()
                    if not exp_tf:
                        for b_cfg in DEFAULT_EXPERIMENTAL_FLOWS:
                            if b_cfg.flow_id == fid_up:
                                exp_tf = b_cfg.trigger_tf
                                break
                    if exp_tf:
                        target_tf = exp_tf
                else:
                    st = self.store.get_auto_state(symbol)
                    cand_tf = str(getattr(st, "trigger_tf", "") or "").strip()
                    if cand_tf:
                        target_tf = cand_tf
            except Exception as exc:
                _note_data_error("trigger_tf_lookup", exc)
                target_tf = "15min"

        cache_key = f"{sym_key}:{target_tf}"
        cached = self._cached_15m_frames.get(cache_key)
        if cached is not None and (now_mono - cached[0]) < 15.0:
            return cached[1]

        frame = None
        ohlcv_dir = getattr(self.settings, "ohlcv_dir", "data/ohlcv")
        store_ohlcv = ParquetOHLCVStore(ohlcv_dir)
        for tf_try in ([target_tf, "15min"] if target_tf != "15min" else ["15min"]):
            try:
                frame = store_ohlcv.load_frame(tf_try, symbol)
                if frame is None or frame.empty or len(frame) < 14:
                    fetch_sync = getattr(self.market_data, "fetch_rates_sync", None)
                    if callable(fetch_sync):
                        frame = fetch_sync(symbol, tf_try, count=50)
                if frame is not None and not getattr(frame, "empty", True) and len(frame) >= 14:
                    break
            except Exception as exc:
                _note_data_error("ohlcv_frame_load", f"{tf_try}/{symbol}: {exc}")
        if frame is not None and not getattr(frame, "empty", True):
            self._cached_15m_frames[cache_key] = (now_mono, frame)
        return frame

    @staticmethod
    def _initial_risk_if_protective(side: Side, entry: Decimal, sl: Decimal) -> Decimal | None:
        if sl <= Decimal("0"):
            return None
        if side == "buy" and sl < entry:
            return entry - sl
        if side == "sell" and sl > entry:
            return sl - entry
        return None

    @staticmethod
    def _clean_volume(val: float | Decimal | str) -> Decimal:
        return Decimal(str(round(float(val), 4))).normalize()

    @staticmethod
    def _opposing_htf_levels(symbol: str, side: Side, htf_frame: Any = None) -> list[float]:
        try:
            opp_side = "sell" if side == "buy" else "buy"
            pools = liquidity_context.get_external_liquidity_pools(symbol, htf_frame=htf_frame)
            return [
                float(p.price)
                for p in pools
                if getattr(p, "side", None) == opp_side
                and str(getattr(p, "kind", "")).lower() in liquidity_context.MACRO_WALL_KINDS
            ]
        except Exception as exc:
            _note_data_error("htf_opposing_levels", f"{symbol}: {exc}")
            return []

    def _position_origin(self, p: Any) -> str:
        p_comment = str(getattr(p, "comment", "") or "").strip()
        if p_comment.startswith("SMC_auto_") and len(p_comment) > len("SMC_auto_"):
            return p_comment[4:]
        p_magic = getattr(p, "magic", None)
        if p_magic is None or int(p_magic) == int(self.magic):
            sym_up = str(getattr(p, "symbol", "") or "").strip().upper()
            return "auto_b1" if "BTC" in sym_up else "auto_smc"
        return "manual"

    def _snap_for_symbol(self, symbol: str, value: Decimal, fallback_digits: int = 5) -> Decimal:
        try:
            spec = self._get_supported_spec(symbol)
            return _snap_price(value, spec)
        except Exception:
            if mt5 is not None:
                info = mt5.symbol_info(symbol)
                if info is not None and getattr(info, "trade_tick_size", 0):
                    tick_sz = Decimal(str(info.trade_tick_size))
                    if tick_sz > 0:
                        steps = (value / tick_sz).quantize(Decimal("1"))
                        return (steps * tick_sz).quantize(tick_sz)
            quantum = Decimal(1).scaleb(-fallback_digits)
            return value.quantize(quantum)

    def _get_atr_15m(self, symbol: str) -> float | None:
        try:
            ohlcv_dir = getattr(self.settings, "ohlcv_dir", "data/ohlcv")
            frame = ParquetOHLCVStore(ohlcv_dir).load_frame("15min", symbol)
            if frame is None or frame.empty or len(frame) < 14:
                fetch_sync = getattr(self.market_data, "fetch_rates_sync", None)
                if callable(fetch_sync):
                    frame = fetch_sync(symbol, "15min", count=50)
            if frame is not None and not frame.empty and len(frame) >= 14:
                series = atr(frame, period=14)
                if not series.empty:
                    val = float(series.iloc[-1])
                    if val > 0:
                        return val
        except Exception as exc:
            _note_data_error("atr_15m", f"{symbol}: {exc}")
        return None

    def _compute_auto_swing_sl_tp(
        self,
        p: Any,
        side: Side,
        entry: Decimal,
        current_sl: Decimal,
        current_tp: Decimal,
        quote: Quote | None = None,
    ) -> tuple[Decimal, Decimal, bool, bool]:
        """Tính toán SL/TP chuẩn ATR Swing Intraday cho lệnh mở tay chưa đặt SL hoặc TP.
        Đảm bảo luôn nằm đúng phía hợp lệ so với cả Entry lẫn giá thị trường hiện tại (tránh lỗi Invalid stops 10016).
        """
        need_sl = current_sl <= Decimal("0")
        need_tp = current_tp <= Decimal("0")
        if not need_sl and not need_tp:
            return current_sl, current_tp, False, False

        from .configs import PRIMARY_RR, US_SESSION_HOURS_UTC, US_SESSION_MAX_SL_MULT, get_risk_profile

        sym_upper = str(p.symbol).strip().upper()
        if any(c in sym_upper for c in ("BTC", "ETH", "XAU", "GOLD", "JPY", "EUR", "GBP", "AUD", "NZD", "USD", "CHF", "CAD")):
            rprof = get_risk_profile(sym_upper)
            sl_min = Decimal(str(rprof.min_dist))
            sl_max = Decimal(str(rprof.max_dist))
            tp_floor = Decimal(str(rprof.tp_floor))
            tp_ceiling = Decimal(str(rprof.tp_ceiling))
        else:
            sl_min = max(entry * Decimal("0.002"), Decimal("0.0010"))
            sl_max = max(entry * Decimal("0.008"), sl_min * Decimal("2"))
            tp_floor = sl_min * Decimal("1.5")
            tp_ceiling = sl_max * Decimal("2.0")

        curr_hour_utc = datetime.now(timezone.utc).hour
        if US_SESSION_HOURS_UTC[0] <= curr_hour_utc <= US_SESSION_HOURS_UTC[1]:
            sl_min = sl_min * US_SESSION_MAX_SL_MULT
            sl_max = sl_max * US_SESSION_MAX_SL_MULT

        atr_val = self._get_atr_15m(p.symbol)
        if atr_val is not None and atr_val > 0:
            raw_sl_dist = Decimal(str(round(atr_val, 5))) * Decimal("1.2")
        else:
            raw_sl_dist = sl_min * Decimal("1.5")
        sl_dist = max(sl_min, min(sl_max, raw_sl_dist))

        q = quote or self.market_data.get_latest_quote(p.symbol)
        curr_px_raw = getattr(p, "price_current", None)
        fallback_px = Decimal(str(curr_px_raw)) if curr_px_raw else entry
        bid = q.bid if q is not None else fallback_px
        ask = q.ask if q is not None else fallback_px

        if need_sl:
            if side == "buy":
                candidate_sl = min(entry - sl_dist, bid - sl_min)
            else:
                candidate_sl = max(entry + sl_dist, ask + sl_min)
            final_sl = self._snap_for_symbol(p.symbol, candidate_sl)
        else:
            final_sl = current_sl

        if need_tp:
            eff_risk = abs(entry - final_sl) if final_sl > Decimal("0") else sl_dist
            raw_tp_dist = eff_risk * Decimal(str(PRIMARY_RR))
            tp_dist = max(tp_floor, min(tp_ceiling, raw_tp_dist))
            if side == "buy":
                candidate_tp = max(entry + tp_dist, ask + tp_floor)
            else:
                candidate_tp = min(entry - tp_dist, bid - tp_floor)
            final_tp = self._snap_for_symbol(p.symbol, candidate_tp)
        else:
            final_tp = current_tp

        return final_sl, final_tp, need_sl, need_tp

    def _ensure_position_sl_tp_on_mt5(
        self,
        p: Any,
        side: Side,
        quote: Quote | None = None,
    ) -> tuple[Decimal, Decimal, bool, bool]:
        """Tự động gắn SL/TP chuẩn ATR Swing lên MT5 nếu vị thế đang để trống SL hoặc TP."""
        entry = Decimal(str(p.price_open))
        current_sl = Decimal(str(p.sl))
        current_tp = Decimal(str(p.tp))
        if current_sl > Decimal("0") and current_tp > Decimal("0"):
            return current_sl, current_tp, False, False
        if mt5 is None:
            return current_sl, current_tp, False, False
        if not bool(getattr(self.settings, "protect_manual_positions", True)) and self._position_origin(p) == "manual":
            # Chính sách: không can thiệp lệnh mở tay khi tắt `protect_manual_positions`.
            return current_sl, current_tp, False, False

        ticket = int(p.ticket)
        now_msc = int(time.time() * 1000)
        last_try = self._sltp_guard_attempts.get(ticket, 0)
        if now_msc - last_try < 10_000:
            return current_sl, current_tp, False, False

        new_sl, new_tp, auto_sl, auto_tp = self._compute_auto_swing_sl_tp(
            p, side, entry, current_sl, current_tp, quote=quote
        )
        if not auto_sl and not auto_tp:
            return current_sl, current_tp, False, False

        self._sltp_guard_attempts[ticket] = now_msc
        req_modify = {
            "action": getattr(mt5, "TRADE_ACTION_SLTP", 6),
            "position": ticket,
            "symbol": p.symbol,
            "sl": float(new_sl),
            "tp": float(new_tp),
        }
        res_mod = mt5.order_send(req_modify)
        if res_mod is not None and getattr(res_mod, "retcode", -1) == getattr(mt5, "TRADE_RETCODE_DONE", 10009):
            logger.info(
                "🛡️ [LIVE MT5] Đã tự động gắn bảo vệ ATR Swing cho Ticket #%s (%s %s): SL=%s, TP=%s",
                ticket, side.upper(), p.symbol, new_sl, new_tp,
            )
            self._sltp_guard_attempts.pop(ticket, None)
            return new_sl, new_tp, auto_sl, auto_tp

        retcode = getattr(res_mod, "retcode", -1) if res_mod is not None else -1
        comment = getattr(res_mod, "comment", "Unknown") if res_mod is not None else "None"
        logger.warning(
            "Không thể tự gắn SL/TP cho Ticket #%s (%s): retcode=%s, comment=%s",
            ticket, p.symbol, retcode, comment,
        )
        return current_sl, current_tp, False, False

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

    @staticmethod
    def _mt5_const(name: str, default: int) -> int:
        if mt5 is None:
            return default
        val = getattr(mt5, name, default)
        return val if isinstance(val, int) else default

    def _summarize_closed_deals(
        self,
        deals: Any,
        pos: PaperPosition,
    ) -> tuple[Decimal, Decimal, int, str, Decimal]:
        """Tổng hợp toàn bộ các deal đóng của một vị thế (bao gồm cả chốt lời từng phần 50% trước đó):
        Trả về `(exit_price, realized_pnl_usd, closed_at_msc, reason, total_closed_volume)`.
        """
        exit_price = pos.entry_price
        realized_pnl = Decimal("0")
        reason = "manual"
        closed_at_msc = int(time.time() * 1000)
        total_vol = pos.volume

        if not deals or len(deals) < 2:
            return exit_price, realized_pnl, closed_at_msc, reason, total_vol

        tail_deals = list(deals[1:])
        has_entry_tags = any(isinstance(getattr(d, "entry", None), int) for d in tail_deals)
        if has_entry_tags:
            out_deals = [d for d in tail_deals if getattr(d, "entry", None) in (1, 2, 3)]
            if not out_deals:
                out_deals = tail_deals
        else:
            out_deals = tail_deals

        raw_profit_sum = Decimal("0")
        weighted_px_sum = Decimal("0")
        vol_sum = Decimal("0")
        for d in out_deals:
            p_val = getattr(d, "profit", 0.0)
            if isinstance(p_val, (int, float, Decimal)):
                raw_profit_sum += Decimal(str(p_val))
            for extra_attr in ("swap", "commission", "fee"):
                ex_val = getattr(d, extra_attr, 0.0)
                if isinstance(ex_val, (int, float, Decimal)):
                    raw_profit_sum += Decimal(str(ex_val))
            d_vol = getattr(d, "volume", None)
            d_px = getattr(d, "price", None)
            if isinstance(d_vol, (int, float, Decimal)) and isinstance(d_px, (int, float, Decimal)) and float(d_vol) > 0:
                v_dec = Decimal(str(d_vol))
                vol_sum += v_dec
                weighted_px_sum += v_dec * Decimal(str(d_px))

        close_deal = out_deals[-1]
        last_px = Decimal(str(close_deal.price))
        exit_price = (weighted_px_sum / vol_sum).quantize(Decimal("0.00001")) if len(out_deals) > 1 and vol_sum > Decimal("0") else last_px
        if vol_sum > total_vol:
            total_vol = vol_sum
        realized_pnl = self._convert_deal_profit_to_usd(raw_profit_sum)
        t_msc = getattr(close_deal, "time_msc", None)
        closed_at_msc = int(t_msc) if isinstance(t_msc, (int, float)) else int(time.time() * 1000)

        deal_reason = getattr(close_deal, "reason", -1)
        deal_reason_int = deal_reason if isinstance(deal_reason, int) else -1
        if deal_reason_int == self._mt5_const("DEAL_REASON_SL", 4):
            reason = "stop_loss"
        elif deal_reason_int == self._mt5_const("DEAL_REASON_TP", 5):
            reason = "take_profit"
        elif deal_reason_int in (
            self._mt5_const("DEAL_REASON_CLIENT", 0),
            self._mt5_const("DEAL_REASON_MOBILE", 1),
            self._mt5_const("DEAL_REASON_WEB", 2),
        ):
            reason = "manual"
        else:
            if pos.side == "buy":
                if pos.take_profit > 0 and last_px >= pos.take_profit:
                    reason = "take_profit"
                elif pos.stop_loss > 0 and last_px <= pos.stop_loss:
                    reason = "stop_loss"
            else:
                if pos.take_profit > 0 and last_px <= pos.take_profit:
                    reason = "take_profit"
                elif pos.stop_loss > 0 and last_px >= pos.stop_loss:
                    reason = "stop_loss"

        return exit_price, realized_pnl, closed_at_msc, reason, total_vol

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

    def sync_positions_with_mt5(self, *, min_interval_sec: float = 0.0) -> None:
        """Đồng bộ hai chiều TOÀN BỘ vị thế trên MT5 (cả Auto và Manual) với SQLite DB:
        - Khôi phục & nhận diện mọi vị thế mới mở trên MT5 (điện thoại / máy tính / bot).
        - Tự động gắn SL/TP chuẩn ATR Swing nếu vị thế chưa đặt SL hoặc TP.
        - Phát hiện và đóng ngay các vị thế trong SQLite mà MT5 đã đóng.
        """
        if mt5 is None:
            return
        if (
            min_interval_sec > 0.0
            and self._initial_sync_done
            and (time.monotonic() - self._last_mt5_sync_mono) < min_interval_sec
        ):
            return
        with self._lock:
            if (
                min_interval_sec > 0.0
                and self._initial_sync_done
                and (time.monotonic() - self._last_mt5_sync_mono) < min_interval_sec
            ):
                return
            try:
                is_initial_boot = not self._initial_sync_done
                open_deals = mt5.positions_get()
                if open_deals is None:
                    # None nghĩa là lỗi kết nối IPC tạm thời tới MT5 (khác với tuple rỗng () khi 0 vị thế).
                    # Tuyệt đối không coi None là đóng hết vị thế.
                    return

                live_tickets: dict[int, Any] = {}
                watchlist_changed = False
                for p in open_deals:
                    ticket = int(p.ticket)
                    live_tickets[ticket] = p
                    origin = self._position_origin(p)
                    side: Side = "buy" if p.type == getattr(mt5, "ORDER_TYPE_BUY", 0) else "sell"

                    eff_sl, eff_tp, auto_sl, auto_tp = self._ensure_position_sl_tp_on_mt5(p, side)

                    pos_obj = PaperPosition(
                        position_id=str(ticket),
                        symbol=p.symbol,
                        side=side,
                        volume=self._clean_volume(p.volume),
                        entry_price=self._snap_for_symbol(p.symbol, Decimal(str(p.price_open))),
                        stop_loss=eff_sl,
                        take_profit=eff_tp,
                        opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else int(time.time() * 1000),
                        margin_used=Decimal("0"),
                    )
                    was_tracked = ticket in self._tracked_positions
                    if not was_tracked:
                        self._tracked_positions[ticket] = {
                            "position": pos_obj,
                            "be_done": False,
                            "origin": origin,
                            "initial_risk": self._initial_risk_if_protective(side, pos_obj.entry_price, eff_sl),
                            "tp_extensions": 0,
                        }
                    else:
                        self._tracked_positions[ticket]["position"] = pos_obj
                        self._tracked_positions[ticket]["origin"] = origin
                        if self._tracked_positions[ticket].get("initial_risk") is None:
                            self._tracked_positions[ticket]["initial_risk"] = self._initial_risk_if_protective(
                                side, pos_obj.entry_price, eff_sl
                            )

                    is_new_in_db = False
                    try:
                        is_new_in_db = self.store.upsert_live_position(pos_obj, origin=origin)
                        if is_new_in_db:
                            watchlist_changed = True
                    except Exception as up_err:
                        logger.warning("Không thể đồng bộ vị thế #%s vào SQLite: %s", ticket, up_err)

                    if is_new_in_db and not is_initial_boot and origin != "manual":
                        notify_position_opened(self.settings, pos_obj, origin=origin)
                    if (auto_sl or auto_tp) and origin != "manual":
                        notify_auto_sltp_attached(
                            self.settings, pos_obj, auto_sl=auto_sl, auto_tp=auto_tp
                        )

                # Đồng bộ đóng các vị thế trong SQLite mà MT5 không còn mở
                open_in_store = self.store.get_open_positions()
                for pos in open_in_store:
                    ticket_id = int(pos.position_id) if pos.position_id.isdigit() else None
                    if ticket_id is not None and ticket_id not in live_tickets:
                        deals = mt5.history_deals_get(position=ticket_id)
                        exit_price, realized_pnl, closed_at_msc, reason, _ = (
                            self._summarize_closed_deals(deals, pos)
                        )
                        trade = PaperTrade(
                            position=pos,
                            exit_price=exit_price,
                            closed_at_msc=closed_at_msc,
                            reason=reason,
                            realized_pnl=realized_pnl,
                        )
                        popped_meta = self._tracked_positions.pop(ticket_id, None) or {}
                        self._sltp_guard_attempts.pop(ticket_id, None)
                        closed_origin = self._safe_position_origin(pos.position_id, popped_meta.get("origin"))
                        self.store.close_position(pos.position_id, trade)
                        notify_position_closed(self.settings, trade, origin=closed_origin)
                        try:
                            export_trade_history_md(self.store)
                        except Exception:
                            pass
                        watchlist_changed = True
                        logger.info(
                            "🛡️ [LIVE MT5] Tự động đồng bộ đóng vị thế #%s trong SQLite: Exit=%s, PnL=%s USD, Lý do=%s",
                            ticket_id,
                            exit_price,
                            realized_pnl,
                            reason,
                        )

                self._initial_sync_done = True
                self._last_mt5_sync_mono = time.monotonic()
                if watchlist_changed:
                    try:
                        self._update_watchlist()
                    except Exception:
                        pass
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
        base["data_errors"] = get_data_error_counts()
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
            return self._mt5_const("ORDER_FILLING_IOC", 1)
        raw_modes = getattr(info, "filling_mode", 0)
        modes = raw_modes if isinstance(raw_modes, int) else 0
        if modes & 2:  # ORDER_FILLING_IOC
            return self._mt5_const("ORDER_FILLING_IOC", 1)
        elif modes & 1:  # ORDER_FILLING_FOK
            return self._mt5_const("ORDER_FILLING_FOK", 0)
        elif modes & 4:  # ORDER_FILLING_RETURN
            return self._mt5_const("ORDER_FILLING_RETURN", 2)
        return self._mt5_const("ORDER_FILLING_IOC", 1)

    # Chính sách danh mục: MỖI LUỒNG (origin) chỉ giữ tối đa 1 lệnh trên mã của mình; các luồng HOÀN TOÀN ĐỘC LẬP
    # (không có trần tổng, không có trần cùng chiều, không khóa chống nhồi giữa các luồng).
    FLOW_DAILY_STOP_R = Decimal("-3.0")  # ngắt mạch ngày RIÊNG từng luồng (lỗ đã chốt của chính luồng đó)

    @staticmethod
    def _equivalent_origins(origin: str, symbol: str) -> set[str]:
        """Nhãn origin tương đương (tương thích ngược BTC: auto_smc==auto_b1, auto_l2==auto_b2)."""
        eq: set[str] = {origin}
        if "BTC" in symbol.strip().upper():
            if origin in ("auto_b1", "auto_smc"):
                eq.update(("auto_b1", "auto_smc"))
            elif origin in ("auto_b2", "auto_l2"):
                eq.update(("auto_b2", "auto_l2"))
        return eq

    def _enforce_live_portfolio_guard(
        self,
        *,
        symbol: str,
        side: Side,
        origin: str,
        now_ref_msc: int,
        risk_equity: Decimal,
    ) -> None:
        """Bảo vệ vận hành, các luồng độc lập hoàn toàn với nhau:
        - Tôn trọng vị thế tay (manual) đang mở trên cùng mã.
        - Mỗi luồng (origin) chỉ giữ tối đa 1 vị thế; luồng khác KHÔNG ảnh hưởng.
        - Fail-closed nếu MT5 không trả được danh sách vị thế.
        - XAU/BTC: ngắt mạch trong ngày UTC riêng từng luồng nếu lỗ đã chốt của chính luồng đó chạm -3.0R.
        """
        if origin == "manual":
            return
        sym_cf = symbol.strip().casefold()
        sym_up = symbol.strip().upper()
        is_multi_pillar = ("XAU" in sym_up) or ("GOLD" in sym_up) or ("BTC" in sym_up)
        equiv_origins = self._equivalent_origins(origin, symbol)

        live_open = mt5.positions_get() if mt5 is not None else ()
        if live_open is None:
            # positions_get() trả None = lỗi truy vấn MT5 (IPC/kết nối), KHÔNG phải "không có vị thế" (tuple rỗng).
            # Fail-closed: không xác nhận được trạng thái tài khoản thì không mở thêm lệnh.
            last_err = mt5.last_error() if hasattr(mt5, "last_error") else None
            raise PaperTradingError(
                f"Không truy vấn được danh sách vị thế MT5 (last_error={last_err}); tạm chặn mở lệnh Auto để an toàn."
            )
        if isinstance(live_open, (tuple, list)):
            sym_open = [
                lp for lp in live_open
                if str(getattr(lp, "symbol", "")).strip().casefold() == sym_cf
            ]
            if any(self._position_origin(lp) == "manual" for lp in sym_open):
                raise PaperTradingError(
                    f"Đã có vị thế tay đang mở cho {symbol} trên MT5; tạm ngưng mở chồng lệnh Auto."
                )
            if any(self._position_origin(lp) in equiv_origins for lp in sym_open):
                raise PaperTradingError(
                    f"Luồng {origin} đã có vị thế đang mở cho {symbol} trên MT5."
                )

        if is_multi_pillar:
            day_start_msc = (now_ref_msc // 86_400_000) * 86_400_000
            today_flow_pnl = Decimal("0")
            for t in self.store.get_history(limit=200):
                if t.closed_at_msc < day_start_msc:
                    continue
                if t.position.symbol.strip().casefold() != sym_cf:
                    continue
                t_orig = self._safe_position_origin(t.position.position_id, None)
                if t_orig not in equiv_origins:
                    continue
                today_flow_pnl += t.realized_pnl
            one_r_usd = risk_equity * Decimal("0.02")
            if one_r_usd > Decimal("0") and today_flow_pnl <= (self.FLOW_DAILY_STOP_R * one_r_usd):
                raise PaperTradingError(
                    f"🛡️ Ngắt mạch ngày luồng {origin} ({symbol}): Lỗ đã chốt hôm nay ({today_flow_pnl:.2f} USD) "
                    f"chạm ngưỡng {self.FLOW_DAILY_STOP_R}R."
                )

    def open_position_with_risk(
        self,
        symbol: str,
        side: Side,
        stop_loss: Decimal,
        take_profit: Decimal,
        origin: str = "auto_smc",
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

            now_ref_msc = int(quote.time_msc) if getattr(quote, "time_msc", 0) else int(time.time() * 1000)
            self._enforce_live_portfolio_guard(
                symbol=symbol,
                side=side,
                origin=origin,
                now_ref_msc=now_ref_msc,
                risk_equity=risk_equity,
            )

            profit_to_usd = Decimal("1.0")
            prof_ccy = str(spec.currency_profit or "USD").strip().upper()
            if prof_ccy not in ("USD", "USC", "CENT", "CENTS"):
                converted = False
                try:
                    profit_to_usd = self._currency_to_usd(prof_ccy, quote.time_msc, live=True)
                    converted = True
                except Exception:
                    converted = False
                if not converted:
                    if prof_ccy in ("JPY", "JPC") or "JPY" in symbol.upper():
                        if str(spec.currency_base or "").strip().upper() == "USD" and quote.ask > 0:
                            profit_to_usd = Decimal("1") / quote.ask
                        else:
                            uj_q = self.market_data.get_latest_quote("USDJPYc") or self.market_data.get_latest_quote("USDJPY")
                            if uj_q is not None and uj_q.ask > 0:
                                profit_to_usd = Decimal("1") / uj_q.ask
                    elif hasattr(self.market_data, "_currency_to_usd"):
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
            self._cached_live_pos_burst = None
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
                self.store.upsert_live_position(position, origin=origin)
            except Exception as store_err:
                logger.warning("Không thể lưu vị thế Live vào SQLite: %s", store_err)

            self._tracked_positions[ticket] = {
                "position": position,
                "be_done": False,
                "origin": origin,
                "initial_risk": abs(fill_price - snapped_sl),
                "tp_extensions": 0,
            }

            logger.info("✅ [LIVE MT5] Khớp lệnh thật thành công! Ticket #%s, Giá: %s", ticket, fill_price)
            if origin != "manual":
                notify_position_opened(self.settings, position, origin=origin)
            return position

    def open_positions(self) -> list[dict[str, Any]]:
        self.sync_positions_with_mt5(min_interval_sec=1.5)
        rows = super().open_positions()
        if mt5 is None:
            return rows
        try:
            mt5_map = {int(p.ticket): p for p in (mt5.positions_get() or ())}
        except Exception:
            mt5_map = {}
        for row in rows:
            pid = str(row.get("position_id", ""))
            if pid.isdigit() and int(pid) in mt5_map:
                mp = mt5_map[int(pid)]
                if hasattr(mp, "profit") and mp.profit is not None:
                    pnl_usd = self._convert_deal_profit_to_usd(mp.profit)
                    row["unrealized_pnl"] = f"{pnl_usd:.2f}"
                    row["quote_error"] = None
                row["origin"] = self._position_origin(mp)
        return rows

    def pending_orders(self) -> list[dict[str, Any]]:
        """Lấy toàn bộ lệnh chờ (Limit / Stop) đang hoạt động trên MT5."""
        if mt5 is None:
            return []
        with self._lock:
            try:
                raw_orders = mt5.orders_get() or ()
            except Exception:
                return []
            type_names = {
                2: ("buy", "BUY LIMIT"),
                3: ("sell", "SELL LIMIT"),
                4: ("buy", "BUY STOP"),
                5: ("sell", "SELL STOP"),
                6: ("buy", "BUY STOP LIMIT"),
                7: ("sell", "SELL STOP LIMIT"),
            }
            result: list[dict[str, Any]] = []
            for o in raw_orders:
                otype = int(getattr(o, "type", -1))
                side, type_label = type_names.get(otype, ("buy" if otype % 2 == 0 else "sell", f"ORDER #{otype}"))
                vol = getattr(o, "volume_current", None) or getattr(o, "volume_initial", 0.0)
                origin = self._position_origin(o)
                result.append(
                    {
                        "order_id": str(o.ticket),
                        "symbol": str(o.symbol),
                        "side": side,
                        "order_type": type_label,
                        "volume": str(Decimal(str(vol))),
                        "price_open": str(Decimal(str(getattr(o, "price_open", 0.0)))),
                        "stop_loss": str(Decimal(str(getattr(o, "sl", 0.0)))),
                        "take_profit": str(Decimal(str(getattr(o, "tp", 0.0)))),
                        "origin": origin,
                        "opened_at_msc": int(getattr(o, "time_setup_msc", 0) or (int(getattr(o, "time_setup", 0)) * 1000)),
                    }
                )
            return result

    def cancel_pending_order(self, order_id: str) -> dict[str, Any]:
        """Hủy lệnh chờ (Limit / Stop) trực tiếp trên MT5."""
        if mt5 is None:
            raise PaperTradingError("MetaTrader5 không khả dụng.")
        with self._lock:
            ticket = int(order_id)
            orders = mt5.orders_get(ticket=ticket) if hasattr(mt5, "orders_get") else None
            symbol = str(orders[0].symbol) if orders else ""
            req: dict[str, Any] = {
                "action": getattr(mt5, "TRADE_ACTION_REMOVE", 8),
                "order": ticket,
            }
            if symbol:
                req["symbol"] = symbol
            res = mt5.order_send(req)
            self._cached_live_pos_burst = None
            if res is None or getattr(res, "retcode", -1) != getattr(mt5, "TRADE_RETCODE_DONE", 10009):
                err = getattr(res, "comment", "Không thể hủy lệnh chờ MT5") if res else "order_send trả về None"
                raise PaperTradingError(f"Không thể hủy lệnh chờ #{ticket}: {err}")
            logger.info("🗑️ [LIVE MT5] Đã hủy lệnh chờ #%s (%s) thành công!", ticket, symbol)
            return {"ok": True, "order_id": str(ticket), "symbol": symbol}

    def close_position(self, position_id: str) -> PaperTrade:
        with self._lock:
            ticket = int(position_id)
            if mt5 is None:
                raise PaperTradingError("MetaTrader5 không khả dụng.")

            positions = mt5.positions_get(ticket=ticket)
            if positions is None:
                # Lỗi truy vấn MT5 (khác với tuple rỗng): không được ghi nhận đóng giả, giữ nguyên DB.
                last_err = mt5.last_error() if hasattr(mt5, "last_error") else None
                raise PaperTradingError(
                    f"Không truy vấn được vị thế #{ticket} trên MT5 (last_error={last_err}); chưa thể xác nhận trạng thái đóng."
                )
            if not positions:
                # 1. Kiểm tra xem vị thế đã đóng trên sàn MT5 (bằng điện thoại hoặc click trực tiếp MT5) chưa
                deals = mt5.history_deals_get(position=ticket)
                if deals and len(deals) >= 2:
                    open_in_db = {p.position_id: p for p in self.store.get_open_positions()}
                    pos = open_in_db.get(str(ticket))
                    if pos is None and ticket in self._tracked_positions:
                        pos = self._tracked_positions[ticket]["position"]

                    if pos is not None:
                        exit_price, realized_pnl, closed_at_msc, reason, _ = self._summarize_closed_deals(deals, pos)
                        trade = PaperTrade(
                            position=pos,
                            exit_price=exit_price,
                            closed_at_msc=closed_at_msc,
                            reason=reason,
                            realized_pnl=realized_pnl,
                        )
                        popped_meta = self._tracked_positions.pop(ticket, None) or {}
                        self._sltp_guard_attempts.pop(ticket, None)
                        closed_origin = self._safe_position_origin(str(ticket), popped_meta.get("origin"))
                        if str(ticket) in open_in_db:
                            self.store.close_position(str(ticket), trade)
                        notify_position_closed(self.settings, trade, origin=closed_origin)
                        try:
                            export_trade_history_md(self.store)
                        except Exception:
                            pass
                        logger.info("🛡️ [LIVE MT5] Vị thế #%s đã đóng trước đó trên MT5 -> Đã đồng bộ đóng thành công!", ticket)
                        return trade

                closed = self.store.get_history()
                for c in closed:
                    if c.position.position_id == position_id:
                        return c

                # Không ghi trade giả: MT5 không còn vị thế nhưng chưa đủ deal để xác nhận giá thoát/PnL.
                # Giữ nguyên vị thế trong SQLite để đồng bộ nền (sync_positions_with_mt5) đối soát khi có deal.
                open_in_db = {p.position_id: p for p in self.store.get_open_positions()}
                if str(ticket) in open_in_db:
                    raise PaperTradingError(
                        f"Vị thế #{ticket} không còn trên MT5 nhưng chưa có đủ lịch sử deal để xác nhận PnL "
                        "(reconcile_required); chưa ghi nhận đóng, sẽ tự đối soát ở lần đồng bộ MT5 kế tiếp."
                    )

                raise PositionNotFoundError(f"Không tìm thấy vị thế Live #{ticket}")

            p = positions[0]
            order_type = (
                getattr(mt5, "ORDER_TYPE_SELL", 1)
                if p.type == getattr(mt5, "ORDER_TYPE_BUY", 0)
                else getattr(mt5, "ORDER_TYPE_BUY", 0)
            )
            quote = self.market_data.get_latest_quote(p.symbol)
            if quote is not None:
                price = quote.bid if order_type == getattr(mt5, "ORDER_TYPE_SELL", 1) else quote.ask
            else:
                curr_px = getattr(p, "price_current", p.price_open)
                price = Decimal(str(curr_px))

            req = {
                "action": getattr(mt5, "TRADE_ACTION_DEAL", 1),
                "position": ticket,
                "symbol": p.symbol,
                "volume": float(p.volume),
                "type": order_type,
                "price": float(price),
                "deviation": 20,
                "magic": getattr(p, "magic", self.magic) or self.magic,
                "comment": "Manual Close Live",
                "type_time": getattr(mt5, "ORDER_TIME_GTC", 0),
                "type_filling": self._get_filling_mode(p.symbol),
            }

            res = mt5.order_send(req)
            self._cached_live_pos_burst = None
            if res is None or getattr(res, "retcode", -1) != getattr(mt5, "TRADE_RETCODE_DONE", 10009):
                err = getattr(res, "comment", "Lỗi gửi lệnh đóng MT5") if res else "order_send trả về None"
                raise PaperTradingError(f"Không thể đóng vị thế #{ticket} trên MT5: {err}")

            now_msc = int(time.time() * 1000)
            open_in_db = {item.position_id: item for item in self.store.get_open_positions()}
            pos_obj = open_in_db.get(str(ticket)) or PaperPosition(
                position_id=str(ticket),
                symbol=p.symbol,
                side="buy" if p.type == getattr(mt5, "ORDER_TYPE_BUY", 0) else "sell",
                volume=self._clean_volume(p.volume),
                entry_price=self._snap_for_symbol(p.symbol, Decimal(str(p.price_open))),
                stop_loss=Decimal(str(p.sl)),
                take_profit=Decimal(str(p.tp)),
                opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else now_msc,
                margin_used=Decimal("0"),
            )
            deals = mt5.history_deals_get(position=ticket)
            if deals and len(deals) >= 2:
                exit_price, realized_pnl, _, _, _ = self._summarize_closed_deals(deals, pos_obj)
            else:
                exit_price = Decimal(str(res.price)) if getattr(res, "price", None) else price
                realized_pnl = Decimal("0")
            trade = PaperTrade(
                position=pos_obj,
                exit_price=exit_price,
                closed_at_msc=now_msc,
                reason="manual",
                realized_pnl=realized_pnl,
            )
            popped_meta = self._tracked_positions.pop(ticket, None) or {}
            self._sltp_guard_attempts.pop(ticket, None)
            closed_origin = self._safe_position_origin(str(ticket), popped_meta.get("origin") or self._position_origin(p))
            try:
                if str(ticket) in open_in_db:
                    self.store.close_position(str(ticket), trade)
            except Exception:
                pass
            notify_position_closed(self.settings, trade, origin=closed_origin)
            try:
                export_trade_history_md(self.store)
            except Exception:
                pass
            return trade

    def _safe_position_origin(self, pos_id: str, fallback: str | None = None) -> str | None:
        if fallback:
            return fallback
        try:
            return self.store.get_position_origin(pos_id)
        except Exception:
            return None

    def process_tick(self, quote: Quote) -> None:
        """Theo dõi TOÀN BỘ vị thế Live trên MT5 (Auto & Manual):
        - Tự động gắn SL/TP chuẩn ATR Swing nếu vị thế chưa đặt SL/TP.
        - Quản lý Auto Break-Even tại 1.2R.
        - Phát hiện và đồng bộ đóng lệnh tức thời.
        """
        with self._lock:
            self._quotes[quote.symbol.casefold()] = quote
            if mt5 is None or not self._initialized:
                return

            now_mono = time.monotonic()
            q_msc = int(getattr(quote, "time_msc", 0) or 0)
            burst = self._cached_live_pos_burst
            if (
                burst is not None
                and not hasattr(mt5.positions_get, "return_value")
                and (now_mono - burst[0]) < 0.45
                and q_msc > 0
                and 0 < (q_msc - burst[1]) < 400
            ):
                live_positions = burst[2]
            else:
                live_positions = mt5.positions_get()
                if live_positions is not None and q_msc > 0:
                    self._cached_live_pos_burst = (now_mono, q_msc, live_positions)
            if live_positions is None:
                # Bỏ qua nhịp tick này nếu IPC tới MT5 bị nghẽn tạm thời (tránh đóng giả vị thế)
                return

            live_tickets = {int(p.ticket): p for p in live_positions}

            # 1. Nhận diện lệnh mới, gắn Auto SL/TP ATR Swing nếu thiếu và quản lý Break-Even 1.2R
            for ticket, p in live_tickets.items():
                if p.symbol.casefold() != quote.symbol.casefold():
                    continue

                origin = self._position_origin(p)
                side: Side = "buy" if p.type == getattr(mt5, "ORDER_TYPE_BUY", 0) else "sell"
                entry = Decimal(str(p.price_open))
                current_sl = Decimal(str(p.sl))
                current_tp = Decimal(str(p.tp))
                current_price = quote.bid if side == "buy" else quote.ask

                auto_sl = False
                auto_tp = False
                if current_sl <= Decimal("0") or current_tp <= Decimal("0"):
                    current_sl, current_tp, auto_sl, auto_tp = self._ensure_position_sl_tp_on_mt5(
                        p, side, quote=quote
                    )

                pos_snapshot = PaperPosition(
                    position_id=str(ticket),
                    symbol=p.symbol,
                    side=side,
                    volume=self._clean_volume(p.volume),
                    entry_price=self._snap_for_symbol(p.symbol, entry),
                    stop_loss=current_sl,
                    take_profit=current_tp,
                    opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else int(time.time() * 1000),
                    margin_used=Decimal("0"),
                )

                is_new_ticket = ticket not in self._tracked_positions
                if is_new_ticket:
                    self._tracked_positions[ticket] = {
                        "position": pos_snapshot,
                        "be_done": False,
                        "origin": origin,
                        "initial_risk": self._initial_risk_if_protective(side, entry, current_sl),
                        "tp_extensions": 0,
                    }
                    try:
                        is_new_db = self.store.upsert_live_position(pos_snapshot, origin=origin)
                        if is_new_db and self._initial_sync_done and origin != "manual":
                            notify_position_opened(self.settings, pos_snapshot, origin=origin)
                    except Exception as sync_exc:
                        logger.debug("Không thể lưu nhanh vị thế #%s: %s", ticket, sync_exc)
                elif auto_sl or auto_tp:
                    self._tracked_positions[ticket]["position"] = pos_snapshot
                    if self._tracked_positions[ticket].get("initial_risk") is None:
                        self._tracked_positions[ticket]["initial_risk"] = self._initial_risk_if_protective(
                            side, entry, current_sl
                        )
                    try:
                        self.store.upsert_live_position(pos_snapshot, origin=origin)
                    except Exception:
                        pass
                else:
                    prev_pos = self._tracked_positions[ticket].get("position")
                    if prev_pos is not None and (
                        prev_pos.stop_loss != current_sl or prev_pos.take_profit != current_tp
                    ):
                        old_sl_val, old_tp_val = prev_pos.stop_loss, prev_pos.take_profit
                        self._tracked_positions[ticket]["position"] = pos_snapshot
                        try:
                            self.store.upsert_live_position(pos_snapshot, origin=origin)
                        except Exception:
                            pass
                        notify_sltp_modified(
                            self.settings,
                            pos_snapshot,
                            old_sl=old_sl_val,
                            old_tp=old_tp_val,
                            origin=origin,
                        )

                if (auto_sl or auto_tp) and origin != "manual":
                    notify_auto_sltp_attached(
                        self.settings, pos_snapshot, auto_sl=auto_sl, auto_tp=auto_tp
                    )

                if current_sl > Decimal("0"):
                    from .configs import get_risk_profile

                    sym_up = p.symbol.strip().upper()
                    if any(c in sym_up for c in ("BTC", "ETH", "XAU", "GOLD", "JPY", "EUR", "GBP", "AUD", "NZD", "USD")):
                        be_offset = Decimal(str(get_risk_profile(sym_up).be_offset))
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
                    be_reason_note: str | None = None
                    if not triggered and origin != "manual":
                        prev_meta_shield = self._tracked_positions.get(ticket, {})
                        shield_ok, shield_sl, shield_event = liquidity_context.check_pre_news_shield(
                            symbol=p.symbol,
                            side=side,
                            entry=entry,
                            current_sl=current_sl,
                            current_price=current_price,
                            initial_risk=prev_meta_shield.get("initial_risk"),
                            be_offset=be_offset,
                            at_time=datetime.fromtimestamp(quote.time_msc / 1000, timezone.utc),
                        )
                        if shield_ok and shield_sl is not None:
                            triggered = True
                            new_sl = shield_sl
                            be_reason_note = f"Khóa Hòa vốn sớm trước giờ ra tin ({shield_event})"

                    if triggered and new_sl is not None:
                        req_modify = {
                            "action": getattr(mt5, "TRADE_ACTION_SLTP", 6),
                            "position": ticket,
                            "symbol": p.symbol,
                            "sl": float(new_sl),
                            "tp": float(current_tp),
                        }
                        res_mod = mt5.order_send(req_modify)
                        self._cached_live_pos_burst = None
                        if res_mod and getattr(res_mod, "retcode", -1) == getattr(mt5, "TRADE_RETCODE_DONE", 10009):
                            logger.info("🛡️ [LIVE MT5] Đã dời SL về hòa vốn cho Ticket #%s: SL mới = %s", ticket, new_sl)
                            current_sl = new_sl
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
                            if origin != "manual":
                                notify_break_even_triggered(
                                    self.settings, pos_obj, new_sl, reason_note=be_reason_note, origin=origin
                                )
                            try:
                                self.store.update_position_stop_loss(str(ticket), new_sl)
                            except Exception as sl_err:
                                logger.warning("Không thể cập nhật SL mới vào SQLite: %s", sl_err)
                            prev_meta = self._tracked_positions.get(ticket, {})
                            self._tracked_positions[ticket] = {
                                "position": pos_obj,
                                "be_done": True,
                                "origin": origin,
                                "initial_risk": prev_meta.get("initial_risk"),
                                "tp_extensions": int(prev_meta.get("tp_extensions", 0) or 0),
                            }

                # 1b. Khi giá tiệm cận TP (>= 85% quãng đường): kiểm tra Momentum để nới TP + khóa lãi SL
                tracked_meta = self._tracked_positions.get(ticket, {})
                ext_count = int(tracked_meta.get("tp_extensions", 0) or 0)
                if current_tp > Decimal("0") and ext_count < MAX_TP_EXTENSIONS:
                    tp_span = (current_tp - entry) if side == "buy" else (entry - current_tp)
                    favorable = (current_price - entry) if side == "buy" else (entry - current_price)
                    if tp_span > Decimal("0") and favorable >= tp_span * NEAR_TP_TRIGGER_FRACTION:
                        now_msc = int(time.time() * 1000)
                        if now_msc - self._tp_ext_attempts.get(ticket, 0) >= 10_000:
                            frame_15m = self._get_cached_15m_frame(p.symbol, origin=origin)
                            opp_levels = self._opposing_htf_levels(p.symbol, side, htf_frame=frame_15m)
                            ext_ok, ext_sl, ext_tp, ext_note = check_momentum_tp_extension(
                                side=side,
                                entry=entry,
                                current_sl=current_sl,
                                current_tp=current_tp,
                                current_price=current_price,
                                frame_15m=frame_15m,
                                extension_count=ext_count,
                                initial_risk=tracked_meta.get("initial_risk"),
                                opposing_levels=opp_levels,
                            )
                            if ext_ok and ext_sl is not None and ext_tp is not None:
                                self._tp_ext_attempts[ticket] = now_msc
                                cur_vol = Decimal(str(p.volume))
                                part_vol = Decimal("0")
                                rem_vol = cur_vol
                                did_partial = False

                                # Nấc 1: nếu vị thế đủ >= 2 * volume_min thì chốt 50% đút túi lãi tại TP1,
                                # phần 50% còn lại giữ khoảng thở SL rộng hơn để ăn trọn sóng mở rộng
                                if ext_count == 0 and not tracked_meta.get("partial_tp_done", False):
                                    try:
                                        spec_part = self._get_supported_spec(p.symbol)
                                        vol_min, vol_step = spec_part.volume_min, spec_part.volume_step
                                    except Exception:
                                        vol_min, vol_step = Decimal("0.01"), Decimal("0.01")
                                    part_vol, rem_vol = compute_partial_close_volume(
                                        cur_vol, vol_min, vol_step
                                    )
                                    if part_vol > Decimal("0"):
                                        close_type = (
                                            self._mt5_const("ORDER_TYPE_SELL", 1)
                                            if side == "buy"
                                            else self._mt5_const("ORDER_TYPE_BUY", 0)
                                        )
                                        req_part = {
                                            "action": self._mt5_const("TRADE_ACTION_DEAL", 1),
                                            "position": ticket,
                                            "symbol": p.symbol,
                                            "volume": float(part_vol),
                                            "type": close_type,
                                            "price": float(current_price),
                                            "deviation": 20,
                                            "magic": self.magic,
                                            "comment": "SMC_partial_tp1",
                                            "type_time": self._mt5_const("ORDER_TIME_GTC", 0),
                                            "type_filling": self._get_filling_mode(p.symbol),
                                        }
                                        res_part = mt5.order_send(req_part)
                                        if res_part and getattr(res_part, "retcode", -1) == self._mt5_const("TRADE_RETCODE_DONE", 10009):
                                            did_partial = True
                                            # Ghi nhận partial NGAY (độc lập với việc sửa SL/TP sau đó) để không chot lại mỗi 10 giây.
                                            tracked_meta["partial_tp_done"] = True
                                            if ticket in self._tracked_positions:
                                                self._tracked_positions[ticket]["partial_tp_done"] = True
                                            try:
                                                self.store.upsert_live_position(
                                                    PaperPosition(
                                                        position_id=str(ticket),
                                                        symbol=p.symbol,
                                                        side=side,
                                                        volume=rem_vol,
                                                        entry_price=entry,
                                                        stop_loss=current_sl,
                                                        take_profit=current_tp,
                                                        opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else now_msc,
                                                        margin_used=Decimal("0"),
                                                    ),
                                                    origin=origin,
                                                )
                                            except Exception as part_db_err:
                                                logger.warning("Không thể lưu volume sau partial vào SQLite: %s", part_db_err)
                                            re_ok, re_sl, re_tp, re_note = check_momentum_tp_extension(
                                                side=side,
                                                entry=entry,
                                                current_sl=current_sl,
                                                current_tp=current_tp,
                                                current_price=current_price,
                                                frame_15m=frame_15m,
                                                extension_count=ext_count,
                                                initial_risk=tracked_meta.get("initial_risk"),
                                                opposing_levels=opp_levels,
                                                partial_closed=True,
                                            )
                                            if re_ok and re_sl is not None and re_tp is not None:
                                                ext_sl, ext_tp, ext_note = re_sl, re_tp, re_note
                                            logger.info(
                                                "💰 [LIVE MT5] Đã chốt lời từng phần 50%% (%s lot, giữ %s lot) cho Ticket #%s (%s) tại ~%s",
                                                part_vol, rem_vol, ticket, p.symbol, current_price,
                                            )

                                snapped_ext_sl = self._snap_for_symbol(p.symbol, ext_sl)
                                snapped_ext_tp = self._snap_for_symbol(p.symbol, ext_tp)
                                req_ext = {
                                    "action": self._mt5_const("TRADE_ACTION_SLTP", 6),
                                    "position": ticket,
                                    "symbol": p.symbol,
                                    "sl": float(snapped_ext_sl),
                                    "tp": float(snapped_ext_tp),
                                }
                                res_ext = mt5.order_send(req_ext)
                                self._cached_live_pos_burst = None
                                if res_ext and getattr(res_ext, "retcode", -1) == self._mt5_const("TRADE_RETCODE_DONE", 10009):
                                    old_tp_val = current_tp
                                    current_sl = snapped_ext_sl
                                    current_tp = snapped_ext_tp
                                    eff_vol = rem_vol if did_partial else cur_vol
                                    self._tp_ext_attempts.pop(ticket, None)
                                    logger.info(
                                        "🚀 [LIVE MT5] Đã nới TP & khóa lãi SL theo Momentum cho Ticket #%s (%s): TP %s -> %s, SL -> %s (%s)",
                                        ticket, p.symbol, old_tp_val, snapped_ext_tp, snapped_ext_sl, ext_note,
                                    )
                                    pos_ext = PaperPosition(
                                        position_id=str(ticket),
                                        symbol=p.symbol,
                                        side=side,
                                        volume=eff_vol,
                                        entry_price=entry,
                                        stop_loss=snapped_ext_sl,
                                        take_profit=snapped_ext_tp,
                                        opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else now_msc,
                                        margin_used=Decimal("0"),
                                    )
                                    try:
                                        if did_partial:
                                            self.store.upsert_live_position(pos_ext, origin=origin)
                                        else:
                                            self.store.update_position_protection(
                                                str(ticket), snapped_ext_sl, snapped_ext_tp
                                            )
                                    except Exception as prot_err:
                                        logger.warning("Không thể lưu SL/TP mới vào SQLite: %s", prot_err)
                                    self._tracked_positions[ticket] = {
                                        **tracked_meta,
                                        "position": pos_ext,
                                        "be_done": True,
                                        "origin": origin,
                                        "initial_risk": tracked_meta.get("initial_risk"),
                                        "tp_extensions": ext_count + 1,
                                        "partial_tp_done": bool(tracked_meta.get("partial_tp_done", False) or did_partial),
                                    }
                                    if origin != "manual":
                                        notify_tp_extended(
                                            self.settings,
                                            pos_ext,
                                            old_tp=old_tp_val,
                                            new_tp=snapped_ext_tp,
                                            new_sl=snapped_ext_sl,
                                            step_note=ext_note,
                                            partial_closed_vol=part_vol if did_partial else None,
                                            remaining_vol=eff_vol if did_partial else None,
                                            origin=origin,
                                        )
                            elif ext_count == 0 and not tracked_meta.get("defensive_locked", False):
                                # Giá đã đạt >= 85% TP nhưng hụt xung lực / gặp cản cứng -> Khóa lãi phòng thủ (~38% TP)
                                def_ok, def_sl, def_note = check_defensive_profit_lock(
                                    side=side,
                                    entry=entry,
                                    current_sl=current_sl,
                                    current_tp=current_tp,
                                    current_price=current_price,
                                    frame_15m=frame_15m,
                                )
                                if def_ok and def_sl is not None:
                                    snapped_def_sl = self._snap_for_symbol(p.symbol, def_sl)
                                    self._tp_ext_attempts[ticket] = now_msc
                                    req_def = {
                                        "action": getattr(mt5, "TRADE_ACTION_SLTP", 6),
                                        "position": ticket,
                                        "symbol": p.symbol,
                                        "sl": float(snapped_def_sl),
                                        "tp": float(current_tp),
                                    }
                                    res_def = mt5.order_send(req_def)
                                    if res_def and getattr(res_def, "retcode", -1) == getattr(mt5, "TRADE_RETCODE_DONE", 10009):
                                        current_sl = snapped_def_sl
                                        self._tp_ext_attempts.pop(ticket, None)
                                        logger.info(
                                            "🛡️ [LIVE MT5] %s cho Ticket #%s (%s): SL -> %s (giữ TP=%s)",
                                            def_note, ticket, p.symbol, snapped_def_sl, current_tp,
                                        )
                                        pos_def = PaperPosition(
                                            position_id=str(ticket),
                                            symbol=p.symbol,
                                            side=side,
                                            volume=Decimal(str(p.volume)),
                                            entry_price=entry,
                                            stop_loss=snapped_def_sl,
                                            take_profit=current_tp,
                                            opened_at_msc=int(p.time_msc) if hasattr(p, "time_msc") else now_msc,
                                            margin_used=Decimal("0"),
                                        )
                                        try:
                                            self.store.update_position_stop_loss(str(ticket), snapped_def_sl)
                                        except Exception as def_err:
                                            logger.warning("Không thể lưu SL khóa lãi phòng thủ vào SQLite: %s", def_err)
                                        self._tracked_positions[ticket] = {
                                            **tracked_meta,
                                            "position": pos_def,
                                            "be_done": True,
                                            "origin": origin,
                                            "defensive_locked": True,
                                        }
                                        if origin != "manual":
                                            notify_defensive_profit_lock(
                                                self.settings,
                                                pos_def,
                                                new_sl=snapped_def_sl,
                                                note=def_note,
                                                origin=origin,
                                            )

            # 2. Phát hiện vị thế đã đóng (chạm SL, TP hoặc đóng thủ công trên sàn)
            closed_tickets = [t for t in list(self._tracked_positions) if t not in live_tickets]
            for ticket in closed_tickets:
                tracked = self._tracked_positions.pop(ticket, None)
                self._sltp_guard_attempts.pop(ticket, None)
                if tracked is None:
                    continue
                pos = tracked["position"]
                open_in_db = {p.position_id: p for p in self.store.get_open_positions()}
                if str(ticket) in open_in_db:
                    pos = open_in_db[str(ticket)]

                deals = mt5.history_deals_get(position=ticket) if mt5 is not None else None
                exit_price, realized_pnl, closed_at_msc, reason, _ = (
                    self._summarize_closed_deals(deals, pos)
                )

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
                closed_origin = self._safe_position_origin(str(ticket), tracked.get("origin"))
                try:
                    if str(ticket) in open_in_db:
                        self.store.close_position(str(ticket), trade)
                except Exception as close_err:
                    logger.error("Không thể lưu vị thế #%s đã đóng vào SQLite: %s", ticket, close_err)
                notify_position_closed(self.settings, trade, origin=closed_origin)
                try:
                    export_trade_history_md(self.store)
                except Exception:
                    pass

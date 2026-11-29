from __future__ import annotations

import heapq
import json
import logging
import threading
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from typing import Any, Literal
from uuid import uuid4
from zoneinfo import ZoneInfo

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, field_validator

from .market_data import HistoryUnavailableError, MarketDataError, MT5MarketDataService
from .paper_store import PaperAutoState, PaperScalpCycle, PaperStore
from .paper_trading import (
    PAPER_LEVERAGE,
    SUPPORTED_TRADE_CALC_MODES,
    PaperAccountSummary,
    PaperPosition,
    PaperTrade,
    PaperTradingError,
    Quote,
    Side,
    SymbolSpec,
    entry_price,
    protective_exit,
    required_margin,
    unrealized_pnl,
    validate_open_order,
)
from .parquet_store import ParquetTickStore
from .smc_risk import (
    MAX_TP_EXTENSIONS,
    NEAR_TP_TRIGGER_FRACTION,
    check_break_even_trigger,
    check_momentum_tp_extension,
    daily_loss_reached,
    get_current_session_checkpoint,
    size_volume_for_risk,
)

logger = logging.getLogger(__name__)
MAX_QUOTE_AGE_SECONDS = 5.0
USD_CURRENCY = "USD"
USD_EQUIVALENT_CURRENCIES = {"USD", "USC", "CENT", "CENTS", "EUC"}
DAILY_LOSS_FRACTION = Decimal("0.08")
TRADE_RISK_FRACTION = Decimal("0.02")
MANUAL_SL_TP_OFFSET = Decimal("10")
HCM = ZoneInfo("Asia/Ho_Chi_Minh")


@dataclass(frozen=True)
class OrderPreview:
    symbol: str
    side: Side
    volume: Decimal
    entry_price: Decimal
    margin_required: Decimal
    margin_available: Decimal
    stop_loss: Decimal | None = None
    take_profit: Decimal | None = None


class TradingUnavailableError(RuntimeError):
    pass


class PositionNotFoundError(PaperTradingError):
    pass


class PositionAlreadyClosedError(PaperTradingError):
    pass


class OpenPositionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str
    side: Literal["buy", "sell"]
    volume: Decimal
    stop_loss: Decimal | None = None
    take_profit: Decimal | None = None

    @field_validator("stop_loss", "take_profit", mode="before")
    @classmethod
    def _empty_to_none(cls, value: Any) -> Any:
        if value is None or (isinstance(value, str) and not value.strip()):
            return None
        return value


class WatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str


class AutoControlRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    action: Literal["enable", "pause", "resume", "disable"]
    symbol: str | None = None


class AutoStrategyRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    strategy_mode: Literal["smc", "scalp_9m_3m"]
    symbol: str | None = None


class AutoTimeframeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str | None = None
    timeframe_preset: str | None = None
    trigger_tf: str | None = None
    setup_tf: str | None = None
    macro_tf: str | None = None
    displacement_mult: float | None = None
    buffer_atr_mult: float | None = None
    swing_left: int | None = None
    max_penetration_atr: float | None = None
    min_wick_body_ratio: float | None = None
    eqh_tolerance_atr: float | None = None


class BypassDailyLossRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    bypass: bool = True
    reset_capital: bool = True
    symbol: str | None = None


class PaperTradingService:
    def __init__(self, store: PaperStore, market_data: MT5MarketDataService) -> None:
        self.store = store
        self.market_data = market_data
        self._configured_symbol = (
            (market_data.settings.symbol or "").strip()
            if hasattr(market_data, "settings") and market_data.settings is not None
            else "XAUUSDc"
        )
        saved_symbol = None
        try:
            if hasattr(store, "get_selected_symbol"):
                saved_symbol = store.get_selected_symbol()
        except Exception:
            pass
        if saved_symbol and str(saved_symbol).strip():
            self._selected_symbol = str(saved_symbol).strip()
        else:
            self._selected_symbol = self._configured_symbol
        self.recovery_complete = False
        self.recovery_error: str | None = None
        self.bypass_daily_loss: bool = False
        self._active_symbols: set[str] = {"BTCUSDc", "XAUUSDc", "EURUSDc", "EURJPYc", "USDJPYc"}
        self._specs: dict[str, SymbolSpec] = {}
        self._quotes: dict[str, Quote] = {}
        self._lock = threading.RLock()

    @property
    def selected_symbol(self) -> str:
        return self._selected_symbol

    @property
    def active_symbols(self) -> set[str]:
        return set(self._active_symbols)

    def is_symbol_active(self, symbol: str) -> bool:
        canonical = symbol.strip().casefold()
        if canonical in {s.casefold() for s in self._active_symbols}:
            return True
        return canonical == self.selected_symbol.casefold()

    async def recover(self) -> None:
        self.store.initialize()
        auto_state = self.store.get_auto_state()
        self.bypass_daily_loss = getattr(auto_state, "bypass_daily_loss", False)
        positions = self.store.get_open_positions()
        configured_symbol = self._configured_symbol
        try:
            specs = self._refresh_specs()
        except Exception as exc:
            self.recovery_error = str(exc) if positions else None
            self.recovery_complete = not positions
            if positions:
                logger.warning("Không lấy được metadata MT5 khi phục hồi: %s", exc)
            return

        saved_symbol = self.store.get_selected_symbol()
        requested_symbol = (
            saved_symbol.strip()
            if saved_symbol and saved_symbol.strip()
            else configured_symbol
        )
        selected = self._specs.get(requested_symbol.casefold())
        if selected is None or self._symbol_error(selected) is not None:
            selected = self._specs.get(configured_symbol.casefold())
            if selected is None or self._symbol_error(selected) is not None:
                selected = next(
                    (spec for spec in specs if self._symbol_error(spec) is None),
                    None,
                )
        if selected is None:
            self.recovery_complete = False
            self.recovery_error = "Không có symbol MT5 nào được hỗ trợ để giao dịch."
            self._update_watchlist(positions)
            return

        # Ưu tiên symbol có vị thế đang mở
        if positions:
            open_symbols = {p.symbol.casefold() for p in positions}
            if selected.symbol.casefold() not in open_symbols:
                first_open = next((p.symbol for p in positions if p.symbol.casefold() in self._specs), None)
                if first_open:
                    selected = self._specs[first_open.casefold()]
        else:
            # Nếu symbol được chọn đang đóng cửa (báo giá cũ >30s), tự động chọn symbol đang mở cửa có báo giá mới
            quote = self.market_data.get_latest_quote(selected.symbol)
            age = self.market_data.get_quote_age_seconds(selected.symbol) if quote else None
            if age is None or age > 30.0:
                for alt_sym in getattr(self, "_active_symbols", ()):
                    if alt_sym.casefold() != selected.symbol.casefold() and alt_sym.casefold() in self._specs:
                        alt_quote = self.market_data.get_latest_quote(alt_sym)
                        alt_age = self.market_data.get_quote_age_seconds(alt_sym) if alt_quote else None
                        if alt_age is not None and alt_age < 10.0:
                            logger.info(
                                "Symbol %s thị trường đóng cửa (báo giá cũ %.1fs). Tự động chuyển sang %s đang hoạt động.",
                                selected.symbol, age or -1, alt_sym
                            )
                            selected = self._specs[alt_sym.casefold()]
                            break

        self.store.save_selected_symbol(selected.symbol)
        self._selected_symbol = selected.symbol
        if hasattr(self.market_data, "settings") and self.market_data.settings is not None:
            self.market_data.settings.symbol = selected.symbol

        self._update_watchlist(positions)
        if not positions:
            self.recovery_complete = True
            self.recovery_error = None
            return

        self.recovery_complete = False
        self.recovery_error = None
        try:
            replay_symbols = {position.symbol for position in positions}
            for position in positions:
                spec = self._get_supported_spec(position.symbol)
                replay_symbols.update(self._conversion_symbols_for_spec(spec))
            self.market_data.set_watchlist(replay_symbols | {self.selected_symbol})

            end_msc = int(time.time() * 1000)
            earliest_opened = min(position.opened_at_msc for position in positions)
            iterators: dict[str, Any] = {}
            heap: list[tuple[int, int, str, Quote]] = []
            sequence = 0
            for symbol in sorted(replay_symbols):
                cursor = self.store.get_tick_cursor(symbol)
                start_msc = self._cursor_time_msc(cursor) if cursor else earliest_opened
                start_msc = max(start_msc, earliest_opened)
                if start_msc > end_msc:
                    continue
                iterator = self.market_data.replay_ticks(
                    symbol,
                    start_msc,
                    cursor,
                    end_msc,
                )
                iterators[symbol] = iterator
                try:
                    quote = await anext(iterator)
                except StopAsyncIteration:
                    continue
                heapq.heappush(heap, (quote.time_msc, sequence, symbol, quote))
                sequence += 1

            while heap:
                _, _, symbol, quote = heapq.heappop(heap)
                self.process_tick(quote)
                iterator = iterators[symbol]
                try:
                    next_quote = await anext(iterator)
                except StopAsyncIteration:
                    continue
                heapq.heappush(heap, (next_quote.time_msc, sequence, symbol, next_quote))
                sequence += 1
        except (HistoryUnavailableError, PaperTradingError, TradingUnavailableError) as exc:
            self.recovery_error = str(exc)
            self.recovery_complete = False
            logger.warning("Phục hồi paper trading chưa hoàn tất: %s", exc)
            return

        self.recovery_complete = True
        self.recovery_error = None
        self._update_watchlist()

    def select_symbol(self, symbol: str) -> None:
        requested = symbol.strip()
        if not requested:
            raise PaperTradingError("Symbol không được để trống.")
        if not self._specs:
            self._refresh_specs()
        spec = self._get_supported_spec(requested)
        self.store.save_selected_symbol(spec.symbol)
        self._selected_symbol = spec.symbol
        if hasattr(self.market_data, "settings") and self.market_data.settings is not None:
            self.market_data.settings.symbol = spec.symbol
        self._update_watchlist()

    def current_equity(self, quote_override: Quote | None = None) -> Decimal:
        account = self.store.get_account()
        unrealized = Decimal("0")
        for position in self.store.get_open_positions():
            spec = self._get_supported_spec(position.symbol)
            quote = (
                quote_override
                if quote_override is not None
                and position.symbol.casefold() == quote_override.symbol.casefold()
                else self._fresh_quote(position.symbol)
            )
            profit_to_usd = self._currency_to_usd(
                spec.currency_profit,
                quote.time_msc,
                live=True,
            )
            unrealized += unrealized_pnl(position, quote, spec, profit_to_usd)
        return account.balance + unrealized

    def equity_at(self, timestamp_msc: int) -> Decimal:
        if isinstance(timestamp_msc, bool) or not isinstance(timestamp_msc, int) or timestamp_msc < 0:
            raise TradingUnavailableError("Historical equity timestamp is invalid.")

        try:
            self._refresh_specs()
            historical_balance = self.store.get_account().balance
            historical_balance -= sum(
                (
                    trade.realized_pnl
                    for trade in self.store.get_history_closed_since(timestamp_msc + 1)
                ),
                Decimal("0"),
            )
            floating = Decimal("0")
            for position in self.store.get_positions_active_at(timestamp_msc):
                spec = self._get_supported_spec(position.symbol)
                quote = self._historical_quote(spec.symbol, timestamp_msc)
                for conversion_symbol in self._conversion_symbols_for_spec(spec):
                    self._historical_quote(conversion_symbol, timestamp_msc)
                profit_to_usd = self._currency_to_usd(
                    spec.currency_profit,
                    timestamp_msc,
                    live=False,
                )
                floating += unrealized_pnl(position, quote, spec, profit_to_usd)
            return historical_balance + floating
        except (PaperTradingError, TradingUnavailableError, MarketDataError):
            raise
        except Exception as exc:
            raise TradingUnavailableError(
                f"Historical equity reconstruction failed: {exc}"
            ) from exc

    def open_position_with_risk(
        self,
        symbol: str,
        side: Side,
        stop_loss: Decimal,
        take_profit: Decimal,
        origin: Literal["manual", "auto_smc"] = "auto_smc",
    ) -> PaperPosition:
        requested = symbol.strip()
        if not self.is_symbol_active(requested):
            raise PaperTradingError(
                f"Yêu cầu giao dịch phải khớp symbol đang được chọn ({self.selected_symbol}) hoặc active ({self._active_symbols})."
            )
        spec = self._get_supported_spec(requested)
        quote = self._fresh_quote(spec.symbol)
        self._require_daily_loss_allowed(quote.time_msc)
        profit_to_usd = self._currency_to_usd(
            spec.currency_profit,
            quote.time_msc,
            live=True,
        )
        snapped_sl = _snap_price(stop_loss, spec)
        snapped_tp = _snap_price(take_profit, spec)
        volume = size_volume_for_risk(
            side,
            entry_price(side, quote),
            snapped_sl,
            self.current_equity(),
            TRADE_RISK_FRACTION,
            spec,
            profit_to_usd,
        )
        return self.open_position(
            spec.symbol,
            side,
            volume,
            snapped_sl,
            snapped_tp,
            origin=origin,
        )

    def open_scalp_cycle_with_risk(
        self,
        symbol: str,
        side: Side,
        stop_loss: Decimal,
        frozen_atr: Decimal,
    ) -> tuple[PaperScalpCycle, PaperPosition]:
        with self._lock:
            requested = symbol.strip()
            if not self.is_symbol_active(requested):
                raise PaperTradingError(
                    f"Requested trade must match the selected symbol ({self.selected_symbol}) or active ({self._active_symbols})."
                )
            if self.store.get_active_scalp_cycle() is not None:
                raise PaperTradingError("An auto-managed cycle is already active.")
            spec = self._get_supported_spec(requested)
            quote = self._fresh_quote(spec.symbol)
            self._require_daily_loss_allowed(quote.time_msc)
            if not isinstance(frozen_atr, Decimal) or not frozen_atr.is_finite() or frozen_atr <= 0:
                raise PaperTradingError("Frozen ATR must be a positive finite decimal value.")
            initial_equity = self.current_equity()
            risk_budget = initial_equity * TRADE_RISK_FRACTION
            risk_conversion = self._currency_to_usd(
                spec.currency_profit,
                quote.time_msc,
                live=True,
            )
            first_fill_budget = risk_budget / Decimal("4")
            snapped_sl = _snap_price(stop_loss, spec)
            try:
                volume = size_volume_for_risk(
                    side,
                    entry_price(side, quote),
                    snapped_sl,
                    first_fill_budget,
                    Decimal("1"),
                    spec,
                    risk_conversion,
                )
            except PaperTradingError as exc:
                if str(exc) != "Risk budget cannot support the symbol's minimum volume.":
                    raise
                volume = size_volume_for_risk(
                    side,
                    entry_price(side, quote),
                    snapped_sl,
                    risk_budget,
                    Decimal("1"),
                    spec,
                    risk_conversion,
                )
            target = _scalp_take_profit(side, entry_price(side, quote), frozen_atr, quote, spec)
            preview = self.preview_order(
                spec.symbol,
                side,
                volume,
                snapped_sl,
                target,
            )
            cycle = PaperScalpCycle(
                cycle_id=str(uuid4()),
                symbol=spec.symbol,
                side=side,
                stop_loss=snapped_sl,
                frozen_atr=frozen_atr,
                initial_equity=initial_equity,
                risk_budget=risk_budget,
                take_profit=target,
                fill_count=1,
                opened_at_msc=quote.time_msc,
                status="active",
            )
            position = PaperPosition(
                position_id=str(uuid4()),
                symbol=spec.symbol,
                side=side,
                volume=volume,
                entry_price=preview.entry_price,
                stop_loss=snapped_sl,
                take_profit=target,
                opened_at_msc=quote.time_msc,
                margin_used=preview.margin_required,
            )
            self.store.open_scalp_cycle(cycle, position, quote.cursor)
            self._update_watchlist()
            return cycle, position

    def add_scalp_cycle_position_with_risk(
        self, cycle_id: str
    ) -> PaperPosition:
        with self._lock:
            self._require_ready_to_trade()
            cycle = self.store.get_active_scalp_cycle()
            if cycle is None or cycle.cycle_id != cycle_id:
                raise PaperTradingError("Active scalp cycle was not found.")
            if cycle.fill_count >= 4:
                raise PaperTradingError("Scalp cycle already has the maximum of four fills.")
            if not self.is_symbol_active(cycle.symbol):
                raise PaperTradingError(
                    f"Requested trade must match the selected symbol ({self.selected_symbol}) or active ({self._active_symbols})."
                )
            spec = self._get_supported_spec(cycle.symbol)
            quote = self._fresh_quote(cycle.symbol)
            self._require_daily_loss_allowed(quote.time_msc, quote=quote)
            positions = self.store.get_scalp_cycle_positions(cycle_id)
            if len(positions) != cycle.fill_count:
                raise PaperTradingError("Scalp cycle membership is incomplete.")
            profit_to_usd = self._currency_to_usd(
                spec.currency_profit,
                quote.time_msc,
                live=True,
            )
            risk_used = sum(
                (
                    abs(position.entry_price - cycle.stop_loss)
                    * position.volume
                    * spec.contract_size
                    * profit_to_usd
                    for position in positions
                ),
                Decimal("0"),
            )
            remaining_risk = cycle.risk_budget - risk_used
            if remaining_risk <= 0:
                raise PaperTradingError("No cycle risk budget remains for another fill.")

            candidate_entry = entry_price(cycle.side, quote)
            previous_volume = sum(
                (position.volume for position in positions), Decimal("0")
            )
            previous_average = sum(
                (position.entry_price * position.volume for position in positions),
                Decimal("0"),
            ) / previous_volume
            adverse = (
                candidate_entry < previous_average
                if cycle.side == "buy"
                else candidate_entry > previous_average
            )
            if not adverse:
                raise PaperTradingError(
                    "DCA requires price adverse to the cycle weighted-average entry."
                )

            volume = size_volume_for_risk(
                cycle.side,
                candidate_entry,
                cycle.stop_loss,
                remaining_risk,
                Decimal("1"),
                spec,
                profit_to_usd,
            )
            new_average = (
                previous_average * previous_volume + candidate_entry * volume
            ) / (previous_volume + volume)
            take_profit = _scalp_take_profit(
                cycle.side, new_average, cycle.frozen_atr, quote, spec
            )

            margin_to_usd = self._currency_to_usd(
                spec.currency_margin,
                quote.time_msc,
                live=True,
            )
            summary = self.account_summary()
            validate_open_order(
                cycle.side,
                volume,
                cycle.stop_loss,
                take_profit,
                quote,
                spec,
                summary.margin_available,
                margin_to_usd,
            )
            executable_price = entry_price(cycle.side, quote)
            margin = required_margin(
                spec,
                executable_price,
                volume,
                self.store.get_account().leverage,
                margin_to_usd,
            )
            position = PaperPosition(
                position_id=str(uuid4()),
                symbol=cycle.symbol,
                side=cycle.side,
                volume=volume,
                entry_price=executable_price,
                stop_loss=cycle.stop_loss,
                take_profit=take_profit,
                opened_at_msc=quote.time_msc,
                margin_used=margin,
            )
            added_risk = (
                abs(position.entry_price - cycle.stop_loss)
                * position.volume
                * spec.contract_size
                * profit_to_usd
            )
            if risk_used + added_risk > cycle.risk_budget:
                raise PaperTradingError("Cycle risk budget would be exceeded by this fill.")
            self.store.add_scalp_cycle_position(
                cycle_id,
                position,
                quote.cursor,
                take_profit=take_profit,
            )
            self._update_watchlist()
            return position

    def preview_scalp_cycle_add_with_risk(
        self, cycle_id: str
    ) -> tuple[Decimal, Decimal]:
        with self._lock:
            cycle = self.store.get_active_scalp_cycle()
            if cycle is None or cycle.cycle_id != cycle_id:
                raise PaperTradingError("Active scalp cycle was not found.")
            if cycle.fill_count >= 4:
                raise PaperTradingError("Scalp cycle already has the maximum of four fills.")
            spec = self._get_supported_spec(cycle.symbol)
            quote = self._fresh_quote(cycle.symbol)
            self._require_daily_loss_allowed(quote.time_msc)
            positions = self.store.get_scalp_cycle_positions(cycle_id)
            if len(positions) != cycle.fill_count:
                raise PaperTradingError("Scalp cycle membership is incomplete.")
            profit_to_usd = self._currency_to_usd(
                spec.currency_profit, quote.time_msc, live=True
            )
            risk_used = sum(
                (
                    abs(position.entry_price - cycle.stop_loss)
                    * position.volume
                    * spec.contract_size
                    * profit_to_usd
                    for position in positions
                ),
                Decimal("0"),
            )
            remaining_risk = cycle.risk_budget - risk_used
            if remaining_risk <= 0:
                raise PaperTradingError("No cycle risk budget remains for another fill.")
            candidate_entry = entry_price(cycle.side, quote)
            volume = size_volume_for_risk(
                cycle.side,
                candidate_entry,
                cycle.stop_loss,
                remaining_risk,
                Decimal("1"),
                spec,
                profit_to_usd,
            )
            candidate_target = _scalp_take_profit(
                cycle.side, candidate_entry, cycle.frozen_atr, quote, spec
            )
            preview = self.preview_order(
                cycle.symbol, cycle.side, volume, cycle.stop_loss, candidate_target
            )
            return preview.entry_price, volume

    def scalp_cycle_take_profit(
        self, cycle_id: str, average_entry: Decimal
    ) -> Decimal:
        with self._lock:
            cycle = self.store.get_active_scalp_cycle()
            if cycle is None or cycle.cycle_id != cycle_id:
                raise PaperTradingError("Active scalp cycle was not found.")
            quote = self._fresh_quote(cycle.symbol)
            spec = self._get_supported_spec(cycle.symbol)
            return _scalp_take_profit(
                cycle.side, average_entry, cycle.frozen_atr, quote, spec
            )

    def _historical_quote(self, symbol: str, timestamp_msc: int) -> Quote:
        timestamp = datetime.fromtimestamp(timestamp_msc / 1000, timezone.utc)
        store = ParquetTickStore(self.market_data.settings.parquet_dir)
        frame = store.load_range_sync(
            symbol,
            timestamp - timedelta(days=7),
            timestamp,
        )
        if frame.empty:
            raise TradingUnavailableError(
                f"Historical quote for {symbol} is unavailable at the daily baseline."
            )
        frame = frame.loc[frame["time_msc"] <= timestamp_msc]
        if frame.empty:
            raise TradingUnavailableError(
                f"Historical quote for {symbol} is unavailable at the daily baseline."
            )
        row = frame.iloc[-1]
        quote_time = int(row["time_msc"])
        if timestamp_msc - quote_time > int(MAX_QUOTE_AGE_SECONDS * 1000):
            raise TradingUnavailableError(
                f"Historical quote for {symbol} is too old to verify daily equity."
            )
        quote = Quote(
            symbol=symbol,
            time_msc=quote_time,
            bid=Decimal(str(row["bid"])),
            ask=Decimal(str(row["ask"])),
            cursor=json.dumps(
                {
                    "time_msc": quote_time,
                    "bid": str(row["bid"]),
                    "ask": str(row["ask"]),
                },
                sort_keys=True,
                separators=(",", ":"),
            ),
        )
        self._quotes[symbol] = quote
        return quote

    def _require_daily_loss_allowed(
        self, reference_msc: int, *, quote: Quote | None = None
    ) -> None:
        if getattr(self, "bypass_daily_loss", False):
            return
        start_dt, next_dt, checkpoint_key = get_current_session_checkpoint(reference_msc)
        state = self.store.get_auto_state()
        baseline = state.baseline_equity
        if state.baseline_date != checkpoint_key or baseline is None:
            boundary_msc = int(start_dt.timestamp() * 1000)
            baseline = self.equity_at(boundary_msc)
            if not isinstance(baseline, Decimal) or not baseline.is_finite() or baseline <= 0:
                raise TradingUnavailableError("Daily baseline equity is invalid.")
            self.store.save_auto_state(
                PaperAutoState(
                    enabled=state.enabled,
                    setup_json=state.setup_json,
                    baseline_date=checkpoint_key,
                    baseline_equity=baseline,
                    strategy_mode=state.strategy_mode,
                    timeframe_preset=state.timeframe_preset,
                    trigger_tf=state.trigger_tf,
                    setup_tf=state.setup_tf,
                    macro_tf=state.macro_tf,
                    displacement_mult=state.displacement_mult,
                    bypass_daily_loss=state.bypass_daily_loss,
                    buffer_atr_mult=getattr(state, "buffer_atr_mult", 0.8),
                    swing_left=getattr(state, "swing_left", 2),
                    max_penetration_atr=getattr(state, "max_penetration_atr", 1.0),
                    min_wick_body_ratio=getattr(state, "min_wick_body_ratio", 1.2),
                    eqh_tolerance_atr=getattr(state, "eqh_tolerance_atr", 0.12),
                )
            )
        equity = self.current_equity(quote_override=quote)
        if daily_loss_reached(baseline, equity, DAILY_LOSS_FRACTION):
            raise PaperTradingError(
                f"Session loss limit reached; new entries blocked until {next_dt.strftime('%H:%M')}."
            )

    def set_bypass_daily_loss(self, bypass: bool, reset_capital: bool = True) -> None:
        with self._lock:
            self.bypass_daily_loss = bool(bypass)
            state = self.store.get_auto_state()
            now_iso = datetime.now(timezone.utc).astimezone(HCM).date().isoformat()
            if bypass and reset_capital:
                self.store.reset_balance_and_baseline(
                    new_balance=Decimal("500"),
                    baseline_date=now_iso,
                )
            self.store.save_auto_state(
                PaperAutoState(
                    enabled=state.enabled,
                    setup_json=state.setup_json,
                    baseline_date=now_iso if (bypass and reset_capital) else state.baseline_date,
                    baseline_equity=Decimal("500") if (bypass and reset_capital) else state.baseline_equity,
                    strategy_mode=state.strategy_mode,
                    timeframe_preset=state.timeframe_preset,
                    trigger_tf=state.trigger_tf,
                    setup_tf=state.setup_tf,
                    macro_tf=state.macro_tf,
                    displacement_mult=state.displacement_mult,
                    bypass_daily_loss=bool(bypass),
                    buffer_atr_mult=getattr(state, "buffer_atr_mult", 0.8),
                    swing_left=getattr(state, "swing_left", 2),
                    max_penetration_atr=getattr(state, "max_penetration_atr", 1.0),
                    min_wick_body_ratio=getattr(state, "min_wick_body_ratio", 1.2),
                    eqh_tolerance_atr=getattr(state, "eqh_tolerance_atr", 0.12),
                )
            )

    def preview_order(
        self,
        symbol: str,
        side: Side,
        volume: Decimal,
        stop_loss: Decimal | None = None,
        take_profit: Decimal | None = None,
    ) -> OrderPreview:
        self._require_ready_to_trade()
        requested = symbol.strip()
        if not self.is_symbol_active(requested):
            raise PaperTradingError(
                f"Yêu cầu giao dịch phải khớp symbol đang được chọn ({self.selected_symbol}) hoặc active ({self._active_symbols})."
            )
        spec = self._get_supported_spec(requested)
        quote = self._fresh_quote(spec.symbol)
        self._require_daily_loss_allowed(quote.time_msc)
        margin_to_usd = self._currency_to_usd(
            spec.currency_margin,
            quote.time_msc,
            live=True,
        )
        executable_price = entry_price(side, quote)
        default_sl, default_tp = _default_manual_sl_tp(side, executable_price, spec)
        resolved_sl = default_sl if stop_loss is None else stop_loss
        resolved_tp = default_tp if take_profit is None else take_profit
        account = self.store.get_account()
        summary = self.account_summary()
        validate_open_order(
            side,
            volume,
            resolved_sl,
            resolved_tp,
            quote,
            spec,
            summary.margin_available,
            margin_to_usd,
        )
        margin = required_margin(
            spec,
            executable_price,
            volume,
            account.leverage,
            margin_to_usd,
        )
        return OrderPreview(
            symbol=spec.symbol,
            side=side,
            volume=volume,
            entry_price=executable_price,
            margin_required=margin,
            margin_available=summary.margin_available,
            stop_loss=resolved_sl,
            take_profit=resolved_tp,
        )

    def open_position(
        self,
        symbol: str,
        side: Side,
        volume: Decimal,
        stop_loss: Decimal | None = None,
        take_profit: Decimal | None = None,
        origin: Literal["manual", "auto_smc"] = "manual",
    ) -> PaperPosition:
        with self._lock:
            preview = self.preview_order(symbol, side, volume, stop_loss, take_profit)
            quote = self._fresh_quote(preview.symbol)
            assert preview.stop_loss is not None and preview.take_profit is not None
            position = PaperPosition(
                position_id=str(uuid4()),
                symbol=preview.symbol,
                side=side,
                volume=volume,
                entry_price=preview.entry_price,
                stop_loss=preview.stop_loss,
                take_profit=preview.take_profit,
                opened_at_msc=quote.time_msc,
                margin_used=preview.margin_required,
            )
            self.store.open_position(position, cursor=quote.cursor, origin=origin)
            self._update_watchlist()
            if origin != "manual":
                self._notify_position_opened(position, origin)
            return position

    def close_scalp_cycle(
        self,
        cycle_id: str,
        reason: Literal["stop_loss", "take_profit", "manual"],
        quote: Quote,
    ) -> list[PaperTrade]:
        with self._lock:
            cycle = self.store.get_active_scalp_cycle()
            if cycle is None or cycle.cycle_id != cycle_id:
                raise PaperTradingError("Active scalp cycle was not found.")
            if reason not in ("stop_loss", "take_profit", "manual"):
                raise PaperTradingError(f"Unsupported cycle close reason: {reason!r}.")
            if quote.symbol.casefold() != cycle.symbol.casefold():
                raise PaperTradingError("Quote symbol does not match the scalp cycle.")
            positions = self.store.get_scalp_cycle_positions(cycle_id)
            if not positions or len(positions) != cycle.fill_count:
                raise PaperTradingError("Scalp cycle membership is incomplete.")
            if reason != "manual":
                exit_result = protective_exit(positions[0], quote)
                if exit_result is None or exit_result[1] != reason:
                    raise PaperTradingError("Cycle protection has not been reached at this quote.")
            spec = self._get_supported_spec(cycle.symbol)
            profit_to_usd = self._currency_to_usd(
                spec.currency_profit,
                quote.time_msc,
                live=False,
            )
            exit_price = quote.bid if cycle.side == "buy" else quote.ask
            trades = [
                PaperTrade(
                    position=position,
                    exit_price=exit_price,
                    closed_at_msc=quote.time_msc,
                    reason=reason,
                    realized_pnl=unrealized_pnl(position, quote, spec, profit_to_usd),
                )
                for position in positions
            ]
            self.store.close_scalp_cycle(cycle_id, trades, quote.time_msc)
            self.store.set_tick_cursor(cycle.symbol, quote.cursor)
            self._update_watchlist()
            for trade in trades:
                self._notify_position_closed(trade)
            return trades

    def close_position(self, position_id: str) -> PaperTrade:
        with self._lock:
            position = next(
                (
                    candidate
                    for candidate in self.store.get_open_positions()
                    if candidate.position_id == position_id
                ),
                None,
            )
            if position is None:
                if any(
                    trade.position.position_id == position_id
                    for trade in self.store.get_history(limit=10_000)
                ):
                    raise PositionAlreadyClosedError("Position has already been closed.")
                raise PositionNotFoundError("Open position was not found.")

            quote = self._fresh_quote(position.symbol)
            if self.store.get_position_origin(position_id) == "auto_scalp":
                cycle = self.store.get_active_scalp_cycle()
                if cycle is None or all(
                    member.position_id != position_id
                    for member in self.store.get_scalp_cycle_positions(cycle.cycle_id)
                ):
                    raise PaperTradingError("Active scalp cycle membership is incomplete.")
                trades = self.close_scalp_cycle(cycle.cycle_id, "manual", quote)
                return next(trade for trade in trades if trade.position.position_id == position_id)
            spec = self._get_supported_spec(position.symbol)
            profit_to_usd = self._currency_to_usd(
                spec.currency_profit,
                quote.time_msc,
                live=True,
            )
            realized = unrealized_pnl(position, quote, spec, profit_to_usd)
            close_price = quote.bid if position.side == "buy" else quote.ask
            trade = PaperTrade(
                position=position,
                exit_price=close_price,
                closed_at_msc=quote.time_msc,
                reason="manual",
                realized_pnl=realized,
            )
            self.store.close_position(position_id, trade)
            self.store.set_tick_cursor(position.symbol, quote.cursor)
            self._update_watchlist()
            self._notify_position_closed(trade)
            return trade

    def process_tick(self, quote: Quote) -> None:
        with self._lock:
            self._quotes[quote.symbol] = quote
            try:
                cycle = self.store.get_active_scalp_cycle()
                if cycle is not None and cycle.symbol.casefold() == quote.symbol.casefold():
                    cycle_positions = self.store.get_scalp_cycle_positions(cycle.cycle_id)
                    if not cycle_positions or len(cycle_positions) != cycle.fill_count:
                        raise PaperTradingError("Scalp cycle membership is incomplete.")
                    exit_result = protective_exit(cycle_positions[0], quote)
                    if exit_result is not None:
                        self.close_scalp_cycle(cycle.cycle_id, exit_result[1], quote)

                for position in self.store.get_open_positions():
                    if position.symbol.casefold() != quote.symbol.casefold():
                        continue
                    if self.store.get_position_origin(position.position_id) == "auto_scalp":
                        continue
                    exit_result = protective_exit(position, quote)
                    if exit_result is not None:
                        exit_price, reason = exit_result
                        spec = self._get_supported_spec(position.symbol)
                        profit_to_usd = self._currency_to_usd(
                            spec.currency_profit,
                            quote.time_msc,
                            live=False,
                        )
                        pnl = unrealized_pnl(position, quote, spec, profit_to_usd)
                        trade = PaperTrade(
                            position=position,
                            exit_price=exit_price,
                            closed_at_msc=quote.time_msc,
                            reason=reason,
                            realized_pnl=pnl,
                        )
                        self.store.close_position(position.position_id, trade)
                        self._notify_position_closed(trade)
                        continue

                    # Auto Break-Even Trailing: dời SL về hòa vốn khi giá chạy đạt 1.2R (Swing Intraday)
                    try:
                        spec = self._get_supported_spec(position.symbol)
                        current_price = quote.bid if position.side == "buy" else quote.ask
                        triggered, new_sl = check_break_even_trigger(
                            position.side,
                            position.entry_price,
                            position.stop_loss,
                            current_price,
                            offset=spec.tick_size,
                        )
                        if triggered and new_sl is not None:
                            self.store.update_position_stop_loss(position.position_id, new_sl)
                            position = PaperPosition(
                                position_id=position.position_id,
                                symbol=position.symbol,
                                side=position.side,
                                volume=position.volume,
                                entry_price=position.entry_price,
                                stop_loss=new_sl,
                                take_profit=position.take_profit,
                                opened_at_msc=position.opened_at_msc,
                                margin_used=position.margin_used,
                            )
                            logger.info(
                                "Auto Break-Even: Đã dời SL vị thế %s (%s %s) về hòa vốn %s (giá hiện tại %s).",
                                position.position_id,
                                position.side,
                                position.symbol,
                                new_sl,
                                current_price,
                            )
                            if self.store.get_position_origin(position.position_id) != "manual":
                                self._notify_break_even(position, new_sl)

                        # Momentum TP Extension + Profit-Lock SL khi giá tiệm cận >= 85% TP
                        tp_ext_counts = getattr(self, "_paper_tp_extensions", None)
                        if tp_ext_counts is None:
                            tp_ext_counts = {}
                            self._paper_tp_extensions = tp_ext_counts
                        ext_cnt = int(tp_ext_counts.get(position.position_id, 0) or 0)
                        if position.take_profit > Decimal("0") and ext_cnt < MAX_TP_EXTENSIONS:
                            tp_span = (
                                position.take_profit - position.entry_price
                                if position.side == "buy"
                                else position.entry_price - position.take_profit
                            )
                            fav = (
                                current_price - position.entry_price
                                if position.side == "buy"
                                else position.entry_price - current_price
                            )
                            if tp_span > Decimal("0") and fav >= tp_span * NEAR_TP_TRIGGER_FRACTION:
                                from .ohlcv_store import ParquetOHLCVStore

                                ohlcv_dir = getattr(getattr(self.market_data, "settings", None), "ohlcv_dir", "data/ohlcv")
                                ohlcv_store = ParquetOHLCVStore(ohlcv_dir)
                                target_tf = "15min"
                                try:
                                    if str(self.store.get_position_origin(position.position_id)).startswith("auto"):
                                        cand_tf = str(getattr(self.store.get_auto_state(position.symbol), "trigger_tf", "") or "").strip()
                                        if cand_tf:
                                            target_tf = cand_tf
                                except Exception:
                                    target_tf = "15min"
                                frame_15m = ohlcv_store.load_frame(target_tf, position.symbol)
                                if (frame_15m is None or frame_15m.empty) and target_tf != "15min":
                                    frame_15m = ohlcv_store.load_frame("15min", position.symbol)
                                ext_ok, ext_sl, ext_tp, ext_note = check_momentum_tp_extension(
                                    side=position.side,
                                    entry=position.entry_price,
                                    current_sl=position.stop_loss,
                                    current_tp=position.take_profit,
                                    current_price=current_price,
                                    frame_15m=frame_15m,
                                    extension_count=ext_cnt,
                                )
                                if ext_ok and ext_sl is not None and ext_tp is not None:
                                    from .smc_risk import compute_partial_close_volume

                                    part_vol = Decimal("0")
                                    rem_vol = position.volume
                                    did_partial = False
                                    if ext_cnt == 0:
                                        part_vol, rem_vol = compute_partial_close_volume(
                                            position.volume, spec.volume_min, spec.volume_step
                                        )
                                        if part_vol > Decimal("0"):
                                            re_ok, re_sl, re_tp, re_note = check_momentum_tp_extension(
                                                side=position.side,
                                                entry=position.entry_price,
                                                current_sl=position.stop_loss,
                                                current_tp=position.take_profit,
                                                current_price=current_price,
                                                frame_15m=frame_15m,
                                                extension_count=ext_cnt,
                                                partial_closed=True,
                                            )
                                            if re_ok and re_sl is not None and re_tp is not None:
                                                ext_sl, ext_tp, ext_note = re_sl, re_tp, re_note
                                                did_partial = True

                                    snapped_sl = _snap_price(ext_sl, spec)
                                    snapped_tp = _snap_price(ext_tp, spec)
                                    old_tp = position.take_profit
                                    if did_partial:
                                        profit_to_usd = self._currency_to_usd(
                                            spec.currency_profit, quote.time_msc, live=False
                                        )
                                        part_pos = PaperPosition(
                                            position_id=position.position_id,
                                            symbol=position.symbol,
                                            side=position.side,
                                            volume=part_vol,
                                            entry_price=position.entry_price,
                                            stop_loss=position.stop_loss,
                                            take_profit=position.take_profit,
                                            opened_at_msc=position.opened_at_msc,
                                            margin_used=Decimal("0"),
                                        )
                                        part_pnl = unrealized_pnl(part_pos, quote, spec, profit_to_usd)
                                        self.store.realize_partial_close(
                                            position.position_id, rem_vol, part_pnl, snapped_sl, snapped_tp
                                        )
                                    else:
                                        self.store.update_position_protection(position.position_id, snapped_sl, snapped_tp)
                                    tp_ext_counts[position.position_id] = ext_cnt + 1
                                    if self.store.get_position_origin(position.position_id) != "manual":
                                        settings_obj = getattr(self.market_data, "settings", None)
                                        if settings_obj is not None:
                                            from .notifier import notify_tp_extended

                                            notify_tp_extended(
                                                settings_obj,
                                                position,
                                                old_tp=old_tp,
                                                new_tp=snapped_tp,
                                                new_sl=snapped_sl,
                                                step_note=ext_note,
                                                partial_closed_vol=part_vol if did_partial else None,
                                                remaining_vol=rem_vol if did_partial else None,
                                            )
                                elif ext_cnt == 0:
                                    from .smc_risk import check_defensive_profit_lock

                                    def_ok, def_sl, def_note = check_defensive_profit_lock(
                                        side=position.side,
                                        entry=position.entry_price,
                                        current_sl=position.stop_loss,
                                        current_tp=position.take_profit,
                                        current_price=current_price,
                                        frame_15m=frame_15m,
                                    )
                                    if def_ok and def_sl is not None:
                                        snapped_def_sl = _snap_price(def_sl, spec)
                                        self.store.update_position_stop_loss(position.position_id, snapped_def_sl)
                                        if self.store.get_position_origin(position.position_id) != "manual":
                                            settings_obj = getattr(self.market_data, "settings", None)
                                            if settings_obj is not None:
                                                from .notifier import notify_defensive_profit_lock

                                                notify_defensive_profit_lock(
                                                    settings_obj,
                                                    position,
                                                    new_sl=snapped_def_sl,
                                                    note=def_note,
                                                )
                    except Exception as be_exc:
                        logger.warning("Lỗi xử lý Break-Even/TP-Ext cho vị thế %s: %s", position.position_id, be_exc)

                self.store.set_tick_cursor(quote.symbol, quote.cursor)
            except (PaperTradingError, TradingUnavailableError) as exc:
                self.recovery_complete = False
                self.recovery_error = str(exc)
                raise
            self._update_watchlist()

    def account_summary(self) -> PaperAccountSummary:
        account = self.store.get_account()
        positions = self.store.get_open_positions()
        unrealized = Decimal("0")
        margin_used = Decimal("0")
        for position in positions:
            quote = self._quote_for_account(position.symbol)
            spec = self._get_supported_spec(position.symbol)
            profit_to_usd = self._currency_to_usd(
                spec.currency_profit,
                quote.time_msc,
                live=True,
            )
            unrealized += unrealized_pnl(position, quote, spec, profit_to_usd)
            margin_used += position.margin_used
        equity = account.balance + unrealized
        return PaperAccountSummary(
            balance=account.balance,
            equity=equity,
            margin_used=margin_used,
            margin_available=equity - margin_used,
            leverage=account.leverage,
        )

    def open_positions(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for position in self.store.get_open_positions():
            pnl: Decimal | None = None
            quote_error: str | None = None
            try:
                quote = self._quote_for_account(position.symbol)
                spec = self._get_supported_spec(position.symbol)
                profit_to_usd = self._currency_to_usd(
                    spec.currency_profit,
                    quote.time_msc,
                    live=True,
                )
                pnl = unrealized_pnl(position, quote, spec, profit_to_usd)
            except (PaperTradingError, TradingUnavailableError) as exc:
                quote_error = str(exc)
            try:
                origin = self.store.get_position_origin(position.position_id)
            except Exception:
                origin = "manual"
            rows.append(
                {
                    **_position_data(position),
                    "origin": origin,
                    "unrealized_pnl": _decimal_text(pnl) if pnl is not None else None,
                    "quote_error": quote_error,
                }
            )
        return rows

    def pending_orders(self) -> list[dict[str, Any]]:
        return []

    def cancel_pending_order(self, order_id: str) -> dict[str, Any]:
        raise PaperTradingError(f"Không tìm thấy lệnh chờ #{order_id} trong chế độ Paper.")

    def status(self) -> dict[str, Any]:
        quote_age = self.market_data.get_quote_age_seconds(self.selected_symbol)
        quote = self.market_data.get_latest_quote(self.selected_symbol)
        if quote is not None:
            quote_age = self.market_data.get_quote_age_seconds(self.selected_symbol)
        symbol_error = None
        try:
            self._get_supported_spec(self.selected_symbol)
        except (MarketDataError, PaperTradingError) as exc:
            symbol_error = str(exc)
        connection_error = getattr(self.market_data, "connection_error", None)
        recovery_error = self.recovery_error or connection_error
        can_open = (
            self.market_data.connected
            and self.recovery_complete
            and recovery_error is None
            and symbol_error is None
            and quote is not None
            and quote_age is not None
            and quote_age <= MAX_QUOTE_AGE_SECONDS
        )
        return {
            "trading_mode": "paper",
            "connected": bool(self.market_data.connected),
            "recovery_complete": self.recovery_complete,
            "recovery_error": recovery_error,
            "selected_symbol": self.selected_symbol,
            "quote_age_seconds": quote_age,
            "bid": _decimal_text(quote.bid) if quote is not None else None,
            "ask": _decimal_text(quote.ask) if quote is not None else None,
            "can_open": can_open,
            "symbol_error": symbol_error,
            "scalp_cycle": self.scalp_cycle_status(),
        }

    def scalp_cycle_status(self) -> dict[str, Any] | None:
        cycle = self.store.get_latest_scalp_cycle()
        if cycle is None:
            return None
        planned_loss: Decimal | None = None
        if cycle.status == "active":
            try:
                positions = self.store.get_scalp_cycle_positions(cycle.cycle_id)
                quote = self._quote_for_account(cycle.symbol)
                spec = self._get_supported_spec(cycle.symbol)
                profit_to_usd = self._currency_to_usd(
                    spec.currency_profit,
                    quote.time_msc,
                    live=True,
                )
                planned_loss = sum(
                    (
                        abs(position.entry_price - cycle.stop_loss)
                        * position.volume
                        * spec.contract_size
                        * profit_to_usd
                        for position in positions
                    ),
                    Decimal("0"),
                )
            except (PaperTradingError, TradingUnavailableError):
                planned_loss = None
        return {
            "cycle_id": cycle.cycle_id,
            "status": cycle.status,
            "risk_budget": _decimal_text(cycle.risk_budget),
            "planned_loss_to_stop": (
                None if planned_loss is None else _decimal_text(planned_loss)
            ),
            "actual_realized_pnl": (
                None
                if cycle.realized_pnl is None
                else _decimal_text(cycle.realized_pnl)
            ),
        }

    def symbol_status(self) -> list[dict[str, Any]]:
        return [
            {
                **_symbol_data(spec),
                "supported": self._symbol_error(spec) is None,
                "reason": self._symbol_error(spec),
                "selected": spec.symbol.casefold() == self.selected_symbol.casefold(),
                "quote_age_seconds": self.market_data.get_quote_age_seconds(spec.symbol),
            }
            for spec in self._refresh_specs()
        ]

    def history(self, limit: int = 100) -> list[dict[str, Any]]:
        return [_trade_data(trade) for trade in self.store.get_history(limit)]

    def mark_runtime_error(self, message: str) -> None:
        self.recovery_error = message
        self.recovery_complete = False

    def _require_ready_to_trade(self) -> None:
        if not self.market_data.connected:
            raise TradingUnavailableError("MT5 chưa kết nối.")
        if not self.recovery_complete or self.recovery_error:
            raise TradingUnavailableError(
                self.recovery_error or "Đang phục hồi dữ liệu lịch sử MT5."
            )

    def _fresh_quote(self, symbol: str) -> Quote:
        if not self.market_data.connected:
            raise TradingUnavailableError("MT5 chưa kết nối.")
        quote = self.market_data.get_latest_quote(symbol)
        if quote is None:
            raise TradingUnavailableError(f"Chưa có báo giá mới cho {symbol}.")
        age = self.market_data.get_quote_age_seconds(symbol)
        if age is None or age > MAX_QUOTE_AGE_SECONDS:
            raise TradingUnavailableError(f"Báo giá {symbol} đã cũ; không thể giao dịch.")
        self._quotes[symbol] = quote
        return quote

    def _quote_for_account(self, symbol: str) -> Quote:
        quote = self.market_data.get_latest_quote(symbol)
        if quote is None:
            quote = self._quotes.get(symbol)
        if quote is None:
            raise TradingUnavailableError(f"Chưa có báo giá cho vị thế {symbol}.")
        return quote

    def _currency_to_usd(self, currency: str, as_of_msc: int, *, live: bool) -> Decimal:
        normalized = currency.upper()
        if normalized in USD_EQUIVALENT_CURRENCIES:
            return Decimal("1")

        adjacency: dict[str, list[tuple[str, SymbolSpec, bool]]] = {}
        for spec in self._specs.values():
            base = spec.currency_base.upper()
            profit = spec.currency_profit.upper()
            if not base or not profit:
                continue
            adjacency.setdefault(base, []).append((profit, spec, True))
            adjacency.setdefault(profit, []).append((base, spec, False))

        queue = deque([(normalized, Decimal("1"))])
        visited = {normalized}
        while queue:
            current, rate = queue.popleft()
            for next_currency, spec, base_to_profit in adjacency.get(current, []):
                if next_currency in visited:
                    continue
                quote = self._conversion_quote(spec.symbol, as_of_msc, live=live)
                if quote is None:
                    continue
                edge_rate = quote.bid if base_to_profit else Decimal("1") / quote.ask
                converted_rate = rate * edge_rate
                if next_currency == USD_CURRENCY:
                    return converted_rate
                visited.add(next_currency)
                queue.append((next_currency, converted_rate))
        raise TradingUnavailableError(
            f"Không có báo giá quy đổi {normalized} sang USD đủ mới."
        )

    def _conversion_quote(
        self,
        symbol: str,
        as_of_msc: int,
        *,
        live: bool,
    ) -> Quote | None:
        quote = self._quotes.get(symbol)
        if live:
            latest = self.market_data.get_latest_quote(symbol)
            if latest is not None:
                quote = latest
                self._quotes[symbol] = latest
        if quote is None or quote.time_msc > as_of_msc:
            return None
        if live:
            age = self.market_data.get_quote_age_seconds(symbol)
            if age is None or age > MAX_QUOTE_AGE_SECONDS:
                return None
        elif as_of_msc - quote.time_msc > int(MAX_QUOTE_AGE_SECONDS * 1000):
            return None
        if quote.bid <= 0 or quote.ask <= 0:
            return None
        return quote

    def _refresh_specs(self) -> list[SymbolSpec]:
        specs = self.market_data.get_symbols()
        self._specs = {spec.symbol.casefold(): spec for spec in specs}
        return specs

    def _get_supported_spec(self, symbol: str) -> SymbolSpec:
        spec = self._specs.get(symbol.casefold())
        if spec is None:
            self._refresh_specs()
            spec = self._specs.get(symbol.casefold())
        if spec is None:
            raise PaperTradingError(f"MT5 không hỗ trợ symbol {symbol}.")
        reason = self._symbol_error(spec)
        if reason is not None:
            raise PaperTradingError(reason)
        return spec

    def _symbol_error(self, spec: SymbolSpec) -> str | None:
        if spec.trade_calc_mode not in SUPPORTED_TRADE_CALC_MODES:
            return f"Chế độ tính MT5 {spec.trade_calc_mode} chưa được hỗ trợ."
        if not spec.currency_base or not spec.currency_profit or not spec.currency_margin:
            return "Metadata tiền tệ của symbol chưa đầy đủ."
        if spec.currency_margin not in {spec.currency_base, spec.currency_profit}:
            return f"Đồng tiền ký quỹ {spec.currency_margin} chưa được hỗ trợ."
        for currency in (spec.currency_profit, spec.currency_margin):
            try:
                self._conversion_symbols(currency)
            except PaperTradingError as exc:
                return str(exc)
        return None

    def _conversion_symbols_for_spec(self, spec: SymbolSpec) -> set[str]:
        symbols: set[str] = set()
        for currency in (spec.currency_profit, spec.currency_margin):
            symbols.update(self._conversion_symbols(currency))
        return symbols

    def _conversion_symbols(self, currency: str) -> set[str]:
        start = currency.upper()
        if start in USD_EQUIVALENT_CURRENCIES:
            return set()
        adjacency: dict[str, list[tuple[str, str]]] = {}
        for spec in self._specs.values():
            base = spec.currency_base.upper()
            profit = spec.currency_profit.upper()
            if not base or not profit:
                continue
            adjacency.setdefault(base, []).append((profit, spec.symbol))
            adjacency.setdefault(profit, []).append((base, spec.symbol))

        queue = deque([(start, set())])
        visited = {start}
        while queue:
            current, path = queue.popleft()
            for next_currency, symbol in adjacency.get(current, []):
                if next_currency in visited:
                    continue
                next_path = path | {symbol}
                if next_currency == USD_CURRENCY:
                    return next_path
                visited.add(next_currency)
                queue.append((next_currency, next_path))
        raise PaperTradingError(f"Không có cặp symbol để quy đổi {start} sang USD.")

    def _update_watchlist(self, positions: list[PaperPosition] | None = None) -> None:
        open_positions = positions if positions is not None else self.store.get_open_positions()
        symbols = {self.selected_symbol} | set(getattr(self, "_active_symbols", set()))
        configured_symbol = (self.market_data.settings.symbol or "").strip().casefold()
        default_spec = self._specs.get(configured_symbol) if configured_symbol else None
        if default_spec is not None:
            symbols.add(default_spec.symbol)
        symbols.update(
            self._specs[position.symbol.casefold()].symbol
            if position.symbol.casefold() in self._specs
            else position.symbol
            for position in open_positions
        )
        for symbol in tuple(symbols):
            spec = self._specs.get(symbol.casefold())
            if spec is None:
                continue
            try:
                symbols.update(self._conversion_symbols_for_spec(spec))
            except PaperTradingError:
                continue
        self.market_data.set_watchlist(symbols)

    def _notify_position_opened(self, position: PaperPosition, origin: str = "manual") -> None:
        try:
            settings = getattr(self.market_data, "settings", None)
            if settings is not None:
                from .notifier import notify_position_opened
                notify_position_opened(settings, position, origin)
        except Exception as exc:
            logger.warning("Không thể gửi thông báo mở vị thế qua Telegram: %s", exc)

    def _notify_position_closed(self, trade: PaperTrade) -> None:
        try:
            settings = getattr(self.market_data, "settings", None)
            if settings is not None:
                from .notifier import notify_position_closed
                notify_position_closed(settings, trade)
        except Exception as exc:
            logger.warning("Không thể gửi thông báo đóng vị thế qua Telegram: %s", exc)
        try:
            export_trade_history_md(self.store)
        except Exception as exc:
            logger.debug("Không thể cập nhật trade_history.md: %s", exc)

    def _notify_break_even(self, position: PaperPosition, new_sl: Decimal) -> None:
        try:
            settings = getattr(self.market_data, "settings", None)
            if settings is not None:
                from .notifier import notify_break_even_triggered
                notify_break_even_triggered(settings, position, new_sl)
        except Exception as exc:
            logger.warning("Không thể gửi thông báo Break-Even qua Telegram: %s", exc)

    @staticmethod
    def _cursor_time_msc(cursor: str) -> int:
        try:
            value = json.loads(cursor)["time_msc"]
            return int(value)
        except (KeyError, TypeError, ValueError):
            raise PaperTradingError("Tick cursor lưu trong DB không hợp lệ.")


router = APIRouter(prefix="/api/paper")


def _service(request: Request) -> PaperTradingService:
    service = getattr(request.app.state, "trading_service", None) or getattr(request.app.state, "paper_service", None)
    if not isinstance(service, PaperTradingService):
        raise HTTPException(status_code=503, detail="Trading service chưa sẵn sàng.")
    return service


def _auto_engine(request: Request, symbol: str | None = None) -> Any:
    engine = getattr(request.app.state, "smc_auto_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="SMC auto engine chưa sẵn sàng.")
    if hasattr(engine, "get_engine"):
        sym = symbol
        if not sym:
            service = getattr(request.app.state, "paper_service", None)
            sym = getattr(service, "selected_symbol", None)
        if sym:
            sub = engine.get_engine(sym)
            if sub is not None:
                return sub
    return engine


def _http_error(exc: Exception) -> HTTPException:
    if isinstance(exc, (TradingUnavailableError, MarketDataError)):
        return HTTPException(status_code=503, detail=str(exc))
    if isinstance(exc, PositionAlreadyClosedError):
        return HTTPException(status_code=409, detail=str(exc))
    if isinstance(exc, PositionNotFoundError):
        return HTTPException(status_code=404, detail=str(exc))
    if isinstance(exc, PaperTradingError):
        return HTTPException(status_code=400, detail=str(exc))
    logger.exception("Paper trading request failed: %s", exc)
    return HTTPException(status_code=500, detail="Lỗi xử lý paper trading.")


@router.get("/status")
def get_status(request: Request) -> dict[str, Any]:
    return _service(request).status()


@router.get("/symbols")
def get_symbols(request: Request) -> list[dict[str, Any]]:
    try:
        return _service(request).symbol_status()
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/watch")
def watch_symbol(payload: WatchRequest, request: Request) -> dict[str, str]:
    try:
        service = _service(request)
        service.select_symbol(payload.symbol)
        engine = getattr(request.app.state, "smc_auto_engine", None)
        if engine is not None:
            engine.on_symbol_changed(service.selected_symbol)
            engine.schedule_history_warmup(service.selected_symbol)
        return {"selected_symbol": service.selected_symbol}
    except Exception as exc:
        raise _http_error(exc) from exc


@router.get("/auto/status")
def get_auto_status(request: Request, symbol: str | None = None) -> Any:
    try:
        engine = _auto_engine(request, symbol=symbol)
        if hasattr(engine, "status"):
            try:
                return engine.status(symbol=symbol)
            except TypeError:
                return engine.status()
        return engine.status()
    except HTTPException:
        raise
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/auto/control")
def control_auto(payload: AutoControlRequest, request: Request) -> Any:
    try:
        engine = _auto_engine(request, symbol=payload.symbol)
        if payload.action == "enable":
            status = engine.set_enabled(True)
        elif payload.action == "disable":
            status = engine.set_enabled(False)
        elif payload.action == "pause":
            status = engine.pause()
        else:
            status = engine.resume()
        return status
    except HTTPException:
        raise
    except Exception as exc:
        if isinstance(exc, (TradingUnavailableError, MarketDataError, PaperTradingError)):
            raise _http_error(exc) from exc
        logger.exception("SMC auto control failed: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/auto/strategy")
def set_auto_strategy(payload: AutoStrategyRequest, request: Request) -> Any:
    try:
        engine = _auto_engine(request, symbol=payload.symbol)
        return engine.set_strategy_mode(payload.strategy_mode)
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        if isinstance(exc, (TradingUnavailableError, MarketDataError, PaperTradingError)):
            raise _http_error(exc) from exc
        logger.exception("SMC auto strategy selection failed: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/auto/timeframes")
def set_auto_timeframe_preset(payload: AutoTimeframeRequest, request: Request) -> Any:
    try:
        logger.info(
            "API /auto/timeframes: symbol=%s, trigger=%s, setup=%s, macro=%s, preset=%s, disp=%s, buffer_atr_mult=%s, swing_left=%s, max_pen=%s, min_wick=%s, eqh_tol=%s",
            payload.symbol, payload.trigger_tf, payload.setup_tf, payload.macro_tf, payload.timeframe_preset, payload.displacement_mult,
            payload.buffer_atr_mult, payload.swing_left, payload.max_penetration_atr, payload.min_wick_body_ratio, payload.eqh_tolerance_atr,
        )
        engine = _auto_engine(request, symbol=payload.symbol)
        if payload.trigger_tf and payload.setup_tf and payload.macro_tf:
            return engine.set_custom_timeframes(
                trigger_tf=payload.trigger_tf,
                setup_tf=payload.setup_tf,
                macro_tf=payload.macro_tf,
                preset=payload.timeframe_preset,
                displacement_mult=payload.displacement_mult,
                buffer_atr_mult=payload.buffer_atr_mult,
                swing_left=payload.swing_left,
                max_penetration_atr=payload.max_penetration_atr,
                min_wick_body_ratio=payload.min_wick_body_ratio,
                eqh_tolerance_atr=payload.eqh_tolerance_atr,
            )
        if payload.displacement_mult is not None and hasattr(engine, "set_displacement_mult"):
            return engine.set_displacement_mult(payload.displacement_mult)
        if payload.buffer_atr_mult is not None and hasattr(engine, "set_buffer_atr_mult"):
            return engine.set_buffer_atr_mult(payload.buffer_atr_mult)
        if payload.swing_left is not None and hasattr(engine, "set_swing_left"):
            return engine.set_swing_left(payload.swing_left)
        if payload.timeframe_preset:
            return engine.set_timeframe_preset(payload.timeframe_preset)
        raise ValueError("Yêu cầu cung cấp timeframe_preset hoặc đầy đủ bộ 3 (trigger_tf, setup_tf, macro_tf).")
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        if isinstance(exc, (TradingUnavailableError, MarketDataError, PaperTradingError)):
            raise _http_error(exc) from exc
        logger.exception("SMC auto timeframe selection failed: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/auto/bypass-daily-loss")
def set_bypass_daily_loss_endpoint(payload: BypassDailyLossRequest, request: Request) -> Any:
    try:
        service = _service(request)
        service.set_bypass_daily_loss(payload.bypass, reset_capital=payload.reset_capital)
        engine = _auto_engine(request, symbol=payload.symbol)
        if engine is not None and hasattr(engine, "set_bypass_daily_loss"):
            return engine.set_bypass_daily_loss(payload.bypass, reset_capital=payload.reset_capital)
        return {"status": "ok", "bypass_daily_loss": payload.bypass}
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except Exception as exc:
        if isinstance(exc, (TradingUnavailableError, MarketDataError, PaperTradingError)):
            raise _http_error(exc) from exc
        logger.exception("Bypass daily loss failed: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/auto/sync-ohlcv")
def sync_all_ohlcv_endpoint(request: Request) -> Any:
    """Đồng bộ đầy đủ 23 timeframes (21 khung MT5 + 9m & 45m) từ MT5 về OHLCV store."""
    try:
        service = _service(request)
        symbol = service.selected_symbol
        results = service.market_data.sync_all_ohlcv(symbol)
        return {
            "symbol": symbol,
            "synced_timeframes": results,
            "total_synced": sum(1 for count in results.values() if count > 0),
            "total_timeframes": len(results),
        }
    except Exception as exc:
        logger.exception("Đồng bộ toàn bộ OHLCV thất bại: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/preview")
def preview_position(payload: OpenPositionRequest, request: Request) -> dict[str, Any]:
    try:
        preview = _service(request).preview_order(
            payload.symbol,
            payload.side,
            payload.volume,
            payload.stop_loss,
            payload.take_profit,
        )
        return {
            "symbol": preview.symbol,
            "side": preview.side,
            "volume": _decimal_text(preview.volume),
            "entry_price": _decimal_text(preview.entry_price),
            "stop_loss": _decimal_text(preview.stop_loss) if preview.stop_loss is not None else None,
            "take_profit": _decimal_text(preview.take_profit) if preview.take_profit is not None else None,
            "margin_required": _decimal_text(preview.margin_required),
            "margin_available": _decimal_text(preview.margin_available),
        }
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/positions", status_code=201)
def create_position(payload: OpenPositionRequest, request: Request) -> dict[str, Any]:
    try:
        position = _service(request).open_position(
            payload.symbol,
            payload.side,
            payload.volume,
            payload.stop_loss,
            payload.take_profit,
        )
        return _position_data(position)
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/positions/{position_id}/close")
def close_position(position_id: str, request: Request) -> dict[str, Any]:
    try:
        return _trade_data(_service(request).close_position(position_id))
    except Exception as exc:
        raise _http_error(exc) from exc


@router.get("/account")
def get_account(request: Request) -> dict[str, str]:
    try:
        return _account_data(_service(request).account_summary())
    except Exception as exc:
        raise _http_error(exc) from exc


@router.get("/positions")
def get_positions(request: Request) -> list[dict[str, Any]]:
    try:
        return _service(request).open_positions()
    except Exception as exc:
        raise _http_error(exc) from exc


@router.get("/orders")
def get_pending_orders(request: Request) -> list[dict[str, Any]]:
    try:
        return _service(request).pending_orders()
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/orders/{order_id}/cancel")
def cancel_pending_order(order_id: str, request: Request) -> dict[str, Any]:
    try:
        return _service(request).cancel_pending_order(order_id)
    except Exception as exc:
        raise _http_error(exc) from exc


def export_trade_history_md(store: PaperStore, reports_dir: Any = None) -> Any:
    """Xuất toàn bộ lịch sử giao dịch thành file markdown trong thư mục reports/."""
    from pathlib import Path
    target_dir = reports_dir or (Path(__file__).resolve().parent.parent / "reports")
    target_dir.mkdir(parents=True, exist_ok=True)
    file_path = target_dir / "trade_history.md"

    trades = store.get_history(limit=500)

    total_trades = len(trades)
    win_count = sum(1 for t in trades if t.realized_pnl > Decimal("0"))
    loss_count = sum(1 for t in trades if t.realized_pnl < Decimal("0"))
    breakeven_count = sum(1 for t in trades if t.realized_pnl == Decimal("0"))
    total_pnl = sum((t.realized_pnl for t in trades), Decimal("0"))
    winrate = round((win_count / (win_count + loss_count) * 100), 1) if (win_count + loss_count) > 0 else 0.0

    lines = [
        "# 📊 NHẬT KÝ LỊCH SỬ GIAO DỊCH (TRADE HISTORY)",
        f"> Cập nhật tự động lúc: **{datetime.now(HCM).strftime('%Y-%m-%d %H:%M:%S')} (Giờ VN)**",
        "",
        "## 📈 Tổng quan hiệu suất",
        f"- **Tổng số lệnh đã đóng:** {total_trades}",
        f"- **Kết quả:** {win_count} Thắng (TP) | {loss_count} Thua (SL) | {breakeven_count} Hòa vốn",
        f"- **Tỷ lệ thắng (Winrate):** {winrate}%",
        f"- **Tổng P&L đã chốt:** {total_pnl:+.2f} USD",
        "",
        "## 📝 Danh sách chi tiết các lệnh",
        "| # | Thời gian đóng (VN) | Symbol | Chiều | Lot | Giá vào | Giá thoát | SL | TP | Lý do | P&L (USD) |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]

    reasons = {
        "take_profit": "Take Profit ✅",
        "trailing_profit": "Trailing SL 🛡️",
        "break_even": "Hòa vốn (BE) ⚖️",
        "stop_loss": "Stop Loss ❌",
        "manual": "Thủ công ✋",
        "protective_exit": "Thoát bảo vệ 🛡️",
    }

    if trades:
        from .smc_risk import classify_close_outcome

        for idx, t in enumerate(trades, 1):
            closed_dt = datetime.fromtimestamp(t.closed_at_msc / 1000, tz=timezone.utc).astimezone(HCM)
            closed_str = closed_dt.strftime("%Y-%m-%d %H:%M:%S")
            side_str = "BUY" if t.position.side == "buy" else "SELL"
            outcome = classify_close_outcome(
                t.reason,
                t.realized_pnl,
                side=t.position.side,
                entry_price=t.position.entry_price,
                stop_loss=t.position.stop_loss,
            )
            reason_str = reasons.get(outcome, reasons.get(t.reason, t.reason))
            pnl_val = float(t.realized_pnl)
            pnl_str = f"**{pnl_val:+.2f}**" if pnl_val >= 0 else f"{pnl_val:+.2f}"
            sl_str = str(t.position.stop_loss) if t.position.stop_loss else "-"
            tp_str = str(t.position.take_profit) if t.position.take_profit else "-"

            lines.append(
                f"| {idx} | {closed_str} | {t.position.symbol} | {side_str} | {t.position.volume} | "
                f"{t.position.entry_price} | {t.exit_price} | {sl_str} | {tp_str} | {reason_str} | {pnl_str} |"
            )
    else:
        lines.append("| - | Chưa có lệnh nào được đóng | - | - | - | - | - | - | - | - | - |")

    lines.append("")
    content = "\n".join(lines)
    if not file_path.exists() or file_path.read_text(encoding="utf-8", errors="ignore") != content:
        file_path.write_text(content, encoding="utf-8")

    today_str = datetime.now(HCM).strftime("%Y-%m-%d")
    daily_file = target_dir / f"trade_history_{today_str}.md"
    if not daily_file.exists() or daily_file.read_text(encoding="utf-8", errors="ignore") != content:
        daily_file.write_text(content, encoding="utf-8")

    return file_path


@router.get("/history")
def get_history(request: Request, limit: int = 100) -> list[dict[str, Any]]:
    try:
        trades = _service(request).history(limit)
        try:
            export_trade_history_md(_service(request).store)
        except Exception as exc:
            logger.debug("Lỗi cập nhật trade_history.md: %s", exc)
        return trades
    except Exception as exc:
        raise _http_error(exc) from exc


@router.post("/history/export")
def export_history_endpoint(request: Request) -> dict[str, Any]:
    try:
        path = export_trade_history_md(_service(request).store)
        return {"ok": True, "file_path": str(path)}
    except Exception as exc:
        raise _http_error(exc) from exc


def _snap_price(price: Decimal, spec: SymbolSpec) -> Decimal:
    ticks = (price / spec.tick_size).to_integral_value()
    snapped = ticks * spec.tick_size
    quantum = Decimal(1).scaleb(-spec.digits)
    return snapped.quantize(quantum)


def _default_manual_sl_tp(
    side: Side,
    executable_price: Decimal,
    spec: SymbolSpec,
) -> tuple[Decimal, Decimal]:
    if side == "buy":
        sl = _snap_price(executable_price - MANUAL_SL_TP_OFFSET, spec)
        tp = _snap_price(executable_price + MANUAL_SL_TP_OFFSET, spec)
    else:
        sl = _snap_price(executable_price + MANUAL_SL_TP_OFFSET, spec)
        tp = _snap_price(executable_price - MANUAL_SL_TP_OFFSET, spec)
    return sl, tp


def _scalp_take_profit(
    side: Side,
    average_entry: Decimal,
    frozen_atr: Decimal,
    quote: Quote,
    spec: SymbolSpec,
) -> Decimal:
    spread_floor = (quote.ask - quote.bid) * Decimal("2")
    distance = max(frozen_atr * Decimal("0.5"), spread_floor)
    if side == "buy":
        raw_target = average_entry + distance
        ticks = (raw_target / spec.tick_size).to_integral_value(rounding=ROUND_CEILING)
    else:
        raw_target = average_entry - distance
        ticks = (raw_target / spec.tick_size).to_integral_value(rounding=ROUND_FLOOR)
    target = ticks * spec.tick_size
    if target <= 0:
        raise PaperTradingError("Scalp Take Profit must be a positive price.")
    return target


def _decimal_text(value: Decimal) -> str:
    return format(value, "f")


def _position_data(position: PaperPosition) -> dict[str, Any]:
    return {
        "position_id": position.position_id,
        "symbol": position.symbol,
        "side": position.side,
        "volume": _decimal_text(position.volume),
        "entry_price": _decimal_text(position.entry_price),
        "stop_loss": _decimal_text(position.stop_loss),
        "take_profit": _decimal_text(position.take_profit),
        "opened_at_msc": position.opened_at_msc,
        "margin_used": _decimal_text(position.margin_used),
    }


def _trade_data(trade: PaperTrade) -> dict[str, Any]:
    from .smc_risk import classify_close_outcome

    outcome = classify_close_outcome(
        trade.reason,
        trade.realized_pnl,
        side=trade.position.side,
        entry_price=trade.position.entry_price,
        stop_loss=trade.position.stop_loss,
    )
    return {
        **_position_data(trade.position),
        "exit_price": _decimal_text(trade.exit_price),
        "closed_at_msc": trade.closed_at_msc,
        "reason": trade.reason,
        "outcome": outcome,
        "realized_pnl": _decimal_text(trade.realized_pnl),
    }


def _account_data(summary: PaperAccountSummary) -> dict[str, str]:
    return {
        "balance": _decimal_text(summary.balance),
        "equity": _decimal_text(summary.equity),
        "margin_used": _decimal_text(summary.margin_used),
        "margin_available": _decimal_text(summary.margin_available),
        "leverage": _decimal_text(summary.leverage),
    }


def _symbol_data(spec: SymbolSpec) -> dict[str, Any]:
    return {
        "symbol": spec.symbol,
        "digits": spec.digits,
        "tick_size": _decimal_text(spec.tick_size),
        "volume_min": _decimal_text(spec.volume_min),
        "volume_max": _decimal_text(spec.volume_max),
        "volume_step": _decimal_text(spec.volume_step),
        "contract_size": _decimal_text(spec.contract_size),
        "currency_base": spec.currency_base,
        "currency_profit": spec.currency_profit,
        "currency_margin": spec.currency_margin,
        "trade_calc_mode": spec.trade_calc_mode,
    }

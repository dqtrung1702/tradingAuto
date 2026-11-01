from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal
import json
from typing import Literal, Protocol
from zoneinfo import ZoneInfo

import pandas as pd

from .config import Settings
from .indicators import atr, resample_ticks
from .liquidity import build_pools_for_frame
from .market_data import HistoryUnavailableError, MT5MarketDataService
from .models import LiquidityPool, Zone
from .paper_store import PaperAutoState, PaperStore
from .paper_trading import PaperPosition, Quote, Side, entry_price
from .parquet_store import ParquetTickStore, downsample_per_second_extremes
from .smc_risk import daily_loss_reached
from .smc_strategy import (
    Bias,
    SMCZone,
    confirmed_swings,
    determine_h4_bias,
    find_fvgs,
    find_order_blocks,
    has_mss_displacement,
)


HCM = ZoneInfo("Asia/Ho_Chi_Minh")
DAILY_LOSS_FRACTION = Decimal("0.02")
MAX_QUOTE_AGE_SECONDS = 5.0
TIMEFRAMES = {
    "9min": pd.Timedelta(minutes=9),
    "20min": pd.Timedelta(minutes=20),
    "4h": pd.Timedelta(hours=4),
    "1d": pd.Timedelta(days=1),
}


@dataclass(frozen=True)
class AutoTradingStatus:
    mode: Literal["off", "running", "paused", "blocked"]
    symbol: str
    bias: Bias | None
    setup_stage: str
    day_pnl: Decimal | None
    daily_loss_limit: Decimal | None
    entry_block_reason: str | None
    history_state: Literal["checking", "backfilling", "ready", "unavailable"]
    history_attempt: int
    history_progress: str | None
    history_error: str | None


@dataclass(frozen=True)
class _HistoryWarmupStatus:
    state: Literal["checking", "backfilling", "ready", "unavailable"]
    attempt: int = 0
    progress: str | None = None
    error: str | None = None


class AutoPaperExecutor(Protocol):
    @property
    def selected_symbol(self) -> str: ...

    def current_equity(self) -> Decimal: ...

    def equity_at(self, timestamp_msc: int) -> Decimal: ...

    def open_position_with_risk(
        self,
        symbol: str,
        side: Side,
        stop_loss: Decimal,
        take_profit: Decimal,
    ) -> PaperPosition: ...


@dataclass
class _PendingSetup:
    zone: SMCZone
    stage: Literal["candidate", "retest"]
    retest_at: pd.Timestamp | None = None


class SMCAutoEngine:
    def __init__(
        self,
        store: PaperStore,
        market_data: MT5MarketDataService,
        settings: Settings,
        executor: AutoPaperExecutor,
    ) -> None:
        self.store = store
        self.market_data = market_data
        self.settings = settings
        self.executor = executor
        self._ticks = pd.DataFrame()
        self._last_resample_time_msc: int | None = None
        self._frames: dict[str, pd.DataFrame] = {}
        self._last_closed_at: dict[str, pd.Timestamp] = {}
        self._bias: Bias | None = None
        self._setup: _PendingSetup | None = None
        self._enabled = False
        self._paused = False
        self._initialized = False
        self._history_ready = False
        self._history_error: str | None = None
        self._history_status: dict[str, _HistoryWarmupStatus] = {}
        self._history_tasks: dict[str, asyncio.Task[None]] = {}
        self._history_loop: asyncio.AbstractEventLoop | None = None
        self._last_quote: Quote | None = None
        self._baseline_date: str | None = None
        self._baseline_equity: Decimal | None = None
        self._entry_block_reason: str | None = None
        self._ready_to_open: tuple[Bias, Decimal, Decimal] | None = None

    def initialize(self) -> None:
        auto_state = self.store.get_auto_state()
        self._enabled = auto_state.enabled
        self._baseline_date = auto_state.baseline_date
        self._baseline_equity = auto_state.baseline_equity
        self._restore_setup(auto_state.setup_json)

        now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
        try:
            self._load_symbol_history(self.executor.selected_symbol)
            self._warm_up_closed_frames(now_msc)
            self._verify_warmup_history()
            self._set_history_status(
                self.executor.selected_symbol,
                "ready",
                progress="Local closed-bar history is ready.",
            )
        except Exception as exc:
            self._history_ready = False
            self._history_error = f"Tick history unavailable: {exc}"
            self._set_history_status(
                self.executor.selected_symbol,
                "checking",
                progress="Checking saved tick history.",
                error=self._history_error,
            )

        self._initialized = True
        if self._enabled:
            try:
                self._ensure_baseline(now_msc)
                reason = self._recovery_block_reason()
                if reason:
                    self._entry_block_reason = reason
                if reason:
                    self._enabled = True
            except Exception as exc:
                self._entry_block_reason = f"Daily baseline unavailable: {exc}"

    def process_tick(self, quote: Quote) -> None:
        if not self._initialized:
            self.initialize()
        if quote.symbol.casefold() != self.executor.selected_symbol.casefold():
            return

        self._last_quote = quote
        self._entry_block_reason = None
        self._ready_to_open = None
        self._append_tick(quote)
        if self._should_refresh_frames(quote.time_msc):
            self._refresh_frames()
            self._last_resample_time_msc = quote.time_msc
        self._process_closed_frames(quote)

        if self._enabled and not self._paused:
            try:
                self._ensure_baseline(quote.time_msc)
            except Exception as exc:
                self._entry_block_reason = f"Daily baseline unavailable: {exc}"
                return
            self._try_entry(quote)

    def on_symbol_changed(self, symbol: str) -> None:
        self._setup = None
        self._bias = None
        self._last_quote = None
        self._ready_to_open = None
        self._ticks = pd.DataFrame()
        self._last_resample_time_msc = None
        self._frames.clear()
        self._last_closed_at.clear()
        self._history_ready = False
        self._history_error = None
        self._entry_block_reason = None
        try:
            self._load_symbol_history(symbol)
            if self._ticks.empty:
                self._load_symbol_history(self.executor.selected_symbol)
            self._warm_up_closed_frames(
                int(datetime.now(timezone.utc).timestamp() * 1000)
            )
            self._verify_warmup_history()
            self._set_history_status(
                symbol,
                "ready",
                progress="Local closed-bar history is ready.",
            )
        except Exception as exc:
            self._history_ready = False
            self._history_error = f"Tick history unavailable: {exc}"
            self._set_history_status(
                symbol,
                "checking",
                progress="Checking saved tick history.",
                error=self._history_error,
            )
        self._persist_state()

    def set_enabled(self, enabled: bool) -> AutoTradingStatus:
        if enabled:
            self._paused = False
            try:
                reference = (
                    self._last_quote.time_msc
                    if self._last_quote is not None
                    else int(datetime.now(timezone.utc).timestamp() * 1000)
                )
                self._ensure_baseline(reference)
                self._enabled = True
                self._entry_block_reason = self._recovery_block_reason()
            except Exception as exc:
                self._enabled = False
                self._entry_block_reason = f"Daily baseline unavailable: {exc}"
        else:
            self._enabled = False
            self._paused = False
            self._setup = None
            self._ready_to_open = None
            self._entry_block_reason = None
        self._persist_state()
        return self.status()

    def pause(self) -> AutoTradingStatus:
        self._paused = True
        return self.status()

    def resume(self) -> AutoTradingStatus:
        self._paused = False
        self._entry_block_reason = self._recovery_block_reason()
        return self.status()

    def status(self) -> AutoTradingStatus:
        day_pnl: Decimal | None = None
        loss_limit: Decimal | None = None
        if self._baseline_equity is not None:
            loss_limit = self._baseline_equity * DAILY_LOSS_FRACTION
            try:
                day_pnl = self.executor.current_equity() - self._baseline_equity
            except Exception:
                pass

        reason = self._entry_block_reason or self._recovery_block_reason()
        if not self._enabled:
            mode: Literal["off", "running", "paused", "blocked"] = (
                "blocked" if reason else "off"
            )
        elif self._paused:
            mode = "paused"
        elif reason:
            mode = "blocked"
        else:
            mode = "running"
        history_status = self._current_history_status()
        return AutoTradingStatus(
            mode=mode,
            symbol=self.executor.selected_symbol,
            bias=self._bias,
            setup_stage="idle" if self._setup is None else self._setup.stage,
            day_pnl=day_pnl,
            daily_loss_limit=loss_limit,
            entry_block_reason=reason,
            history_state=history_status.state,
            history_attempt=history_status.attempt,
            history_progress=history_status.progress,
            history_error=history_status.error,
        )

    def schedule_history_warmup(self, symbol: str) -> None:
        key = symbol.casefold()
        state = self._history_status.get(key)
        if self._history_ready and key == self.executor.selected_symbol.casefold():
            return
        existing = self._history_tasks.get(key)
        if existing is not None and not existing.done():
            return

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = self._history_loop
            if loop is None or loop.is_closed() or not loop.is_running():
                self._set_history_status(
                    symbol,
                    "unavailable",
                    progress="History warm-up could not be scheduled.",
                    error="No active application event loop is available.",
                )
                if key == self.executor.selected_symbol.casefold():
                    self._history_ready = False
                    self._history_error = "No active application event loop is available."
                return
            loop.call_soon_threadsafe(self._start_history_warmup, symbol, loop)
            return

        self._history_loop = loop
        if state is None or state.state != "ready":
            self._set_history_status(
                symbol,
                "checking",
                attempt=0,
                progress="Checking saved tick history.",
            )
        self._start_history_warmup(symbol, loop)

    def _start_history_warmup(
        self, symbol: str, loop: asyncio.AbstractEventLoop
    ) -> None:
        key = symbol.casefold()
        existing = self._history_tasks.get(key)
        if existing is not None and not existing.done():
            return
        task = loop.create_task(self._warmup_history(symbol))
        self._history_tasks[key] = task

    async def _warmup_history(self, symbol: str) -> None:
        key = symbol.casefold()
        if key == self.executor.selected_symbol.casefold():
            self._history_ready = False
        try:
            ticks = await self._read_symbol_history(symbol)
            if not self._is_current_warmup_symbol(key):
                return
            self._install_symbol_history(ticks)
            now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
            self._warm_up_closed_frames(now_msc)
            try:
                self._verify_warmup_history()
            except RuntimeError as exc:
                deficits = str(exc)
            else:
                self._finish_history_warmup(
                    symbol,
                    "ready",
                    progress="Saved tick history contains all required closed bars.",
                )
                return

            max_days = max(1, int(self.settings.snapshot_days))
            lookback_days = min(5, max_days)
            attempt = self._history_status.get(
                key, _HistoryWarmupStatus("checking")
            ).attempt
            last_error = deficits
            tick_store = ParquetTickStore(self.settings.parquet_dir)
            while True:
                if self._is_current_warmup_symbol(key):
                    self._set_history_status(
                        symbol,
                        "backfilling",
                        attempt=attempt,
                        progress=(
                            f"Fetching up to {lookback_days} days of tick history; "
                            f"{deficits}."
                        ),
                        error=last_error,
                    )

                end_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
                start_msc = end_msc - lookback_days * 24 * 60 * 60 * 1000
                ticks: list[dict[str, object]] | None = None
                for retry in range(4):
                    attempt += 1
                    if self._is_current_warmup_symbol(key):
                        self._set_history_status(
                            symbol,
                            "backfilling",
                            attempt=attempt,
                            progress=(
                                f"Backfill attempt {retry + 1}/4 for "
                                f"{lookback_days}-day history."
                            ),
                            error=last_error,
                        )
                    try:
                        fetch = getattr(self.market_data, "fetch_history_range")
                        ticks = await fetch(symbol, start_msc, end_msc)
                        if not ticks:
                            raise HistoryUnavailableError(
                                f"MT5 returned no ticks for {symbol} in the requested range."
                            )
                        break
                    except Exception as exc:
                        last_error = str(exc)
                        if retry < 3:
                            await asyncio.sleep(min(0.25 * (2**retry), 2.0))

                if ticks is None:
                    self._finish_history_warmup(
                        symbol,
                        "unavailable",
                        progress="MT5 history fetch failed after four attempts.",
                        error=last_error,
                        attempt=attempt,
                    )
                    return

                rows = [
                    {**tick, "symbol": symbol}
                    for tick in ticks
                    if start_msc <= int(tick["time_msc"]) <= end_msc
                ]
                if rows:
                    compacted = downsample_per_second_extremes(rows)
                    await asyncio.to_thread(tick_store.append_ticks_sync, compacted)

                if not self._is_current_warmup_symbol(key):
                    return
                updated_ticks = await self._read_symbol_history(symbol)
                if not self._is_current_warmup_symbol(key):
                    return
                self._install_symbol_history(updated_ticks)
                self._warm_up_closed_frames(end_msc)
                try:
                    self._verify_warmup_history()
                except RuntimeError as exc:
                    deficits = str(exc)
                else:
                    self._finish_history_warmup(
                        symbol,
                        "ready",
                        progress="Tick backfill completed; required closed bars are ready.",
                        attempt=attempt,
                    )
                    return

                if lookback_days >= max_days:
                    self._finish_history_warmup(
                        symbol,
                        "unavailable",
                        progress=(
                            f"History remains incomplete at the configured "
                            f"{max_days}-day snapshot limit."
                        ),
                        error=(
                            f"{deficits} (snapshot history limit: {max_days} days)"
                        ),
                        attempt=attempt,
                    )
                    return
                lookback_days = min(lookback_days + 5, max_days)
        except Exception as exc:
            self._finish_history_warmup(
                symbol,
                "unavailable",
                progress="History warm-up failed.",
                error=str(exc),
                attempt=self._history_status.get(
                    key, _HistoryWarmupStatus("checking")
                ).attempt,
            )

    async def _read_symbol_history(self, symbol: str) -> pd.DataFrame:
        tick_store = ParquetTickStore(self.settings.parquet_dir)
        return await asyncio.to_thread(
            tick_store.load_recent_sync,
            symbol,
            hours=max(24, int(self.settings.snapshot_days * 24)),
        )

    def _install_symbol_history(self, ticks: pd.DataFrame) -> None:
        self._ticks = pd.DataFrame()
        self._frames = {}
        self._last_resample_time_msc = None
        self._last_closed_at.clear()
        if ticks is not None and not ticks.empty:
            self._ticks = ticks.copy()
            self._refresh_frames()
            self._last_resample_time_msc = int(self._ticks["time_msc"].max())

    def _is_current_warmup_symbol(self, key: str) -> bool:
        return key == self.executor.selected_symbol.casefold()

    def _finish_history_warmup(
        self,
        symbol: str,
        state: Literal["ready", "unavailable"],
        *,
        progress: str,
        error: str | None = None,
        attempt: int | None = None,
    ) -> None:
        self._set_history_status(
            symbol,
            state,
            progress=progress,
            error=error,
            attempt=attempt,
        )
        if not self._is_current_warmup_symbol(symbol.casefold()):
            return
        self._history_ready = state == "ready"
        self._history_error = None if state == "ready" else f"Tick history unavailable: {error}"

    def _set_history_status(
        self,
        symbol: str,
        state: Literal["checking", "backfilling", "ready", "unavailable"],
        *,
        attempt: int | None = None,
        progress: str | None = None,
        error: str | None = None,
    ) -> None:
        key = symbol.casefold()
        previous = self._history_status.get(key, _HistoryWarmupStatus(state))
        self._history_status[key] = _HistoryWarmupStatus(
            state=state,
            attempt=previous.attempt if attempt is None else attempt,
            progress=progress,
            error=error,
        )

    def _current_history_status(self) -> _HistoryWarmupStatus:
        state = self._history_status.get(self.executor.selected_symbol.casefold())
        if state is not None:
            return state
        return _HistoryWarmupStatus(
            state="ready" if self._history_ready else "checking",
            progress="Checking saved tick history.",
            error=self._history_error,
        )

    def _append_tick(self, quote: Quote) -> None:
        row = {
            "time_msc": quote.time_msc,
            "symbol": quote.symbol,
            "bid": float(quote.bid),
            "ask": float(quote.ask),
            "last": 0.0,
            "volume": 0.0,
            "volume_real": 0.0,
            "datetime": pd.to_datetime(quote.time_msc, unit="ms", utc=True),
        }
        self._ticks = pd.concat([self._ticks, pd.DataFrame([row])], ignore_index=True)
        if len(self._ticks) > 250_000:
            self._ticks = self._ticks.tail(250_000).reset_index(drop=True)

    def _refresh_frames(self) -> None:
        if self._ticks.empty:
            return
        self._frames = {
            timeframe: resample_ticks(self._ticks, timeframe)
            for timeframe in TIMEFRAMES
        }

    def _should_refresh_frames(self, now_msc: int) -> bool:
        if self._last_resample_time_msc is None:
            return True
        last = self._last_resample_time_msc
        return any(
            last // int(duration.total_seconds() * 1000)
            != now_msc // int(duration.total_seconds() * 1000)
            for duration in TIMEFRAMES.values()
        )

    def _load_symbol_history(self, symbol: str) -> None:
        ticks = ParquetTickStore(self.settings.parquet_dir).load_recent_sync(
            symbol,
            hours=max(24, int(self.settings.snapshot_days * 24)),
        )
        self._ticks = pd.DataFrame()
        self._frames = {}
        self._last_resample_time_msc = None
        if ticks is not None and not ticks.empty:
            self._ticks = ticks.copy()
            self._refresh_frames()
            self._last_resample_time_msc = int(self._ticks["time_msc"].max())

    def _verify_warmup_history(self) -> None:
        required_bars = {"9min": 14, "20min": 5, "4h": 9}
        deficits = [
            f"{timeframe} requires {required} closed bars, found "
            f"{len(self._frames.get(timeframe, pd.DataFrame()))}"
            for timeframe, required in required_bars.items()
            if len(self._frames.get(timeframe, pd.DataFrame())) < required
        ]
        if deficits:
            raise RuntimeError("required warm-up history is incomplete: " + "; ".join(deficits))
        self._history_ready = True
        self._history_error = None

    def _warm_up_closed_frames(self, now_msc: int) -> None:
        if not self._frames:
            return
        for timeframe in TIMEFRAMES:
            closed = self._closed_frame(timeframe, now_msc)
            self._frames[timeframe] = closed
            if not closed.empty:
                self._mark_latest(timeframe, closed)
        h4 = self._frames.get("4h", pd.DataFrame())
        self._bias = determine_h4_bias(h4) if not h4.empty else None
        if self._setup is not None:
            frame20 = self._frames.get("20min", pd.DataFrame())
            invalidated = (
                self._setup.zone.side != self._bias
                or frame20.empty
                or (
                    self._setup.zone.side == "buy"
                    and float(frame20.iloc[-1]["close"]) < self._setup.zone.lower
                )
                or (
                    self._setup.zone.side == "sell"
                    and float(frame20.iloc[-1]["close"]) > self._setup.zone.upper
                )
            )
            if invalidated:
                self._setup = None
                self._persist_state()

    def _closed_frame(self, timeframe: str, now_msc: int) -> pd.DataFrame:
        frame = self._frames.get(timeframe, pd.DataFrame())
        if frame.empty or "datetime" not in frame:
            return frame.iloc[0:0].copy()
        now = pd.to_datetime(now_msc, unit="ms", utc=True)
        duration = TIMEFRAMES[timeframe]
        starts = pd.to_datetime(frame["datetime"], utc=True, errors="coerce")
        return frame.loc[starts + duration <= now].copy().reset_index(drop=True)

    def _process_closed_frames(self, quote: Quote) -> None:
        closed = {
            timeframe: self._closed_frame(timeframe, quote.time_msc)
            for timeframe in TIMEFRAMES
        }
        for timeframe, frame in closed.items():
            self._frames[timeframe] = frame

        h4 = closed["4h"]
        if self._has_new_closed_bar("4h", h4):
            new_bias = determine_h4_bias(h4)
            if new_bias != self._bias:
                self._bias = new_bias
                self._setup = None
                self._persist_state()
            self._mark_latest("4h", h4)

        frame20 = closed["20min"]
        if self._has_new_closed_bar("20min", frame20):
            previous = self._last_closed_at.get("20min")
            starts = pd.to_datetime(frame20["datetime"], utc=True, errors="coerce")
            new_indexes = [
                index for index, timestamp in starts.items()
                if previous is None or timestamp > previous
            ]
            for index in new_indexes:
                self._advance_setup(frame20.iloc[: index + 1])
            self._mark_latest("20min", frame20)

        frame9 = closed["9min"]
        if self._has_new_closed_bar("9min", frame9):
            previous = self._last_closed_at.get("9min")
            starts = pd.to_datetime(frame9["datetime"], utc=True, errors="coerce")
            new_indexes = [
                index for index, timestamp in starts.items()
                if previous is None or timestamp > previous
            ]
            for index in new_indexes:
                self._try_mss_entry(
                    quote,
                    frame9.iloc[: index + 1],
                    frame20,
                    closed["4h"],
                )
                if self._ready_to_open is not None:
                    break
            self._mark_latest("9min", frame9)

    def _advance_setup(self, frame20: pd.DataFrame) -> None:
        if frame20.empty:
            return
        last = frame20.iloc[-1]
        last_time = pd.Timestamp(last["datetime"])
        if self._setup is not None:
            zone = self._setup.zone
            invalidated = (
                zone.side == "buy" and float(last["close"]) < zone.lower
            ) or (zone.side == "sell" and float(last["close"]) > zone.upper)
            if invalidated or self._bias != zone.side:
                self._setup = None
                self._persist_state()
            elif self._setup.stage == "candidate" and last_time > zone.formed_at:
                intersects = (
                    float(last["low"]) <= zone.upper
                    and float(last["high"]) >= zone.lower
                )
                if intersects:
                    self._setup.stage = "retest"
                    self._setup.retest_at = last_time
                    self._persist_state()

        if self._setup is not None or self._bias is None:
            return
        zones = find_order_blocks(frame20, self._bias) + find_fvgs(frame20, self._bias)
        eligible = [
            zone for zone in zones
            if zone.side == self._bias
            and pd.Timestamp(zone.formed_at) < last_time
            and not (
                zone.side == "buy" and float(last["close"]) < zone.lower
            )
            and not (
                zone.side == "sell" and float(last["close"]) > zone.upper
            )
        ]
        if eligible:
            self._setup = _PendingSetup(
                zone=max(eligible, key=lambda zone: pd.Timestamp(zone.formed_at)),
                stage="candidate",
            )
            self._persist_state()

    def _try_mss_entry(
        self,
        quote: Quote,
        frame9: pd.DataFrame,
        frame20: pd.DataFrame,
        frame4h: pd.DataFrame,
    ) -> None:
        setup = self._setup
        if setup is None or setup.stage != "retest" or self._bias != setup.zone.side:
            return
        if frame9.empty or setup.retest_at is None:
            return
        retest_close = setup.retest_at + TIMEFRAMES["20min"]
        confirmation_close = (
            pd.Timestamp(frame9.iloc[-1]["datetime"]) + TIMEFRAMES["9min"]
        )
        if confirmation_close <= retest_close:
            return
        if not has_mss_displacement(frame9, setup.zone.side):
            return
        entry = entry_price(setup.zone.side, quote)
        target = self._select_target(setup.zone.side, entry, frame20, frame4h)
        if target is None:
            self._entry_block_reason = "No opposing liquidity target is available."
            return
        try:
            stop = self._stop_price(setup.zone, frame9)
        except ValueError as exc:
            self._entry_block_reason = str(exc)
            return
        risk = abs(entry - stop)
        reward = abs(target - entry)
        if risk <= 0 or reward < risk * Decimal("2"):
            self._entry_block_reason = "Risk/reward is below 1:2."
            return
        self._ready_to_open = (setup.zone.side, stop, target)

    def _try_entry(self, quote: Quote) -> None:
        prepared = getattr(self, "_ready_to_open", None)
        self._ready_to_open = None
        if prepared is None:
            return
        side, stop, target = prepared
        reason = self._entry_gate_reason(quote)
        if reason:
            self._entry_block_reason = reason
            return
        try:
            self.executor.open_position_with_risk(
                self.executor.selected_symbol,
                side,
                stop,
                target,
            )
        except Exception as exc:
            self._entry_block_reason = str(exc)
            return
        self._setup = None
        self._entry_block_reason = None
        self._persist_state()

    def _entry_gate_reason(self, quote: Quote) -> str | None:
        reason = self._recovery_block_reason()
        if reason:
            return reason
        if quote.symbol.casefold() != self.executor.selected_symbol.casefold():
            return "Quote does not match the selected symbol."
        age_method = getattr(self.market_data, "get_quote_age_seconds", None)
        age = age_method(quote.symbol) if callable(age_method) else None
        if age is None or age > MAX_QUOTE_AGE_SECONDS:
            return "A fresh quote is required."
        positions = self.store.get_open_positions()
        if positions:
            return "An account-wide paper position is already open."
        if self._baseline_equity is None:
            return "Daily baseline is unavailable."
        try:
            equity = self.executor.current_equity()
            if daily_loss_reached(self._baseline_equity, equity):
                return "Daily loss limit reached."
        except Exception as exc:
            return f"Current equity unavailable: {exc}"
        return None

    def _select_target(
        self,
        side: Bias,
        entry: Decimal,
        frame20: pd.DataFrame,
        frame4h: pd.DataFrame,
    ) -> Decimal | None:
        for frame, timeframe in ((frame20, "20m"), (frame4h, "H4")):
            if frame.empty:
                continue
            target_zones = self._liquidity_zones(frame, side, timeframe)
            pools, _ = build_pools_for_frame(frame, target_zones, timeframe=timeframe)
            targets = [
                self._pool_target(pool, side, entry)
                for pool in pools
            ]
            valid = [target for target in targets if target is not None]
            if valid:
                return min(valid, key=lambda value: abs(value - entry))
        return None

    @staticmethod
    def _liquidity_zones(frame: pd.DataFrame, side: Bias, timeframe: str) -> list[Zone]:
        kind = "high" if side == "buy" else "low"
        target_bias = "sell" if side == "buy" else "buy"
        return [
            Zone(
                lower=swing.price,
                upper=swing.price,
                kind="pivot",
                bias=target_bias,
                timeframe=timeframe,
                label=f"{timeframe} {kind} liquidity",
            )
            for swing in confirmed_swings(frame)
            if swing.kind == kind
        ]

    @staticmethod
    def _pool_target(
        pool: LiquidityPool,
        side: Bias,
        entry: Decimal,
    ) -> Decimal | None:
        lower = Decimal(str(pool.lower))
        upper = Decimal(str(pool.upper))
        if side == "buy":
            levels = [level for level in (lower, upper) if level > entry]
            return min(levels) if levels else None
        levels = [level for level in (lower, upper) if level < entry]
        return max(levels) if levels else None

    def _stop_price(self, zone: SMCZone, frame9: pd.DataFrame) -> Decimal:
        zone_edge = Decimal(str(zone.lower if zone.side == "buy" else zone.upper))
        if len(frame9) < 14:
            raise ValueError("9m ATR(14) requires 14 closed candles.")
        current_atr = float(atr(frame9, period=14).iloc[-1])
        if pd.isna(current_atr) or current_atr <= 0:
            raise ValueError("9m ATR(14) is unavailable.")
        buffer = Decimal(str(current_atr)) * Decimal("0.2")
        return zone_edge - buffer if zone.side == "buy" else zone_edge + buffer

    def _ensure_baseline(self, reference_msc: int) -> None:
        reference = datetime.fromtimestamp(reference_msc / 1000, timezone.utc).astimezone(HCM)
        baseline_date = reference.date().isoformat()
        if self._baseline_date == baseline_date and self._baseline_equity is not None:
            return
        local_midnight = datetime.combine(reference.date(), time.min, tzinfo=HCM)
        boundary_msc = int(local_midnight.timestamp() * 1000)
        active_positions = self.store.get_positions_active_at(boundary_msc)
        if active_positions and not self._has_boundary_ticks(active_positions, local_midnight):
            raise RuntimeError("No saved quote is available at or before the HCM day boundary.")
        equity = self.executor.equity_at(boundary_msc)
        if not isinstance(equity, Decimal) or not equity.is_finite() or equity <= 0:
            raise RuntimeError("Historical baseline equity is invalid.")
        self._baseline_date = baseline_date
        self._baseline_equity = equity
        self._persist_state()

    def _has_boundary_ticks(self, positions: list[PaperPosition], midnight: datetime) -> bool:
        tick_store = ParquetTickStore(self.settings.parquet_dir)
        start = midnight - timedelta(days=7)
        for position in positions:
            frame = tick_store.load_range_sync(position.symbol, start, midnight)
            if frame.empty or not (frame["time_msc"] <= int(midnight.timestamp() * 1000)).any():
                return False
        return True

    def _recovery_block_reason(self) -> str | None:
        if self._enabled and not self._initialized:
            return "Engine initialization is incomplete."
        if self._enabled and not self._history_ready:
            return self._history_error or "Required warm-up history is unavailable."
        if self._enabled and not getattr(self.executor, "recovery_complete", True):
            error = getattr(self.executor, "recovery_error", None)
            return f"Paper position recovery is incomplete{': ' + error if error else '.'}"
        if self._enabled and getattr(self.market_data, "connected", True) is False:
            return "Market data recovery is incomplete."
        if self._enabled and self._last_quote is None:
            return "A fresh quote is required."
        if self._enabled and self._last_quote is not None:
            age_method = getattr(self.market_data, "get_quote_age_seconds", None)
            age = age_method(self._last_quote.symbol) if callable(age_method) else None
            if age is None or age > MAX_QUOTE_AGE_SECONDS:
                return "A fresh quote is required."
        if self._enabled and self._baseline_equity is None:
            return "Daily baseline is unavailable."
        if self._enabled and self._baseline_equity is not None:
            try:
                if daily_loss_reached(
                    self._baseline_equity,
                    self.executor.current_equity(),
                    DAILY_LOSS_FRACTION,
                ):
                    return "Daily loss limit reached."
            except Exception as exc:
                return f"Current equity unavailable: {exc}"
        return None

    def _has_new_closed_bar(self, timeframe: str, frame: pd.DataFrame) -> bool:
        if frame.empty:
            return False
        latest = pd.Timestamp(frame.iloc[-1]["datetime"])
        return self._last_closed_at.get(timeframe) != latest

    def _mark_latest(self, timeframe: str, frame: pd.DataFrame) -> None:
        if not frame.empty:
            self._last_closed_at[timeframe] = pd.Timestamp(frame.iloc[-1]["datetime"])

    def _persist_state(self) -> None:
        setup_json = None
        if self._setup is not None:
            setup_json = json.dumps(
                {
                    "symbol": self.executor.selected_symbol,
                    "zone": {
                        "lower": self._setup.zone.lower,
                        "upper": self._setup.zone.upper,
                        "side": self._setup.zone.side,
                        "kind": self._setup.zone.kind,
                        "formed_at": self._setup.zone.formed_at.isoformat(),
                    },
                    "stage": self._setup.stage,
                    "retest_at": (
                        None
                        if self._setup.retest_at is None
                        else self._setup.retest_at.isoformat()
                    ),
                }
            )
        self.store.save_auto_state(
            PaperAutoState(
                enabled=self._enabled,
                setup_json=setup_json,
                baseline_date=self._baseline_date,
                baseline_equity=self._baseline_equity,
            )
        )

    def _restore_setup(self, value: str | None) -> None:
        if not value:
            self._setup = None
            return
        try:
            data = json.loads(value)
            if data.get("symbol", self.executor.selected_symbol).casefold() != (
                self.executor.selected_symbol.casefold()
            ):
                self._setup = None
                return
            raw_zone = data["zone"]
            zone = SMCZone(
                lower=float(raw_zone["lower"]),
                upper=float(raw_zone["upper"]),
                side=raw_zone["side"],
                kind=raw_zone["kind"],
                formed_at=pd.Timestamp(raw_zone["formed_at"]),
            )
            stage = data["stage"]
            if stage not in ("candidate", "retest"):
                raise ValueError("Invalid persisted setup stage.")
            retest_at = (
                None
                if data.get("retest_at") is None
                else pd.Timestamp(data["retest_at"])
            )
            self._setup = _PendingSetup(zone, stage, retest_at)
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            self._setup = None

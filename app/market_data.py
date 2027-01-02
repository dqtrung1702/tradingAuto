from __future__ import annotations

import asyncio
import inspect
import json
import logging
import threading
import time
from collections import OrderedDict
from decimal import Decimal, InvalidOperation
from typing import Any, AsyncIterator, Callable, Iterable

import pandas as pd

from .config import Settings
from .configs import is_crypto_24_7
from .ingestion import MT5Feed
from .paper_trading import Quote, SymbolSpec
from .parquet_store import (
    ParquetTickStore,
    downsample_per_second_extremes,
    is_closed_weekend_window,
)

logger = logging.getLogger(__name__)

REPLAY_BATCH_LIMIT = 2_000
REPLAY_WINDOW_MSC = 15 * 60_000
MAX_TICK_BACKFILL_DAYS = 7
TICK_BACKFILL_CHUNK_MSC = 2 * 3_600_000
RECONNECT_GAP_THRESHOLD_MSC = 60_000


class MarketDataError(RuntimeError):
    pass


class HistoryUnavailableError(MarketDataError):
    pass


def _value(source: Any, name: str, default: Any = None) -> Any:
    if isinstance(source, dict):
        return source.get(name, default)
    return getattr(source, name, default)


def _decimal(value: Any, *, default: str = "0") -> Decimal:
    try:
        result = Decimal(str(value if value is not None else default))
    except (InvalidOperation, ValueError):
        return Decimal(default)
    return result if result.is_finite() else Decimal(default)


def _tick_cursor(tick: dict[str, Any]) -> str:
    identity = {
        "time_msc": int(tick["time_msc"]),
        "bid": tick.get("bid"),
        "ask": tick.get("ask"),
        "last": tick.get("last"),
        "volume": tick.get("volume"),
        "volume_real": tick.get("volume_real"),
        "flags": tick.get("flags", 0),
    }
    return json.dumps(identity, sort_keys=True, separators=(",", ":"), allow_nan=False)


class MT5MarketDataService:
    def __init__(self, settings: Settings, feed: Any | None = None) -> None:
        self.settings = settings
        if feed is None:
            feed = MT5Feed(settings)
        self.feed = feed
        self._watchlist = {(settings.symbol or "XAUUSDm").strip()}
        self._latest_quotes: dict[str, Quote] = {}
        self._quote_age: dict[str, tuple[float, float]] = {}
        self._last_seen_msc: dict[str, int] = {}
        self._seen_cursors: dict[str, OrderedDict[str, int]] = {}
        self._tick_store: ParquetTickStore | None = None
        self._pending_parquet_rows: dict[str, list[dict[str, Any]]] = {}
        self._pending_parquet_lock = threading.Lock()
        self._last_parquet_flush_mono: float = 0.0
        self._empty_poll_streaks: dict[str, int] = {}
        self._next_symbol_poll_mono: dict[str, float] = {}
        self._gap_heal_auto_engine: Any = None
        self._auto_gap_heal_enabled: bool = False
        self._pending_heal_symbols: set[str] = set()
        self._gap_heal_task: asyncio.Task[Any] | None = None
        self._checked_empty_chunks: set[tuple[str, int, int]] = set()
        self._stop_event = asyncio.Event()
        self.connected = False
        self.connection_error: str | None = None

    @property
    def watchlist(self) -> set[str]:
        return set(self._watchlist)

    def set_watchlist(self, symbols: set[str]) -> None:
        self._watchlist = {
            symbol.strip()
            for symbol in symbols
            if isinstance(symbol, str) and symbol.strip()
        }

    async def start(self) -> None:
        self._stop_event.clear()
        if hasattr(self.feed, "start"):
            try:
                res = self.feed.start()
                if inspect.isawaitable(res):
                    await res
            except Exception as exc:
                logger.warning("Không thể khởi động feed: %s", exc)
        try:
            symbols = self.feed.list_symbols()
            if not symbols:
                raise MarketDataError("MT5 không trả về danh sách symbol.")
        except Exception as exc:
            self.connected = False
            self.connection_error = str(exc)
            logger.warning("MT5 market data chưa khả dụng: %s", exc)
            return
        self.connected = True
        self.connection_error = None

    async def stop(self) -> None:
        self._stop_event.set()
        task = self._gap_heal_task
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        self._gap_heal_task = None
        try:
            self.feed.close()
        finally:
            self.connected = False

    def bind_gap_heal_context(self, auto_engine: Any = None, *, enabled: bool = True) -> None:
        self._gap_heal_auto_engine = auto_engine
        self._auto_gap_heal_enabled = bool(enabled)

    def trigger_background_gap_heal(
        self, symbols: Iterable[str] | None = None
    ) -> asyncio.Task[Any] | None:
        targets = (
            {s.strip() for s in symbols if isinstance(s, str) and s.strip()}
            if symbols is not None
            else set(self._watchlist)
        )
        if not targets or self._stop_event.is_set():
            return self._gap_heal_task
        self._pending_heal_symbols.update(targets)
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return None
        if self._gap_heal_task is None or self._gap_heal_task.done():
            self._gap_heal_task = loop.create_task(
                self._run_gap_heal_worker(),
                name="mt5-gap-heal",
            )
        return self._gap_heal_task

    async def _run_gap_heal_worker(self) -> None:
        while self._pending_heal_symbols and not self._stop_event.is_set():
            if not self.connected:
                return
            batch = sorted(self._pending_heal_symbols)
            self._pending_heal_symbols.clear()
            try:
                await self.heal_symbol_gaps(batch, auto_engine=self._gap_heal_auto_engine)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Lỗi tiến trình vá lỗ hổng dữ liệu nền: %s", exc)

    async def heal_symbol_gaps(
        self,
        symbols: Iterable[str] | None = None,
        *,
        auto_engine: Any = None,
        max_days: int = MAX_TICK_BACKFILL_DAYS,
        chunk_msc: int = TICK_BACKFILL_CHUNK_MSC,
        sleep_between_chunks: float = 0.05,
    ) -> dict[str, dict[str, int]]:
        targets = [
            s.strip()
            for s in (symbols if symbols is not None else sorted(self._watchlist))
            if isinstance(s, str) and s.strip()
        ]
        summary: dict[str, dict[str, int]] = {}
        if not targets or self._stop_event.is_set():
            return summary

        eng_mgr = auto_engine if auto_engine is not None else self._gap_heal_auto_engine
        for sym in targets:
            if self._stop_event.is_set():
                return summary
            summary[sym] = {"ohlcv_ok": 0, "tick_chunks": 0, "ticks_written": 0}
            if eng_mgr is not None and hasattr(eng_mgr, "heal_ohlcv_and_warmup"):
                try:
                    res_ohlcv = await asyncio.to_thread(eng_mgr.heal_ohlcv_and_warmup, sym)
                    if isinstance(res_ohlcv, dict):
                        summary[sym]["ohlcv_ok"] = int(any(res_ohlcv.values()))
                    else:
                        summary[sym]["ohlcv_ok"] = int(bool(res_ohlcv))
                except Exception as exc:
                    logger.debug("Không thể vá nến OHLCV cho %s: %s", sym, exc)

        with self._pending_parquet_lock:
            has_pending = bool(self._pending_parquet_rows)
        if has_pending:
            try:
                await asyncio.to_thread(self._flush_pending_parquet_sync)
            except Exception:
                pass

        if self._tick_store is None:
            self._tick_store = ParquetTickStore(self.settings.parquet_dir)
        tick_store = self._tick_store
        eff_chunk = max(60_000, int(chunk_msc))

        for sym in targets:
            if self._stop_event.is_set():
                break
            try:
                canonical = await asyncio.to_thread(self.feed.resolve_symbol, sym)
            except Exception:
                canonical = sym
            is_24_7 = is_crypto_24_7(canonical)
            now_msc = int(time.time() * 1000)
            try:
                missing_ranges = await asyncio.to_thread(
                    tick_store.find_missing_tick_ranges_sync,
                    canonical,
                    now_msc,
                    max_days=max_days,
                    is_24_7=is_24_7,
                )
            except Exception as exc:
                logger.debug("Không đọc được khoảng thiếu tick cho %s: %s", canonical, exc)
                continue

            for g_start, g_end in missing_ranges:
                cursor_start = int(g_start)
                while cursor_start < int(g_end) and not self._stop_event.is_set():
                    cursor_end = min(cursor_start + eff_chunk - 1, int(g_end))
                    if is_closed_weekend_window(cursor_start, cursor_end, is_24_7=is_24_7):
                        cursor_start = cursor_end + 1
                        continue
                    chunk_key = (
                        canonical.upper(),
                        cursor_start // 60_000,
                        cursor_end // 60_000,
                    )
                    if chunk_key in self._checked_empty_chunks:
                        cursor_start = cursor_end + 1
                        continue
                    try:
                        raw_ticks = await self.fetch_history_range(canonical, cursor_start, cursor_end)
                    except Exception as exc:
                        logger.debug(
                            "Tạm hoãn vá tick %s [%s..%s]: %s",
                            canonical,
                            cursor_start,
                            cursor_end,
                            exc,
                        )
                        break

                    summary[sym]["tick_chunks"] += 1
                    if raw_ticks:
                        compacted = downsample_per_second_extremes(raw_ticks)
                        if compacted:
                            written = await asyncio.to_thread(tick_store.append_ticks_sync, compacted)
                            summary[sym]["ticks_written"] += int(written)
                    if cursor_end <= (now_msc - 5_000) or not raw_ticks:
                        if len(self._checked_empty_chunks) > 4_000:
                            self._checked_empty_chunks.clear()
                        self._checked_empty_chunks.add(chunk_key)

                    cursor_start = cursor_end + 1
                    if sleep_between_chunks > 0 and not self._stop_event.is_set():
                        await asyncio.sleep(sleep_between_chunks)

            if summary[sym]["ticks_written"] > 0:
                logger.info(
                    "🩹 [GAP-HEAL] Đã vá bù %d ticks (%d chunks) cho %s.",
                    summary[sym]["ticks_written"],
                    summary[sym]["tick_chunks"],
                    canonical,
                )
        return summary

    def get_symbols(self) -> list[SymbolSpec]:
        try:
            raw_symbols = self.feed.list_symbols()
        except Exception as exc:
            self._set_connection_error(exc)
            raise MarketDataError(f"Không lấy được danh sách symbol MT5: {exc}") from exc

        symbols: list[SymbolSpec] = []
        for raw in raw_symbols:
            name = _value(raw, "name")
            if not isinstance(name, str) or not name.strip():
                continue
            calc_mode = _value(raw, "trade_calc_mode")
            symbols.append(
                SymbolSpec(
                    symbol=name.strip(),
                    digits=int(_value(raw, "digits", 0) or 0),
                    tick_size=_decimal(_value(raw, "trade_tick_size")),
                    volume_min=_decimal(_value(raw, "volume_min")),
                    volume_max=_decimal(_value(raw, "volume_max")),
                    volume_step=_decimal(_value(raw, "volume_step")),
                    contract_size=_decimal(_value(raw, "trade_contract_size")),
                    currency_base=str(_value(raw, "currency_base", "") or "").upper(),
                    currency_profit=str(_value(raw, "currency_profit", "") or "").upper(),
                    currency_margin=str(_value(raw, "currency_margin", "") or "").upper(),
                    trade_calc_mode=int(calc_mode) if calc_mode is not None else -1,
                )
            )
        return sorted(symbols, key=lambda spec: spec.symbol)

    def get_latest_quote(self, symbol: str) -> Quote | None:
        quote_key = symbol.strip().casefold()
        try:
            canonical_symbol = self.feed.resolve_symbol(symbol)
            tick = self.feed.latest_tick(canonical_symbol)
        except Exception as exc:
            self._set_connection_error(exc)
            return self._latest_quotes.get(quote_key)
        if tick is None:
            return self._latest_quotes.get(canonical_symbol.casefold())
        quote = self._quote_from_tick(canonical_symbol, tick)
        self._observe_quote(quote)
        return quote

    def get_quote_age_seconds(self, symbol: str) -> float | None:
        observed = self._quote_age.get(symbol.strip().casefold())
        if observed is None:
            return None
        initial_age, received_monotonic = observed
        return max(0.0, initial_age + time.monotonic() - received_monotonic)

    async def fetch_history_range(
        self, symbol: str, start_msc: int, end_msc: int
    ) -> list[dict[str, Any]]:
        if start_msc < 0 or end_msc < start_msc:
            raise ValueError("Khoảng lịch sử MT5 không hợp lệ.")
        try:
            canonical_symbol = await asyncio.to_thread(
                self.feed.resolve_symbol, symbol
            )
            ticks = await asyncio.to_thread(
                self.feed.fetch_range,
                canonical_symbol,
                start_msc,
                end_msc,
            )
            return sorted(
                [
                    {**tick, "symbol": canonical_symbol}
                    for tick in ticks
                    if start_msc <= int(tick["time_msc"]) <= end_msc
                ],
                key=lambda tick: int(tick["time_msc"]),
            )
        except Exception as exc:
            self._set_connection_error(exc)
            raise HistoryUnavailableError(
                f"Lịch sử tick {symbol} không khả dụng: {exc}"
            ) from exc

    async def fetch_rates(
        self, symbol: str, timeframe: str, count: int = 100
    ) -> pd.DataFrame:
        try:
            canonical_symbol = await asyncio.to_thread(
                self.feed.resolve_symbol, symbol
            )
            return await asyncio.to_thread(
                self.feed.fetch_rates, canonical_symbol, timeframe, count
            )
        except Exception as exc:
            logger.warning("Không thể lấy nến OHLCV từ MT5 cho %s (%s): %s", symbol, timeframe, exc)
            return pd.DataFrame()

    def fetch_rates_sync(
        self, symbol: str, timeframe: str, count: int = 100
    ) -> pd.DataFrame:
        try:
            canonical_symbol = self.feed.resolve_symbol(symbol)
            return self.feed.fetch_rates(canonical_symbol, timeframe, count)
        except Exception as exc:
            logger.warning("Không thể lấy nến OHLCV từ MT5 cho %s (%s): %s", symbol, timeframe, exc)
            return pd.DataFrame()

    def sync_all_ohlcv(self, symbol: str, count: int = 500) -> dict[str, int]:
        try:
            canonical_symbol = self.feed.resolve_symbol(symbol)
            return self.feed.sync_all_ohlcv(canonical_symbol, self.settings.ohlcv_dir, count=count)
        except Exception as exc:
            logger.warning("Không thể đồng bộ tất cả nến OHLCV từ MT5 cho %s: %s", symbol, exc)
            return {}

    def _flush_pending_parquet_sync(self) -> None:
        with self._pending_parquet_lock:
            if not self._pending_parquet_rows:
                return
            pending_snapshot = list(self._pending_parquet_rows.items())
            self._pending_parquet_rows.clear()
        if self._tick_store is None:
            self._tick_store = ParquetTickStore(self.settings.parquet_dir)
        combined_condensed: list[dict[str, Any]] = []
        for _, rows in pending_snapshot:
            if rows:
                combined_condensed.extend(downsample_per_second_extremes(rows))
        if combined_condensed:
            try:
                self._tick_store.append_ticks_sync(combined_condensed)
            except Exception:
                with self._pending_parquet_lock:
                    for sym_k, rows in pending_snapshot:
                        existing = self._pending_parquet_rows.get(sym_k, [])
                        merged_rows = rows + existing
                        if len(merged_rows) > 50_000:
                            merged_rows = merged_rows[-50_000:]
                        self._pending_parquet_rows[sym_k] = merged_rows
                raise
        self._last_parquet_flush_mono = time.monotonic()

    def _poll_watchlist_batches_sync(self, symbols: list[str]) -> tuple[list[tuple[str, list[dict[str, Any]]]], list[tuple[str, Exception]]]:
        batches: list[tuple[str, list[dict[str, Any]]]] = []
        sym_errors: list[tuple[str, Exception]] = []
        lookback = max(1, self.settings.batch_seconds)
        use_idle_backoff = float(getattr(self.settings, "poll_interval_seconds", 1.0) or 0.0) >= 0.5
        now_mono = time.monotonic()
        for symbol in symbols:
            if use_idle_backoff and now_mono < self._next_symbol_poll_mono.get(symbol, 0.0):
                batches.append((symbol, []))
                continue
            try:
                canonical_symbol = self.feed.resolve_symbol(symbol)
                last_msc = self._last_seen_msc.get(canonical_symbol)
                eff_lookback = max(lookback, 15) if last_msc is None else lookback
                ticks = self.feed.fetch_since(
                    canonical_symbol,
                    last_msc,
                    lookback_seconds=eff_lookback,
                )
                if (
                    not ticks
                    and last_msc is None
                    and canonical_symbol.casefold() not in self._latest_quotes
                    and hasattr(self.feed, "latest_tick")
                ):
                    latest_tk = self.feed.latest_tick(canonical_symbol)
                    if isinstance(latest_tk, dict) and latest_tk.get("time_msc") is not None:
                        tk_age = time.time() - (int(latest_tk["time_msc"]) / 1000.0)
                        if tk_age <= 15.0:
                            ticks = [latest_tk]
                batches.append((canonical_symbol, ticks))
                if use_idle_backoff:
                    has_fresh = bool(ticks) and (
                        last_msc is None or max(int(t["time_msc"]) for t in ticks) > last_msc
                    )
                    if has_fresh:
                        self._empty_poll_streaks[symbol] = 0
                        self._next_symbol_poll_mono.pop(symbol, None)
                    else:
                        streak = self._empty_poll_streaks.get(symbol, 0) + 1
                        self._empty_poll_streaks[symbol] = streak
                        if streak >= 10:
                            self._next_symbol_poll_mono[symbol] = now_mono + 2.0
            except Exception as sym_exc:
                sym_errors.append((symbol, sym_exc))
                logger.warning("Lỗi lấy tick cho %s (cô lập không chặn mã khác): %s", symbol, sym_exc)
        return batches, sym_errors

    async def run(self, on_tick: Callable[[Quote], Any]) -> None:
        reconnect_delay = 0.25
        flush_interval_sec = max(15.0, float(getattr(self.settings, "batch_seconds", 5) or 5))
        self._last_parquet_flush_mono = time.monotonic()
        try:
            while not self._stop_event.is_set():
                was_connected = self.connected
                try:
                    if not self.connected:
                        symbols = self.feed.list_symbols()
                        if not symbols:
                            raise MarketDataError("MT5 không trả về danh sách symbol.")
                        self.connected = True
                        self.connection_error = None

                    batches, sym_errors = await asyncio.to_thread(
                        self._poll_watchlist_batches_sync,
                        sorted(self._watchlist),
                    )
                    if not batches and sym_errors:
                        raise sym_errors[0][1]
                    if batches and self.connection_error is not None:
                        self.connected = True
                        self.connection_error = None
                    if not was_connected and self.connected and self._auto_gap_heal_enabled:
                        self.trigger_background_gap_heal()
                except Exception as exc:
                    self._set_connection_error(exc)
                    try:
                        self.feed.close()
                    except Exception:
                        logger.exception("Không thể đóng phiên MT5 sau lỗi kết nối.")
                    await self._wait_or_stop(reconnect_delay)
                    reconnect_delay = min(reconnect_delay * 2, 30.0)
                    continue

                reconnect_delay = 0.25
                ordered_ticks = [
                    (symbol, tick)
                    for symbol, ticks in batches
                    for tick in ticks
                ]
                if len(ordered_ticks) > 1:
                    ordered_ticks.sort(key=lambda item: int(item[1]["time_msc"]))
                batch_sync = getattr(on_tick, "_batch_sync", None)
                quotes_to_dispatch: list[Quote] = []
                for symbol, tick in ordered_ticks:
                    try:
                        cursor = _tick_cursor(tick)
                        seen = self._seen_cursors.get(symbol)
                        if seen is not None and cursor in seen:
                            continue
                        quote = self._quote_from_tick(symbol, tick, cursor=cursor)
                    except Exception as tick_exc:
                        logger.warning("Bỏ qua tick không hợp lệ cho %s: %s", symbol, tick_exc)
                        continue
                    self._observe_quote(quote)
                    if callable(batch_sync):
                        quotes_to_dispatch.append(quote)
                    else:
                        try:
                            result = on_tick(quote)
                            if inspect.isawaitable(result):
                                await result
                        except asyncio.CancelledError:
                            raise
                        except Exception as cb_exc:
                            logger.warning("Lỗi xử lý callback tick cho %s: %s", symbol, cb_exc)
                    prev_seen = self._last_seen_msc.get(symbol)
                    tick_ts = int(tick["time_msc"])
                    if (
                        self._auto_gap_heal_enabled
                        and prev_seen is not None
                        and (tick_ts - prev_seen) > RECONNECT_GAP_THRESHOLD_MSC
                        and not is_closed_weekend_window(
                            prev_seen, tick_ts, is_24_7=is_crypto_24_7(symbol)
                        )
                    ):
                        self.trigger_background_gap_heal([symbol])
                    self._remember_tick(symbol, tick, cursor=cursor)
                    row = dict(tick)
                    row["symbol"] = symbol
                    with self._pending_parquet_lock:
                        self._pending_parquet_rows.setdefault(symbol, []).append(row)

                if quotes_to_dispatch and callable(batch_sync):
                    try:
                        await asyncio.to_thread(batch_sync, quotes_to_dispatch)
                    except asyncio.CancelledError:
                        raise
                    except Exception as batch_exc:
                        logger.warning("Lỗi xử lý batch tick (%d quotes): %s", len(quotes_to_dispatch), batch_exc)

                with self._pending_parquet_lock:
                    has_pending_flush = bool(self._pending_parquet_rows)
                if (
                    has_pending_flush
                    and (time.monotonic() - self._last_parquet_flush_mono) >= flush_interval_sec
                ):
                    try:
                        await asyncio.to_thread(self._flush_pending_parquet_sync)
                    except asyncio.CancelledError:
                        raise
                    except Exception as flush_exc:
                        logger.warning("Lỗi flush parquet ticks định kỳ: %s", flush_exc)

                await self._wait_or_stop(self.settings.poll_interval_seconds)
        finally:
            with self._pending_parquet_lock:
                has_final_pending = bool(self._pending_parquet_rows)
            if has_final_pending:
                try:
                    await asyncio.to_thread(self._flush_pending_parquet_sync)
                except Exception as exc:
                    logger.debug("Không thể flush parquet ticks cuối phiên: %s", exc)

    async def replay_ticks(
        self,
        symbol: str,
        start_msc: int,
        after_cursor: str | None,
        end_msc: int,
    ) -> AsyncIterator[Quote]:
        if start_msc < 0 or end_msc < start_msc:
            raise ValueError("Khoảng replay tick không hợp lệ.")
        try:
            normalized_symbol = self.feed.resolve_symbol(symbol)
        except Exception as exc:
            self._set_connection_error(exc)
            raise HistoryUnavailableError(
                f"Không xác định được symbol MT5 {symbol}: {exc}"
            ) from exc
        seen: OrderedDict[str, int] = OrderedDict()
        page: list[Quote] = []
        window_start = start_msc

        while window_start <= end_msc:
            window_end = min(
                ((window_start // REPLAY_WINDOW_MSC) + 1) * REPLAY_WINDOW_MSC - 1,
                end_msc,
            )
            try:
                ticks = await asyncio.to_thread(
                    self.feed.fetch_range, normalized_symbol, window_start, window_end
                )
            except Exception as exc:
                self._set_connection_error(exc)
                raise HistoryUnavailableError(
                    f"Lịch sử tick {normalized_symbol} không đầy đủ trong "
                    f"khoảng {window_start}–{window_end} ms: {exc}"
                ) from exc

            ordered = sorted(
                (
                    tick for tick in ticks
                    if start_msc <= int(tick["time_msc"]) <= end_msc
                ),
                key=lambda item: int(item["time_msc"]),
            )
            for tick in ordered:
                cursor = _tick_cursor(tick)
                if cursor in seen:
                    continue
                timestamp = int(tick["time_msc"])
                seen[cursor] = timestamp
                if cursor == after_cursor:
                    continue
                page.append(self._quote_from_tick(normalized_symbol, tick))
                if len(page) >= REPLAY_BATCH_LIMIT:
                    for quote in page:
                        yield quote
                    page.clear()
            overlap_floor = window_end - 1_000
            while seen:
                cursor, timestamp = next(iter(seen.items()))
                if timestamp >= overlap_floor:
                    break
                seen.pop(cursor)
            window_start = window_end + 1

        for quote in page:
            yield quote

    async def _wait_or_stop(self, timeout: float) -> None:
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=max(0.01, timeout))
        except asyncio.TimeoutError:
            pass

    def _set_connection_error(self, exc: Exception) -> None:
        self.connected = False
        self.connection_error = str(exc)

    def _quote_from_tick(self, symbol: str, tick: dict[str, Any], *, cursor: str | None = None) -> Quote:
        bid = tick.get("bid")
        ask = tick.get("ask")
        if bid is None or ask is None:
            raise MarketDataError(f"MT5 không trả Bid/Ask cho {symbol}.")
        try:
            bid_dec = Decimal(str(bid))
            ask_dec = Decimal(str(ask))
        except (InvalidOperation, ValueError) as exc:
            raise MarketDataError(f"Giá Bid/Ask không hợp lệ cho {symbol}: {bid!r}/{ask!r}") from exc
        if not (bid_dec.is_finite() and ask_dec.is_finite()):
            raise MarketDataError(f"Giá Bid/Ask không hữu hạn cho {symbol}: {bid!r}/{ask!r}")
        return Quote(
            symbol=symbol,
            time_msc=int(tick["time_msc"]),
            bid=bid_dec,
            ask=ask_dec,
            cursor=cursor if cursor is not None else _tick_cursor(tick),
        )

    def _observe_quote(self, quote: Quote) -> None:
        symbol = quote.symbol.casefold()
        current = self._latest_quotes.get(symbol)
        self._latest_quotes[symbol] = quote
        if current is None or current.cursor != quote.cursor:
            tick_age = max(0.0, time.time() - quote.time_msc / 1000)
            self._quote_age[symbol] = (tick_age, time.monotonic())

    def _remember_tick(self, symbol: str, tick: dict[str, Any], *, cursor: str | None = None) -> None:
        timestamp = int(tick["time_msc"])
        cursors = self._seen_cursors.setdefault(symbol, OrderedDict())
        cursors[cursor if cursor is not None else _tick_cursor(tick)] = timestamp
        latest = max(timestamp, self._last_seen_msc.get(symbol, timestamp))
        self._last_seen_msc[symbol] = latest
        prune_before = latest - max(1, self.settings.batch_seconds) * 2_000
        while cursors:
            cursor, seen_msc = next(iter(cursors.items()))
            if seen_msc >= prune_before:
                break
            cursors.pop(cursor)

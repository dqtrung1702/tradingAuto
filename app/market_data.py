from __future__ import annotations

import asyncio
import inspect
import json
import logging
import time
from collections import OrderedDict
from decimal import Decimal, InvalidOperation
from typing import Any, AsyncIterator, Callable

import pandas as pd

from .config import Settings
from .ingestion import MT5Feed
from .paper_trading import Quote, SymbolSpec
from .parquet_store import ParquetTickStore, downsample_per_second_extremes

logger = logging.getLogger(__name__)

REPLAY_BATCH_LIMIT = 2_000
REPLAY_WINDOW_MSC = 60_000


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
    """Owns one MT5 session and distributes raw market ticks to app consumers."""

    def __init__(self, settings: Settings, feed: Any | None = None) -> None:
        self.settings = settings
        if feed is None:
            provider = getattr(settings, "data_provider", "mt5") or "mt5"
            if str(provider).strip().lower() == "binance":
                from .binance_feed import BinanceFeed
                feed = BinanceFeed(settings)
            else:
                feed = MT5Feed(settings)
        self.feed = feed
        self._watchlist = {(settings.symbol or "XAUUSDm").strip()}
        self._latest_quotes: dict[str, Quote] = {}
        self._quote_age: dict[str, tuple[float, float]] = {}
        self._last_seen_msc: dict[str, int] = {}
        self._seen_cursors: dict[str, OrderedDict[str, int]] = {}
        self._tick_store: ParquetTickStore | None = None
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
        try:
            self.feed.close()
        finally:
            self.connected = False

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

    async def run(self, on_tick: Callable[[Quote], Any]) -> None:
        reconnect_delay = 0.25
        while not self._stop_event.is_set():
            try:
                if not self.connected:
                    symbols = self.feed.list_symbols()
                    if not symbols:
                        raise MarketDataError("MT5 không trả về danh sách symbol.")
                    self.connected = True
                    self.connection_error = None

                batches = []
                for symbol in sorted(self._watchlist):
                    canonical_symbol = await asyncio.to_thread(
                        self.feed.resolve_symbol, symbol
                    )
                    ticks = await asyncio.to_thread(
                        self.feed.fetch_since,
                        canonical_symbol,
                        self._last_seen_msc.get(canonical_symbol),
                        lookback_seconds=max(1, self.settings.batch_seconds),
                    )
                    batches.append((canonical_symbol, ticks))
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
            new_rows: dict[str, list[dict[str, Any]]] = {}
            ordered_ticks = [
                (symbol, tick)
                for symbol, ticks in batches
                for tick in ticks
            ]
            ordered_ticks.sort(key=lambda item: int(item[1]["time_msc"]))
            for symbol, tick in ordered_ticks:
                if not self._is_new_tick(symbol, tick):
                    continue
                quote = self._quote_from_tick(symbol, tick)
                self._observe_quote(quote)
                result = on_tick(quote)
                if inspect.isawaitable(result):
                    await result
                self._remember_tick(symbol, tick)
                row = dict(tick)
                row["symbol"] = symbol
                new_rows.setdefault(symbol, []).append(row)

            if new_rows:
                if self._tick_store is None:
                    self._tick_store = ParquetTickStore(self.settings.parquet_dir)
                for rows in new_rows.values():
                    condensed = downsample_per_second_extremes(rows)
                    await asyncio.to_thread(self._tick_store.append_ticks_sync, condensed)

            await self._wait_or_stop(self.settings.poll_interval_seconds)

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
                ticks = self.feed.fetch_range(normalized_symbol, window_start, window_end)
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

    def _quote_from_tick(self, symbol: str, tick: dict[str, Any]) -> Quote:
        bid = tick.get("bid")
        ask = tick.get("ask")
        if bid is None or ask is None:
            raise MarketDataError(f"MT5 không trả Bid/Ask cho {symbol}.")
        return Quote(
            symbol=symbol,
            time_msc=int(tick["time_msc"]),
            bid=Decimal(str(bid)),
            ask=Decimal(str(ask)),
            cursor=_tick_cursor(tick),
        )

    def _observe_quote(self, quote: Quote) -> None:
        symbol = quote.symbol.casefold()
        current = self._latest_quotes.get(symbol)
        self._latest_quotes[symbol] = quote
        if current is None or current.cursor != quote.cursor:
            tick_age = max(0.0, time.time() - quote.time_msc / 1000)
            self._quote_age[symbol] = (tick_age, time.monotonic())

    def _is_new_tick(self, symbol: str, tick: dict[str, Any]) -> bool:
        cursor = _tick_cursor(tick)
        seen = self._seen_cursors.get(symbol)
        return seen is None or cursor not in seen

    def _remember_tick(self, symbol: str, tick: dict[str, Any]) -> None:
        timestamp = int(tick["time_msc"])
        cursors = self._seen_cursors.setdefault(symbol, OrderedDict())
        cursors[_tick_cursor(tick)] = timestamp
        latest = max(timestamp, self._last_seen_msc.get(symbol, timestamp))
        self._last_seen_msc[symbol] = latest
        prune_before = latest - max(1, self.settings.batch_seconds) * 2_000
        while cursors:
            cursor, seen_msc = next(iter(cursors.items()))
            if seen_msc >= prune_before:
                break
            cursors.pop(cursor)

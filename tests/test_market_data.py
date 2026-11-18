from __future__ import annotations

import asyncio
from collections import namedtuple
from decimal import Decimal
from types import SimpleNamespace
import time
import threading
import unittest
from unittest.mock import patch

from app import ingestion
from app.config import Settings

try:
    from app import market_data
except ImportError:
    market_data = None


RawTick = namedtuple(
    "RawTick",
    "time bid ask last volume time_msc flags volume_real",
)


def make_tick(time_msc: int, bid: float = 2000.0, ask: float = 2000.5, volume: float = 1.0):
    return RawTick(
        time=time_msc // 1000,
        bid=bid,
        ask=ask,
        last=bid,
        volume=volume,
        time_msc=time_msc,
        flags=4,
        volume_real=volume,
    )


class FakeMT5:
    COPY_TICKS_ALL = 0

    def __init__(self, ticks=None, initialize_failures: int = 0):
        self.ticks = list(ticks or [])
        self.initialize_failures = initialize_failures
        self.initialize_calls = 0
        self.shutdown_calls = 0
        self.selected_symbols = set()
        self.copy_from_calls = 0
        self.second_fetch = threading.Event()
        self._specs = {
            name: SimpleNamespace(
                name=name,
                digits=2,
                trade_tick_size=0.01,
                volume_min=0.01,
                volume_max=100.0,
                volume_step=0.01,
                trade_contract_size=100.0,
                currency_base="XAU" if name == "XAUUSDm" else "EUR",
                currency_profit="USD",
                currency_margin="USD",
                trade_calc_mode=2,
            )
            for name in ("XAUUSDm", "EURUSD", "USDJPY")
        }

    def initialize(self, **kwargs):
        self.initialize_calls += 1
        return self.initialize_calls > self.initialize_failures

    def last_error(self):
        return -100, "terminal unavailable"

    def symbol_select(self, symbol, enabled):
        if enabled:
            self.selected_symbols.add(symbol)
        else:
            self.selected_symbols.discard(symbol)
        return True

    def symbols_get(self):
        return tuple(self._specs.values())

    def symbol_info(self, symbol):
        return self._specs.get(symbol)

    def symbol_info_tick(self, symbol):
        matching = [tick for tick in self.ticks if symbol in self._specs]
        return matching[-1] if matching else None

    def copy_ticks_from(self, symbol, start_seconds, count, flags):
        self.copy_from_calls += 1
        if self.copy_from_calls >= 2:
            self.second_fetch.set()
        start_msc = int(start_seconds * 1000)
        return tuple(tick for tick in self.ticks if tick.time_msc >= start_msc)[:count]

    def copy_ticks_range(self, symbol, start_seconds, end_seconds, flags):
        if self.ticks is None:
            return None
        start_msc = int(start_seconds * 1000)
        end_msc = int(end_seconds * 1000)
        return tuple(
            tick for tick in self.ticks
            if start_msc <= tick.time_msc <= end_msc
        )

    def shutdown(self):
        self.shutdown_calls += 1


class StrictSymbolMT5(FakeMT5):
    def __init__(self, ticks=None):
        super().__init__(ticks)
        self.symbol_select_calls = []
        self.latest_tick_symbols = []

    def symbol_select(self, symbol, enabled):
        self.symbol_select_calls.append((symbol, enabled))
        if enabled and symbol not in self._specs:
            return False
        return super().symbol_select(symbol, enabled)

    def symbol_info_tick(self, symbol):
        self.latest_tick_symbols.append(symbol)
        return super().symbol_info_tick(symbol)


class MarketDataTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.assertIsNotNone(market_data, "market data service module must exist")
        self.settings = Settings(_env_file=None, symbol="XAUUSDm") if hasattr(Settings, "model_config") else Settings(symbol="XAUUSDm")
        self.settings.poll_interval_seconds = 0.01
        self.fake_mt5 = FakeMT5()
        self.mt5_patch = patch.object(ingestion, "mt5", self.fake_mt5)
        self.mt5_patch.start()
        self.addCleanup(self.mt5_patch.stop)
        self.feed = ingestion.MT5Feed(self.settings)
        self.service = market_data.MT5MarketDataService(self.settings, feed=self.feed)

    async def test_runtime_initializes_and_shuts_down_mt5_once(self) -> None:
        await self.service.start()
        await self.service.stop()

        self.assertEqual(self.fake_mt5.initialize_calls, 1)
        self.assertEqual(self.fake_mt5.shutdown_calls, 1)

    async def test_set_watchlist_keeps_only_requested_symbols(self) -> None:
        self.service.set_watchlist({"EURUSD", "USDJPY", "AUDUSD"})

        self.assertEqual(
            self.service.watchlist,
            {"EURUSD", "USDJPY", "AUDUSD"},
        )

    async def test_symbols_and_latest_quote_use_feed_only(self) -> None:
        self.fake_mt5.ticks.append(make_tick(int(time.time() * 1000)))
        await self.service.start()

        symbols = self.service.get_symbols()
        quote = self.service.get_latest_quote("XAUUSDm")

        self.assertEqual(
            {spec.symbol for spec in symbols},
            {"EURUSD", "USDJPY", "XAUUSDm"},
        )
        self.assertEqual(quote.bid, Decimal("2000.0"))
        self.assertEqual(quote.ask, Decimal("2000.5"))

    async def test_list_symbols_does_not_require_configured_symbol(self) -> None:
        self.settings.symbol = "NOT-A-BROKER-SYMBOL"
        strict_mt5 = StrictSymbolMT5()
        self.feed.mt5 = strict_mt5

        symbols = self.feed.list_symbols()

        self.assertCountEqual(
            [symbol.name for symbol in symbols],
            strict_mt5._specs,
        )
        self.assertEqual(strict_mt5.initialize_calls, 1)
        self.assertEqual(strict_mt5.symbol_select_calls, [])

    async def test_ensure_ready_uses_canonical_mt5_symbol_name(self) -> None:
        canonical = SimpleNamespace(
            name="XauUsd.pro",
            digits=2,
            trade_tick_size=0.01,
            volume_min=0.01,
            volume_max=100.0,
            volume_step=0.01,
            trade_contract_size=100.0,
            currency_base="XAU",
            currency_profit="USD",
            currency_margin="USD",
            trade_calc_mode=2,
        )
        self.settings.symbol = "xauusd.pro"
        strict_mt5 = StrictSymbolMT5()
        strict_mt5._specs = {"XauUsd.pro": canonical}
        self.feed.mt5 = strict_mt5

        self.feed.ensure_ready("XAUUSD.PRO")

        self.assertEqual(strict_mt5.symbol_select_calls, [("XauUsd.pro", True)])

    async def test_market_data_preserves_canonical_symbol_name(self) -> None:
        canonical = SimpleNamespace(
            name="XauUsd.pro",
            digits=2,
            trade_tick_size=0.01,
            volume_min=0.01,
            volume_max=100.0,
            volume_step=0.01,
            trade_contract_size=100.0,
            currency_base="XAU",
            currency_profit="USD",
            currency_margin="USD",
            trade_calc_mode=2,
        )
        self.settings.symbol = "xauusd.pro"
        strict_mt5 = StrictSymbolMT5([make_tick(int(time.time() * 1000))])
        strict_mt5._specs = {"XauUsd.pro": canonical}
        self.feed.mt5 = strict_mt5
        await self.service.start()

        symbols = self.service.get_symbols()
        quote = self.service.get_latest_quote("XAUUSD.PRO")

        self.assertEqual([spec.symbol for spec in symbols], ["XauUsd.pro"])
        self.assertEqual(quote.symbol, "XauUsd.pro")
        self.assertEqual(strict_mt5.latest_tick_symbols, ["XauUsd.pro"])

    async def test_quote_age_does_not_refresh_for_repeated_tick(self) -> None:
        self.fake_mt5.ticks.append(make_tick(1_000_000))
        await self.service.start()
        with (
            patch("app.market_data.time.time", return_value=1002.0),
            patch("app.market_data.time.monotonic", side_effect=[50.0, 51.0, 52.0]),
        ):
            self.service.get_latest_quote("XAUUSDm")
            first_age = self.service.get_quote_age_seconds("XAUUSDm")
            self.service.get_latest_quote("XAUUSDm")
            second_age = self.service.get_quote_age_seconds("XAUUSDm")

        self.assertEqual(first_age, 3.0)
        self.assertEqual(second_age, 4.0)

    async def test_replay_pages_all_ticks_in_timestamp_order(self) -> None:
        self.fake_mt5.ticks.extend(
            [
                make_tick(1_000_000, bid=2000.0),
                make_tick(1_000_001, bid=2000.1),
                make_tick(1_000_002, bid=2000.2),
            ]
        )
        await self.service.start()
        with patch("app.market_data.REPLAY_BATCH_LIMIT", 2):
            quotes = [
                quote
                async for quote in self.service.replay_ticks(
                    "XAUUSDm", 1_000_000, None, 1_000_002,
                )
            ]

        self.assertEqual([quote.time_msc for quote in quotes], [1_000_000, 1_000_001, 1_000_002])

    async def test_same_millisecond_ticks_are_not_lost(self) -> None:
        self.fake_mt5.ticks.extend(
            [
                make_tick(1_000_000, bid=2000.0, ask=2000.5, volume=1.0),
                make_tick(1_000_000, bid=2000.1, ask=2000.6, volume=2.0),
            ]
        )
        await self.service.start()

        quotes = [
            quote
            async for quote in self.service.replay_ticks(
                "XAUUSDm", 1_000_000, None, 1_000_000,
            )
        ]

        self.assertEqual(len(quotes), 2)
        self.assertNotEqual(quotes[0].cursor, quotes[1].cursor)

    async def test_overlapping_ticks_are_deduplicated(self) -> None:
        now_msc = int(time.time() * 1000)
        self.fake_mt5.ticks.extend(
            [
                make_tick(now_msc),
                make_tick(now_msc + 1, bid=2000.1, ask=2000.6),
            ]
        )
        await self.service.start()
        received = []
        run_task = asyncio.create_task(self.service.run(received.append))
        await asyncio.wait_for(
            asyncio.to_thread(self.fake_mt5.second_fetch.wait, 1),
            timeout=1,
        )
        await self.service.stop()
        await run_task

        self.assertEqual(len(received), 2)

    async def test_parquet_extremes_are_aggregated_per_symbol(self) -> None:
        now_msc = int(time.time() * 1000)
        default_symbol = self.settings.symbol
        ticks_by_symbol = {
            "EURUSD": [
                {
                    "time_msc": now_msc,
                    "bid": 1.0,
                    "ask": 1.1,
                    "last": 1.0,
                    "volume": 1.0,
                    "volume_real": 1.0,
                    "flags": 4,
                }
            ],
            default_symbol: [
                {
                    "time_msc": now_msc,
                    "bid": 2000.0,
                    "ask": 2000.5,
                    "last": 2000.0,
                    "volume": 1.0,
                    "volume_real": 1.0,
                    "flags": 4,
                }
            ],
        }
        self.service.set_watchlist({"EURUSD", default_symbol})
        received = 0
        received_all = asyncio.Event()

        def on_tick(_quote) -> None:
            nonlocal received
            received += 1
            if received == 2:
                received_all.set()

        with (
            patch.object(
                self.feed,
                "fetch_since",
                side_effect=lambda symbol, _since_msc, *, lookback_seconds: ticks_by_symbol[symbol],
            ),
            patch("app.market_data.ParquetTickStore") as store_class,
        ):
            await self.service.start()
            run_task = asyncio.create_task(self.service.run(on_tick))
            await asyncio.wait_for(received_all.wait(), timeout=1)
            await self.service.stop()
            await run_task

        written_symbols = {
            call.args[0][0]["symbol"]
            for call in store_class.return_value.append_ticks_sync.call_args_list
        }
        self.assertEqual(written_symbols, {"EURUSD", default_symbol})

    async def test_live_ticks_are_processed_in_global_timestamp_order(self) -> None:
        now_msc = int(time.time() * 1000)
        default_symbol = self.settings.symbol
        ticks_by_symbol = {
            default_symbol: [
                {
                    "time_msc": now_msc + 1_000,
                    "bid": 2000.0,
                    "ask": 2000.5,
                    "last": 2000.0,
                    "volume": 1.0,
                    "volume_real": 1.0,
                    "flags": 4,
                }
            ],
            "EURUSD": [
                {
                    "time_msc": now_msc + 2_000,
                    "bid": 1.1,
                    "ask": 1.1002,
                    "last": 1.1,
                    "volume": 1.0,
                    "volume_real": 1.0,
                    "flags": 4,
                }
            ],
        }
        self.service.set_watchlist({"EURUSD", default_symbol})
        received = []
        received_all = asyncio.Event()

        def on_tick(quote) -> None:
            received.append(quote)
            if len(received) == 2:
                received_all.set()

        with (
            patch.object(
                self.feed,
                "fetch_since",
                side_effect=lambda symbol, _since_msc, *, lookback_seconds: ticks_by_symbol[symbol],
            ),
            patch("app.market_data.ParquetTickStore"),
        ):
            await self.service.start()
            run_task = asyncio.create_task(self.service.run(on_tick))
            await asyncio.wait_for(received_all.wait(), timeout=1)
            await self.service.stop()
            await run_task

        self.assertEqual([quote.symbol for quote in received], [default_symbol, "EURUSD"])

    async def test_live_batch_limit_is_reported_as_incomplete(self) -> None:
        self.fake_mt5.ticks = [make_tick(int(time.time() * 1000))] * 20_000

        with self.assertRaisesRegex(RuntimeError, "không thể xác nhận"):
            self.feed.fetch_since(self.settings.symbol, None, lookback_seconds=1)

    async def test_history_gap_reports_incomplete_recovery(self) -> None:
        class MissingHistoryMT5(FakeMT5):
            def copy_ticks_range(self, symbol, start_seconds, end_seconds, flags):
                return None

        self.mt5_patch.stop()
        missing = MissingHistoryMT5()
        self.mt5_patch = patch.object(ingestion, "mt5", missing)
        self.mt5_patch.start()
        self.addCleanup(self.mt5_patch.stop)
        self.feed = ingestion.MT5Feed(self.settings)
        self.service = market_data.MT5MarketDataService(self.settings, feed=self.feed)
        await self.service.start()

        with self.assertRaises(market_data.HistoryUnavailableError):
            _ = [
                quote
                async for quote in self.service.replay_ticks(
                    "XAUUSDm", 1_000_000, None, 1_000_100,
                )
            ]

    async def test_history_range_fetch_returns_sorted_ticks_from_existing_feed(self) -> None:
        self.fake_mt5.ticks = [
            make_tick(2_000_000),
            make_tick(1_000_000),
        ]
        self.feed.ensure_ready("XAUUSDm")
        fetch_history_range = getattr(self.service, "fetch_history_range", None)
        self.assertTrue(callable(fetch_history_range), "history range fetch interface is missing")

        with patch(
            "app.market_data.MT5Feed",
            side_effect=AssertionError("history fetch must reuse the service feed"),
        ):
            ticks = await fetch_history_range("XAUUSDm", 1_000_000, 2_000_000)

        self.assertIs(self.service.feed, self.feed)
        self.assertEqual(
            [(tick["time_msc"], tick["symbol"]) for tick in ticks],
            [(1_000_000, "XAUUSDm"), (2_000_000, "XAUUSDm")],
        )

    async def test_history_range_fetch_translates_mt5_history_failures(self) -> None:
        self.feed.ensure_ready("XAUUSDm")
        fetch_history_range = getattr(self.service, "fetch_history_range", None)
        self.assertTrue(callable(fetch_history_range), "history range fetch interface is missing")
        with patch.object(self.fake_mt5, "copy_ticks_range", return_value=None):
            with self.assertRaises(market_data.HistoryUnavailableError):
                await fetch_history_range("XAUUSDm", 1_000_000, 2_000_000)

    async def test_history_range_fetch_serializes_shared_feed_calls(self) -> None:
        await self.service.start()
        self.feed.ensure_ready("XAUUSDm")
        active_calls = 0
        max_active_calls = 0
        state_lock = threading.Lock()
        original_from = self.fake_mt5.copy_ticks_from
        original_range = self.fake_mt5.copy_ticks_range

        def track_call(operation):
            def tracked(*args, **kwargs):
                nonlocal active_calls, max_active_calls
                with state_lock:
                    active_calls += 1
                    max_active_calls = max(max_active_calls, active_calls)
                try:
                    time.sleep(0.02)
                    return operation(*args, **kwargs)
                finally:
                    with state_lock:
                        active_calls -= 1
            return tracked

        with (
            patch.object(
                self.fake_mt5,
                "copy_ticks_from",
                side_effect=track_call(original_from),
            ),
            patch.object(
                self.fake_mt5,
                "copy_ticks_range",
                side_effect=track_call(original_range),
            ),
        ):
            fetch_history_range = getattr(self.service, "fetch_history_range", None)
            self.assertTrue(callable(fetch_history_range), "history range fetch interface is missing")
            await asyncio.gather(
                fetch_history_range("XAUUSDm", 1_000_000, 2_000_000),
                asyncio.to_thread(
                    self.feed.fetch_since,
                    "XAUUSDm",
                    None,
                    lookback_seconds=1,
                ),
            )

        self.assertEqual(max_active_calls, 1)

    async def test_disconnect_marks_feed_unavailable_and_reconnects(self) -> None:
        self.fake_mt5.initialize_failures = 1
        await self.service.start()
        self.assertFalse(self.service.connected)
        self.assertIsNotNone(self.service.connection_error)
        self.fake_mt5.ticks.append(make_tick(int(time.time() * 1000)))
        received = asyncio.Event()
        run_task = asyncio.create_task(
            self.service.run(lambda quote: received.set())
        )

        await asyncio.wait_for(received.wait(), timeout=1)
        self.assertTrue(self.service.connected)
        await self.service.stop()
        await run_task

        self.assertEqual(self.fake_mt5.initialize_calls, 2)
        self.assertEqual(self.fake_mt5.shutdown_calls, 1)


if __name__ == "__main__":
    unittest.main()

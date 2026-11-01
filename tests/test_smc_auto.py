from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import unittest
from unittest.mock import AsyncMock, patch
from uuid import uuid4
from zoneinfo import ZoneInfo

import pandas as pd

from app.config import Settings
from app.indicators import resample_ticks as actual_resample_ticks
from app.models import LiquidityPool
from app.paper_store import PaperAutoState, PaperStore
from app.paper_trading import PaperPosition, PaperTrade, Quote
from app.market_data import HistoryUnavailableError
from app.smc_strategy import SMCZone
from app.smc_auto import SMCAutoEngine


D = Decimal
SYMBOL = "XAUUSDm"
BASE_TIME = pd.Timestamp("2026-10-27 12:00:00", tz="UTC")
BASELINE = D("10000")


def candle_frame(
    starts: list[pd.Timestamp],
    *,
    opens: list[float] | None = None,
    highs: list[float] | None = None,
    lows: list[float] | None = None,
    closes: list[float] | None = None,
) -> pd.DataFrame:
    count = len(starts)
    opens = opens or [100.0] * count
    highs = highs or [101.0] * count
    lows = lows or [99.0] * count
    closes = closes or [100.0] * count
    return pd.DataFrame(
        {
            "datetime": starts,
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
            "tick_count": [1] * count,
            "volume": [1.0] * count,
        }
    )


def quote(at: pd.Timestamp, symbol: str = SYMBOL) -> Quote:
    return Quote(
        symbol=symbol,
        time_msc=int(at.timestamp() * 1000),
        bid=D("100.50"),
        ask=D("100.60"),
        cursor=f"{int(at.timestamp() * 1000)}",
    )


@dataclass
class FakeMarketData:
    settings: Settings
    quote_age: float | None = 0.0
    connected: bool = True

    def get_quote_age_seconds(self, symbol: str) -> float | None:
        return self.quote_age


class FakeExecutor:
    def __init__(self) -> None:
        self.selected_symbol = SYMBOL
        self.equity = BASELINE
        self.midnight_equity: Decimal | None = BASELINE
        self.recovery_complete = True
        self.positions: list[PaperPosition] = []
        self.opens: list[tuple[str, str, Decimal, Decimal]] = []
        self.equity_times: list[int] = []

    def current_equity(self) -> Decimal:
        return self.equity

    def equity_at(self, timestamp_msc: int) -> Decimal:
        self.equity_times.append(timestamp_msc)
        if self.midnight_equity is None:
            raise RuntimeError("Historical equity is unavailable")
        return self.midnight_equity

    def open_position_with_risk(
        self, symbol: str, side: str, stop_loss: Decimal, take_profit: Decimal
    ) -> PaperPosition:
        self.opens.append((symbol, side, stop_loss, take_profit))
        position = PaperPosition(
            position_id=f"auto-{len(self.opens)}",
            symbol=symbol,
            side=side,  # type: ignore[arg-type]
            volume=D("0.10"),
            entry_price=D("100.60") if side == "buy" else D("100.50"),
            stop_loss=stop_loss,
            take_profit=take_profit,
            opened_at_msc=0,
            margin_used=D("10"),
        )
        self.positions.append(position)
        return position


class SMCAutoTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.db_path = Path("data") / f".test-smc-auto-{uuid4().hex}.sqlite3"
        self.settings = Settings(
            symbol=SYMBOL,
            parquet_dir=f"data/.test-smc-auto-ticks-{uuid4().hex}",
            snapshot_days=90,
        )
        self.store = PaperStore(self.db_path)
        self.store.initialize()
        self.market = FakeMarketData(self.settings)
        self.executor = FakeExecutor()
        self.engine = SMCAutoEngine(
            self.store, self.market, self.settings, self.executor
        )
        self.engine.initialize()
        # These state-machine tests inject deterministic closed-bar frames below.
        self.engine._history_ready = True
        self.frames: dict[str, pd.DataFrame] = {
            "9min": candle_frame([BASE_TIME - pd.Timedelta(minutes=9)]),
            "20min": candle_frame([BASE_TIME]),
            "4h": candle_frame(
                [BASE_TIME - pd.Timedelta(hours=8), BASE_TIME - pd.Timedelta(hours=4)]
            ),
            "1d": candle_frame([BASE_TIME - pd.Timedelta(days=1)]),
        }
        self.zone = SMCZone(
            lower=99.0,
            upper=100.0,
            side="buy",
            kind="fvg",
            formed_at=BASE_TIME - pd.Timedelta(minutes=20),
        )
        self.target_pools: dict[str, list[LiquidityPool]] = {
            "20m": [
                LiquidityPool(
                    lower=109.0,
                    upper=110.0,
                    kind="pivot",
                    bias="sell",
                    label="nearest-20m",
                    distance_abs=9.0,
                )
            ],
            "H4": [
                LiquidityPool(
                    lower=119.0,
                    upper=120.0,
                    kind="pivot",
                    bias="sell",
                    label="fallback-H4",
                    distance_abs=19.0,
                )
            ],
        }
        self.pool_builder = patch(
            "app.smc_auto.build_pools_for_frame",
            side_effect=self._build_pools,
        )
        self.pool_builder.start()
        self.strategy_patches = (
            patch("app.smc_auto.determine_h4_bias", return_value="buy"),
            patch("app.smc_auto.find_fvgs", return_value=[self.zone]),
            patch("app.smc_auto.find_order_blocks", return_value=[]),
            patch("app.smc_auto.has_mss_displacement", return_value=False),
            patch("app.smc_auto.resample_ticks", side_effect=self._resample),
        )
        for strategy_patch in self.strategy_patches:
            strategy_patch.start()
            self.addCleanup(strategy_patch.stop)
        self.addCleanup(self.pool_builder.stop)

    def tearDown(self) -> None:
        for suffix in ("", "-wal", "-shm"):
            path = Path(str(self.db_path) + suffix)
            if path.exists():
                path.unlink()
        tick_dir = Path(self.settings.parquet_dir)
        if tick_dir.exists():
            for path in sorted(tick_dir.rglob("*"), reverse=True):
                if path.is_file():
                    path.unlink()
                elif path.is_dir():
                    path.rmdir()
            tick_dir.rmdir()

    def _resample(self, ticks: pd.DataFrame, timeframe: str) -> pd.DataFrame:
        return self.frames[timeframe].copy()

    def _build_pools(self, frame: pd.DataFrame, zones: list, *, timeframe: str):
        return self.target_pools.get(timeframe, []), None

    def enable(self) -> None:
        self.engine.set_enabled(True)

    def process(self, at: pd.Timestamp) -> None:
        self.engine.process_tick(quote(at))

    def add_retest_bar(self) -> None:
        retest_at = BASE_TIME + pd.Timedelta(minutes=20)
        self.frames["20min"] = candle_frame(
            [BASE_TIME, retest_at],
            lows=[100.5, 99.5],
            highs=[101.0, 100.8],
            closes=[100.7, 100.2],
        )

    def add_mss_bar(self, *, displaced: bool) -> None:
        mss_at = BASE_TIME + pd.Timedelta(minutes=36 if displaced else 27)
        starts = [
            mss_at - pd.Timedelta(minutes=9 * (13 - index))
            for index in range(14)
        ]
        self.frames["9min"] = candle_frame(
            starts,
            opens=[100.0] * 13 + [100.0],
            highs=[101.0] * 13 + [103.0],
            lows=[99.0] * 13 + [100.0],
            closes=[100.5] * 13 + [102.0 if displaced else 100.5],
        )
        self.strategy_patches[3].stop()
        self.strategy_patches = self.strategy_patches[:3] + (
            patch(
                "app.smc_auto.has_mss_displacement",
                return_value=displaced,
            ),
            self.strategy_patches[4],
        )
        self.strategy_patches[3].start()
        self.addCleanup(self.strategy_patches[3].stop)

    def setup_candidate(self) -> None:
        self.enable()
        self.process(BASE_TIME + pd.Timedelta(minutes=20))

    def drive_to_entry_signal(self) -> None:
        self.setup_candidate()
        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=40))
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=54))


class SetupStateMachineTests(SMCAutoTestCase):
    def test_setup_waits_for_retest_then_mss_displacement_before_entry(self) -> None:
        self.setup_candidate()
        self.assertEqual(self.executor.opens, [])
        self.assertEqual(self.engine.status().setup_stage, "candidate")

        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=40))
        self.assertEqual(self.executor.opens, [])
        self.assertEqual(self.engine.status().setup_stage, "retest")

        self.add_mss_bar(displaced=False)
        self.process(BASE_TIME + pd.Timedelta(minutes=45))
        self.assertEqual(self.executor.opens, [])

        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=54))
        self.assertEqual(len(self.executor.opens), 1)

    def test_confirmation_must_close_after_retest_candle_closes(self) -> None:
        self.setup_candidate()
        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=40))

        pre_starts = [
            BASE_TIME + pd.Timedelta(minutes=27 - 9 * (13 - index))
            for index in range(14)
        ]
        pre_confirmation = candle_frame(
            pre_starts,
            opens=[100.0] * 14,
            highs=[101.0] * 13 + [103.0],
            lows=[99.0] * 13 + [100.0],
            closes=[100.5] * 13 + [102.0],
        )
        self.strategy_patches[3].stop()
        displacement_patch = patch(
            "app.smc_auto.has_mss_displacement",
            return_value=True,
        )
        displacement_patch.start()
        self.addCleanup(displacement_patch.stop)
        self.engine._try_mss_entry(
            quote(BASE_TIME + pd.Timedelta(minutes=40)),
            pre_confirmation,
            self.frames["20min"],
            self.frames["4h"],
        )
        self.assertIsNone(self.engine._ready_to_open)
        self.assertEqual(self.executor.opens, [])
        self.assertEqual(self.engine.status().setup_stage, "retest")

        post_starts = [
            BASE_TIME + pd.Timedelta(minutes=36 - 9 * (13 - index))
            for index in range(14)
        ]
        post_confirmation = candle_frame(
            post_starts,
            opens=[100.0] * 14,
            highs=[101.0] * 13 + [103.0],
            lows=[99.0] * 13 + [100.0],
            closes=[100.5] * 13 + [102.0],
        )
        self.engine._try_mss_entry(
            quote(BASE_TIME + pd.Timedelta(minutes=45)),
            post_confirmation,
            self.frames["20min"],
            self.frames["4h"],
        )
        self.assertIsNotNone(self.engine._ready_to_open)

    def test_stop_uses_exactly_point_two_of_9m_atr14(self) -> None:
        frame9 = candle_frame(
            [BASE_TIME + pd.Timedelta(minutes=9 * index) for index in range(14)],
            highs=[104.0] * 14,
            lows=[100.0] * 14,
            closes=[102.0] * 14,
        )

        stop = self.engine._stop_price(self.zone, frame9)

        self.assertEqual(stop, D("98.2"))

    def test_stop_does_not_fall_back_when_9m_atr_is_unavailable(self) -> None:
        with self.assertRaisesRegex(ValueError, "9m ATR\\(14\\)"):
            self.engine._stop_price(self.zone, pd.DataFrame())

    def test_zone_invalidation_or_h4_bias_change_clears_setup(self) -> None:
        self.setup_candidate()
        self.frames["20min"] = candle_frame(
            [BASE_TIME, BASE_TIME + pd.Timedelta(minutes=20)],
            lows=[99.5, 97.0],
            highs=[101.0, 100.0],
            closes=[100.2, 98.0],
        )
        self.process(BASE_TIME + pd.Timedelta(minutes=40))
        self.assertEqual(self.engine.status().setup_stage, "idle")

        self.frames["20min"] = candle_frame(
            [BASE_TIME + pd.Timedelta(minutes=40)],
            lows=[99.5],
            highs=[101.0],
            closes=[100.2],
        )
        self.process(BASE_TIME + pd.Timedelta(minutes=60))
        self.assertEqual(self.engine.status().setup_stage, "candidate")
        self.strategy_patches[0].stop()
        bias_patch = patch("app.smc_auto.determine_h4_bias", return_value="sell")
        bias_patch.start()
        self.addCleanup(bias_patch.stop)
        self.frames["4h"] = candle_frame(
            [
                BASE_TIME - pd.Timedelta(hours=4),
                BASE_TIME,
                BASE_TIME + pd.Timedelta(hours=4),
            ]
        )
        self.process(BASE_TIME + pd.Timedelta(hours=8))
        self.assertEqual(self.engine.status().setup_stage, "idle")

    def test_unfinished_20m_candle_does_not_create_setup(self) -> None:
        self.enable()
        self.process(BASE_TIME + pd.Timedelta(minutes=19))

        self.assertEqual(self.engine.status().setup_stage, "idle")

    def test_setup_is_used_once(self) -> None:
        self.setup_candidate()
        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=40))
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=54))
        self.process(BASE_TIME + pd.Timedelta(minutes=63))
        self.assertEqual(len(self.executor.opens), 1)

    def test_symbol_change_clears_old_pending_setup(self) -> None:
        self.setup_candidate()
        self.executor.selected_symbol = "EURUSD"
        self.engine.on_symbol_changed("EURUSD")
        self.assertEqual(self.engine.status().setup_stage, "idle")
        self.add_retest_bar()
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=54))
        self.assertEqual(self.executor.opens, [])

    def test_d1_opposite_does_not_override_h4(self) -> None:
        self.setup_candidate()
        self.assertEqual(self.engine.status().bias, "buy")

    def test_target_prefers_nearest_20m_pool_then_falls_back_to_h4(self) -> None:
        self.setup_candidate()
        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=40))
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=54))
        self.assertEqual(self.executor.opens[0][3], D("109.0"))

        self.executor.positions.clear()
        self.executor.opens.clear()
        self.engine.on_symbol_changed(SYMBOL)
        self.engine._history_ready = True
        self.target_pools["20m"] = []
        self.setup_candidate()
        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=40))
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=54))
        self.assertEqual(self.executor.opens[-1][3], D("119.0"))

    def test_rr_below_two_does_not_enter(self) -> None:
        self.target_pools["20m"] = [
            LiquidityPool(
                lower=102.0,
                upper=102.1,
                kind="pivot",
                bias="sell",
                label="too-close",
                distance_abs=1.5,
            )
        ]
        self.target_pools["H4"] = []
        self.setup_candidate()
        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=40))
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=54))
        self.assertEqual(self.executor.opens, [])


class RecoveryGateTests(SMCAutoTestCase):
    def _warmup_fixture(self):
        class MemoryTickStore:
            def __init__(self) -> None:
                self.rows: list[dict[str, object]] = []

            def load_recent_sync(self, _symbol: str, hours: int) -> pd.DataFrame:
                return pd.DataFrame(self.rows)

            def append_ticks_sync(self, rows: list[dict[str, object]]) -> int:
                self.rows.extend(rows)
                return len(rows)

        now = pd.Timestamp.now(tz="UTC").floor("5min") - pd.Timedelta(hours=1)
        stamps = pd.date_range(end=now, periods=5 * 24 * 12, freq="5min")
        ticks = [
            {
                "time_msc": int(timestamp.timestamp() * 1000),
                "symbol": SYMBOL,
                "bid": 100.0,
                "ask": 100.1,
                "last": 100.0,
                "volume": 1.0,
                "volume_real": 1.0,
                "flags": 4,
            }
            for timestamp in stamps
        ]
        return MemoryTickStore(), ticks

    def _run_scheduled_warmup(self, symbol: str = SYMBOL) -> None:
        async def run() -> None:
            self.engine._history_ready = False
            schedule = getattr(self.engine, "schedule_history_warmup", None)
            self.assertTrue(callable(schedule), "history warm-up scheduler is missing")
            schedule(symbol)
            await self.engine._history_tasks[symbol.casefold()]

        asyncio.run(run())

    def test_background_warmup_persists_ticks_and_validates_closed_bars(self) -> None:
        tick_store, ticks = self._warmup_fixture()
        self.market.fetch_history_range = AsyncMock(return_value=ticks)

        with (
            patch("app.smc_auto.ParquetTickStore", return_value=tick_store),
            patch("app.smc_auto.resample_ticks", side_effect=actual_resample_ticks),
        ):
            self._run_scheduled_warmup()

        status = self.engine.status()
        self.assertEqual(status.history_state, "ready")
        self.assertTrue(self.engine._history_ready)
        self.assertGreater(len(tick_store.rows), 1_000)
        self.assertEqual(self.market.fetch_history_range.await_count, 1)

    def test_background_warmup_retries_three_times_after_first_failure(self) -> None:
        tick_store, ticks = self._warmup_fixture()
        fetch = AsyncMock(
            side_effect=[
                HistoryUnavailableError("temporary MT5 failure"),
                HistoryUnavailableError("temporary MT5 failure"),
                HistoryUnavailableError("temporary MT5 failure"),
                ticks,
            ]
        )
        self.market.fetch_history_range = fetch

        with (
            patch("app.smc_auto.ParquetTickStore", return_value=tick_store),
            patch("app.smc_auto.resample_ticks", side_effect=actual_resample_ticks),
        ):
            self._run_scheduled_warmup()

        self.assertEqual(fetch.await_count, 4)
        self.assertEqual(self.engine.status().history_state, "ready")
        self.assertEqual(self.engine.status().history_attempt, 4)

    def test_background_warmup_retries_an_empty_history_response(self) -> None:
        self.settings.snapshot_days = 5
        tick_store, ticks = self._warmup_fixture()
        fetch = AsyncMock(side_effect=[[], ticks])
        self.market.fetch_history_range = fetch

        with (
            patch("app.smc_auto.ParquetTickStore", return_value=tick_store),
            patch("app.smc_auto.resample_ticks", side_effect=actual_resample_ticks),
        ):
            self._run_scheduled_warmup()

        self.assertEqual(fetch.await_count, 2)
        self.assertEqual(self.engine.status().history_state, "ready")

    def test_background_warmup_stays_blocked_after_four_failed_attempts(self) -> None:
        self.settings.snapshot_days = 5
        self.market.fetch_history_range = AsyncMock(
            side_effect=HistoryUnavailableError("MT5 terminal unavailable")
        )
        tick_store, _ticks = self._warmup_fixture()

        with (
            patch("app.smc_auto.ParquetTickStore", return_value=tick_store),
            patch("app.smc_auto.resample_ticks", side_effect=actual_resample_ticks),
        ):
            self._run_scheduled_warmup()

        self.assertEqual(self.market.fetch_history_range.await_count, 4)
        status = self.engine.set_enabled(True)
        self.assertEqual(status.mode, "blocked")
        self.assertEqual(status.history_state, "unavailable")
        self.assertIn("MT5 terminal unavailable", status.history_error or "")

    def test_background_warmup_expands_history_only_to_snapshot_limit(self) -> None:
        self.settings.snapshot_days = 1
        self.market.fetch_history_range = AsyncMock(return_value=[])
        tick_store, _ticks = self._warmup_fixture()

        with patch("app.smc_auto.ParquetTickStore", return_value=tick_store):
            self._run_scheduled_warmup()

        self.assertEqual(self.market.fetch_history_range.await_count, 4)
        status = self.engine.status()
        self.assertEqual(status.history_state, "unavailable")
        self.assertIn("snapshot", status.history_progress or "")
        self.assertFalse(self.engine._history_ready)

    def test_old_symbol_warmup_cannot_mark_new_symbol_ready(self) -> None:
        tick_store, ticks = self._warmup_fixture()
        started = asyncio.Event()
        release = asyncio.Event()

        async def fetch(symbol: str, _start_msc: int, _end_msc: int):
            started.set()
            await release.wait()
            return ticks if symbol == SYMBOL else []

        self.market.fetch_history_range = AsyncMock(side_effect=fetch)

        async def run_switch() -> None:
            self.engine._history_ready = False
            schedule = getattr(self.engine, "schedule_history_warmup", None)
            self.assertTrue(callable(schedule), "history warm-up scheduler is missing")
            schedule(SYMBOL)
            old_task = self.engine._history_tasks[SYMBOL.casefold()]
            await started.wait()
            self.executor.selected_symbol = "EURUSD"
            self.engine.on_symbol_changed("EURUSD")
            release.set()
            await old_task

        with (
            patch("app.smc_auto.ParquetTickStore", return_value=tick_store),
            patch("app.smc_auto.resample_ticks", side_effect=actual_resample_ticks),
        ):
            asyncio.run(run_switch())

        self.assertEqual(self.engine.status().symbol, "EURUSD")
        self.assertNotEqual(self.engine.status().history_state, "ready")
        self.assertFalse(self.engine._history_ready)

    def test_repeated_warmup_requests_reuse_the_same_symbol_task(self) -> None:
        self.settings.snapshot_days = 5
        started = asyncio.Event()
        release = asyncio.Event()
        self.market.fetch_history_range = AsyncMock()

        async def fetch(*_args):
            started.set()
            await release.wait()
            return []

        self.market.fetch_history_range.side_effect = fetch
        tick_store, _ticks = self._warmup_fixture()

        async def run_duplicate_requests() -> None:
            self.engine._history_ready = False
            schedule = getattr(self.engine, "schedule_history_warmup", None)
            self.assertTrue(callable(schedule), "history warm-up scheduler is missing")
            schedule(SYMBOL)
            first_task = self.engine._history_tasks[SYMBOL.casefold()]
            await started.wait()
            schedule(SYMBOL)
            self.assertIs(self.engine._history_tasks[SYMBOL.casefold()], first_task)
            release.set()
            await first_task

        with (
            patch("app.smc_auto.ParquetTickStore", return_value=tick_store),
            patch("app.smc_auto.resample_ticks", side_effect=actual_resample_ticks),
        ):
            asyncio.run(run_duplicate_requests())
        self.assertEqual(self.market.fetch_history_range.await_count, 4)

    def test_history_failure_stays_blocked_after_fresh_quote(self) -> None:
        restarted = SMCAutoEngine(
            self.store, self.market, self.settings, self.executor
        )
        history_time = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=2)
        short_frames = {
            "9min": candle_frame([history_time]),
            "20min": candle_frame([history_time]),
            "4h": candle_frame([history_time]),
            "1d": candle_frame([history_time]),
        }

        def resample_short_history(_ticks: pd.DataFrame, timeframe: str) -> pd.DataFrame:
            return short_frames[timeframe]

        with patch(
            "app.smc_auto.ParquetTickStore.load_recent_sync",
            return_value=pd.DataFrame({"time_msc": [int(history_time.timestamp() * 1000)]}),
        ), patch("app.smc_auto.resample_ticks", side_effect=resample_short_history):
            restarted.initialize()
            status = restarted.set_enabled(True)
            self.assertIn("history", status.entry_block_reason or "")
            self.assertIn("requires 14 closed bars", status.entry_block_reason or "")

            restarted.process_tick(quote(BASE_TIME + pd.Timedelta(minutes=20)))

        status = restarted.status()
        self.assertEqual(status.mode, "blocked")
        self.assertIn("history", status.entry_block_reason or "")
        self.assertIn("requires 14 closed bars", status.entry_block_reason or "")
        self.assertEqual(self.executor.opens, [])

    def test_auto_requires_fresh_quote_and_completed_recovery(self) -> None:
        self.executor.recovery_complete = False
        status = self.engine.set_enabled(True)
        self.assertEqual(status.mode, "blocked")
        self.assertIn("recovery", status.entry_block_reason or "")

        self.market.quote_age = None
        self.drive_to_entry_signal()
        self.assertEqual(self.executor.opens, [])
        self.assertEqual(self.engine.status().mode, "blocked")

    def test_paused_off_or_existing_position_blocks_entry(self) -> None:
        self.engine.set_enabled(False)
        self.engine.pause()
        self.assertEqual(self.engine.status().mode, "off")

        self.engine.set_enabled(True)
        self.engine.pause()
        self.process(BASE_TIME + pd.Timedelta(minutes=20))
        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=40))
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=54))
        self.assertEqual(self.executor.opens, [])
        self.assertEqual(self.engine.status().mode, "paused")

        self.engine.resume()
        position = PaperPosition(
            position_id="existing",
            symbol=SYMBOL,
            side="buy",
            volume=D("0.10"),
            entry_price=D("100"),
            stop_loss=D("99"),
            take_profit=D("102"),
            opened_at_msc=int(BASE_TIME.timestamp() * 1000),
            margin_used=D("10"),
        )
        self.store.open_position(position)
        self.assertIn(
            "already open",
            self.engine._entry_gate_reason(quote(BASE_TIME + pd.Timedelta(minutes=60))) or "",
        )

    def test_daily_loss_includes_realized_and_floating_equity(self) -> None:
        position = PaperPosition(
            position_id="closed-today",
            symbol=SYMBOL,
            side="buy",
            volume=D("0.10"),
            entry_price=D("100"),
            stop_loss=D("99"),
            take_profit=D("102"),
            opened_at_msc=int(BASE_TIME.timestamp() * 1000),
            margin_used=D("10"),
        )
        self.store.open_position(position)
        self.store.close_position(
            position.position_id,
            PaperTrade(
                position=position,
                exit_price=D("99"),
                closed_at_msc=int((BASE_TIME + pd.Timedelta(minutes=10)).timestamp() * 1000),
                reason="stop_loss",
                realized_pnl=D("-100"),
            ),
        )
        self.executor.equity = D("9800")
        self.engine.set_enabled(True)
        self.process(BASE_TIME + pd.Timedelta(minutes=20))

        status = self.engine.status()
        self.assertEqual(status.day_pnl, D("-200"))
        self.assertEqual(status.daily_loss_limit, D("200"))
        self.assertEqual(status.entry_block_reason, "Daily loss limit reached.")

    def test_daily_loss_trips_at_exact_two_percent_boundary(self) -> None:
        self.executor.equity = D("9800")
        self.engine.set_enabled(True)
        self.process(BASE_TIME + pd.Timedelta(minutes=20))
        status = self.engine.status()

        self.assertEqual(status.mode, "blocked")
        self.assertEqual(status.entry_block_reason, "Daily loss limit reached.")

    def test_midday_restart_reconstructs_hcm_day_baseline(self) -> None:
        today = datetime.now(timezone.utc).astimezone(ZoneInfo("Asia/Ho_Chi_Minh")).date()
        self.store.save_auto_state(
            PaperAutoState(
                enabled=True,
                setup_json=None,
                baseline_date=(today - timedelta(days=1)).isoformat(),
                baseline_equity=D("9000"),
            )
        )
        restarted = SMCAutoEngine(self.store, self.market, self.settings, self.executor)

        restarted.initialize()

        state = self.store.get_auto_state()
        self.assertEqual(state.baseline_date, today.isoformat())
        self.assertEqual(state.baseline_equity, BASELINE)
        self.assertTrue(self.executor.equity_times)

    def test_missing_midnight_history_fails_closed(self) -> None:
        now = datetime.now(timezone.utc).astimezone(ZoneInfo("Asia/Ho_Chi_Minh"))
        midnight = datetime.combine(now.date(), datetime.min.time(), tzinfo=now.tzinfo)
        position = PaperPosition(
            position_id="active-at-midnight",
            symbol=SYMBOL,
            side="buy",
            volume=D("0.10"),
            entry_price=D("100"),
            stop_loss=D("99"),
            take_profit=D("102"),
            opened_at_msc=int((midnight - timedelta(hours=2)).timestamp() * 1000),
            margin_used=D("10"),
        )
        self.store.open_position(position)
        self.store.save_auto_state(
            PaperAutoState(
                enabled=True,
                setup_json=None,
                baseline_date=(now.date() - timedelta(days=1)).isoformat(),
                baseline_equity=BASELINE,
            )
        )
        restarted = SMCAutoEngine(self.store, self.market, self.settings, self.executor)

        restarted.initialize()

        self.assertIn("No saved quote", restarted.status().entry_block_reason or "")
        self.assertEqual(restarted.status().mode, "blocked")


if __name__ == "__main__":
    unittest.main()

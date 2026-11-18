from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import sqlite3
import unittest
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4
from zoneinfo import ZoneInfo

import pandas as pd

from app.config import Settings
from app.indicators import resample_ticks as actual_resample_ticks
from app.models import LiquidityPool
from app.paper_store import PaperAutoState, PaperScalpCycle, PaperStore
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
        self.store: PaperStore | None = None
        self.quote = quote(BASE_TIME)
        self.no_risk_remaining = False

    def current_equity(self) -> Decimal:
        return self.equity

    def equity_at(self, timestamp_msc: int) -> Decimal:
        self.equity_times.append(timestamp_msc)
        if self.midnight_equity is None:
            raise RuntimeError("Historical equity is unavailable")
        return self.midnight_equity

    def open_scalp_cycle_with_risk(
        self, symbol: str, side: str, stop_loss: Decimal, frozen_atr: Decimal
    ) -> tuple[PaperScalpCycle, PaperPosition]:
        if self.store is None:
            raise RuntimeError("test paper store is not attached")
        entry = self.quote.ask if side == "buy" else self.quote.bid
        distance = max(frozen_atr * D("0.5"), (self.quote.ask - self.quote.bid) * D("2"))
        target = entry + distance if side == "buy" else entry - distance
        position = PaperPosition(
            position_id=f"scalp-{uuid4().hex}",
            symbol=symbol,
            side=side,  # type: ignore[arg-type]
            volume=D("0.10"),
            entry_price=entry,
            stop_loss=stop_loss,
            take_profit=target,
            opened_at_msc=self.quote.time_msc,
            margin_used=D("10"),
        )
        cycle = PaperScalpCycle(
            cycle_id=f"cycle-{uuid4().hex}",
            symbol=symbol,
            side=side,  # type: ignore[arg-type]
            stop_loss=stop_loss,
            frozen_atr=frozen_atr,
            initial_equity=self.equity,
            risk_budget=self.equity * D("0.02"),
            take_profit=target,
            fill_count=1,
            opened_at_msc=self.quote.time_msc,
            status="active",
        )
        self.store.open_scalp_cycle(cycle, position, self.quote.cursor or "fake-cursor")
        return cycle, position

    def scalp_cycle_take_profit(
        self, cycle_id: str, average_entry: Decimal
    ) -> Decimal:
        if self.store is None:
            raise RuntimeError("test paper store is not attached")
        cycle = self.store.get_active_scalp_cycle()
        assert cycle is not None and cycle.cycle_id == cycle_id
        distance = max(cycle.frozen_atr * D("0.5"), (self.quote.ask - self.quote.bid) * D("2"))
        return average_entry + distance if cycle.side == "buy" else average_entry - distance

    def add_scalp_cycle_position_with_risk(
        self, cycle_id: str
    ) -> PaperPosition:
        if self.no_risk_remaining:
            raise RuntimeError("No cycle risk budget remains for another fill.")
        if self.store is None:
            raise RuntimeError("test paper store is not attached")
        cycle = self.store.get_active_scalp_cycle()
        assert cycle is not None and cycle.cycle_id == cycle_id
        positions = self.store.get_scalp_cycle_positions(cycle_id)
        entry = self.quote.ask if cycle.side == "buy" else self.quote.bid
        previous_average = sum(
            (item.entry_price * item.volume for item in positions), D("0")
        ) / sum((item.volume for item in positions), D("0"))
        if (cycle.side == "buy" and entry >= previous_average) or (
            cycle.side == "sell" and entry <= previous_average
        ):
            raise RuntimeError("DCA requires price adverse to the cycle weighted-average entry.")
        volume = D("0.10")
        average = (
            sum((item.entry_price * item.volume for item in positions), D("0"))
            + entry * volume
        ) / (sum((item.volume for item in positions), D("0")) + volume)
        distance = max(cycle.frozen_atr * D("0.5"), (self.quote.ask - self.quote.bid) * D("2"))
        take_profit = average + distance if cycle.side == "buy" else average - distance
        position = PaperPosition(
            position_id=f"scalp-{uuid4().hex}",
            symbol=cycle.symbol,
            side=cycle.side,
            volume=volume,
            entry_price=entry,
            stop_loss=cycle.stop_loss,
            take_profit=take_profit,
            opened_at_msc=self.quote.time_msc,
            margin_used=D("10"),
        )
        self.store.add_scalp_cycle_position(
            cycle_id, position, self.quote.cursor or "fake-cursor", take_profit=take_profit
        )
        return position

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
            ohlcv_dir=f"data/.test-smc-auto-ohlcv-{uuid4().hex}",
            snapshot_days=90,
        )
        self.store = PaperStore(self.db_path)
        self.store.initialize()
        self.market = FakeMarketData(self.settings)
        self.executor = FakeExecutor()
        self.executor.store = self.store
        self.engine = SMCAutoEngine(
            self.store, self.market, self.settings, self.executor
        )
        self.engine.initialize()
        # These state-machine tests inject deterministic closed-bar frames below.
        self.engine._history_ready = True
        self.engine._last_closed_at.clear()
        self.engine._frames.clear()
        self.frames: dict[str, pd.DataFrame] = {
            "3min": candle_frame([BASE_TIME - pd.Timedelta(minutes=3)]),
            "9min": candle_frame([BASE_TIME]),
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
            "9m": [
                LiquidityPool(
                    lower=109.0,
                    upper=110.0,
                    kind="pivot",
                    bias="sell",
                    label="nearest-9m",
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
        ohlcv_dir = Path(self.settings.ohlcv_dir)
        if ohlcv_dir.exists():
            for path in sorted(ohlcv_dir.rglob("*"), reverse=True):
                if path.is_file():
                    path.unlink()
                elif path.is_dir():
                    path.rmdir()
            ohlcv_dir.rmdir()

    def _resample(self, ticks: pd.DataFrame, timeframe: str) -> pd.DataFrame:
        if timeframe not in self.frames:
            if timeframe == "1h" and "4h" in self.frames:
                frame = self.frames["4h"].copy()
            else:
                return pd.DataFrame()
        else:
            frame = self.frames[timeframe].copy()
        if timeframe == "3min":
            interval = pd.Timedelta(minutes=3)
        elif timeframe == "9min":
            interval = pd.Timedelta(minutes=9)
        elif timeframe == "1h":
            interval = pd.Timedelta(hours=1)
        elif timeframe == "4h":
            interval = pd.Timedelta(hours=4)
        else:
            return frame
        missing = max(0, 20 - len(frame))
        if not missing:
            return frame
        first = pd.Timestamp(frame.iloc[0]["datetime"])
        padding_offsets = (
            range(missing + 2, 2, -1)
            if timeframe == "9min"
            else range(missing, 0, -1)
        )
        starts = [first - interval * offset for offset in padding_offsets]
        padding = candle_frame(
            starts,
            opens=[100.5] * missing,
            highs=[100.9] * missing if timeframe == "9min" else [101.0] * missing,
            lows=[100.1] * missing if timeframe == "9min" else [99.0] * missing,
            closes=[100.5] * missing,
        )
        return pd.concat([padding, frame], ignore_index=True)

    def _build_pools(self, frame: pd.DataFrame, zones: list, *, timeframe: str):
        return self.target_pools.get(timeframe, []), None

    def enable(self) -> None:
        self.engine.set_enabled(True)

    def process(self, at: pd.Timestamp) -> None:
        self.engine.process_tick(quote(at))

    def add_retest_bar(self) -> None:
        retest_at = BASE_TIME + pd.Timedelta(minutes=9)
        self.frames["9min"] = candle_frame(
            [BASE_TIME, retest_at],
            lows=[100.5, 99.5],
            highs=[101.0, 100.8],
            closes=[100.7, 100.2],
        )

    def add_mss_bar(self, *, displaced: bool) -> None:
        mss_at = BASE_TIME + pd.Timedelta(minutes=21 if displaced else 18)
        starts = [
            mss_at - pd.Timedelta(minutes=3 * (13 - index))
            for index in range(14)
        ]
        self.frames["3min"] = candle_frame(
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
        self.process(BASE_TIME + pd.Timedelta(minutes=9))

    def drive_to_entry_signal(self) -> None:
        self.setup_candidate()
        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=18))
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=24))


class SetupStateMachineTests(SMCAutoTestCase):
    def test_setup_waits_for_retest_then_3m_mss_displacement_before_entry(self) -> None:
        self.setup_candidate()
        self.assertEqual(self.executor.opens, [])
        self.assertEqual(self.engine.status().setup_stage, "candidate")

        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=18))
        self.assertEqual(self.executor.opens, [])
        self.assertEqual(self.engine.status().setup_stage, "retest")

        self.add_mss_bar(displaced=False)
        self.process(BASE_TIME + pd.Timedelta(minutes=21))
        self.assertEqual(self.executor.opens, [])

        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=24))
        self.assertEqual(len(self.executor.opens), 1)

    def test_confirmation_must_close_after_9m_retest_candle_closes(self) -> None:
        self.setup_candidate()
        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=18))

        pre_starts = [
            BASE_TIME + pd.Timedelta(minutes=6 - 3 * (13 - index))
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
            quote(BASE_TIME + pd.Timedelta(minutes=18)),
            pre_confirmation,
            self.frames["9min"],
            self.frames["4h"],
        )
        self.assertIsNone(self.engine._ready_to_open)
        self.assertEqual(self.executor.opens, [])
        self.assertEqual(self.engine.status().setup_stage, "retest")

        post_starts = [
            BASE_TIME + pd.Timedelta(minutes=9 - 3 * (13 - index))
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
            quote(BASE_TIME + pd.Timedelta(minutes=21)),
            post_confirmation,
            self.frames["9min"],
            self.frames["4h"],
        )
        self.assertIsNotNone(self.engine._ready_to_open)

    def test_stop_uses_exactly_point_two_of_3m_atr14(self) -> None:
        frame3 = candle_frame(
            [BASE_TIME + pd.Timedelta(minutes=3 * index) for index in range(14)],
            highs=[104.0] * 14,
            lows=[100.0] * 14,
            closes=[102.0] * 14,
        )

        stop = self.engine._stop_price(self.zone, frame3)

        self.assertEqual(stop, D("98.2"))

    def test_stop_does_not_fall_back_when_3m_atr_is_unavailable(self) -> None:
        with self.assertRaisesRegex(ValueError, r"(3m|3min) ATR\(14\)"):
            self.engine._stop_price(self.zone, pd.DataFrame())

    def test_zone_invalidation_or_h4_bias_change_clears_setup(self) -> None:
        self.setup_candidate()
        self.frames["9min"] = candle_frame(
            [BASE_TIME, BASE_TIME + pd.Timedelta(minutes=9)],
            lows=[99.5, 97.0],
            highs=[101.0, 100.0],
            closes=[100.2, 98.0],
        )
        self.process(BASE_TIME + pd.Timedelta(minutes=18))
        self.assertEqual(self.engine.status().setup_stage, "idle")

        self.frames["9min"] = candle_frame(
            [BASE_TIME + pd.Timedelta(minutes=18)],
            lows=[99.5],
            highs=[101.0],
            closes=[100.2],
        )
        self.process(BASE_TIME + pd.Timedelta(minutes=27))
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

    def test_setup_uses_only_closed_9m_bars(self) -> None:
        self.enable()
        self.process(BASE_TIME + pd.Timedelta(minutes=8))

        self.assertEqual(self.engine.status().setup_stage, "idle")
        self.process(BASE_TIME + pd.Timedelta(minutes=9))
        self.assertEqual(self.engine.status().setup_stage, "candidate")

        self.frames["9min"] = candle_frame(
            [BASE_TIME, BASE_TIME + pd.Timedelta(minutes=9)],
            lows=[100.5, 97.0],
            highs=[101.0, 100.0],
            closes=[100.7, 98.0],
        )
        self.process(BASE_TIME + pd.Timedelta(minutes=17))
        self.assertEqual(self.engine.status().setup_stage, "candidate")
        self.process(BASE_TIME + pd.Timedelta(minutes=18))
        self.assertEqual(self.engine.status().setup_stage, "idle")

    def test_setup_is_used_once(self) -> None:
        self.setup_candidate()
        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=18))
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=24))
        self.process(BASE_TIME + pd.Timedelta(minutes=33))
        self.assertEqual(len(self.executor.opens), 1)

    def test_symbol_change_clears_old_pending_setup(self) -> None:
        self.setup_candidate()
        self.executor.selected_symbol = "EURUSD"
        self.engine.on_symbol_changed("EURUSD")
        self.assertEqual(self.engine.status().setup_stage, "idle")
        self.add_retest_bar()
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=24))
        self.assertEqual(self.executor.opens, [])

    def test_d1_opposite_does_not_override_h4(self) -> None:
        self.setup_candidate()
        self.assertEqual(self.engine.status().bias, "buy")

    def test_target_prefers_nearest_9m_pool_then_falls_back_to_h4(self) -> None:
        self.setup_candidate()
        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=18))
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=24))
        self.assertTrue(
            self.executor.opens,
            "expected an entry using the available 9m liquidity target",
        )
        self.assertEqual(self.executor.opens[0][3], D("109.0"))

        self.executor.positions.clear()
        self.executor.opens.clear()
        self.engine.on_symbol_changed(SYMBOL)
        self.engine._history_ready = True
        self.target_pools["9m"] = []
        self.setup_candidate()
        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=18))
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=24))
        self.assertEqual(self.executor.opens[-1][3], D("119.0"))

    def test_rr_below_two_falls_back_to_one_to_one_target(self) -> None:
        self.target_pools["9m"] = [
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
        self.process(BASE_TIME + pd.Timedelta(minutes=18))
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=24))
        self.assertEqual(len(self.executor.opens), 1)
        _symbol, _side, stop, target = self.executor.opens[0]
        entry = D("100.6")
        self.assertEqual(target - entry, entry - stop)

    def test_select_target_skips_pool_below_two_rr_when_qualifying_pool_exists(self) -> None:
        self.target_pools["9m"] = [
            LiquidityPool(
                lower=102.0,
                upper=102.1,
                kind="pivot",
                bias="sell",
                label="too-close-9m",
                distance_abs=1.5,
            ),
            LiquidityPool(
                lower=112.0,
                upper=112.5,
                kind="pivot",
                bias="sell",
                label="qualifying-9m",
                distance_abs=11.5,
            ),
        ]
        self.setup_candidate()
        self.add_retest_bar()
        self.process(BASE_TIME + pd.Timedelta(minutes=18))
        self.add_mss_bar(displaced=True)
        self.process(BASE_TIME + pd.Timedelta(minutes=24))
        self.assertEqual(len(self.executor.opens), 1)
        self.assertEqual(self.executor.opens[0][3], D("112.0"))

    def test_smc_mode_uses_confirmed_9m_structure_when_macro_bias_is_none(self) -> None:
        with (
            patch("app.smc_auto.determine_h1_bias", return_value=None),
            patch("app.smc_auto.determine_h4_bias", return_value=None),
            patch("app.smc_auto.determine_structure_bias", return_value="buy"),
        ):
            self.setup_candidate()
            self.assertEqual(self.engine.status().bias, "buy")
            self.assertEqual(self.engine.status().local_bias, "buy")
            self.assertEqual(self.engine.status().setup_stage, "candidate")

    def test_smc_mode_locks_primary_bias_to_macro_even_when_setup_opposes(self) -> None:
        with (
            patch("app.smc_auto.determine_h1_bias", return_value="sell"),
            patch("app.smc_auto.determine_h4_bias", return_value="sell"),
            patch("app.smc_auto.determine_structure_bias", return_value="buy"),
        ):
            self.setup_candidate()
            self.assertEqual(self.engine.status().bias, "sell")
            self.assertEqual(self.engine.status().local_bias, "buy")
            self.assertEqual(self.engine.status().advisory_h1_bias, "sell")

    def test_displacement_mult_config_and_persistence(self) -> None:
        self.assertEqual(self.engine.status().displacement_mult, 0.5)
        self.engine.set_custom_timeframes(
            trigger_tf="1min",
            setup_tf="5min",
            macro_tf="30min",
            displacement_mult=0.75,
        )
        self.assertEqual(self.engine.status().displacement_mult, 0.75)
        saved = self.store.get_auto_state()
        self.assertEqual(saved.displacement_mult, 0.75)

    def test_candidate_setup_updates_to_newer_eligible_9m_zone(self) -> None:
        self.setup_candidate()
        self.assertEqual(self.engine._setup.zone.formed_at, self.zone.formed_at)
        newer_zone = SMCZone(
            lower=100.0,
            upper=100.4,
            side="buy",
            kind="fvg",
            formed_at=BASE_TIME,
        )
        next_9m = BASE_TIME + pd.Timedelta(minutes=9)
        self.frames["9min"] = candle_frame(
            [BASE_TIME, next_9m],
            lows=[100.5, 100.6],
            highs=[101.0, 101.2],
            closes=[100.7, 100.9],
        )
        with patch("app.smc_auto.find_fvgs", return_value=[self.zone, newer_zone]):
            self.process(BASE_TIME + pd.Timedelta(minutes=18))

        self.assertEqual(self.engine.status().setup_stage, "candidate")
        self.assertEqual(self.engine._setup.zone.formed_at, newer_zone.formed_at)
        self.assertEqual((self.engine._setup.zone.lower, self.engine._setup.zone.upper), (100.0, 100.4))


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
            "3min": candle_frame([history_time]),
            "9min": candle_frame([history_time]),
            "4h": candle_frame([history_time]),
            "1d": candle_frame([history_time]),
        }

        def resample_short_history(_ticks: pd.DataFrame, timeframe: str) -> pd.DataFrame:
            return short_frames.get(timeframe, pd.DataFrame())

        with patch(
            "app.smc_auto.ParquetTickStore.load_recent_sync",
            return_value=pd.DataFrame({"time_msc": [int(history_time.timestamp() * 1000)]}),
        ), patch("app.smc_auto.resample_ticks", side_effect=resample_short_history):
            restarted.initialize()
            status = restarted.set_enabled(True)
            self.assertIn("history", status.entry_block_reason or "")
            self.assertIn("3min requires 14 closed bars", status.entry_block_reason or "")
            self.assertIn("9min requires 5 closed bars", status.entry_block_reason or "")
            self.assertIn("4h requires 9 closed bars", status.entry_block_reason or "")

            restarted.process_tick(quote(BASE_TIME + pd.Timedelta(minutes=20)))

        status = restarted.status()
        self.assertEqual(status.mode, "blocked")
        self.assertIn("history", status.entry_block_reason or "")
        self.assertIn("3min requires 14 closed bars", status.entry_block_reason or "")
        self.assertEqual(self.executor.opens, [])

    def test_warmup_accepts_14_3m_5_9m_and_9_h4_bars(self) -> None:
        self.engine._frames = {
            "3min": candle_frame(
                [BASE_TIME + pd.Timedelta(minutes=3 * index) for index in range(14)]
            ),
            "9min": candle_frame(
                [BASE_TIME + pd.Timedelta(minutes=9 * index) for index in range(5)]
            ),
            "4h": candle_frame(
                [BASE_TIME + pd.Timedelta(hours=4 * index) for index in range(9)]
            ),
        }

        try:
            self.engine._verify_warmup_history()
        except RuntimeError as exc:
            self.fail(f"the required timeframe history should be sufficient: {exc}")

        self.assertTrue(self.engine._history_ready)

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

    def test_set_bypass_daily_loss_unblocks_engine(self) -> None:
        self.market.connected = True
        self.market.quote_age = 0.0
        self.executor.equity = Decimal("450")
        self.engine._history_ready = True
        self.engine._last_quote = quote(BASE_TIME)
        self.engine._baseline_equity = Decimal("500")
        self.engine.set_enabled(True)

        # Before bypass: should be blocked by daily loss
        st = self.engine.status()
        self.assertEqual(st.mode, "blocked")
        self.assertIn("Daily loss", st.entry_block_reason or "")

        # Enable bypass
        new_st = self.engine.set_bypass_daily_loss(True, reset_capital=True)
        self.assertTrue(new_st.bypass_daily_loss)
        self.assertEqual(new_st.mode, "running")
        self.assertIsNone(new_st.entry_block_reason)

        # Store should have saved bypass_daily_loss
        saved_state = self.store.get_auto_state()
        self.assertTrue(saved_state.bypass_daily_loss)


class StrategyModeTests(SMCAutoTestCase):
    def test_strategy_mode_defaults_to_smc_and_persists_without_enabling_auto(self) -> None:
        initial = self.engine.status()
        self.assertEqual(initial.strategy_mode, "smc")
        self.assertEqual(initial.mode, "off")

        selected = self.engine.set_strategy_mode("scalp_9m_3m")

        self.assertEqual(selected.strategy_mode, "scalp_9m_3m")
        self.assertEqual(selected.mode, "off")
        self.assertFalse(self.store.get_auto_state().enabled)
        restarted = SMCAutoEngine(self.store, self.market, self.settings, self.executor)
        restarted.initialize()
        self.assertEqual(restarted.status().strategy_mode, "scalp_9m_3m")
        self.assertEqual(restarted.status().mode, "off")

    def test_fills_per_hour_is_scoped_to_selected_strategy_and_includes_dca(self) -> None:
        now_msc = int(pd.Timestamp.now(tz="UTC").timestamp() * 1000)
        self.engine._last_quote = quote(pd.to_datetime(now_msc, unit="ms", utc=True))
        smc_position = PaperPosition(
            position_id="recent-smc-fill-rate",
            symbol=SYMBOL,
            side="buy",
            volume=D("0.10"),
            entry_price=D("100"),
            stop_loss=D("99"),
            take_profit=D("101"),
            opened_at_msc=now_msc - 1000,
            margin_used=D("10"),
        )
        self.store.open_position(smc_position, origin="auto_smc")
        self.store.close_position(
            smc_position.position_id,
            PaperTrade(
                position=smc_position,
                exit_price=D("100.5"),
                closed_at_msc=now_msc,
                reason="take_profit",
                realized_pnl=D("5"),
            ),
        )

        self.assertEqual(self.engine.status().fills_per_hour, 1)
        self.engine.set_strategy_mode("scalp_9m_3m")
        self.executor.quote = Quote(
            symbol=SYMBOL,
            time_msc=now_msc,
            bid=D("100.60"),
            ask=D("100.70"),
            cursor="recent-scalp-rate",
        )
        cycle, first = self.executor.open_scalp_cycle_with_risk(
            SYMBOL, "buy", D("99"), D("1")
        )
        self.executor.quote = Quote(
            symbol=SYMBOL,
            time_msc=now_msc + 1000,
            bid=D("100.40"),
            ask=D("100.50"),
            cursor="recent-scalp-dca-rate",
        )
        second = self.executor.add_scalp_cycle_position_with_risk(cycle.cycle_id)
        self.assertEqual(
            [position.position_id for position in self.store.get_scalp_cycle_positions(cycle.cycle_id)],
            [first.position_id, second.position_id],
        )
        self.assertEqual(self.engine.status().fills_per_hour, 2)

    def test_active_scalp_cycle_rejects_strategy_mode_change(self) -> None:
        position = PaperPosition(
            position_id="active-scalp-mode-guard",
            symbol=SYMBOL,
            side="buy",
            volume=D("0.10"),
            entry_price=D("100"),
            stop_loss=D("99"),
            take_profit=D("100.5"),
            opened_at_msc=int(BASE_TIME.timestamp() * 1000),
            margin_used=D("10"),
        )
        cycle = PaperScalpCycle(
            cycle_id="active-scalp-mode-guard",
            symbol=SYMBOL,
            side="buy",
            stop_loss=D("99"),
            frozen_atr=D("1"),
            initial_equity=BASELINE,
            risk_budget=D("200"),
            take_profit=D("100.5"),
            fill_count=1,
            opened_at_msc=int(BASE_TIME.timestamp() * 1000),
            status="active",
        )
        self.engine.set_strategy_mode("scalp_9m_3m")
        self.store.open_scalp_cycle(cycle, position, "mode-guard-cursor")

        with self.assertRaisesRegex(ValueError, "active scalp cycle"):
            self.engine.set_strategy_mode("smc")

        self.assertEqual(self.engine.status().strategy_mode, "scalp_9m_3m")



class DecisionTelemetryTests(SMCAutoTestCase):
    def test_quality_readiness_blocks_strategy_in_both_modes_with_closed_bar_context(self) -> None:
        for strategy_mode in ("smc", "scalp_9m_3m"):
            with self.subTest(strategy_mode=strategy_mode):
                previous_decisions = self.engine.status().funnel_counts["closed_bar_decisions"]
                self.engine.set_strategy_mode(strategy_mode)
                self.engine._frames = {
                    "3min": candle_frame([BASE_TIME - pd.Timedelta(minutes=3)]),
                    "9min": candle_frame([BASE_TIME]),
                    "4h": candle_frame(
                        [BASE_TIME - pd.Timedelta(hours=8), BASE_TIME - pd.Timedelta(hours=4)]
                    ),
                    "1d": candle_frame([BASE_TIME - pd.Timedelta(days=1)]),
                }
                self.engine._last_closed_at.clear()
                with (
                    patch("app.smc_auto.determine_h4_bias") as h4_bias,
                    patch("app.smc_auto.determine_structure_bias") as local_bias,
                ):
                    self.engine._process_closed_frames(
                        quote(BASE_TIME + pd.Timedelta(minutes=10))
                    )
                    h4_bias.assert_not_called()
                    local_bias.assert_not_called()

                status = self.engine.status()
                self.assertEqual(status.latest_gate["gate"], "data_quality")
                self.assertEqual(
                    status.latest_gate["timestamp"],
                    (BASE_TIME - pd.Timedelta(minutes=3)).isoformat(),
                )
                self.assertIn("clean bars", status.latest_gate["reason"])
                self.assertEqual(status.diagnostics[-1]["event"], "decision_transition")
                diagnostic_count = len(status.diagnostics)
                self.assertEqual(
                    status.funnel_counts["closed_bar_decisions"], previous_decisions + 1
                )
                self.engine._process_closed_frames(
                    quote(BASE_TIME + pd.Timedelta(minutes=11))
                )
                self.assertEqual(len(self.engine.status().diagnostics), diagnostic_count)
                self.assertEqual(
                    self.engine.status().funnel_counts["closed_bar_decisions"],
                    previous_decisions + 1,
                )


    def test_latest_discontinuity_is_the_first_gate_and_skips_strategy_calculations(self) -> None:
        starts3 = [BASE_TIME - pd.Timedelta(minutes=3 * offset) for offset in range(20, -1, -1)]
        frame3 = candle_frame(starts3)
        frame3.loc[frame3.index[-1], ["open", "high", "low", "close"]] = [100.0, 150.0, 99.0, 100.0]
        self.engine._frames = {
            "3min": frame3,
            "9min": candle_frame(
                [BASE_TIME - pd.Timedelta(minutes=9 * offset) for offset in range(20, 0, -1)]
            ),
            "4h": candle_frame(
                [BASE_TIME - pd.Timedelta(hours=4 * offset) for offset in range(20, 0, -1)]
            ),
            "1d": candle_frame([BASE_TIME - pd.Timedelta(days=1)]),
        }
        self.engine._last_closed_at.clear()

        with patch("app.smc_auto.determine_h4_bias") as h4_bias:
            self.engine._process_closed_frames(quote(BASE_TIME + pd.Timedelta(minutes=4)))
            h4_bias.assert_not_called()

        status = self.engine.status()
        self.assertEqual(status.latest_gate["gate"], "outlier")
        self.assertIn("discontinuity", status.latest_gate["reason"])
        self.assertTrue(
            any(
                item["event"] == "decision_transition"
                and item["measurements"].get("gate") == "outlier"
                for item in status.diagnostics
            )
        )



class ScalpModeEngineTests(SMCAutoTestCase):

    def test_scalp_closed_bar_pipeline_opens_on_clean_9m_local_bias_with_opposing_h4(self) -> None:
        self.engine.set_strategy_mode("scalp_9m_3m")
        self.enable()
        base = BASE_TIME

        def bars(interval: pd.Timedelta, last: pd.Timestamp, *, retest: bool = False) -> pd.DataFrame:
            starts = [last - interval * offset for offset in range(19, -1, -1)]
            frame = candle_frame(
                starts,
                opens=[100.5] * 20,
                highs=[100.9] * 20,
                lows=[100.1] * 20,
                closes=[100.5] * 20,
            )
            if retest:
                frame.loc[frame.index[-1], ["low", "high", "close"]] = [99.5, 100.8, 100.2]
            return frame

        self.engine._frames = {
            "3min": bars(pd.Timedelta(minutes=3), base - pd.Timedelta(minutes=3)),
            "9min": bars(pd.Timedelta(minutes=9), base - pd.Timedelta(minutes=9)),
            "4h": bars(pd.Timedelta(hours=4), base - pd.Timedelta(hours=4)),
            "1d": candle_frame([base - pd.Timedelta(days=1)]),
        }
        with (
            patch("app.smc_auto.determine_structure_bias", return_value="buy"),
            patch("app.smc_auto.determine_h4_bias", return_value="sell"),
            patch("app.smc_auto.has_mss_displacement", return_value=True),
        ):
            self.engine._process_closed_frames(quote(base))
            self.assertEqual(self.engine.status().setup_stage, "candidate")
            self.assertEqual(self.engine.status().advisory_h4_bias, "sell")
            self.engine._frames["3min"] = bars(
                pd.Timedelta(minutes=3), base + pd.Timedelta(minutes=18)
            )
            self.engine._frames["9min"] = bars(
                pd.Timedelta(minutes=9), base + pd.Timedelta(minutes=9), retest=True
            )
            self.executor.quote = quote(base + pd.Timedelta(minutes=21))
            self.engine._process_closed_frames(self.executor.quote)

        self.engine._try_entry(self.executor.quote)

        cycle = self.store.get_active_scalp_cycle()
        self.assertIsNotNone(cycle)
        self.assertEqual(cycle.side, "buy")
        self.assertEqual(self.store.get_scalp_cycle_positions(cycle.cycle_id)[0].take_profit, cycle.take_profit)
        self.assertEqual(self.engine.status().local_bias, "buy")
        self.assertEqual(self.engine.status().advisory_h4_bias, "sell")

    def test_scalp_setup_uses_local_9m_bias_even_when_h4_is_opposite(self) -> None:
        self.engine.set_strategy_mode("scalp_9m_3m")
        self.enable()
        self.engine._advisory_h4_bias = "sell"
        local_bias = patch("app.smc_auto.determine_structure_bias", return_value="buy")
        local_bias.start()
        self.addCleanup(local_bias.stop)
        frame9 = candle_frame([BASE_TIME])

        self.engine._advance_scalp_setup(frame9)
        self.assertEqual(self.engine._local_bias, "buy")
        self.assertEqual(self.engine.status().advisory_h4_bias, "sell")
        self.assertEqual(self.engine.status().setup_stage, "candidate")

        retest = candle_frame(
            [BASE_TIME, BASE_TIME + pd.Timedelta(minutes=9)],
            lows=[100.5, 99.5],
            highs=[101.0, 100.8],
            closes=[100.7, 100.2],
        )
        self.engine._advance_scalp_setup(retest)
        confirmation_starts = [
            BASE_TIME + pd.Timedelta(minutes=3 * (index - 12))
            for index in range(20)
        ]
        confirmation = candle_frame(confirmation_starts)
        with patch("app.smc_auto.has_mss_displacement", return_value=True):
            self.engine._try_scalp_decision(
                quote(BASE_TIME + pd.Timedelta(minutes=24)),
                confirmation,
                retest,
                confirmation_starts[-1],
            )
        self.assertIsNotNone(self.engine._ready_scalp_action)

        self.executor.quote = quote(pd.Timestamp.now(tz="UTC"))
        self.engine._try_scalp_entry(self.executor.quote)

        cycle = self.store.get_active_scalp_cycle()
        self.assertIsNotNone(cycle)
        self.assertEqual(cycle.side, "buy")
        self.assertEqual(self.engine.status().fills_per_hour, 1)
        self.assertEqual(self.engine.status().cycles_per_hour, 1)
        self.assertEqual(self.engine.status().cycle_snapshot["planned_loss_to_stop"], None)

    def test_dca_recomputes_weighted_average_tp_with_frozen_atr(self) -> None:
        self.engine.set_strategy_mode("scalp_9m_3m")
        self.enable()
        cycle, first = self.executor.open_scalp_cycle_with_risk(
            SYMBOL, "buy", D("99"), D("2")
        )
        self.executor.quote = Quote(
            symbol=SYMBOL,
            time_msc=int((BASE_TIME + pd.Timedelta(minutes=30)).timestamp() * 1000),
            bid=D("100.30"),
            ask=D("100.40"),
            cursor="dca-quote",
        )
        self.enable()
        self.engine._ready_scalp_action = ("buy", D("98"), D("5"))

        self.engine._try_scalp_entry(self.executor.quote)

        positions = self.store.get_scalp_cycle_positions(cycle.cycle_id)
        self.assertEqual(len(positions), 2)
        expected_average = (
            first.entry_price * first.volume + positions[1].entry_price * positions[1].volume
        ) / (first.volume + positions[1].volume)
        expected_distance = max(cycle.frozen_atr * D("0.5"), D("0.20"))
        self.assertEqual(positions[1].take_profit, expected_average + expected_distance)
        self.assertEqual(positions[0].take_profit, positions[1].take_profit)
        self.assertEqual(positions[0].stop_loss, positions[1].stop_loss)
        self.assertEqual(self.store.get_active_scalp_cycle().frozen_atr, D("2"))

    def test_dca_stops_when_cycle_risk_is_exhausted(self) -> None:
        self.engine.set_strategy_mode("scalp_9m_3m")
        self.enable()
        cycle, _first = self.executor.open_scalp_cycle_with_risk(
            SYMBOL, "buy", D("99"), D("1")
        )
        self.executor.no_risk_remaining = True
        self.engine._ready_scalp_action = ("buy", D("98"), D("1"))

        self.engine._try_scalp_entry(quote(BASE_TIME + pd.Timedelta(minutes=30)))

        self.assertEqual(len(self.store.get_scalp_cycle_positions(cycle.cycle_id)), 1)
        self.assertEqual(self.engine.status().latest_gate["gate"], "risk_budget")
        self.assertIn("risk", self.engine.status().latest_gate["reason"].casefold())


    def test_existing_auto_state_schema_migrates_mode_without_changing_saved_fields(self) -> None:
        connection = sqlite3.connect(self.db_path)
        try:
            connection.execute("DROP TABLE paper_auto_state")
            connection.execute(
                """CREATE TABLE paper_auto_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
                    setup_json TEXT,
                    baseline_date TEXT,
                    baseline_equity TEXT
                )"""
            )
            connection.execute(
                "INSERT INTO paper_auto_state VALUES (1, 0, ?, ?, ?)",
                ('{"saved":"setup"}', "2026-11-02", "12345.67"),
            )
            connection.commit()
        finally:
            connection.close()

        self.store.initialize()
        migrated = self.store.get_auto_state()

        self.assertFalse(migrated.enabled)
        self.assertEqual(migrated.setup_json, '{"saved":"setup"}')
        self.assertEqual(migrated.baseline_date, "2026-11-02")
        self.assertEqual(migrated.baseline_equity, D("12345.67"))
        self.assertEqual(migrated.strategy_mode, "smc")

    def test_restarting_open_cycle_restores_mode_without_turning_auto_on(self) -> None:
        self.engine.set_strategy_mode("scalp_9m_3m")
        self.enable()
        self.engine.set_enabled(False)
        cycle, _position = self.executor.open_scalp_cycle_with_risk(
            SYMBOL, "buy", D("99"), D("1.5")
        )

        restarted = SMCAutoEngine(self.store, self.market, self.settings, self.executor)
        restarted.initialize()
        status = restarted.status()

        self.assertEqual(status.strategy_mode, "scalp_9m_3m")
        self.assertEqual(status.mode, "off")
        self.assertEqual(status.cycle_snapshot["cycle_id"], cycle.cycle_id)
        self.assertEqual(status.cycle_snapshot["fill_count"], 1)
        self.assertEqual(status.cycle_snapshot["stop_loss"], "99")
        self.assertEqual(status.cycle_snapshot["frozen_atr"], "1.5")
        self.assertFalse(self.store.get_auto_state().enabled)

    def test_dca_ignores_manual_position_and_allows_sub_atr_adverse_move(self) -> None:
        self.engine.set_strategy_mode("scalp_9m_3m")
        self.enable()
        manual = PaperPosition(
            position_id="manual-coexists",
            symbol=SYMBOL,
            side="sell",
            volume=D("0.10"),
            entry_price=D("105"),
            stop_loss=D("106"),
            take_profit=D("100"),
            opened_at_msc=int(BASE_TIME.timestamp() * 1000),
            margin_used=D("10"),
        )
        self.store.open_position(manual, origin="manual")
        cycle, first = self.executor.open_scalp_cycle_with_risk(
            SYMBOL, "buy", D("99"), D("2")
        )
        self.executor.quote = Quote(
            symbol=SYMBOL,
            time_msc=int((BASE_TIME + pd.Timedelta(minutes=1)).timestamp() * 1000),
            bid=D("100.40"),
            ask=D("100.50"),
            cursor="small-adverse-move",
        )
        self.engine._ready_scalp_action = ("buy", D("98"), D("3"))

        self.engine._try_scalp_entry(self.executor.quote)

        positions = self.store.get_scalp_cycle_positions(cycle.cycle_id)
        self.assertEqual(len(positions), 2)
        self.assertEqual(self.store.get_position_origin(manual.position_id), "manual")
        self.assertEqual(positions[0].position_id, first.position_id)
        self.assertEqual(self.store.get_open_positions()[0].position_id, manual.position_id)
        self.assertEqual(self.store.get_active_scalp_cycle().fill_count, 2)

    def test_dca_four_fill_cap_is_hard(self) -> None:
        self.engine.set_strategy_mode("scalp_9m_3m")
        self.enable()
        cycle, _first = self.executor.open_scalp_cycle_with_risk(
            SYMBOL, "buy", D("99"), D("2")
        )
        for index in range(3):
            position = PaperPosition(
                position_id=f"cap-leg-{index}",
                symbol=SYMBOL,
                side="buy",
                volume=D("0.01"),
                entry_price=D("100.60"),
                stop_loss=D("99"),
                take_profit=cycle.take_profit,
                opened_at_msc=int(BASE_TIME.timestamp() * 1000) + index + 1,
                margin_used=D("1"),
            )
            self.store.add_scalp_cycle_position(
                cycle.cycle_id,
                position,
                f"cap-cursor-{index}",
                take_profit=cycle.take_profit,
            )
        self.engine._ready_scalp_action = ("buy", D("98"), D("1"))

        self.engine._try_scalp_entry(quote(BASE_TIME + pd.Timedelta(minutes=30)))

        self.assertEqual(self.store.get_active_scalp_cycle().fill_count, 4)
        self.assertEqual(self.engine.status().latest_gate["gate"], "risk_budget")
        self.assertIn("maximum of four", self.engine.status().latest_gate["reason"])


class RatesSyncTests(unittest.TestCase):
    def test_mt5_rates_sync_prioritized_and_satisfies_warmup(self) -> None:
        db_path = Path("data") / f".test-smc-auto-{uuid4().hex}.sqlite3"
        settings = Settings(
            symbol=SYMBOL,
            parquet_dir=f"data/.test-smc-auto-ticks-{uuid4().hex}",
            ohlcv_dir=f"data/.test-smc-auto-ohlcv-{uuid4().hex}",
            snapshot_days=90,
        )
        store = PaperStore(db_path)
        store.initialize()
        market = MagicMock()

        def mock_rates(_symbol: str, tf: str, count: int = 100) -> pd.DataFrame:
            times = pd.date_range("2026-11-01", periods=count, freq="4h" if tf == "4h" else "1h" if tf == "1h" else "9min" if tf == "9min" else "3min", tz="UTC")
            return pd.DataFrame({
                "datetime": times,
                "open": [100.0] * count,
                "high": [101.0] * count,
                "low": [99.0] * count,
                "close": [100.5] * count,
                "volume": [100.0] * count,
                "volume_real": [100.0] * count,
                "tick_count": [100] * count,
            })

        market.fetch_rates_sync = mock_rates
        market.connected = True
        market.get_quote_age_seconds.return_value = 0.0
        executor = FakeExecutor()
        executor.store = store
        engine = SMCAutoEngine(store, market, settings, executor)
        engine.initialize()

        status = engine.status()
        self.assertEqual(status.history_state, "ready")
        self.assertIsNone(status.history_error)
        self.assertGreaterEqual(len(engine._frames.get("4h", pd.DataFrame())), 9)
        self.assertGreaterEqual(len(engine._frames.get("9min", pd.DataFrame())), 5)
        self.assertGreaterEqual(len(engine._frames.get("3min", pd.DataFrame())), 14)

        # Cleanup
        for suffix in ("", "-wal", "-shm"):
            p = Path(str(db_path) + suffix)
            if p.exists():
                p.unlink()
        p_dir = Path(settings.parquet_dir)
        if p_dir.exists():
            import shutil
            shutil.rmtree(p_dir, ignore_errors=True)
        o_dir = Path(settings.ohlcv_dir)
        if o_dir.exists():
            import shutil
            shutil.rmtree(o_dir, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal as D
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

from app import analyzer, econ_calendar, lifecycle_contract as lc
from app.boss_flow import _TF_DELTAS, build_signal_review_payload
from app.config import Settings
from app.live_trading import LiveMT5TradingService
from app.paper_api import PaperTradingService
from app.paper_store import PaperPosition, PaperStore, PaperTrade
from app.paper_trading import PaperTradingError, Quote, SymbolSpec
from app.routine_state import resolve_trade_flow_id
from app.smc_strategy import LiquidityPool
from app.trading_report import _estimate_r, _resolve_live_flow_id, build_symbol_trading_report
from scripts import purge_old_data, tuning_common
from tools import parity_drift_audit as pda
from tools.radartrading_ops import roster_ssot


def _make_momentum_frame(bullish: bool = True, weak_impulse: bool = False) -> pd.DataFrame:
    rows = []
    base = 27600.0
    for i in range(16):
        step = i * 2.0 if bullish else -i * 2.0
        o = base + step
        c = o + (2.5 if bullish else -2.5)
        h = max(o, c) + 0.6
        low = min(o, c) - 0.6
        if i == 15:
            if weak_impulse:
                if bullish:
                    o, c, h, low = 27676.0, 27676.5, 27690.5, 27675.0
                else:
                    o, c, h, low = 27524.0, 27523.5, 27525.0, 27509.5
            else:
                if bullish:
                    o, c, h, low = 27660.0, 27684.0, 27684.5, 27659.5
                else:
                    o, c, h, low = 27540.0, 27516.0, 27540.5, 27515.5
        rows.append(
            {
                "datetime": pd.Timestamp("2026-12-22T06:00:00Z") + pd.Timedelta(minutes=15 * i),
                "open": o,
                "high": h,
                "low": low,
                "close": c,
            }
        )
    return pd.DataFrame(rows)


def _ustec_spec() -> SymbolSpec:
    return SymbolSpec(
        symbol="USTECc",
        digits=2,
        tick_size=D("0.01"),
        contract_size=D("1"),
        volume_min=D("0.01"),
        volume_step=D("0.01"),
        volume_max=D("100"),
        currency_base="USD",
        currency_profit="USD",
        currency_margin="USD",
        trade_calc_mode=0,
    )


def _btc_spec() -> SymbolSpec:
    return SymbolSpec(
        symbol="BTCUSDc",
        digits=2,
        tick_size=D("0.01"),
        contract_size=D("1"),
        volume_min=D("0.01"),
        volume_step=D("0.01"),
        volume_max=D("100"),
        currency_base="BTC",
        currency_profit="USD",
        currency_margin="USD",
        trade_calc_mode=0,
    )


class LifecycleDefensiveLockParityTests(unittest.TestCase):
    def test_defensive_lock_allows_later_momentum_upgrade_and_blocks_repeat_deflock(self) -> None:
        weak_buy = _make_momentum_frame(bullish=True, weak_impulse=True)
        dec_repeat = lc.decide_near_tp_action(
            side="buy",
            entry=D("27640.00"),
            current_sl=D("27659.40"),
            current_tp=D("27691.25"),
            current_price=D("27686.00"),
            frame_15m=weak_buy,
            extension_count=0,
            initial_risk=D("38.00"),
            opposing_levels=(),
            partial_done=False,
            defensive_locked=True,
            current_volume=D("0.10"),
            volume_spec_provider=lambda: (D("0.01"), D("0.01")),
        )
        self.assertEqual(dec_repeat.action, lc.ACTION_NONE)

        strong_buy = _make_momentum_frame(bullish=True, weak_impulse=False)
        dec_upgrade = lc.decide_near_tp_action(
            side="buy",
            entry=D("27640.00"),
            current_sl=D("27659.40"),
            current_tp=D("27691.25"),
            current_price=D("27686.00"),
            frame_15m=strong_buy,
            extension_count=0,
            initial_risk=D("38.00"),
            opposing_levels=(),
            partial_done=False,
            defensive_locked=True,
            current_volume=D("0.10"),
            volume_spec_provider=lambda: (D("0.01"), D("0.01")),
        )
        self.assertEqual(dec_upgrade.action, lc.ACTION_EXTEND)
        self.assertTrue(dec_upgrade.wants_partial)

    def test_validate_event_sequence_forbids_defensive_lock_after_tp_extend(self) -> None:
        lc.validate_event_sequence(
            [lc.EVENT_ENTRY, lc.EVENT_DEFENSIVE_LOCK, lc.EVENT_PARTIAL_CLOSE, lc.EVENT_TP_EXTEND, lc.EVENT_EXIT_SL]
        )
        with self.assertRaises(lc.LifecycleContractError):
            lc.validate_event_sequence(
                [lc.EVENT_ENTRY, lc.EVENT_TP_EXTEND, lc.EVENT_DEFENSIVE_LOCK, lc.EVENT_EXIT_TP]
            )

    def test_retry_after_partial_close_preserves_post_partial_sl_breathing_room(self) -> None:
        strong_buy = _make_momentum_frame(bullish=True, weak_impulse=False)
        first_try = lc.decide_near_tp_action(
            side="buy",
            entry=D("27640.00"),
            current_sl=D("27641.00"),
            current_tp=D("27691.25"),
            current_price=D("27686.00"),
            frame_15m=strong_buy,
            extension_count=0,
            initial_risk=D("38.00"),
            opposing_levels=(),
            partial_done=False,
            defensive_locked=False,
            current_volume=D("0.10"),
            volume_spec_provider=lambda: (D("0.01"), D("0.01")),
        )
        self.assertEqual(first_try.action, lc.ACTION_EXTEND)
        self.assertTrue(first_try.wants_partial)
        sl_post_part, tp_post_part, _ = first_try.extension_levels(True)

        retry_after_part = lc.decide_near_tp_action(
            side="buy",
            entry=D("27640.00"),
            current_sl=D("27641.00"),
            current_tp=D("27691.25"),
            current_price=D("27686.00"),
            frame_15m=strong_buy,
            extension_count=0,
            initial_risk=D("38.00"),
            opposing_levels=(),
            partial_done=True,
            defensive_locked=False,
            current_volume=D("0.05"),
            volume_spec_provider=lambda: (D("0.01"), D("0.01")),
        )
        self.assertEqual(retry_after_part.action, lc.ACTION_EXTEND)
        self.assertFalse(retry_after_part.wants_partial)
        self.assertEqual(retry_after_part.new_sl, sl_post_part)
        self.assertEqual(retry_after_part.new_tp, tp_post_part)

    def test_paper_service_min_lot_001_skips_partial_close_and_extends_tp_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "min_lot.sqlite3")
            store.initialize(D("4000"))
            pos = PaperPosition(
                position_id="min-lot-1",
                symbol="USTECc",
                side="buy",
                volume=D("0.01"),
                entry_price=D("27640.00"),
                stop_loss=D("27602.00"),
                take_profit=D("27691.25"),
                opened_at_msc=1_000,
                margin_used=D("5"),
            )
            store.open_position(pos, origin="auto_t1")

            spec = _ustec_spec()
            svc = PaperTradingService.__new__(PaperTradingService)
            svc.store = store
            svc._lock = threading.RLock()
            svc._quotes = {}
            svc.isolated_paper_label = "t1_ustec"
            svc._paper_tp_extensions = {}
            svc._paper_tp_ext_attempts = {}
            svc._paper_partial_done = set()
            svc._paper_defensive_locked = set()
            svc._paper_initial_risks = {}
            svc._lifecycle_hydrated = set()
            svc._resolve_settings = lambda: SimpleNamespace(protect_manual_positions=False, telegram_bot_token="", telegram_chat_id="")
            svc._get_supported_spec = lambda _sym: spec
            svc._currency_to_account = lambda _ccy, _ts, live=False: D("1")
            svc._get_paper_momentum_frame = lambda _sym, origin="manual", ref_time_msc=None: _make_momentum_frame(bullish=True, weak_impulse=False)
            svc._paper_opposing_htf_levels = lambda _sym, _side, htf_frame=None: []
            svc._update_watchlist = lambda positions=None: None
            svc._notify_position_closed = lambda _t: None

            with patch("app.notifier.notify_tp_extended") as mock_ext:
                svc.process_tick(Quote("USTECc", 20_000, D("27686.00"), D("27686.50"), "20000"))
                updated = store.get_open_positions()[0]
                self.assertEqual(updated.volume, D("0.01"))
                self.assertGreater(updated.take_profit, D("27691.25"))
                self.assertGreater(updated.stop_loss, D("27640.00"))
                self.assertNotIn("min-lot-1", svc._paper_partial_done)
                self.assertEqual(svc._paper_tp_extensions["min-lot-1"], 1)
                mock_ext.assert_called_once()


class PaperStoreFailClosedValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = PaperStore(Path(self.tmp.name) / "store.sqlite3")
        self.store.initialize(D("1000"))
        self.store.open_position(
            PaperPosition(
                position_id="p-val",
                symbol="XAUUSDc",
                side="buy",
                volume=D("0.10"),
                entry_price=D("2600.00"),
                stop_loss=D("2590.00"),
                take_profit=D("2620.00"),
                opened_at_msc=1_000,
                margin_used=D("50"),
            ),
            origin="auto_x1",
        )

    def test_update_position_protection_rejects_invalid_decimals(self) -> None:
        with self.assertRaises(PaperTradingError):
            self.store.update_position_protection("p-val", D("-1"), D("2625"))
        with self.assertRaises(PaperTradingError):
            self.store.update_position_protection("p-val", D("2605"), D("0"))
        with self.assertRaises(PaperTradingError):
            self.store.update_position_protection("p-val", D("NaN"), D("2625"))
        self.store.update_position_protection("p-val", D("0"), D("2625"))
        self.assertEqual(self.store.get_open_positions()[0].take_profit, D("2625"))

    def test_realize_partial_close_rejects_non_shrinking_volume_or_nan_pnl(self) -> None:
        with self.assertRaises(PaperTradingError):
            self.store.realize_partial_close("p-val", D("0.10"), D("5"), D("2600"), D("2630"))
        with self.assertRaises(PaperTradingError):
            self.store.realize_partial_close("p-val", D("0.15"), D("5"), D("2600"), D("2630"))
        with self.assertRaises(PaperTradingError):
            self.store.realize_partial_close("p-val", D("0.05"), D("Infinity"), D("2600"), D("2630"))
        self.assertEqual(self.store.get_open_positions()[0].volume, D("0.10"))


class LiveCrossModePortfolioGuardAndCacheTests(unittest.TestCase):
    @patch("app.live_trading.mt5")
    def test_paper_to_live_transition_carries_negative_paper_r_and_btc_sl_cooldown(self, mock_mt5: MagicMock) -> None:
        mock_mt5.positions_get.return_value = ()
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp) / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            live_store = PaperStore(data_dir / "paper_trading.sqlite3")
            live_store.initialize(D("1000"))

            iso_b10 = PaperStore(data_dir / "btc_b10_paper_trading.sqlite3")
            iso_b10.initialize(D("4000"))

            now_msc = int(pd.Timestamp("2026-12-23T10:00:00Z").timestamp() * 1000)
            for idx in range(2):
                pid = f"paper-loss-{idx}"
                pos = PaperPosition(
                    position_id=pid,
                    symbol="BTCUSDc",
                    side="buy",
                    volume=D("0.02"),
                    entry_price=D("90000"),
                    stop_loss=D("89000"),
                    take_profit=D("92000"),
                    opened_at_msc=now_msc - 7_200_000 + idx * 600_000,
                    margin_used=D("20"),
                )
                iso_b10.open_position(pos, origin="auto_b10")
                iso_b10.save_position_lifecycle(pid, initial_risk=D("1000"))
                iso_b10.close_position(
                    pid,
                    PaperTrade(
                        position=pos,
                        exit_price=D("89000"),
                        closed_at_msc=now_msc - 3_600_000 + idx * 600_000,
                        reason="stop_loss",
                        realized_pnl=D("-20"),
                    ),
                )

            live_pos = PaperPosition(
                position_id="live-loss-1",
                symbol="BTCUSDc",
                side="sell",
                volume=D("0.01"),
                entry_price=D("90000"),
                stop_loss=D("90500"),
                take_profit=D("89000"),
                opened_at_msc=now_msc - 1_800_000,
                margin_used=D("0"),
            )
            live_store.open_position(live_pos, origin="auto_b10")
            live_store.close_position(
                "live-loss-1",
                PaperTrade(
                    position=live_pos,
                    exit_price=D("90500"),
                    closed_at_msc=now_msc - 1_200_000,
                    reason="stop_loss",
                    realized_pnl=D("-20.0"),
                ),
            )

            md = SimpleNamespace(
                connected=True,
                settings=SimpleNamespace(symbol="BTCUSDc"),
                get_symbol_spec=lambda _s: _btc_spec(),
            )
            settings = Settings(_env_file=None, trading_mode="live", live_magic_number=888999, symbol="BTCUSDc")
            svc = LiveMT5TradingService(md, settings, live_store)

            with self.assertRaisesRegex(PaperTradingError, "Ngắt mạch ngày luồng auto_b10"):
                svc._enforce_live_portfolio_guard(
                    symbol="BTCUSDc",
                    side="sell",
                    origin="auto_b10",
                    now_ref_msc=now_msc,
                    risk_equity=D("1000"),
                )

            iso_b11 = PaperStore(data_dir / "btc_b11_paper_trading.sqlite3")
            iso_b11.initialize(D("4000"))
            sl_pos = PaperPosition(
                position_id="b11-paper-sl",
                symbol="BTCUSDc",
                side="buy",
                volume=D("0.02"),
                entry_price=D("90000"),
                stop_loss=D("89000"),
                take_profit=D("92000"),
                opened_at_msc=now_msc - 3_600_000,
                margin_used=D("20"),
            )
            iso_b11.open_position(sl_pos, origin="auto_b11")
            iso_b11.close_position(
                "b11-paper-sl",
                PaperTrade(
                    position=sl_pos,
                    exit_price=D("89000"),
                    closed_at_msc=now_msc - 1_800_000,
                    reason="stop_loss",
                    realized_pnl=D("-20"),
                ),
            )
            with patch("app.configs.strategy_constants.BTC_SAME_SIDE_SL_COOLDOWN_HOURS", 4.0):
                with self.assertRaisesRegex(PaperTradingError, "Cooldown .* cùng chiều BTC"):
                    svc._enforce_live_portfolio_guard(
                        symbol="BTCUSDc",
                        side="buy",
                        origin="auto_b11",
                        now_ref_msc=now_msc,
                        risk_equity=D("1000"),
                    )
                svc._enforce_live_portfolio_guard(
                    symbol="BTCUSDc",
                    side="sell",
                    origin="auto_b11",
                    now_ref_msc=now_msc,
                    risk_equity=D("1000"),
                )

    @patch("app.live_trading.mt5")
    def test_virtual_paper_gains_never_dilute_real_live_daily_stop(self, mock_mt5: MagicMock) -> None:
        mock_mt5.positions_get.return_value = ()
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp) / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            live_store = PaperStore(data_dir / "paper_trading.sqlite3")
            live_store.initialize(D("1000"))

            iso_x4 = PaperStore(data_dir / "xau_x4_paper_trading.sqlite3")
            iso_x4.initialize(D("4000"))
            now_msc = int(pd.Timestamp("2026-12-23T12:00:00Z").timestamp() * 1000)

            win_pos = PaperPosition(
                position_id="paper-win",
                symbol="XAUUSDc",
                side="buy",
                volume=D("0.10"),
                entry_price=D("2600"),
                stop_loss=D("2590"),
                take_profit=D("2630"),
                opened_at_msc=now_msc - 7_200_000,
                margin_used=D("20"),
            )
            iso_x4.open_position(win_pos, origin="auto_x4")
            iso_x4.close_position(
                "paper-win",
                PaperTrade(
                    position=win_pos,
                    exit_price=D("2630"),
                    closed_at_msc=now_msc - 5_400_000,
                    reason="take_profit",
                    realized_pnl=D("60"),
                ),
            )

            live_loss = PaperPosition(
                position_id="live-3r-loss",
                symbol="XAUUSDc",
                side="buy",
                volume=D("0.10"),
                entry_price=D("2600"),
                stop_loss=D("2590"),
                take_profit=D("2620"),
                opened_at_msc=now_msc - 3_600_000,
                margin_used=D("0"),
            )
            live_store.open_position(live_loss, origin="auto_x4")
            live_store.close_position(
                "live-3r-loss",
                PaperTrade(
                    position=live_loss,
                    exit_price=D("2590"),
                    closed_at_msc=now_msc - 1_800_000,
                    reason="stop_loss",
                    realized_pnl=D("-60.0"),
                ),
            )

            md = SimpleNamespace(connected=True, settings=SimpleNamespace(symbol="XAUUSDc"))
            settings = Settings(_env_file=None, trading_mode="live", live_magic_number=888999, symbol="XAUUSDc")
            svc = LiveMT5TradingService(md, settings, live_store)
            with self.assertRaisesRegex(PaperTradingError, "Ngắt mạch ngày luồng auto_x4"):
                svc._enforce_live_portfolio_guard(
                    symbol="XAUUSDc",
                    side="buy",
                    origin="auto_x4",
                    now_ref_msc=now_msc,
                    risk_equity=D("1000"),
                )

    def test_target_tf_cache_avoids_repeated_sqlite_override_queries_within_ttl(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ohlcv_dir = Path(tmp) / "ohlcv"
            db_path = Path(tmp) / "paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize(D("1000"))

            from app.ohlcv_store import ParquetOHLCVStore

            p_store = ParquetOHLCVStore(str(ohlcv_dir))
            frame = _make_momentum_frame(bullish=True)
            p_store.save_frame("3min", "BTCUSDc", frame)
            p_store.save_frame("15min", "BTCUSDc", frame)

            md = SimpleNamespace(connected=True, settings=SimpleNamespace(symbol="BTCUSDc", ohlcv_dir=str(ohlcv_dir)))
            settings = Settings(
                _env_file=None,
                trading_mode="live",
                live_magic_number=888999,
                symbol="BTCUSDc",
                ohlcv_dir=str(ohlcv_dir),
            )
            svc = LiveMT5TradingService(md, settings, store)
            ref_ms = int(pd.Timestamp("2026-12-22T12:00:00Z").timestamp() * 1000)

            with patch(
                "app.experimental_flows.read_db_flow_overrides_readonly",
                return_value={"B11": {"trigger_tf": "3min"}},
            ) as spy_ov:
                f1 = svc._get_cached_15m_frame("BTCUSDc", origin="auto_b11", ref_time_msc=ref_ms)
                f2 = svc._get_cached_15m_frame("BTCUSDc", origin="auto_b11", ref_time_msc=ref_ms + 2_000)
                self.assertIsNotNone(f1)
                self.assertIs(f1, f2)
                self.assertEqual(spy_ov.call_count, 1)


class MonthlyTimeframeZeroLookAheadTests(unittest.TestCase):
    def test_boss_flow_excludes_unclosed_monthly_1M_candle_and_future_external_pools(self) -> None:
        self.assertIn("1M", _TF_DELTAS)
        as_of = pd.Timestamp("2026-12-15T12:00:00Z")
        monthly_df = pd.DataFrame(
            [
                {
                    "datetime": pd.Timestamp("2026-10-01T00:00:00Z"),
                    "open": 2500.0,
                    "high": 2620.0,
                    "low": 2480.0,
                    "close": 2590.0,
                    "tick_volume": 1000,
                },
                {
                    "datetime": pd.Timestamp("2026-11-01T00:00:00Z"),
                    "open": 2590.0,
                    "high": 2680.0,
                    "low": 2540.0,
                    "close": 2650.0,
                    "tick_volume": 1200,
                },
                {
                    "datetime": pd.Timestamp("2026-12-01T00:00:00Z"),
                    "open": 2650.0,
                    "high": 2999.0,
                    "low": 2400.0,
                    "close": 2950.0,
                    "tick_volume": 9999,
                },
            ]
        )
        ltf_df = _make_momentum_frame(bullish=True)
        past_pool = LiquidityPool(
            kind="pdl",
            price=2640.0,
            side="buy",
            formed_at=pd.Timestamp("2026-12-14T00:00:00Z"),
            score=3.2,
            tier="major",
            priority=1,
            name="Past PDL",
        )
        future_pool = LiquidityPool(
            kind="pdh",
            price=2999.0,
            side="sell",
            formed_at=pd.Timestamp("2026-12-16T00:00:00Z"),
            score=3.5,
            tier="major",
            priority=1,
            name="Future PDH",
        )
        with patch("app.liquidity_context.get_external_liquidity_pools", return_value=[past_pool, future_pool]):
            payload = build_signal_review_payload(
                signal_id="X1:monthly-check",
                mode="paper",
                as_of=as_of,
                symbol="XAUUSDc",
                bid=2655.0,
                ask=2655.4,
                htf_tf="1M",
                mtf_tf="15min",
                ltf_tf="15min",
                htf_df=monthly_df,
                mtf_df=ltf_df,
                ltf_df=ltf_df,
            )
        htf_snap = payload["timeframes"]["htf"]
        self.assertEqual(htf_snap["tf"], "1M")
        self.assertEqual(len(htf_snap["candles"]), 2)
        for c in htf_snap["candles"]:
            self.assertLessEqual(pd.Timestamp(c[0]), as_of)
            self.assertNotAlmostEqual(float(c[2]), 2999.0)
        pool_names = {p["name"] for p in payload["liquidity"]["pools"]}
        self.assertIn("Past PDL", pool_names)
        self.assertNotIn("Future PDH", pool_names)

    def test_tuning_common_and_analyzer_distinguish_1M_from_1m(self) -> None:
        self.assertEqual(tuning_common.timeframe_minutes("1M"), 30 * 1440)
        self.assertEqual(tuning_common.timeframe_minutes("1w"), 7 * 1440)
        self.assertEqual(tuning_common.timeframe_minutes("1m"), 1)
        self.assertEqual(tuning_common.timeframe_minutes("15min"), 15)

        short_df = pd.DataFrame(
            [{"datetime": pd.Timestamp("2026-01-01T00:00:00Z") + pd.Timedelta(days=30 * i), "close": 1.0} for i in range(5)]
        )
        settings = Settings(_env_file=None)
        self.assertTrue(analyzer._is_fresh("1M", short_df, settings, None))
        self.assertFalse(analyzer._is_fresh("1m", short_df, settings, None))
        self.assertFalse(analyzer._is_fresh("1min", short_df, settings, None))


class BossOriginReportingAndCalendarResilienceTests(unittest.TestCase):
    def test_trading_report_and_routine_state_preserve_boss_origin_and_readonly_access(self) -> None:
        self.assertEqual(_resolve_live_flow_id("XAUUSDc", "flow_BOSS"), "BOSS")
        self.assertEqual(resolve_trade_flow_id("flow_BOSS", "XAUUSDc", "pos-1", {}), "BOSS")
        self.assertEqual(_estimate_r("buy", 2600.0, 2601.5, 2618.0, initial_risk=10.0), 1.8)
        self.assertIsNone(_estimate_r("buy", 2600.0, 2601.5, 2618.0, initial_risk=None))

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            live_store = PaperStore(data_dir / "paper_trading.sqlite3")
            live_store.initialize(D("1000"))
            now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)

            live_boss_pos = PaperPosition(
                position_id="live-boss-1",
                symbol="XAUUSDc",
                side="buy",
                volume=D("0.05"),
                entry_price=D("2600"),
                stop_loss=D("2602"),
                take_profit=D("2620"),
                opened_at_msc=now_msc - 1_200_000,
                margin_used=D("0"),
            )
            live_store.open_position(live_boss_pos, origin="flow_BOSS")
            live_store.save_position_lifecycle("live-boss-1", initial_risk=D("10"))
            live_store.close_position(
                "live-boss-1",
                PaperTrade(
                    position=live_boss_pos,
                    exit_price=D("2620"),
                    closed_at_msc=now_msc - 600_000,
                    reason="take_profit",
                    realized_pnl=D("100"),
                ),
            )

            boss_paper_store = PaperStore(data_dir / "boss_paper.db")
            boss_paper_store.initialize(D("4000"))
            paper_boss_pos = PaperPosition(
                position_id="paper-boss-1",
                symbol="XAUUSDc",
                side="sell",
                volume=D("0.05"),
                entry_price=D("2650"),
                stop_loss=D("2660"),
                take_profit=D("2630"),
                opened_at_msc=now_msc - 900_000,
                margin_used=D("20"),
            )
            boss_paper_store.open_position(paper_boss_pos, origin="flow_BOSS")
            boss_paper_store.close_position(
                "paper-boss-1",
                PaperTrade(
                    position=paper_boss_pos,
                    exit_price=D("2630"),
                    closed_at_msc=now_msc - 300_000,
                    reason="take_profit",
                    realized_pnl=D("100"),
                ),
            )

            rpt = build_symbol_trading_report("XAUUSDc", period="all", mode_filter="all", origin_filter="auto", data_dir=data_dir)
            flow_modes = {(row["flow_id"], row["mode"]): row for row in rpt["by_flow"] if row["count"] > 0}
            self.assertIn(("BOSS", "live"), flow_modes)
            self.assertIn(("BOSS", "paper"), flow_modes)
            self.assertEqual(flow_modes[("BOSS", "live")]["strategy"], "boss_ai_review")
            live_t = next(t for t in rpt["recent_trades"] if t["position_id"] == "live-boss-1")
            self.assertEqual(live_t["r_est"], 2.0)

    def test_econ_calendar_partial_feed_preserves_upcoming_auto_events_and_clears_offline_banner(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cal_dir = Path(tmp)
            now_utc = datetime(2026, 12, 23, 10, 0, tzinfo=timezone.utc)
            (cal_dir / "today_events.json").write_text(
                json.dumps(
                    {
                        "macro_summary": "Chế độ Offline: Chưa kết nối được nguồn lịch kinh tế trực tuyến, giữ nguyên trạng thái an toàn.",
                        "news_blackout_windows": [
                            {
                                "title": "Upcoming Today NFP",
                                "currencies": ["USD"],
                                "start_utc": (now_utc + timedelta(hours=3)).isoformat(),
                                "end_utc": (now_utc + timedelta(hours=4)).isoformat(),
                                "source": "auto_economic_calendar",
                            }
                        ],
                        "thin_liquidity_windows": [],
                    }
                ),
                encoding="utf-8",
            )

            next_week_event = [
                {
                    "title": "FOMC Statement",
                    "country": "USD",
                    "impact": "High",
                    "date": (now_utc + timedelta(hours=30)).isoformat(),
                }
            ]

            class _FakeResp:
                status = 200

                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    return None

                def read(self) -> bytes:
                    return json.dumps(next_week_event).encode("utf-8")

            calls = []

            def _fake_urlopen(req, timeout=10):
                calls.append(req.full_url)
                if len(calls) == 1:
                    raise TimeoutError("thisweek feed timeout")
                return _FakeResp()

            with (
                patch("app.econ_calendar.urllib.request.urlopen", side_effect=_fake_urlopen),
                patch("app.econ_calendar.datetime") as mock_dt,
            ):
                mock_dt.now.return_value = now_utc
                mock_dt.fromisoformat.side_effect = datetime.fromisoformat
                res = econ_calendar.fetch_and_update_events(cal_dir, cache_ttl_minutes=0)

            titles = [w["title"] for w in res["news_blackout_windows"]]
            self.assertIn("Upcoming Today NFP", titles)
            self.assertTrue(any("FOMC" in t for t in titles))
            self.assertFalse((cal_dir / "econ_calendar_cache.json").exists())
            self.assertNotIn("Chế độ Offline:", res["macro_summary"])


class ParityAuditAndRosterOptimizationTests(unittest.TestCase):
    def test_parity_audit_uses_per_flow_coverage_window_not_other_flows_older_history(self) -> None:
        t_dec01 = int(pd.Timestamp("2026-12-01T10:00:00Z").timestamp() * 1000)
        t_dec20 = int(pd.Timestamp("2026-12-20T10:00:00Z").timestamp() * 1000)

        all_db_trades = [
            {
                "db_file": "data/paper_trading.sqlite3",
                "mode": "LIVE",
                "position_id": "b1-old",
                "flow_id": "B1",
                "symbol": "BTCUSDc",
                "side": "buy",
                "volume": 0.01,
                "entry_price": 90000.0,
                "stop_loss": 89000.0,
                "take_profit": 91800.0,
                "exit_price": 91800.0,
                "opened_at_msc": t_dec01,
                "closed_at_msc": t_dec01 + 3_600_000,
                "is_open": False,
                "outcome": "TP",
                "r_mult": 1.8,
                "lifecycle": None,
            },
            {
                "db_file": "data/xau_x9_paper_trading.sqlite3",
                "mode": "PAPER",
                "position_id": "x9-recent",
                "flow_id": "X9",
                "symbol": "XAUUSDc",
                "side": "buy",
                "volume": 0.10,
                "entry_price": 2650.0,
                "stop_loss": 2640.0,
                "take_profit": 2668.0,
                "exit_price": 2668.0,
                "opened_at_msc": t_dec20,
                "closed_at_msc": t_dec20 + 3_600_000,
                "is_open": False,
                "outcome": "TP",
                "r_mult": 1.8,
                "lifecycle": None,
            },
        ]
        bt_trades = [
            {
                "flow_id": "X9",
                "symbol": "XAUUSDc",
                "side": "buy",
                "entry_utc": "2026-12-02T10:00:00Z",
                "exit_utc": "2026-12-02T11:00:00Z",
                "entry": 2600.0,
                "sl": 2590.0,
                "tp": 2618.0,
                "outcome": "TP",
                "r_mult": 1.8,
                "lifecycle_note": "",
            },
            {
                "flow_id": "X9",
                "symbol": "XAUUSDc",
                "side": "sell",
                "entry_utc": "2026-12-21T10:00:00Z",
                "exit_utc": "2026-12-21T11:00:00Z",
                "entry": 2660.0,
                "sl": 2670.0,
                "tp": 2642.0,
                "outcome": "TP",
                "r_mult": 1.8,
                "lifecycle_note": "",
            },
        ]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            manifest = {
                "start_utc": "2026-12-01T00:00:00Z",
                "end_utc": "2026-12-22T00:00:00Z",
                "trades": bt_trades,
            }
            db_bundle = {
                "window_trades": all_db_trades,
                "all_flow_trades": all_db_trades,
                "carry_over_trades": [],
                "flows_meta": {
                    "X9": {"timeframes": {"trigger_tf": "5min"}},
                    "B1": {"timeframes": {"trigger_tf": "15min"}},
                },
            }
            report = pda.classify_parity_drift(
                manifest,
                db_bundle,
                root_dir=root,
                data_dir=data_dir,
            )
        by_side = {it["side"]: it for it in report["items"] if it.get("bt_trade")}
        self.assertEqual(by_side["buy"]["category"], "BT_ONLY_DATA_OR_GATE")
        self.assertIn("DB_WINDOW_OUT_OF_SCOPE", by_side["buy"]["sub_category"])
        self.assertEqual(by_side["sell"]["category"], "LOGIC_PARITY_ALERT")
        self.assertEqual(by_side["sell"]["sub_category"], "BT_ONLY_UNEXPLAINED")

    def test_roster_ssot_batched_shared_db_snapshot_matches_direct_queries_with_fewer_connects(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "data").mkdir(parents=True, exist_ok=True)
            (root / "configs").mkdir(parents=True, exist_ok=True)
            main_db = root / "data" / "paper_trading.sqlite3"
            store = PaperStore(main_db)
            store.initialize(D("4000"))

            now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
            p_open = PaperPosition(
                position_id="live-x1-open",
                symbol="XAUUSDc",
                side="buy",
                volume=D("0.10"),
                entry_price=D("2650"),
                stop_loss=D("2640"),
                take_profit=D("2670"),
                opened_at_msc=now_msc - 600_000,
                margin_used=D("0"),
            )
            store.open_position(p_open, origin="auto_smc")

            p_closed = PaperPosition(
                position_id="live-b1-closed",
                symbol="BTCUSDc",
                side="sell",
                volume=D("0.02"),
                entry_price=D("90000"),
                stop_loss=D("91000"),
                take_profit=D("88000"),
                opened_at_msc=now_msc - 3_600_000,
                margin_used=D("0"),
            )
            store.open_position(p_closed, origin="auto_b1")
            today_utc_start_msc = int(
                datetime.now(timezone.utc)
                .replace(hour=0, minute=0, second=0, microsecond=0)
                .timestamp()
                * 1000
            )
            closed_today_msc = max(today_utc_start_msc + 1_000, now_msc - 1_200_000)
            store.close_position(
                "live-b1-closed",
                PaperTrade(
                    position=p_closed,
                    exit_price=D("88000"),
                    closed_at_msc=closed_today_msc,
                    reason="take_profit",
                    realized_pnl=D("40"),
                ),
            )

            orig_connect = sqlite3.connect
            main_db_connects = 0

            def _counting_connect(target, *args, **kwargs):
                nonlocal main_db_connects
                if "paper_trading.sqlite3" in str(target) and "_paper_trading.sqlite3" not in str(target):
                    main_db_connects += 1
                return orig_connect(target, *args, **kwargs)

            with patch("tools.radartrading_ops.roster_ssot.sqlite3.connect", side_effect=_counting_connect):
                ssot = roster_ssot.get_flows_roster_ssot(root_dir=root)

            self.assertLessEqual(main_db_connects, 5)
            self.assertEqual(len(ssot["flows"]["X1"]["open_positions"]), 1)
            self.assertEqual(ssot["flows"]["X1"]["open_positions"][0]["position_id"], "live-x1-open")
            direct_x1_open = roster_ssot.check_open_positions_for_flow("X1", root_dir=root)
            self.assertEqual(ssot["flows"]["X1"]["open_positions"], direct_x1_open)
            self.assertEqual(ssot["flows"]["B1"]["today_closed_count"], 1)
            self.assertGreater(ssot["flows"]["B1"]["today_realized_r_est"], 0.0)

    def test_purge_old_data_never_deletes_sqlite_dbs_and_includes_boss_paper_in_vacuum_dry_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp) / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            for fn in ("paper_trading.sqlite3", "btc_b11_paper_trading.sqlite3", "boss_paper.db"):
                st = PaperStore(data_dir / fn)
                st.initialize(D("1000"))
            for fn in ("paper_trading.sqlite3", "btc_b11_paper_trading.sqlite3", "boss_paper.db"):
                purge_old_data.optimize_sqlite_db(str(data_dir / fn), dry_run=True)
                self.assertTrue((data_dir / fn).exists())


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

from app.config import Settings
from app.configs import L1_RETEST_BREATHING_ATR
from app.experimental_flows import CENT_SYMBOL_SPECS, ExperimentalFlowConfig, ExperimentalFlowRunner
from app.paper_store import PaperStore
from app.paper_trading import Quote
from app.smc_auto import SMCAutoEngine, _PendingSetup
from app.smc_strategy import SMCZone
from scripts import backtest_live_parity as blp


def _make_ohlcv(n: int = 40, base_price: float = 2600.0, step: float = 1.0, start_str: str = "2026-11-10T00:00:00+00:00", freq: str = "15min") -> pd.DataFrame:
    ts = pd.date_range(start_str, periods=n, freq=freq, tz="UTC")
    rows = []
    for i, t in enumerate(ts):
        o = base_price + i * step
        c = o + 0.5
        h = max(o, c) + 1.0
        l = min(o, c) - 1.0
        rows.append({"datetime": t, "open": o, "high": h, "low": l, "close": c})
    return pd.DataFrame(rows)


class _DummyExecutor:
    def __init__(self, symbol: str = "XAUUSDc") -> None:
        self.selected_symbol = symbol
        self._quotes: dict[str, Quote] = {}

    def open_positions(self) -> list[dict]:
        return []

    def current_equity(self) -> Decimal:
        return Decimal("1000")

    def equity_at(self, timestamp_msc: int) -> Decimal:
        return Decimal("1000")


class _DummyMarketData:
    def __init__(self, symbol: str = "XAUUSDc") -> None:
        self.symbol = symbol
        self.connected = True
        self.settings = Settings()

    def get_latest_quote(self, symbol: str) -> Quote | None:
        return Quote(
            symbol=symbol,
            time_msc=1_700_000_000_000,
            bid=Decimal("2600.00"),
            ask=Decimal("2600.20"),
            cursor="1",
        )


class CrossAuditS1CoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.db_path = self.root / "paper.sqlite3"
        self.store = PaperStore(self.db_path)
        self.store.initialize(initial_balance=Decimal("1000"), leverage=500)
        self.settings = Settings(
            paper_db_path=str(self.db_path),
            parquet_dir=str(self.root / "ticks"),
            ohlcv_dir=str(self.root / "ohlcv"),
        )
        self.market = _DummyMarketData("XAUUSDc")
        self.exec_main = _DummyExecutor("XAUUSDc")

    def _make_engine(self, symbol: str = "XAUUSDc") -> SMCAutoEngine:
        return SMCAutoEngine(
            store=self.store,
            market_data=self.market,
            settings=self.settings,
            executor=self.exec_main,
            symbol=symbol,
        )

    def test_s1_1_advance_setup_clears_stack_when_bias_none(self) -> None:
        eng = self._make_engine("XAUUSDc")
        z = SMCZone(kind="ob", side="buy", lower=2590.0, upper=2600.0, formed_at=pd.Timestamp("2026-11-10T01:00:00Z"))
        p = _PendingSetup(zone=z, stage="candidate", dr_pos=0.4)
        eng._setup = p
        eng._setup_stack = [p]
        eng._bias = None
        df9 = _make_ohlcv(25, freq="9min")
        eng._advance_setup(df9)
        self.assertIsNone(eng._setup)
        self.assertEqual(eng._setup_stack, [])

    def test_s1_1_advance_setup_breathing_tolerance_buy_and_sell(self) -> None:
        eng = self._make_engine("XAUUSDc")
        trig_df = _make_ohlcv(20, base_price=2600.0, step=0.0, freq="3min")
        trig_df["high"] = trig_df["open"] + 2.0
        trig_df["low"] = trig_df["open"] - 2.0
        eng._frames[eng._trigger_tf] = trig_df
        eng._bias = "buy"
        df9 = _make_ohlcv(25, base_price=2595.0, step=0.0, freq="9min")
        recent_ts = pd.Timestamp(df9.iloc[-3]["datetime"])
        z_kind = next(iter(eng._allowed_l1_zone_kinds() or ("ob",)))
        z_buy = SMCZone(kind=z_kind, side="buy", lower=2595.0, upper=2600.0, formed_at=recent_ts)
        p_buy = _PendingSetup(zone=z_buy, stage="retest", dr_pos=0.3)
        eng._setup_stack = [p_buy]
        df9.loc[df9.index[-1], "close"] = 2595.0 - (L1_RETEST_BREATHING_ATR * 2.0)
        df9.loc[df9.index[-1], "low"] = 2595.0 - (L1_RETEST_BREATHING_ATR * 2.0)
        with patch("app.smc_auto.find_institutional_pois", return_value=[]):
            eng._advance_setup(df9)
        self.assertEqual(len(eng._setup_stack), 1)

        df9.loc[df9.index[-1], "close"] = 2595.0 - (L1_RETEST_BREATHING_ATR * 4.0) - 2.0
        with patch("app.smc_auto.find_institutional_pois", return_value=[]):
            eng._advance_setup(df9)
        self.assertEqual(eng._setup_stack, [])

        eng._bias = "sell"
        z_sell = SMCZone(kind=z_kind, side="sell", lower=2600.0, upper=2605.0, formed_at=recent_ts)
        p_sell = _PendingSetup(zone=z_sell, stage="retest", dr_pos=0.7)
        eng._setup_stack = [p_sell]
        df9.loc[df9.index[-1], "close"] = 2605.0 + (L1_RETEST_BREATHING_ATR * 2.0)
        df9.loc[df9.index[-1], "high"] = 2605.0 + (L1_RETEST_BREATHING_ATR * 2.0)
        with patch("app.smc_auto.find_institutional_pois", return_value=[]):
            eng._advance_setup(df9)
        self.assertEqual(len(eng._setup_stack), 1)

        df9.loc[df9.index[-1], "close"] = 2605.0 + (L1_RETEST_BREATHING_ATR * 4.0) + 2.0
        with patch("app.smc_auto.find_institutional_pois", return_value=[]):
            eng._advance_setup(df9)
        self.assertEqual(eng._setup_stack, [])

    def test_s1_1_evaluate_candidate_order_passes_tail80_intact_obs_to_antitrap(self) -> None:
        eng = self._make_engine("XAUUSDc")
        frame3 = _make_ohlcv(30, base_price=2600.0, step=0.2, freq="3min")
        frame9 = _make_ohlcv(100, base_price=2590.0, step=0.2, freq="9min")
        frame_macro = _make_ohlcv(30, base_price=2580.0, step=1.0, freq="1h")
        cand_zone = SMCZone(kind="ob", side="buy", lower=2595.0, upper=2600.0, formed_at=pd.Timestamp("2026-11-10T01:00:00Z"))
        quote = Quote(
            symbol="XAUUSDc",
            time_msc=1_700_000_000_000,
            bid=Decimal("2604.80"),
            ask=Decimal("2605.00"),
            cursor="1",
        )
        sentinel_obs = [object()]
        with patch.object(eng, "_stop_price", return_value=Decimal("2600.00")), \
             patch("app.smc_auto.find_order_blocks", return_value=sentinel_obs) as mock_ob, \
             patch("app.smc_auto.tuning_journal.append_event"), \
             patch("app.smc_auto.check_smart_antitrap_shield", return_value=("TRAP_TEST", "blocked")) as mock_shield:
            res = eng._evaluate_candidate_order(
                "L1",
                cand_zone,
                None,
                quote,
                frame3,
                frame9,
                frame_macro,
                "1h",
                pd.Timestamp("2026-11-10T03:00:00Z"),
                l1_has_mss=True,
                record_gates=False,
            )
        self.assertIsNone(res)
        self.assertEqual(len(mock_ob.call_args.args[0]), 80)
        self.assertIs(mock_shield.call_args.kwargs["intact_obs"], sentinel_obs)

    def test_s1_2_on_symbol_changed_and_disable_clear_state(self) -> None:
        eng = self._make_engine("XAUUSDc")
        z = SMCZone(kind="ob", side="buy", lower=2590.0, upper=2600.0, formed_at=pd.Timestamp("2026-11-10T01:00:00Z"))
        p = _PendingSetup(zone=z, stage="candidate", dr_pos=0.4)
        eng._setup = p
        eng._setup_stack = [p]
        eng._l1_ready_to_open = SimpleNamespace()
        eng._l2_ready_to_open = SimpleNamespace()
        eng._l2_bias = "buy"
        eng._tick_buffer = [{"bid": 1.0}]
        eng._rates_synced = True

        eng.on_symbol_changed("XAUUSDc")
        self.assertEqual(len(eng._setup_stack), 1)
        self.assertTrue(eng._rates_synced)

        eng.on_symbol_changed("BTCUSDc")
        self.assertEqual(eng._setup_stack, [])
        self.assertIsNone(eng._l1_ready_to_open)
        self.assertIsNone(eng._l2_ready_to_open)
        self.assertIsNone(eng._l2_bias)
        self.assertEqual(eng._tick_buffer, [])
        self.assertFalse(eng._rates_synced)

        eng._setup_stack = [p]
        eng._setup = p
        eng.set_enabled(False)
        self.assertEqual(eng._setup_stack, [])
        self.assertIsNone(eng._setup)

        eng._setup_stack = [p]
        eng._setup = p
        eng.set_l1_config(enabled=False)
        self.assertEqual(eng._setup_stack, [])
        self.assertIsNone(eng._setup)

    def test_s1_3_backtest_swing_sweep_div_uses_macro_swing_left(self) -> None:
        t_df = _make_ohlcv(140, base_price=2600.0, step=0.0, start_str="2026-11-12T00:00:00+00:00", freq="15min")
        for idx in range(len(t_df)):
            base = 2605.0 + ((idx % 4) - 1.5) * 0.6
            t_df.loc[idx, "open"] = base
            t_df.loc[idx, "close"] = base + (0.3 if idx % 2 == 0 else -0.3)
            t_df.loc[idx, "high"] = max(t_df.loc[idx, "open"], t_df.loc[idx, "close"]) + 0.5
            t_df.loc[idx, "low"] = min(t_df.loc[idx, "open"], t_df.loc[idx, "close"]) - 0.5
        t_df.loc[95, "low"] = 2595.0
        t_df.loc[95, "open"] = 2604.0
        t_df.loc[95, "close"] = 2602.0
        t_df.loc[110, "open"] = 2605.0
        t_df.loc[110, "close"] = 2605.2
        t_df.loc[110, "high"] = 2606.0
        t_df.loc[110, "low"] = 2593.5

        s_df = _make_ohlcv(60, base_price=2600.0, step=-0.3, start_str="2026-11-10T00:00:00+00:00", freq="1h")
        m_df = _make_ohlcv(40, base_price=2600.0, step=-0.5, start_str="2026-11-05T00:00:00+00:00", freq="4h")

        frames = {"15min": t_df, "1h": s_df, "4h": m_df}
        start_utc = pd.Timestamp("2026-11-12T00:00:00Z")
        stream = blp.SymbolPriceStream("XAUUSDc", frames, start_utc, self.root / "no_ticks")
        seen_lefts: list[int] = []

        def _fake_bias(frame: pd.DataFrame, left: int = 2) -> str | None:
            seen_lefts.append(left)
            return "sell"

        with patch.object(blp, "determine_structure_bias", side_effect=_fake_bias), \
             patch.object(blp, "_passes_market_context_gate", return_value=(True, "")):
            blp.backtest_swing_sweep_div_flow(
                "XAUUSDc",
                "E1",
                "15min",
                "1h",
                "4h",
                frames,
                stream,
                [],
                start_utc,
                swing_left=2,
                macro_swing_left=4,
                min_rsi_diff=-100.0,
                rsi_extreme_low=100.0,
                rsi_extreme_high=0.0,
                min_rsi_mid_cool=-100.0,
                min_pen=0.0,
                max_pen=100.0,
                min_wick=0.1,
                counter_htf_min_macro_stretch_atr=0.0,
            )
        self.assertIn(4, seen_lefts)
        self.assertIn(2, seen_lefts)

    def test_s1_3_ema_pullback_respects_align_setup_bias_false(self) -> None:
        db_p = self.root / "x_ema.sqlite3"
        cfg = ExperimentalFlowConfig(
            flow_id="T1",
            name="Test EMA",
            symbol="XAUUSDc",
            poi_kind="ema_pullback",
            trigger_tf="15min",
            setup_tf="1h",
            macro_tf="4h",
            db_path=str(db_p),
            align_setup_bias=False,
        )
        self.assertTrue(cfg.align_setup_bias)
        runner = ExperimentalFlowRunner(cfg, self.market, self.settings)
        runner.config.align_setup_bias = False
        runner._setup_bias = "sell"
        trig_df = _make_ohlcv(60, base_price=2600.0, step=0.5, freq="15min")
        setup_df = _make_ohlcv(30, base_price=2600.0, step=-0.5, freq="1h")
        latest_ts = pd.Timestamp(trig_df.iloc[-1]["datetime"])
        runner._evaluate_ema_pullback(
            quote=self.market.get_latest_quote("XAUUSDc"),
            trig_df=trig_df,
            setup_df=setup_df,
            macro_bias="buy",
            latest_ts=latest_ts,
            allow_open=False,
            use_live=False,
            origin_tag="auto_t1",
        )
        self.assertNotIn("đồng thuận", runner._latest_status)

        runner.config = ExperimentalFlowConfig(
            flow_id="T1",
            name="Test EMA",
            symbol="XAUUSDc",
            poi_kind="ema_pullback",
            trigger_tf="15min",
            setup_tf="1h",
            macro_tf="4h",
            db_path=str(db_p),
            align_setup_bias=True,
        )
        runner._evaluate_ema_pullback(
            quote=self.market.get_latest_quote("XAUUSDc"),
            trig_df=trig_df,
            setup_df=setup_df,
            macro_bias="buy",
            latest_ts=latest_ts,
            allow_open=False,
            use_live=False,
            origin_tag="auto_t1",
        )
        self.assertIn("đồng thuận", runner._latest_status)

    def test_s1_4_compute_sl_tp_snaps_stop_before_risk_and_target(self) -> None:
        for sym, base_px, step_px, rr in (
            ("BTCUSDc", 90000.0, 20.0, 1.5),
            ("USDJPYc", 150.0, 0.05, 1.6),
        ):
            tick_sz = Decimal(str(CENT_SYMBOL_SPECS[sym]["trade_tick_size"]))
            db_p = self.root / f"sl_{sym}.sqlite3"
            cfg = ExperimentalFlowConfig(
                flow_id="X9",
                name="Test Snap",
                symbol=sym,
                poi_kind="breaker_ob",
                trigger_tf="15min",
                setup_tf="1h",
                macro_tf="4h",
                db_path=str(db_p),
                primary_rr=rr,
                max_sl_chase_atr=10.0,
            )
            runner = ExperimentalFlowRunner(cfg, self.market, self.settings)
            trig_df = _make_ohlcv(25, base_price=base_px, step=0.0, freq="15min")
            trig_df["high"] = base_px + step_px * 2
            trig_df["low"] = base_px - step_px * 2
            for side in ("buy", "sell"):
                entry = Decimal(str(base_px)) + (tick_sz if side == "buy" else -tick_sz)
                zone = SMCZone(
                    kind="breaker_ob",
                    side=side,
                    lower=base_px - step_px,
                    upper=base_px + step_px,
                    formed_at=pd.Timestamp("2026-11-10T01:00:00Z"),
                )
                with patch("app.experimental_flows.liquidity_context.get_symbol_regime_atr_15m", return_value=None):
                    res = runner._compute_sl_tp(side, entry, zone, trig_df)
                self.assertIsNotNone(res)
                stop, target = res
                self.assertEqual(stop % tick_sz, Decimal("0"))
                risk = abs(entry - stop)
                expected_dist = abs(target - entry)
                self.assertGreater(risk, Decimal("0"))
                self.assertGreaterEqual(expected_dist, risk)
                if side == "buy":
                    self.assertLess(stop, entry)
                    self.assertGreater(target, entry)
                else:
                    self.assertGreater(stop, entry)
                    self.assertLess(target, entry)

    def test_e1_eurusdc_profile_disallows_counter_setup(self) -> None:
        from app.configs.symbol_profiles import SYMBOL_STRATEGY_PROFILES

        eur_prof = SYMBOL_STRATEGY_PROFILES["EURUSDc"]
        self.assertFalse(eur_prof.allow_l2_counter_setup)
        self.assertFalse(eur_prof.enable_luong_1)
        self.assertTrue(eur_prof.enable_luong_2)

    def test_p2_backtest_context_gate_receives_full_setup_and_macro_windows(self) -> None:
        m_df = _make_ohlcv(340, base_price=46000.0, step=10.0, start_str="2026-10-01T00:00:00+00:00", freq="4h")
        s_df = _make_ohlcv(150, base_price=49000.0, step=5.0, start_str="2026-12-01T00:00:00+00:00", freq="1h")
        t_df = _make_ohlcv(70, base_price=49500.0, step=2.0, start_str="2026-12-10T00:00:00+00:00", freq="15min")
        last_i = len(t_df) - 1
        t_df.loc[last_i, "open"] = 49630.0
        t_df.loc[last_i, "low"] = 49500.0
        t_df.loc[last_i, "high"] = 49690.0
        t_df.loc[last_i, "close"] = 49680.0
        frames = {"15min": t_df, "1h": s_df, "4h": m_df}
        start_utc = pd.Timestamp(t_df.loc[last_i, "datetime"])
        stream = blp.SymbolPriceStream("BTCUSDc", frames, start_utc, self.root / "no_ticks")
        captured_lens: list[tuple[int, int]] = []

        def _fake_ctx_gate(t_sub, s_sub, m_sub, **kwargs):
            captured_lens.append((len(s_sub), len(m_sub)))
            return False

        with patch.object(blp, "determine_structure_bias", return_value="buy"), \
             patch.object(blp, "_compute_live_sl_tp", return_value=(49400.0, 50100.0, 280.0)), \
             patch.object(blp, "_passes_market_context_gate", side_effect=_fake_ctx_gate):
            blp.backtest_ema_flow(
                "BTCUSDc",
                "B2",
                "15min",
                "1h",
                "4h",
                frames,
                stream,
                [],
                start_utc,
                disp_mult=0.1,
                max_body_mult=10.0,
                london_ny_only=False,
                live_cent_mode=False,
            )
        self.assertTrue(captured_lens)
        s_len, m_len = captured_lens[0]
        self.assertGreaterEqual(s_len, 120)
        self.assertGreaterEqual(m_len, 320)

    def test_p2_check_pre_news_shield_uses_ssot_default(self) -> None:
        import inspect
        from app.configs.macro_calendar_config import PRE_NEWS_SHIELD_MIN_PROFIT_R
        from app.liquidity_context import check_pre_news_shield

        sig = inspect.signature(check_pre_news_shield)
        self.assertEqual(sig.parameters["min_favorable_rr"].default, PRE_NEWS_SHIELD_MIN_PROFIT_R)

    def test_p2_backtest_l1_cnt_e21_prefers_db_override(self) -> None:
        from pathlib import Path

        src = (Path(__file__).resolve().parent.parent / "scripts" / "backtest_live_parity.py").read_text(encoding="utf-8")
        self.assertIn('l1_cnt_e21 = _pick_ov("l1_max_macro_e21_counter_atr", "l1_max_macro_e21_counter_atr")', src)

    def test_l1_trigger_invalidation_profile_split(self) -> None:
        from app.configs.symbol_profiles import get_symbol_profile

        self.assertTrue(get_symbol_profile("BTCUSDc").l1_trigger_invalidation)
        self.assertTrue(get_symbol_profile("GBPUSDc").l1_trigger_invalidation)
        self.assertFalse(get_symbol_profile("XAUUSDc").l1_trigger_invalidation)
        self.assertFalse(get_symbol_profile("USDJPYc").l1_trigger_invalidation)

    def test_smc_auto_and_backtest_l1_trigger_invalidation_parity(self) -> None:
        import inspect
        from app.smc_auto import SMCAutoEngine
        import scripts.backtest_live_parity as blp

        btc = SMCAutoEngine.__new__(SMCAutoEngine)
        btc.symbol = "BTCUSDc"
        xau = SMCAutoEngine.__new__(SMCAutoEngine)
        xau.symbol = "XAUUSDc"
        self.assertTrue(btc._requires_l1_trigger_invalidation())
        self.assertFalse(xau._requires_l1_trigger_invalidation())

        sig = inspect.signature(blp.backtest_l1_v2_flow)
        self.assertIn("trigger_invalidation", sig.parameters)
        self.assertFalse(sig.parameters["trigger_invalidation"].default)

    def test_maybe_promote_3m_retest_respects_l1_trigger_invalidation_flag(self) -> None:
        for sym, expected_removed in (("XAUUSDc", False), ("BTCUSDc", True)):
            eng = self._make_engine(sym)
            eng._last_closed_at.clear()
            trig_df = _make_ohlcv(20, base_price=2600.0, step=0.0, freq="5min")
            trig_df["high"] = trig_df["open"] + 2.0
            trig_df["low"] = trig_df["open"] - 2.0
            formed_ts = pd.Timestamp(trig_df.iloc[5]["datetime"])

            z_buy = SMCZone(kind="ob", side="buy", lower=2595.0, upper=2600.0, formed_at=formed_ts)
            eng._setup_stack = [_PendingSetup(zone=z_buy, stage="retest", dr_pos=0.3)]
            trig_df.loc[trig_df.index[-1], "close"] = 2595.0 - (L1_RETEST_BREATHING_ATR * 4.0) - 2.0
            trig_df.loc[trig_df.index[-1], "low"] = 2595.0 - (L1_RETEST_BREATHING_ATR * 4.0) - 3.0
            eng._maybe_promote_3m_retest(trig_df)
            self.assertEqual(len(eng._setup_stack), 0 if expected_removed else 1)

            z_sell = SMCZone(kind="ob", side="sell", lower=2600.0, upper=2605.0, formed_at=formed_ts)
            eng._setup_stack = [_PendingSetup(zone=z_sell, stage="retest", dr_pos=0.7)]
            trig_df.loc[trig_df.index[-1], "close"] = 2605.0 + (L1_RETEST_BREATHING_ATR * 4.0) + 2.0
            trig_df.loc[trig_df.index[-1], "high"] = 2605.0 + (L1_RETEST_BREATHING_ATR * 4.0) + 3.0
            eng._maybe_promote_3m_retest(trig_df)
            self.assertEqual(len(eng._setup_stack), 0 if expected_removed else 1)

        xau_legacy = self._make_engine("XAUUSDc")
        xau_legacy._last_closed_at.clear()
        trig_df = _make_ohlcv(20, base_price=2600.0, step=0.0, freq="5min")
        formed_ts = pd.Timestamp(trig_df.iloc[5]["datetime"])
        z_cand = SMCZone(kind="ob", side="buy", lower=2595.0, upper=2600.0, formed_at=formed_ts)
        xau_legacy._setup = _PendingSetup(zone=z_cand, stage="candidate", dr_pos=0.3)
        xau_legacy._setup_stack = []
        trig_df.loc[trig_df.index[-1], "low"] = 2592.0
        trig_df.loc[trig_df.index[-1], "high"] = 2596.0
        trig_df.loc[trig_df.index[-1], "close"] = 2592.5
        xau_legacy._maybe_promote_3m_retest(trig_df)
        self.assertEqual(xau_legacy._setup.stage, "retest")

    def test_experimental_flow_runner_range_mean_reversion_initializes_last_evaluated_bar_ts(self) -> None:
        cfg = ExperimentalFlowConfig(
            flow_id="B10",
            name="BTC B10 Test",
            poi_kind="range_mean_reversion",
            symbol="BTCUSDc",
            enabled=True,
            trigger_tf="15min",
            setup_tf="1h",
            macro_tf="4h",
            db_path=str(self.root / "b10_paper.sqlite3"),
            live_mode=False,
        )
        runner = ExperimentalFlowRunner(
            config=cfg,
            market_data=_DummyMarketData("BTCUSDc"),
            settings=self.settings,
            live_executor=None,
        )
        self.assertIsNone(runner._last_evaluated_bar_ts)

        df15 = _make_ohlcv(30, freq="15min")
        df1h = _make_ohlcv(30, freq="1h")
        df4h = _make_ohlcv(30, freq="4h")
        ts = pd.Timestamp("2026-12-20T13:45:00+00:00")
        zone = SMCZone(kind="range_mean_reversion", side="sell", lower=47000.0, upper=47300.0, formed_at=ts)
        quote = Quote(
            symbol="BTCUSDc",
            time_msc=int(ts.timestamp() * 1000),
            bid=Decimal("47037.6"),
            ask=Decimal("47040.0"),
            cursor="1",
        )
        with patch("app.experimental_flows.evaluate_range_mean_reversion_signal", return_value=("sell", zone, "OK")):
            with patch.object(runner, "_execute_entry") as mock_exec:
                runner._evaluate_range_mean_reversion(
                    quote=quote,
                    trig_df=df15,
                    setup_df=df1h,
                    macro_df=df4h,
                    latest_ts=ts,
                    allow_open=True,
                    use_live=False,
                    origin_tag="auto_b10",
                )
                mock_exec.assert_called_once()
                self.assertEqual(runner._last_evaluated_bar_ts, ts)

                runner._evaluate_range_mean_reversion(
                    quote=quote,
                    trig_df=df15,
                    setup_df=df1h,
                    macro_df=df4h,
                    latest_ts=ts,
                    allow_open=True,
                    use_live=False,
                    origin_tag="auto_b10",
                )
                mock_exec.assert_called_once()

    def test_smc_auto_evaluate_candidate_snaps_sl_before_risk(self) -> None:
        from datetime import datetime, timedelta, timezone
        from app.smc_strategy import SMCZone

        eng = self._make_engine()
        eng.symbol = "XAUUSDc"
        base = datetime(2026, 12, 19, 0, 0, tzinfo=timezone.utc)
        rows = []
        for i in range(25):
            ts = base + timedelta(minutes=15 * i)
            o = 3650.0 + i * 0.2
            rows.append({"datetime": ts, "open": o, "high": o + 1.5, "low": o - 1.5, "close": o + 0.5, "volume": 100})
        df3 = pd.DataFrame(rows)
        df9 = df3.copy()
        df_m = df3.copy()
        zone = SMCZone(lower=3648.0, upper=3652.0, side="buy", kind="order_block", formed_at=base)
        quote = Quote(symbol="XAUUSDc", bid=Decimal("3655.00"), ask=Decimal("3655.20"), time_msc=int(base.timestamp() * 1000) + 1000, cursor="q1")
        with patch.object(eng, "_stop_price", return_value=Decimal("3645.123456")), patch(
            "app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)
        ), patch("app.smc_auto.liquidity_context.check_htf_wall_room_gate", return_value=None), patch(
            "app.smc_auto.liquidity_context.adjust_tp_for_htf_barriers", side_effect=lambda _s, _side, _e, t, _a, **_kw: t
        ):
            res = eng._evaluate_candidate_order(
                "L1",
                zone,
                None,
                quote,
                df3,
                df9,
                df_m,
                "H1",
                base,
                l1_has_mss=True,
                record_gates=False,
            )
        self.assertIsNotNone(res)
        _, cand_entry, cand_stop, cand_risk, _ = res
        self.assertEqual(cand_stop, Decimal("3645.12"))
        self.assertEqual(cand_risk, abs(cand_entry - cand_stop))

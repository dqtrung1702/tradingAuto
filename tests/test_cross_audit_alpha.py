from __future__ import annotations

import ast
import io
import json
import math
from pathlib import Path
import sqlite3
import tempfile
import tokenize
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

from app import liquidity_context
from app.configs import (
    MAX_SL_ATR_L2,
    MAX_SL_CHASE_ATR_L2,
    compute_regime_scale_factor,
    get_plan_profile,
    resolve_dynamic_sl_tp_bounds,
)
from app.experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    ExperimentalFlowConfig,
    ExperimentalFlowManager,
    ExperimentalFlowRunner,
)
from app.indicators import rolling_percentile
from app.live_trading import LiveMT5TradingService
from app.paper_api import PaperTradingService
from app.paper_store import PaperStore
from app.paper_trading import PaperPosition, PaperTrade, Quote
from app.smc_auto import SMCAutoEngine, SMCAutoManager
from app.smc_data_quality import VALID_STRATEGY_TIMEFRAMES, filter_strategy_bars
from app.smc_strategy import (
    AccumulationBox,
    LargestAccumulationContext,
    MarketContextSnapshot,
    TrendOrigin,
    _context_tf_mins,
    _detect_accumulation_box_on_frame,
    detect_poi_zones_by_kind,
    evaluate_flow_context_gate,
)
from tests.flow_test_support import create_isolated_experimental_flow_manager
from scripts.backtest_live_parity import (
    SymbolPriceStream,
    _is_blocked_by_opposing_htf_ob,
    _load_actual_db_trades,
    _merge_ohlcv_from_ticks,
    _prep_opposing_htf_ob_frames,
    _read_symbol_auto_state_readonly,
    _resolve_db_carry_busy_until,
    backtest_smc_poi_stack_flow,
)
from scripts.build_daily_liquidity_map import extract_symbol_map


class _DummyMarketData:
    def __init__(self, symbol: str = "EURUSDc", price: float = 1.1000) -> None:
        from decimal import Decimal
        from types import SimpleNamespace
        from app.paper_trading import SymbolSpec

        self.connected = True
        self.connection_error = None
        self.settings = SimpleNamespace(
            symbol=symbol,
            ohlcv_dir="",
            parquet_dir="",
        )
        self._spec = SymbolSpec(
            symbol=symbol,
            digits=5,
            tick_size=Decimal("0.00001"),
            volume_min=Decimal("0.01"),
            volume_max=Decimal("100.0"),
            volume_step=Decimal("0.01"),
            contract_size=Decimal("100000"),
            currency_base="EUR",
            currency_profit="USD",
            currency_margin="EUR",
            trade_calc_mode=0,
        )
        self._quote = Quote(
            symbol=symbol,
            time_msc=1766372400000,
            bid=Decimal(str(price)),
            ask=Decimal(str(round(price + 0.00010, 5))),
            cursor="c1",
        )

    def list_specs(self) -> list:
        return [self._spec]

    def get_spec(self, symbol: str):
        return self._spec

    def get_latest_quote(self, symbol: str):
        return self._quote

    def get_quote_age_seconds(self, symbol: str) -> float:
        return 0.1

    def set_watchlist(self, symbols) -> None:
        pass


def _make_ohlc_df(
    start_iso: str,
    freq: str,
    rows: list[tuple[float, float, float, float]],
) -> pd.DataFrame:
    dts = pd.date_range(start_iso, periods=len(rows), freq=freq, tz="UTC")
    return pd.DataFrame(
        {
            "datetime": dts,
            "open": [r[0] for r in rows],
            "high": [r[1] for r in rows],
            "low": [r[2] for r in rows],
            "close": [r[3] for r in rows],
            "volume": [100.0] * len(rows),
        }
    )


def _mirror_df(df: pd.DataFrame, pivot: float = 200.0) -> pd.DataFrame:
    out = df.copy()
    out["open"] = pivot - df["open"].astype(float)
    out["close"] = pivot - df["close"].astype(float)
    out["high"] = pivot - df["low"].astype(float)
    out["low"] = pivot - df["high"].astype(float)
    return out


class TestCrossAuditAlpha(unittest.TestCase):
    def test_rolling_percentile_handles_empty_all_nan_and_inf_series(self) -> None:
        self.assertEqual(rolling_percentile(pd.Series(dtype=float), 0.5), 0.0)
        self.assertEqual(rolling_percentile(pd.Series([np.nan, np.nan]), 0.75), 0.0)
        self.assertEqual(rolling_percentile(pd.Series([np.inf, -np.inf, np.nan]), 0.5), 0.0)
        val = rolling_percentile(pd.Series([10.0, np.nan, 20.0, np.inf, 30.0]), 0.5)
        self.assertAlmostEqual(val, 20.0, places=6)
        self.assertAlmostEqual(rolling_percentile(pd.Series([10.0, 30.0]), 1.5), 30.0, places=6)
        self.assertAlmostEqual(rolling_percentile(pd.Series([10.0, 30.0]), -0.5), 10.0, places=6)

    def test_risk_profiles_nan_and_inf_fail_closed(self) -> None:
        for bad in (float("nan"), float("inf"), float("-inf"), -5.0, 0.0):
            sc = compute_regime_scale_factor("XAUUSDc", regime_atr_15m=bad, current_price=bad)
            self.assertEqual(sc, 1.0)
            bounds = resolve_dynamic_sl_tp_bounds(
                "BTCUSDc",
                sl_min_override=bad,
                sl_max_override=bad,
                tp_floor_override=bad,
                tp_ceiling_override=bad,
                max_tf_scale=bad,
                tp_tf_scale=bad,
                regime_atr_15m=bad,
                current_price=bad,
            )
            self.assertEqual(bounds["regime_scale"], 1.0)
            self.assertIsNone(bounds["sl_min_override"])
            for k, v in bounds.items():
                if v is not None:
                    self.assertTrue(math.isfinite(float(v)), k)
                    self.assertGreater(float(v), 0.0, k)
            self.assertGreaterEqual(bounds["sl_max_dist"], bounds["abs_min_dist"])
            self.assertGreaterEqual(bounds["tp_ceiling"], bounds["tp_floor"])

    def test_plan_profiles_extra_tf_counts_supports_dict_and_nested_list_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ov_file = Path(tmp) / "plan_ov.json"
            ov_file.write_text(
                json.dumps(
                    {
                        "XAUUSDc": {
                            "prev_ny_hours_utc": [13, 21],
                            "extra_tf_counts": [["4h", 320], ["1h", 180]],
                        },
                        "BTCUSDc": {
                            "extra_tf_counts": {"4h": 250, "15min": 400},
                        },
                    }
                ),
                encoding="utf-8",
            )
            from app.configs import plan_profiles as pp_mod

            old_cache = (pp_mod._OVERRIDE_MTIME, dict(pp_mod._OVERRIDE_CACHE))
            try:
                with patch.object(pp_mod, "PLAN_OVERRIDES_PATH", ov_file):
                    pp_mod._OVERRIDE_MTIME = -1.0
                    p_xau = get_plan_profile("XAUUSDc")
                    p_btc = get_plan_profile("BTCUSDc")
                    self.assertEqual(p_xau.prev_ny_hours_utc, (13, 21))
                    self.assertEqual(p_xau.extra_tf_counts, (("4h", 320), ("1h", 180)))
                    self.assertEqual(p_btc.extra_tf_counts, (("4h", 250), ("15min", 400)))
            finally:
                pp_mod._OVERRIDE_MTIME, pp_mod._OVERRIDE_CACHE = old_cache

    def test_liquidity_context_thin_windows_symbols_target_and_nan_safe_regime_vol(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mp = Path(tmp) / "map.json"
            mp.write_text(
                json.dumps(
                    {
                        "thin_liquidity_windows": [
                            {
                                "title": "US Index Early Close",
                                "currencies": [],
                                "symbols": ["USTECc"],
                                "start_utc": "2026-12-24T17:00:00+00:00",
                                "end_utc": "2026-12-24T21:00:00+00:00",
                                "min_pool_score": 3.85,
                            }
                        ],
                        "symbols": {
                            "USTECc": {
                                "regime_volatility": {
                                    "atr_15m_med": float("nan"),
                                    "atr_15m_p85": float("inf"),
                                    "regime_scale": float("nan"),
                                    "last_price": float("inf"),
                                }
                            }
                        },
                    },
                    allow_nan=True,
                ),
                encoding="utf-8",
            )
            at_ts = pd.Timestamp("2026-12-24T18:00:00Z")
            sc_idx, note_idx = liquidity_context.get_effective_min_pool_score(
                "USTECc", 21500.0, at_ts, map_path=mp
            )
            sc_fx, note_fx = liquidity_context.get_effective_min_pool_score(
                "EURUSDc", 1.1000, at_ts, map_path=mp
            )
            self.assertAlmostEqual(sc_idx, 3.85, places=4)
            self.assertIn("thin_liquidity:US Index Early Close", note_idx or "")
            self.assertIsNone(note_fx)
            self.assertLess(sc_fx, 3.85)

            rv = liquidity_context.get_symbol_regime_volatility("USTECc", current_price=21500.0, map_path=mp)
            self.assertIsNone(rv["atr_15m_med"])
            self.assertIsNone(rv["atr_15m_p85"])
            self.assertEqual(rv["regime_scale"], 1.0)
            self.assertIsNone(rv["last_price"])

    def test_detect_poi_zones_by_kind_fails_closed_on_unknown_and_preserves_symmetry(self) -> None:
        rows: list[tuple[float, float, float, float]] = [(100.0, 101.0, 99.0, 100.5)] * 20
        rows[10] = (101.0, 101.5, 99.2, 99.5)
        rows[11] = (99.5, 104.0, 99.4, 103.8)
        rows[12] = (103.8, 106.0, 102.5, 105.6)
        bull_df = _make_ohlc_df("2026-12-01T00:00:00Z", "1h", rows)
        bear_df = _mirror_df(bull_df, pivot=200.0)

        for unknown_kind in ("key_liquidity_sfp", "smc_poi_stack", "non_existent_poi"):
            self.assertEqual(detect_poi_zones_by_kind(bull_df, "buy", unknown_kind, left=2), [])
            self.assertEqual(detect_poi_zones_by_kind(bear_df, "sell", unknown_kind, left=2), [])

        for valid_kind in ("order_block", "ob_only", "fvg", "fvg_only", "ob_and_fvg"):
            zb = detect_poi_zones_by_kind(bull_df, "buy", valid_kind, left=2)
            zs = detect_poi_zones_by_kind(bear_df, "sell", valid_kind, left=2)
            self.assertEqual(len(zb), len(zs), valid_kind)
            for b_item, s_item in zip(zb, zs):
                self.assertAlmostEqual(b_item.lower, 200.0 - s_item.upper, places=6)
                self.assertAlmostEqual(b_item.upper, 200.0 - s_item.lower, places=6)

    def test_evaluate_flow_context_gate_key_liquidity_sfp_matches_sfp_sweep(self) -> None:
        origin = TrendOrigin(
            bias="buy",
            origin_price=100.0,
            origin_time=None,
            origin_bar_idx=0,
            choch_bar_idx=None,
            leg_count=1,
            dist_from_origin_atr=1.0,
            origin_swept=False,
            provisional=False,
        )
        active_box = AccumulationBox(
            tf="1h",
            tf_minutes=60.0,
            box_low=98.0,
            box_high=102.0,
            box_width_atr=1.4,
            bar_count=18,
            duration_minutes=1080.0,
            status="ACTIVE",
            breakout_bar_idx=None,
            elapsed_since_breakout_mins=0.0,
            effect_window_mins=540.0,
        )
        snap_inside = MarketContextSnapshot(
            macro_bias="buy",
            setup_bias="buy",
            trigger_bias="buy",
            origin=origin,
            phase="ACCUMULATION_COMPRESSION",
            ema21_stretch_atr=0.2,
            has_exhaustion_div=False,
            accumulation=LargestAccumulationContext(
                largest_box=active_box,
                all_boxes=(active_box,),
                price_inside_largest=True,
                in_effect_window=False,
            ),
        )
        d_sfp = evaluate_flow_context_gate(snap_inside, poi_kind="sfp_sweep", side="buy", trigger_tf="15min")
        d_key = evaluate_flow_context_gate(snap_inside, poi_kind="key_liquidity_sfp", side="buy", trigger_tf="15min")
        self.assertFalse(d_sfp.allowed)
        self.assertFalse(d_key.allowed)
        self.assertEqual(d_sfp.reason, d_key.reason)

        for status, side_blocked, side_allowed in (("BROKEN_UP", "buy", "sell"), ("BROKEN_DOWN", "sell", "buy")):
            brk_box = AccumulationBox(
                tf="1h",
                tf_minutes=60.0,
                box_low=98.0,
                box_high=102.0,
                box_width_atr=1.4,
                bar_count=18,
                duration_minutes=1080.0,
                status=status,
                breakout_bar_idx=20,
                elapsed_since_breakout_mins=60.0,
                effect_window_mins=540.0,
            )
            snap_brk = MarketContextSnapshot(
                macro_bias=side_blocked,
                setup_bias=side_blocked,
                trigger_bias=side_blocked,
                origin=origin,
                phase="INITIATION",
                ema21_stretch_atr=0.8,
                has_exhaustion_div=False,
                accumulation=LargestAccumulationContext(
                    largest_box=brk_box,
                    all_boxes=(brk_box,),
                    price_inside_largest=False,
                    in_effect_window=True,
                ),
            )
            self.assertFalse(
                evaluate_flow_context_gate(snap_brk, poi_kind="key_liquidity_sfp", side=side_blocked, trigger_tf="15min").allowed
            )
            self.assertTrue(
                evaluate_flow_context_gate(snap_brk, poi_kind="key_liquidity_sfp", side=side_allowed, trigger_tf="15min").allowed
            )

    def test_smc_auto_manager_and_engine_flow_delegation_methods(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "iso.sqlite3")
            store.initialize()
            md = _DummyMarketData("XAUUSDc", 2650.0)
            svc = PaperTradingService(store, md, isolated_paper_label="TEST")
            from types import SimpleNamespace

            fake_exp = SimpleNamespace(runners={"X1": object(), "E1": object()})
            mgr = SMCAutoManager(
                store,
                md,
                md.settings,
                svc,
                active_symbols=["XAUUSDc"],
                experimental_flows=fake_exp,
            )
            self.assertTrue(mgr._flow_delegated_to_unified("XAUUSDc", 1))
            self.assertFalse(mgr._flow_delegated_to_unified("XAUUSDc", 2))
            self.assertTrue(mgr._flow_delegated_to_unified("EURUSDc", 2))

            eng = mgr.get_engine("XAUUSDc")
            self.assertIsNotNone(eng)
            assert isinstance(eng, SMCAutoEngine)
            self.assertTrue(eng._flow_delegated_to_unified(1))
            self.assertFalse(eng._flow_delegated_to_unified(2))

            mgr_none = SMCAutoManager(
                store,
                md,
                md.settings,
                svc,
                active_symbols=["XAUUSDc"],
                experimental_flows=None,
            )
            self.assertFalse(mgr_none._flow_delegated_to_unified("XAUUSDc", 1))

    def test_experimental_sfp_sweep_enforces_session_window_and_status_l2_caps(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "e1.sqlite3"
            md = _DummyMarketData("EURUSDc", 1.1020)
            cfg = ExperimentalFlowConfig(
                flow_id="E1",
                name="EUR E1 Test",
                poi_kind="key_liquidity_sfp",
                symbol="EURUSDc",
                enabled=True,
                trigger_tf="30min",
                setup_tf="1h",
                macro_tf="4h",
                london_ny_only=True,
                db_path=str(db_path),
                live_mode=False,
            )
            runner = ExperimentalFlowRunner(
                cfg,
                md,
                md.settings,
                journal_path=Path(tmp) / "journal.jsonl",
            )
            st_dict = runner.snapshot()
            self.assertAlmostEqual(st_dict["constants"]["max_sl_atr"], float(MAX_SL_ATR_L2), places=4)
            self.assertAlmostEqual(st_dict["constants"]["max_sl_chase_atr"], float(MAX_SL_CHASE_ATR_L2), places=4)
            self.assertFalse(st_dict["constants"]["antitrap_shield"])

            trig_rows = [(1.1010, 1.1020, 1.1000, 1.1015)] * 35
            trig_df = _make_ohlc_df("2026-12-21T10:00:00Z", "30min", trig_rows)
            setup_df = _make_ohlc_df("2026-12-19T00:00:00Z", "1h", [(1.1000, 1.1030, 1.0990, 1.1015)] * 40)
            macro_df = _make_ohlc_df("2026-12-10T00:00:00Z", "4h", [(1.1000, 1.1050, 1.0980, 1.1020)] * 40)
            asia_bar_open = pd.Timestamp("2026-12-22T02:30:00Z")
            runner._evaluate_sfp_sweep(
                quote=md._quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_df=macro_df,
                macro_bias="buy",
                latest_ts=asia_bar_open,
                allow_open=True,
                use_live=False,
                origin_tag="auto_e1",
            )
            self.assertIn("🌙 Chờ phiên", runner._latest_status)
            self.assertEqual(len(runner.store.get_open_positions()), 0)

    def test_experimental_smc_poi_stack_never_bypasses_mss_on_weekends(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "b1_wknd.sqlite3"
            md = _DummyMarketData("EURUSDc", 1.1050)
            cfg = ExperimentalFlowConfig(
                flow_id="B1",
                name="B1 Weekend Test",
                poi_kind="smc_poi_stack",
                symbol="EURUSDc",
                enabled=True,
                trigger_tf="5min",
                setup_tf="1h",
                macro_tf="4h",
                london_ny_only=False,
                weekend_require_mss=False,
                ob_only=False,
                enable_fvg_inducement_shield=False,
                db_path=str(db_path),
                live_mode=False,
            )
            runner = ExperimentalFlowRunner(
                cfg,
                md,
                md.settings,
                journal_path=Path(tmp) / "journal.jsonl",
            )
            self.assertTrue(runner.snapshot()["constants"]["antitrap_shield"])

            s_rows = [(1.1000, 1.1010, 1.0990, 1.1002)] * 40
            s_rows[20] = (1.1005, 1.1008, 1.0985, 1.0988)
            s_rows[21] = (1.0988, 1.1045, 1.0987, 1.1042)
            s_rows[22] = (1.1042, 1.1070, 1.1025, 1.1065)
            for k in range(23, 40):
                s_rows[k] = (1.1050, 1.1065, 1.1040, 1.1055)
            setup_df = _make_ohlc_df("2026-12-18T00:00:00Z", "1h", s_rows)

            t_rows = [(1.1020, 1.1024, 1.1016, 1.1020)] * 50
            t_rows[-1] = (1.1020, 1.1022, 1.1000, 1.1021)
            trig_df = _make_ohlc_df("2026-12-19T10:00:00Z", "5min", t_rows)
            sat_latest_ts = pd.Timestamp(trig_df.iloc[-1]["datetime"])
            self.assertEqual((sat_latest_ts + pd.Timedelta(minutes=5)).weekday(), 5)

            runner._setup_bias = "buy"
            runner._evaluate_smc_poi_stack(
                quote=md._quote,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_bias="buy",
                latest_ts=sat_latest_ts,
                allow_open=True,
                use_live=False,
                origin_tag="auto_b1",
            )
            self.assertEqual(len(runner.store.get_open_positions()), 0)

    def test_build_daily_liquidity_map_zero_lookahead_at_as_of_utc(self) -> None:
        f15 = _make_ohlc_df(
            "2026-12-20T08:00:00Z",
            "15min",
            [
                (2640.0, 2645.0, 2638.0, 2642.0),
                (2642.0, 2646.0, 2640.0, 2644.0),
                (2644.0, 2648.0, 2642.0, 2646.0),
                (2646.0, 2651.0, 2645.0, 2650.0),
                (2650.0, 9999.0, 2649.0, 9999.0),
            ],
        )
        f1h_rows = [(2630.0, 2640.0, 2620.0, 2635.0)] * 29 + [
            (2635.0, 2652.0, 2634.0, 2650.0),
            (2650.0, 9999.0, 2648.0, 9999.0),
        ]
        f1h = _make_ohlc_df("2026-12-19T05:00:00Z", "1h", f1h_rows)
        res = extract_symbol_map(
            "XAUUSDc",
            {"15min": f15, "1h": f1h},
            as_of_utc="2026-12-20T09:00:00Z",
        )
        self.assertEqual(res["last_price"], 2650.0)
        for kl in res.get("key_levels", []):
            self.assertLess(float(kl["price"]), 5000.0)

    def test_backtest_merge_ohlcv_from_ticks_excludes_unclosed_bar_within_2_seconds(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            frames: dict[str, pd.DataFrame] = {}
            start_utc = pd.Timestamp("2026-12-20T09:45:00Z")
            stream = SymbolPriceStream("XAUUSDc", frames, start_utc, Path(tmp))
            t0 = int(pd.Timestamp("2026-12-20T10:00:01Z").timestamp() * 1000)
            t1 = int(pd.Timestamp("2026-12-20T10:14:59Z").timestamp() * 1000)
            stream.tick_msc = np.array([t0, t1], dtype=np.int64)
            stream.tick_bid = np.array([2650.0, 2655.0], dtype=np.float64)
            stream.tick_ask = np.array([2650.2, 2655.2], dtype=np.float64)

            _merge_ohlcv_from_ticks(frames, stream, {"15min"})
            self.assertTrue(frames.get("15min", pd.DataFrame()).empty)

            t2 = int(pd.Timestamp("2026-12-20T10:15:00Z").timestamp() * 1000)
            stream.tick_msc = np.array([t0, t1, t2], dtype=np.int64)
            stream.tick_bid = np.array([2650.0, 2655.0, 2654.0], dtype=np.float64)
            stream.tick_ask = np.array([2650.2, 2655.2, 2654.2], dtype=np.float64)
            _merge_ohlcv_from_ticks(frames, stream, {"15min"})
            merged_15 = frames.get("15min", pd.DataFrame())
            self.assertEqual(len(merged_15), 1)
            self.assertEqual(pd.Timestamp(merged_15.iloc[0]["datetime"]), pd.Timestamp("2026-12-20T10:00:00Z"))

    def test_backtest_readonly_db_carry_no_wal_mutation_and_no_200_row_truncation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            live_db = tmp_dir / "paper_trading.sqlite3"
            conn = sqlite3.connect(live_db)
            conn.execute("PRAGMA journal_mode = DELETE")
            conn.execute(
                "CREATE TABLE open_positions ("
                "position_id TEXT PRIMARY KEY, symbol TEXT, side TEXT, volume TEXT, "
                "entry_price TEXT, stop_loss TEXT, take_profit TEXT, opened_at_msc INTEGER, margin_used TEXT)"
            )
            conn.execute(
                "CREATE TABLE closed_trades ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, position_id TEXT, symbol TEXT, side TEXT, volume TEXT, "
                "entry_price TEXT, stop_loss TEXT, take_profit TEXT, opened_at_msc INTEGER, margin_used TEXT, "
                "exit_price TEXT, closed_at_msc INTEGER, reason TEXT, realized_pnl TEXT)"
            )
            conn.execute(
                "CREATE TABLE paper_position_owners (position_id TEXT PRIMARY KEY, origin TEXT)"
            )
            conn.execute(
                "CREATE TABLE paper_symbol_auto_state (symbol TEXT PRIMARY KEY, trigger_tf TEXT, swing_left INTEGER)"
            )
            conn.execute(
                "INSERT INTO paper_symbol_auto_state (symbol, trigger_tf, swing_left) VALUES ('XAUUSDc', '5min', 3)"
            )

            cutoff_ts = pd.Timestamp("2026-12-15T00:00:00Z")
            cutoff_ms = int(cutoff_ts.timestamp() * 1000)
            carry_close_ms = cutoff_ms + 3_600_000
            conn.execute(
                "INSERT INTO closed_trades (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, "
                "opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl) "
                "VALUES (?, 'XAUUSDc', 'buy', '0.02', '2650.0', '2640.0', '2666.0', ?, '0', '2666.0', ?, 'take_profit', '32.0')",
                ("carry_pos_1", cutoff_ms - 1_800_000, carry_close_ms),
            )
            conn.execute(
                "INSERT INTO paper_position_owners (position_id, origin) VALUES ('carry_pos_1', 'auto_x1')"
            )
            for idx in range(245):
                pid = f"post_pos_{idx}"
                op_ms = cutoff_ms + 7_200_000 + idx * 60_000
                cl_ms = op_ms + 30_000
                conn.execute(
                    "INSERT INTO closed_trades (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, "
                    "opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl) "
                    "VALUES (?, 'XAUUSDc', 'buy', '0.02', '2650.0', '2640.0', '2666.0', ?, '0', '2640.0', ?, 'stop_loss', '-20.0')",
                    (pid, op_ms, cl_ms),
                )
                conn.execute(
                    "INSERT INTO paper_position_owners (position_id, origin) VALUES (?, 'auto_x7')",
                    (pid,),
                )
            conn.commit()
            conn.close()

            before_bytes = live_db.read_bytes()
            carry_res = _resolve_db_carry_busy_until(
                "XAUUSDc", "X1", cutoff_ts, live_mode=True, data_dir=tmp_dir
            )
            rows_txt = _load_actual_db_trades("XAUUSDc", "X1", cutoff_ts, data_dir=tmp_dir)
            st_ro = _read_symbol_auto_state_readonly(live_db, "XAUUSDc")

            self.assertEqual(carry_res, pd.Timestamp(carry_close_ms, unit="ms", tz="UTC"))
            self.assertEqual(len(rows_txt), 1)
            self.assertIn("[Live]", rows_txt[0])
            self.assertIsNotNone(st_ro)
            self.assertEqual(st_ro.trigger_tf, "5min")
            self.assertEqual(st_ro.swing_left, 3)
            self.assertFalse((tmp_dir / "paper_trading.sqlite3-wal").exists())
            self.assertFalse((tmp_dir / "paper_trading.sqlite3-shm").exists())
            self.assertEqual(live_db.read_bytes(), before_bytes)

    def test_opposing_htf_ob_gate_activates_at_exact_25_bars_and_symmetric(self) -> None:
        h1_rows = [(100.0, 101.0, 99.2, 100.2)] * 25
        h1_rows[12] = (100.0, 100.8, 98.2, 99.8)
        h1_rows[18] = (99.8, 102.5, 99.5, 102.2)
        h1_rows[19] = (102.2, 102.3, 97.2, 97.5)
        h1_rows[20] = (97.5, 98.0, 95.0, 95.2)
        for k in range(21, 25):
            h1_rows[k] = (96.0, 97.0, 95.5, 96.5)
        h1_sell_ob_df = _make_ohlc_df("2026-12-20T00:00:00Z", "1h", h1_rows)
        h1_buy_ob_df = _mirror_df(h1_sell_ob_df, pivot=200.0)

        bc = pd.Timestamp("2026-12-21T01:00:00Z")
        need_s, df1_s, cls1_s, df4_s, cls4_s = _prep_opposing_htf_ob_frames({"1h": h1_sell_ob_df}, 1.5)
        need_b, df1_b, cls1_b, df4_b, cls4_b = _prep_opposing_htf_ob_frames({"1h": h1_buy_ob_df}, 1.5)
        self.assertTrue(need_s and need_b)

        blocked_buy = _is_blocked_by_opposing_htf_ob(bc, "buy", 98.8, 2.0, 1.5, df1_s, cls1_s, df4_s, cls4_s)
        blocked_sell = _is_blocked_by_opposing_htf_ob(
            bc, "sell", 200.0 - 98.8, 2.0, 1.5, df1_b, cls1_b, df4_b, cls4_b
        )
        self.assertTrue(blocked_buy)
        self.assertEqual(blocked_buy, blocked_sell)

    def test_backtest_smc_poi_stack_flow_buy_sell_symmetry_on_synthetic_frames(self) -> None:
        m_rows: list[tuple[float, float, float, float]] = []
        base_m = [90.0, 92.0, 95.0, 93.0, 91.0, 94.0, 98.0, 96.0, 94.0, 97.0, 102.0, 100.0, 98.0, 101.0, 106.0]
        for v in base_m:
            m_rows.append((v - 0.5, v + 1.2, v - 1.2, v + 0.5))
        while len(m_rows) < 25:
            v = 104.0 + 0.1 * len(m_rows)
            m_rows.append((v - 0.4, v + 0.8, v - 0.8, v + 0.4))
        m_bull = _make_ohlc_df("2026-12-10T00:00:00Z", "4h", m_rows)

        s_rows: list[tuple[float, float, float, float]] = []
        for idx in range(35):
            w = 96.0 + 0.25 * idx + (1.2 if idx % 4 in (1, 2) else -0.6)
            s_rows.append((w - 0.3, w + 0.8, w - 0.8, w + 0.3))
        s_rows[28] = (103.5, 103.8, 101.8, 102.0)
        s_rows[29] = (102.0, 105.6, 101.9, 105.4)
        s_rows[30] = (105.4, 107.2, 104.5, 106.9)
        for idx in range(31, 35):
            s_rows[idx] = (106.0, 106.8, 105.2, 106.2)
        s_bull = _make_ohlc_df("2026-12-13T00:00:00Z", "1h", s_rows)

        t_rows: list[tuple[float, float, float, float]] = []
        for idx in range(80):
            p = 105.8 - 0.02 * (idx % 10)
            t_rows.append((p, p + 0.35, p - 0.35, p - 0.05))
        t_rows[68] = (104.6, 105.0, 104.3, 104.8)
        t_rows[69] = (104.8, 105.4, 104.6, 105.2)
        t_rows[70] = (105.2, 104.9 + 0.4, 104.1, 104.3)
        t_rows[71] = (104.3, 104.5, 103.2, 103.5)
        t_rows[72] = (103.5, 106.0, 103.4, 105.8)
        for idx in range(73, 80):
            t_rows[idx] = (105.8, 108.5, 105.6, 108.2)
        t_bull = _make_ohlc_df("2026-12-14T06:00:00Z", "5min", t_rows)

        m_bear = _mirror_df(m_bull, pivot=250.0)
        s_bear = _mirror_df(s_bull, pivot=250.0)
        t_bear = _mirror_df(t_bull, pivot=250.0)

        with tempfile.TemporaryDirectory() as tmp:
            start_utc = pd.Timestamp("2026-12-14T08:00:00Z")
            frames_bull = {"5min": t_bull, "15min": t_bull, "1h": s_bull, "4h": m_bull}
            frames_bear = {"5min": t_bear, "15min": t_bear, "1h": s_bear, "4h": m_bear}
            stream_bull = SymbolPriceStream("USOILc", frames_bull, start_utc, Path(tmp))
            stream_bear = SymbolPriceStream("USOILc", frames_bear, start_utc, Path(tmp))

            tr_buy = backtest_smc_poi_stack_flow(
                "USOILc",
                "X1_TEST",
                "5min",
                "1h",
                "4h",
                frames_bull,
                stream_bull,
                [],
                start_utc,
                swing_left=2,
                disp_mult=0.45,
                buf_mult=0.5,
                primary_rr=1.5,
                max_chase=3.0,
                max_mss_body=4.0,
                ob_only=True,
                enable_fvg_inducement_shield=False,
                london_ny_only=False,
                align_setup=False,
                live_cent_mode=False,
            )
            tr_sell = backtest_smc_poi_stack_flow(
                "USOILc",
                "X1_TEST",
                "5min",
                "1h",
                "4h",
                frames_bear,
                stream_bear,
                [],
                start_utc,
                swing_left=2,
                disp_mult=0.45,
                buf_mult=0.5,
                primary_rr=1.5,
                max_chase=3.0,
                max_mss_body=4.0,
                ob_only=True,
                enable_fvg_inducement_shield=False,
                london_ny_only=False,
                align_setup=False,
                live_cent_mode=False,
            )
            self.assertEqual(len(tr_buy), len(tr_sell))
            for b_tr, s_tr in zip(tr_buy, tr_sell):
                self.assertEqual(b_tr.side, "buy")
                self.assertEqual(s_tr.side, "sell")
                self.assertEqual(b_tr.entry_utc, s_tr.entry_utc)

            tr_cd = backtest_smc_poi_stack_flow(
                "USOILc",
                "X1_CD",
                "5min",
                "1h",
                "4h",
                frames_bull,
                stream_bull,
                [],
                start_utc,
                swing_left=2,
                disp_mult=0.45,
                buf_mult=0.5,
                primary_rr=1.5,
                max_chase=3.0,
                max_mss_body=4.0,
                ob_only=True,
                enable_fvg_inducement_shield=False,
                london_ny_only=False,
                align_setup=False,
                same_side_sl_cooldown_hours=12.0,
                live_cent_mode=False,
            )
            self.assertLessEqual(len(tr_cd), len(tr_buy))

    def test_experimental_update_flow_config_covers_every_dataclass_field_and_snapshot(self) -> None:
        from dataclasses import fields
        from app.config import Settings

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            seed_path = tmp_path / "single_flows.json"
            md = _DummyMarketData("XAUUSDc", 2650.0)
            settings = Settings(_env_file=None, paper_db_path=str(tmp_path / "main.sqlite3"))
            mgr = create_isolated_experimental_flow_manager(
                tmp_path, ExperimentalFlowManager, md, settings, config_path=seed_path
            )
            for fid, r in mgr.runners.items():
                r.config.db_path = str(tmp_path / f"{fid.lower()}.sqlite3")

            all_cfg_fields = {f.name for f in fields(ExperimentalFlowConfig)}
            snap0 = mgr.runners["X1"].snapshot()
            self.assertTrue(all_cfg_fields.issubset(set(snap0.keys())))

            new_db = str(tmp_path / "x1_custom.sqlite3")
            snap = mgr.update_flow_config(
                "X1",
                name="X1 Custom Name",
                poi_kind="breaker_ob",
                db_path=new_db,
                initial_balance=125.5,
                counter_htf_min_macro_stretch_atr=1.65,
                max_macro_adx=24.5,
                max_setup_adx=31.5,
                bb_period=22,
                bb_std=2.25,
                min_setup_e21_stretch_atr=1.35,
                d1_trend_align_adx=26.0,
                late_session_start_utc=16,
                late_session_max_setup_e21_stretch_atr=1.45,
                ob_only=False,
                composite_poi=True,
                enable_fvg_inducement_shield=True,
                weekend_require_mss=True,
                trigger_invalidation=True,
                min_opposing_rr=1.35,
                max_opposing_rr=2.25,
                macro_swing_left=4,
            )
            self.assertEqual(snap["name"], "X1 Custom Name")
            self.assertEqual(snap["poi_kind"], "breaker_ob")
            self.assertEqual(snap["db_path"], new_db)
            self.assertAlmostEqual(snap["initial_balance"], 125.5)
            self.assertAlmostEqual(snap["counter_htf_min_macro_stretch_atr"], 1.65)
            self.assertAlmostEqual(snap["max_macro_adx"], 24.5)
            self.assertAlmostEqual(snap["max_setup_adx"], 31.5)
            self.assertEqual(snap["bb_period"], 22)
            self.assertAlmostEqual(snap["bb_std"], 2.25)
            self.assertAlmostEqual(snap["min_setup_e21_stretch_atr"], 1.35)
            self.assertAlmostEqual(snap["d1_trend_align_adx"], 26.0)
            self.assertEqual(snap["late_session_start_utc"], 16)
            self.assertAlmostEqual(snap["late_session_max_setup_e21_stretch_atr"], 1.45)
            self.assertFalse(snap["ob_only"])
            self.assertTrue(snap["composite_poi"])
            self.assertTrue(snap["enable_fvg_inducement_shield"])
            self.assertTrue(snap["weekend_require_mss"])
            self.assertTrue(snap["trigger_invalidation"])
            self.assertAlmostEqual(snap["min_opposing_rr"], 1.35)
            self.assertAlmostEqual(snap["max_opposing_rr"], 2.25)
            self.assertEqual(snap["macro_swing_left"], 4)

            snap_cleared = mgr.update_flow_config(
                "X1",
                clear_counter_htf_min_macro_stretch_atr=True,
                max_macro_adx=None,
                clear_max_setup_adx=True,
                d1_trend_align_adx=None,
                clear_late_session_start_utc=True,
                late_session_max_setup_e21_stretch_atr=None,
                clear_min_opposing_rr=True,
                max_opposing_rr=None,
                clear_macro_swing_left=True,
            )
            for nullable_fld in (
                "counter_htf_min_macro_stretch_atr",
                "max_macro_adx",
                "max_setup_adx",
                "d1_trend_align_adx",
                "late_session_start_utc",
                "late_session_max_setup_e21_stretch_atr",
                "min_opposing_rr",
                "max_opposing_rr",
                "macro_swing_left",
            ):
                self.assertIsNone(snap_cleared[nullable_fld], nullable_fld)

            with self.assertRaises(ValueError):
                mgr.update_flow_config("X1", min_opposing_rr=2.5, max_opposing_rr=1.5)
            with self.assertRaises(ValueError):
                mgr.update_flow_config("X1", poi_kind="unknown_poi_xyz")

            snap_ema = mgr.update_flow_config("X3", poi_kind="ema_pullback")
            self.assertTrue(snap_ema["align_setup_bias"])

    def test_experimental_save_overrides_unified_seed_vs_split_xau_btc_backward_compat(self) -> None:
        from app.config import Settings

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            unified_seed = tmp_path / "flows_seed.json"
            md = _DummyMarketData("XAUUSDc", 2650.0)
            settings = Settings(_env_file=None, paper_db_path=str(tmp_path / "main.sqlite3"))

            mgr_unified = create_isolated_experimental_flow_manager(
                tmp_path,
                ExperimentalFlowManager,
                md,
                settings,
                config_path=unified_seed,
                btc_config_path=unified_seed,
            )
            for fid, r in mgr_unified.runners.items():
                r.config.db_path = str(tmp_path / f"u_{fid.lower()}.sqlite3")

            mgr_unified.update_flow_config("B2", primary_rr=1.85)
            saved_unified = json.loads(unified_seed.read_text(encoding="utf-8"))
            expected_all_ids = {c.flow_id for c in DEFAULT_EXPERIMENTAL_FLOWS}
            self.assertEqual(set(saved_unified.keys()), expected_all_ids)
            self.assertIn("X1", saved_unified)
            self.assertIn("T1", saved_unified)
            self.assertAlmostEqual(saved_unified["B2"]["primary_rr"], 1.85)

            xau_split = tmp_path / "xau_only.json"
            btc_split = tmp_path / "btc_only.json"
            extra_split = tmp_path / "extra_only.json"
            mgr_split = create_isolated_experimental_flow_manager(
                tmp_path,
                ExperimentalFlowManager,
                md,
                settings,
                config_path=xau_split,
                btc_config_path=btc_split,
                extra_config_path=extra_split,
            )
            for fid, r in mgr_split.runners.items():
                r.config.db_path = str(tmp_path / f"s_{fid.lower()}.sqlite3")
            mgr_split.update_flow_config("X7", primary_rr=1.95)
            xau_data = json.loads(xau_split.read_text(encoding="utf-8"))
            btc_data = json.loads(btc_split.read_text(encoding="utf-8"))
            extra_data = json.loads(extra_split.read_text(encoding="utf-8"))
            self.assertTrue(all(k.startswith("X") for k in xau_data))
            self.assertTrue(all(k.startswith("B") for k in btc_data))
            self.assertIn("T1", extra_data)
            self.assertNotIn("X1", btc_data)

    def test_smc_strategy_context_tf_minutes_covers_all_23_valid_timeframes_and_aliases(self) -> None:
        expected_mins = {
            "1min": 1.0,
            "2min": 2.0,
            "3min": 3.0,
            "4min": 4.0,
            "5min": 5.0,
            "6min": 6.0,
            "9min": 9.0,
            "10min": 10.0,
            "12min": 12.0,
            "15min": 15.0,
            "20min": 20.0,
            "30min": 30.0,
            "45min": 45.0,
            "1h": 60.0,
            "2h": 120.0,
            "3h": 180.0,
            "4h": 240.0,
            "6h": 360.0,
            "8h": 480.0,
            "12h": 720.0,
            "1d": 1440.0,
            "1w": 10080.0,
            "1M": 43200.0,
        }
        self.assertEqual(set(expected_mins.keys()), VALID_STRATEGY_TIMEFRAMES)
        for tf, mins in expected_mins.items():
            self.assertEqual(_context_tf_mins(tf), mins, tf)

        for alias, mins in (
            ("1m", 1.0),
            ("2m", 2.0),
            ("4m", 4.0),
            ("6m", 6.0),
            ("10m", 10.0),
            ("12m", 12.0),
            ("20m", 20.0),
            ("45m", 45.0),
            ("6H", 360.0),
            ("8H", 480.0),
            ("12H", 720.0),
            ("1W", 10080.0),
            ("1M", 43200.0),
        ):
            self.assertEqual(_context_tf_mins(alias), mins, alias)

        rows_box = []
        for idx in range(40):
            if idx % 2 == 0:
                rows_box.append((100.2, 101.0, 99.1, 100.8))
            else:
                rows_box.append((100.8, 100.9, 99.0, 99.3))
        df_6h = _make_ohlc_df("2026-11-01T00:00:00Z", "6h", rows_box)
        box_6h = _detect_accumulation_box_on_frame(df_6h, "6h")
        self.assertIsNotNone(box_6h)
        assert box_6h is not None
        self.assertEqual(box_6h.tf_minutes, 360.0)
        self.assertEqual(box_6h.duration_minutes, box_6h.bar_count * 360.0)

    def test_experimental_runner_same_side_sl_cooldown_blocks_same_side_only(self) -> None:
        from decimal import Decimal

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "cd.sqlite3"
            md = _DummyMarketData("EURUSDc", 1.1020)
            cfg = ExperimentalFlowConfig(
                flow_id="X4",
                name="Cooldown Test",
                poi_kind="breaker_ob",
                symbol="EURUSDc",
                trigger_tf="15min",
                setup_tf="1h",
                macro_tf="4h",
                same_side_sl_cooldown_hours=6.0,
                db_path=str(db_path),
                live_mode=False,
            )
            runner = ExperimentalFlowRunner(cfg, md, md.settings, journal_path=Path(tmp) / "j.jsonl")
            ref_ts = pd.Timestamp("2026-12-20T12:00:00Z")
            ref_ms = int(ref_ts.timestamp() * 1000)
            pos = PaperPosition(
                position_id="sl_pos_1",
                symbol="EURUSDc",
                side="buy",
                volume=Decimal("0.05"),
                entry_price=Decimal("1.10500"),
                stop_loss=Decimal("1.10200"),
                take_profit=Decimal("1.11000"),
                opened_at_msc=ref_ms - 7_200_000,
                margin_used=Decimal("10.0"),
            )
            runner.store.open_position(pos, origin="auto_x4")
            runner.store.close_position(
                "sl_pos_1",
                PaperTrade(
                    position=pos,
                    exit_price=Decimal("1.10200"),
                    closed_at_msc=ref_ms - 3_600_000,
                    reason="stop_loss",
                    realized_pnl=Decimal("-15.0"),
                ),
            )
            self.assertTrue(
                runner._is_in_same_side_sl_cooldown("buy", ref_ts, use_live=False, origin_tag="auto_x4")
            )
            self.assertFalse(
                runner._is_in_same_side_sl_cooldown("sell", ref_ts, use_live=False, origin_tag="auto_x4")
            )
            self.assertFalse(
                runner._is_in_same_side_sl_cooldown(
                    "buy",
                    ref_ts + pd.Timedelta(hours=7),
                    use_live=False,
                    origin_tag="auto_x4",
                )
            )

    def test_beta_adversarial_post_partial_monotonic_sl_clamping_near_current_price_buy_and_sell(self) -> None:
        from decimal import Decimal
        from types import SimpleNamespace
        from unittest.mock import MagicMock
        from app.config import Settings
        from app.lifecycle_contract import ACTION_EXTEND, NearTpDecision

        class _StubMT5:
            TRADE_ACTION_SLTP = 6
            TRADE_ACTION_DEAL = 1
            TRADE_RETCODE_DONE = 10009
            ORDER_TYPE_BUY = 0
            ORDER_TYPE_SELL = 1

            def __init__(self) -> None:
                self.positions: list = []
                self.calls: list[dict] = []

            def positions_get(self, ticket=None, symbol=None):
                out = list(self.positions)
                if ticket is not None:
                    out = [p for p in out if int(p.ticket) == int(ticket)]
                return out

            def order_send(self, req: dict):
                self.calls.append(dict(req))
                return SimpleNamespace(retcode=self.TRADE_RETCODE_DONE, comment="done")

            def symbol_info(self, symbol: str):
                return SimpleNamespace(digits=2, trade_tick_size=0.01, point=0.01, filling_mode=2)

            def account_info(self):
                return SimpleNamespace(currency="USD", balance=4000.0, equity=4000.0, margin=0.0, margin_free=4000.0)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            live_db = tmp_path / "adv_live.sqlite3"
            store = PaperStore(live_db)
            store.initialize(Decimal("4000"))
            settings = Settings(_env_file=None, paper_db_path=str(live_db), ohlcv_dir=str(tmp_path / "ohlcv"), mt5_trading_enabled=True)
            md = MagicMock()
            md.get_latest_quote.return_value = None
            md.get_symbols.return_value = []
            live_svc = LiveMT5TradingService(settings=settings, store=store, market_data=md)
            stub_mt5 = _StubMT5()
            live_svc._mt5 = stub_mt5
            live_svc._initialized = True

            stub_mt5.positions = [
                SimpleNamespace(
                    ticket=701,
                    symbol="XAUUSDc",
                    type=_StubMT5.ORDER_TYPE_BUY,
                    volume=0.04,
                    price_open=2600.00,
                    sl=2614.00,
                    tp=2620.00,
                    time_msc=1765000000000,
                    comment="SMC_auto_x2",
                    magic=live_svc.magic,
                ),
                SimpleNamespace(
                    ticket=702,
                    symbol="XAUUSDc",
                    type=_StubMT5.ORDER_TYPE_SELL,
                    volume=0.04,
                    price_open=2600.00,
                    sl=2586.00,
                    tp=2580.00,
                    time_msc=1765000000000,
                    comment="SMC_auto_x2",
                    magic=live_svc.magic,
                ),
            ]

            def _overshoot_decide(**kw):
                if kw["side"] == "buy":
                    return NearTpDecision(
                        action=ACTION_EXTEND,
                        new_sl=Decimal("2619.50"),
                        new_tp=Decimal("2635.00"),
                        note="ext_buy",
                        partial_volume=Decimal("0.02"),
                        remaining_volume=Decimal("0.02"),
                        post_partial_sl=Decimal("2619.50"),
                        post_partial_tp=Decimal("2635.00"),
                        post_partial_note="part_overshoot_buy",
                    )
                return NearTpDecision(
                    action=ACTION_EXTEND,
                    new_sl=Decimal("2580.50"),
                    new_tp=Decimal("2565.00"),
                    note="ext_sell",
                    partial_volume=Decimal("0.02"),
                    remaining_volume=Decimal("0.02"),
                    post_partial_sl=Decimal("2580.50"),
                    post_partial_tp=Decimal("2565.00"),
                    post_partial_note="part_overshoot_sell",
                )

            with (
                patch("app.live_trading.mt5", stub_mt5),
                patch("app.live_trading.decide_near_tp_action", side_effect=_overshoot_decide),
                patch("app.live_trading.notify_tp_extended"),
                patch("app.live_trading.notify_position_opened"),
                patch("app.live_trading.notify_sltp_modified"),
            ):
                live_svc.process_tick(
                    Quote("XAUUSDc", 1765000015000, Decimal("2618.00"), Decimal("2618.30"), "q1")
                )
                live_svc.process_tick(
                    Quote("XAUUSDc", 1765000030000, Decimal("2581.70"), Decimal("2582.00"), "q2")
                )

            sltp_by_ticket = {
                int(c["position"]): c
                for c in stub_mt5.calls
                if c.get("action") == _StubMT5.TRADE_ACTION_SLTP
            }
            self.assertEqual(sltp_by_ticket[701]["sl"], 2614.00)
            self.assertLess(sltp_by_ticket[701]["sl"], 2618.00)
            self.assertEqual(sltp_by_ticket[702]["sl"], 2586.00)
            self.assertGreater(sltp_by_ticket[702]["sl"], 2582.00)

    def test_beta_adversarial_smc_data_quality_corrupted_ohlc_envelopes_and_nan_inf(self) -> None:
        for tf in ("2min", "6h", "1w", "1M"):
            dts = pd.date_range("2026-01-01T00:00:00Z", periods=16, freq="15min" if tf == "2min" else "6h", tz="UTC")
            rows = [(100.0, 101.0, 99.0, 100.4) for _ in range(16)]
            rows[1] = (100.0, 98.0, 99.0, 100.0)
            rows[2] = (102.5, 101.0, 99.0, 100.0)
            rows[3] = (100.0, 101.0, 99.5, 98.5)
            rows[4] = (-1.0, 101.0, 99.0, 100.0)
            rows[5] = (100.0, float("inf"), 99.0, 100.0)
            df = pd.DataFrame(
                {
                    "datetime": dts,
                    "open": [r[0] for r in rows],
                    "high": [r[1] for r in rows],
                    "low": [r[2] for r in rows],
                    "close": [r[3] for r in rows],
                }
            )
            res = filter_strategy_bars(df, tf, min_clean_bars=8)
            self.assertEqual(len(res.flagged_timestamps), 5, tf)
            self.assertEqual(len(res.frame), 10, tf)
            self.assertTrue(res.ready, tf)

    def test_beta_adversarial_boss_flow_unclosed_htf_rejection_and_ustec_usoil_causal_news(self) -> None:
        from app.boss_flow import _collect_causal_news, _filter_closed_df

        t0 = pd.Timestamp("2026-12-01T00:00:00Z")
        for tf, delta in (
            ("4h", pd.Timedelta(hours=4)),
            ("1d", pd.Timedelta(days=1)),
            ("1w", pd.Timedelta(days=7)),
            ("1M", pd.Timedelta(days=30)),
        ):
            df = pd.DataFrame(
                {
                    "datetime": [t0, t0 + delta],
                    "open": [100.0, 101.0],
                    "high": [102.0, 103.0],
                    "low": [99.0, 100.0],
                    "close": [101.0, 102.0],
                }
            )
            just_before = t0 + 2 * delta - pd.Timedelta(milliseconds=1)
            exact_close = t0 + 2 * delta
            self.assertEqual(len(_filter_closed_df(df, tf, just_before)), 1, tf)
            self.assertEqual(len(_filter_closed_df(df, tf, exact_close)), 2, tf)

        as_of = pd.Timestamp("2026-12-10T14:00:00Z")
        fake_map = {
            "news_blackout_windows": [
                {
                    "title": "Disabled USD Event",
                    "currencies": ["USD"],
                    "start_utc": "2026-12-10T13:00:00Z",
                    "enabled": False,
                },
                {
                    "title": "Future By 1 Second",
                    "currencies": ["USD"],
                    "start_utc": "2026-12-10T14:00:01Z",
                    "enabled": True,
                },
                {
                    "title": "Exact Boundary USD Event",
                    "currencies": ["USD"],
                    "start_utc": "2026-12-10T14:00:00Z",
                    "enabled": True,
                },
                {
                    "title": "Symbol Targeted Oil Inventory",
                    "currencies": [],
                    "symbols": ["USOILc"],
                    "start_utc": "2026-12-10T13:30:00Z",
                    "enabled": True,
                },
                {
                    "title": "Global ALL Holiday",
                    "currencies": ["ALL"],
                    "start_utc": "2026-12-10T12:00:00Z",
                    "enabled": True,
                },
            ]
        }
        with patch.object(liquidity_context, "load_liquidity_map", return_value=fake_map):
            ustec_items = _collect_causal_news("USTECc", as_of)
            usoil_items = _collect_causal_news("USOILc", as_of)

        self.assertEqual(
            [x["title"] for x in ustec_items],
            ["Exact Boundary USD Event", "Global ALL Holiday"],
        )
        self.assertEqual(
            [x["title"] for x in usoil_items],
            ["Exact Boundary USD Event", "Symbol Targeted Oil Inventory", "Global ALL Holiday"],
        )

    def test_beta_adversarial_roster_ssot_partial_sqlite_override_deep_merge(self) -> None:
        from tools.radartrading_ops import get_flows_roster_ssot

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            seed_path = root / "configs" / "flows_seed.json"
            seed_path.parent.mkdir(parents=True, exist_ok=True)
            seed_path.write_text(
                json.dumps(
                    {
                        "B10": {
                            "primary_rr": 1.65,
                            "displacement_mult": 0.60,
                            "buffer_atr_mult": 0.82,
                        }
                    }
                ),
                encoding="utf-8",
            )
            db_file = root / "data" / "paper_trading.sqlite3"
            db_file.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(db_file))
            try:
                conn.execute(
                    "CREATE TABLE experimental_flow_configs (flow_id TEXT PRIMARY KEY, config_json TEXT NOT NULL)"
                )
                conn.execute(
                    "INSERT INTO experimental_flow_configs (flow_id, config_json) VALUES (?, ?)",
                    ("B10", json.dumps({"displacement_mult": 0.74})),
                )
                conn.commit()
            finally:
                conn.close()

            roster = get_flows_roster_ssot(root_dir=root)
            b10 = roster["flows"]["B10"]
            self.assertAlmostEqual(float(b10["key_params"]["displacement_mult"]), 0.74)
            self.assertAlmostEqual(float(b10["key_params"]["primary_rr"]), 1.65)
            self.assertAlmostEqual(float(b10["key_params"]["buffer_atr_mult"]), 0.82)
            self.assertEqual(b10["config_sources"]["displacement_mult"], "sqlite_override")
            self.assertEqual(b10["config_sources"]["primary_rr"], "json_seed")
            self.assertEqual(b10["config_sources"]["swing_left"], "code_default")

    def test_alpha_edited_files_have_zero_comments_and_zero_docstrings(self) -> None:
        root = Path(__file__).resolve().parents[1]
        checked = [
            root / "app" / "indicators.py",
            root / "app" / "configs" / "risk_profiles.py",
            root / "app" / "configs" / "plan_profiles.py",
            root / "app" / "liquidity_context.py",
            root / "app" / "smc_strategy.py",
            root / "app" / "smc_auto.py",
            root / "app" / "experimental_flows.py",
            root / "scripts" / "build_daily_liquidity_map.py",
            root / "scripts" / "backtest_live_parity.py",
            Path(__file__).resolve(),
        ]
        scratch_alpha = root / "scratch" / "agent_alpha"
        if scratch_alpha.exists():
            checked.extend(sorted(scratch_alpha.rglob("*.py")))
        triple_dq = chr(34) * 3
        triple_sq = chr(39) * 3
        for fp in checked:
            src = fp.read_text(encoding="utf-8")
            tree = ast.parse(src)
            for node in ast.walk(tree):
                if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and node.body:
                    st0 = node.body[0]
                    is_doc = (
                        isinstance(st0, ast.Expr)
                        and isinstance(st0.value, ast.Constant)
                        and isinstance(st0.value.value, str)
                    )
                    self.assertFalse(is_doc, f"Docstring found in {fp.name}:{getattr(st0, 'lineno', 0)}")
            for tok in tokenize.generate_tokens(io.StringIO(src).readline):
                self.assertNotEqual(tok.type, tokenize.COMMENT, f"Comment found in {fp.name}:{tok.start[0]}")
                if tok.type == tokenize.STRING:
                    lit = tok.string.lstrip("rRfFbBuU")
                    self.assertFalse(
                        lit.startswith(triple_dq) or lit.startswith(triple_sq),
                        f"Triple-quoted string found in {fp.name}:{tok.start[0]}",
                    )


if __name__ == "__main__":
    unittest.main()

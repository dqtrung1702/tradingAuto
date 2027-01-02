from __future__ import annotations

from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import gc
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
from typing import Any
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

from app import indicators, smc_strategy, tuning_journal
from app.config import Settings
from app.effective_config import resolve_effective_config_snapshot
from app.experimental_flows import (
    ExperimentalFlowConfig,
    ExperimentalFlowManager,
    ExperimentalFlowRunner,
)
from app.liquidity import FibLevel, _nearest_fib
from app.market_data import MT5MarketDataService
from app.paper_api import PaperTradingService
from app.paper_store import PaperStore
from app.smc_auto import SMCAutoEngine
from app.symbol_specs import CENT_SYMBOL_SPECS
from app.vector_core import (
    CanonicalTradeLedger,
    MmapBundle,
    compute_causal_swings,
    compute_vector_sl_drift_from_arrays,
    dataframe_to_ohlcv_tensor,
    vector_adx,
    vector_atr,
)
import scripts.backtest_live_parity as backtest_live_parity
import scripts.portfolio_replay as portfolio_replay
from tools.parity_drift_audit import classify_parity_drift, load_closed_and_open_db_trades
from tools.radartrading_ops.roster_ssot import get_flows_roster_ssot
from tools.radartrading_ops.safe_patch import apply_verified_flow_update
from tests.flow_test_support import create_isolated_experimental_flow_manager


class _SilentMT5:
    def fetch_bars(self, *args, **kwargs):
        return []


def _ref_pandas_atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    prev_c = df["close"].shift(1)
    tr = pd.concat(
        [
            df["high"] - df["low"],
            (df["high"] - prev_c).abs(),
            (df["low"] - prev_c).abs(),
        ],
        axis=1,
    ).max(axis=1)
    return tr.rolling(window=period, min_periods=1).mean()


def _ref_pandas_fractals(df: pd.DataFrame, window: int = 2) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=["fractal_high", "fractal_low"])
    size = window * 2 + 1
    fh = (
        df["high"]
        .rolling(size, center=True)
        .apply(lambda x: float(x[window] == np.max(x)), raw=True)
        .fillna(0)
        .astype(bool)
    )
    fl = (
        df["low"]
        .rolling(size, center=True)
        .apply(lambda x: float(x[window] == np.min(x)), raw=True)
        .fillna(0)
        .astype(bool)
    )
    return pd.DataFrame({"fractal_high": fh, "fractal_low": fl}, index=df.index)


class TestSubagentCrossBetaOnAlpha(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp_journal_dir = tempfile.TemporaryDirectory()
        self._journal_patch = patch.object(
            tuning_journal,
            "DEFAULT_JOURNAL_PATH",
            Path(self._tmp_journal_dir.name) / "isolated_live_journal.jsonl",
        )
        self._journal_patch.start()

    def tearDown(self) -> None:
        self._journal_patch.stop()
        self._tmp_journal_dir.cleanup()

    def test_atr_adx_vector_nan_inf_and_custom_index_parity(self) -> None:
        rng = np.random.default_rng(20261223)
        n = 90
        base = 2600.0 + np.cumsum(rng.normal(0.0, 2.0, size=n))
        high = base + np.abs(rng.normal(3.0, 1.0, size=n)) + 0.5
        low = base - np.abs(rng.normal(3.0, 1.0, size=n)) - 0.5
        close = low + (high - low) * rng.uniform(0.15, 0.85, size=n)

        high[0:3] = np.nan
        low[0:3] = np.nan
        close[0:3] = np.nan
        high[17] = np.nan
        low[29] = np.nan
        close[41] = np.nan

        custom_idx = pd.date_range("2026-11-01T00:00:00Z", periods=n, freq="5min")
        df = pd.DataFrame(
            {"open": close, "high": high, "low": low, "close": close},
            index=custom_idx,
        )

        got_atr = indicators.atr(df, period=14)
        ref_atr = _ref_pandas_atr(df, period=14)
        self.assertTrue(got_atr.index.equals(custom_idx))
        pd.testing.assert_series_equal(got_atr, ref_atr, rtol=1e-11, atol=1e-11)

        vec_atr = vector_atr(high, low, close, period=14)
        np.testing.assert_allclose(
            got_atr.to_numpy(dtype=np.float64),
            vec_atr,
            rtol=1e-11,
            atol=1e-11,
            equal_nan=True,
        )

        got_adx = indicators.adx(df, period=14)
        self.assertTrue(got_adx.index.equals(custom_idx))
        vec_adx_res = vector_adx(high, low, close, period=14)
        np.testing.assert_allclose(
            got_adx.to_numpy(dtype=np.float64),
            vec_adx_res,
            rtol=1e-11,
            atol=1e-11,
            equal_nan=True,
        )

        self.assertEqual(len(vector_adx(np.array([]), np.array([]), np.array([]), period=14)), 0)
        one_adx = vector_adx(np.array([105.0]), np.array([100.0]), np.array([102.0]), period=14)
        self.assertEqual(len(one_adx), 1)
        self.assertTrue(np.isnan(one_adx[0]))

        all_nan_df = pd.DataFrame(
            {"high": [np.nan] * 20, "low": [np.nan] * 20, "close": [np.nan] * 20}
        )
        self.assertTrue(indicators.atr(all_nan_df, period=14).isna().all())
        self.assertTrue(indicators.adx(all_nan_df, period=14).isna().all())

        inf_df = pd.DataFrame(
            {
                "high": [101.0] * 18 + [np.inf, 102.0],
                "low": [99.0] * 18 + [98.0, 99.0],
                "close": [100.0] * 18 + [100.5, 101.0],
            }
        )
        inf_atr = indicators.atr(inf_df, period=14)
        self.assertEqual(len(inf_atr), 20)
        self.assertTrue(np.isfinite(inf_atr.iloc[17]))

    def test_fractals_tie_breaking_custom_index_short_frames_and_nonfinite_fallback(self) -> None:
        idx = pd.Index([10, 20, 30, 40, 50, 60, 70, 80, 90], name="bar_id")
        df_ties = pd.DataFrame(
            {
                "high": [10.0, 12.0, 15.0, 15.0, 11.0, 9.0, 14.0, 11.0, 10.0],
                "low": [8.0, 7.0, 5.0, 5.0, 6.0, 9.0, 4.0, 6.0, 7.0],
            },
            index=idx,
        )
        got = indicators.fractals(df_ties, window=2)
        ref = _ref_pandas_fractals(df_ties, window=2)
        self.assertTrue(got.index.equals(idx))
        pd.testing.assert_frame_equal(got, ref)
        self.assertFalse(bool(got["fractal_high"].iloc[0]))
        self.assertFalse(bool(got["fractal_high"].iloc[1]))
        self.assertFalse(bool(got["fractal_high"].iloc[-1]))
        self.assertFalse(bool(got["fractal_high"].iloc[-2]))

        got_w0 = indicators.fractals(df_ties, window=0)
        self.assertTrue(bool(got_w0["fractal_high"].all()))
        self.assertTrue(bool(got_w0["fractal_low"].all()))

        short_df = df_ties.iloc[:4]
        got_short = indicators.fractals(short_df, window=2)
        self.assertTrue(got_short.index.equals(short_df.index))
        self.assertFalse(bool(got_short["fractal_high"].any()))
        self.assertFalse(bool(got_short["fractal_low"].any()))

        df_nan = df_ties.copy()
        df_nan.iloc[4, 0] = np.nan
        df_nan.iloc[5, 1] = np.inf
        got_nan = indicators.fractals(df_nan, window=2)
        ref_nan = _ref_pandas_fractals(df_nan, window=2)
        pd.testing.assert_frame_equal(got_nan, ref_nan)

    def test_confirmed_swings_and_causal_swings_nonfinite_rejection_and_symmetry(self) -> None:
        dts = pd.date_range("2026-12-01T00:00:00Z", periods=9, freq="5min")
        highs_left_nan = [100.0, np.nan, 110.0, 102.0, 101.0, 100.0, 99.0, 98.0, 97.0]
        highs_right_nan = [100.0, 101.0, 110.0, np.nan, 101.0, 100.0, 99.0, 98.0, 97.0]
        lows_clean = [90.0, 91.0, 92.0, 91.0, 90.0, 89.0, 88.0, 87.0, 86.0]

        for h_arr in (highs_left_nan, highs_right_nan):
            df_nan = pd.DataFrame(
                {"datetime": dts, "open": lows_clean, "high": h_arr, "low": lows_clean, "close": lows_clean}
            )
            sw = smc_strategy.confirmed_swings(df_nan, left=2, right=2)
            self.assertEqual([s for s in sw if s.kind == "high"], [])
            cs_arr = compute_causal_swings(
                np.asarray(h_arr, dtype=np.float64),
                np.asarray(lows_clean, dtype=np.float64),
                left=2,
                right=2,
            )
            self.assertEqual(len(cs_arr.high_indices), 0)

        df_inf = pd.DataFrame(
            {
                "datetime": dts,
                "open": lows_clean,
                "high": [100.0, 101.0, np.inf, 101.0, 100.0, 99.0, 98.0, 97.0, 96.0],
                "low": [90.0, 89.0, -np.inf, 89.0, 90.0, 91.0, 92.0, 93.0, 94.0],
                "close": lows_clean,
            }
        )
        self.assertEqual(smc_strategy.confirmed_swings(df_inf, left=2, right=2), [])

        rng = np.random.default_rng(77)
        mid = 1000.0 + np.cumsum(rng.normal(0.0, 1.5, size=40))
        h_sym = mid + rng.uniform(0.5, 2.5, size=40)
        l_sym = mid - rng.uniform(0.5, 2.5, size=40)
        dts_40 = pd.date_range("2026-12-01T00:00:00Z", periods=40, freq="5min")
        df_orig = pd.DataFrame({"datetime": dts_40, "open": mid, "high": h_sym, "low": l_sym, "close": mid})
        df_mirror = pd.DataFrame({"datetime": dts_40, "open": -mid, "high": -l_sym, "low": -h_sym, "close": -mid})

        sw_orig = smc_strategy.confirmed_swings(df_orig, left=2, right=2)
        sw_mirror = smc_strategy.confirmed_swings(df_mirror, left=2, right=2)
        orig_high_idx = [s.index for s in sw_orig if s.kind == "high"]
        mirror_low_idx = [s.index for s in sw_mirror if s.kind == "low"]
        orig_low_idx = [s.index for s in sw_orig if s.kind == "low"]
        mirror_high_idx = [s.index for s in sw_mirror if s.kind == "high"]
        self.assertEqual(orig_high_idx, mirror_low_idx)
        self.assertEqual(orig_low_idx, mirror_high_idx)

    def test_order_blocks_searchsorted_boundary_unsorted_duplicates_and_nearest_fib(self) -> None:
        dts = [pd.Timestamp("2026-12-20T00:00:00Z") + pd.Timedelta(minutes=5 * i) for i in range(16)]
        df = pd.DataFrame(
            {
                "datetime": dts,
                "open": [100, 101, 102, 105, 103, 102, 101, 101, 102.0, 99.5, 108.0, 109.0, 110.0, 111.0, 112.0, 112.5],
                "high": [101, 102, 103, 106, 104, 103, 102, 102, 102.5, 108.5, 109.5, 110.5, 111.5, 112.5, 113.0, 113.5],
                "low": [99, 100, 101, 102, 101, 100, 99, 99, 99.0, 99.0, 107.0, 108.0, 109.0, 110.0, 111.0, 111.5],
                "close": [100.5, 101.5, 102.5, 103, 102, 101, 100, 100, 99.2, 108.2, 109.2, 110.2, 111.2, 112.2, 112.5, 113.0],
            }
        )
        unbroken_sorted = smc_strategy.find_unbroken_order_blocks(df, "buy", left=2)
        self.assertEqual(len(unbroken_sorted), 1)

        df_dup = pd.concat([df.iloc[:9], df.iloc[[8]], df.iloc[9:]]).reset_index(drop=True)
        df_dup.loc[9, "close"] = 95.0
        unbroken_dup = smc_strategy.find_unbroken_order_blocks(df_dup, "buy", left=2)
        self.assertEqual(len(unbroken_dup), 1)

        df_broken = df.copy()
        df_broken.loc[15, "close"] = 98.5
        self.assertEqual(smc_strategy.find_unbroken_order_blocks(df_broken, "buy", left=2), [])

        fib_list = [FibLevel(level=0.5, price=100.0, label="0.5"), FibLevel(level=0.618, price=105.0, label="0.618")]
        for bad_px in (0.0, -10.5, float("nan"), float("inf"), float("-inf")):
            self.assertIsNone(_nearest_fib(bad_px, fib_list))
        self.assertEqual(_nearest_fib(100.1, fib_list, tolerance=0.002), "0.5")
        self.assertIsNone(_nearest_fib(103.0, fib_list, tolerance=0.002))

    def test_poi_detectors_symmetry_and_pit_external_pools_zero_lookahead(self) -> None:
        n = 35
        dts = pd.date_range("2026-12-10T00:00:00Z", periods=n, freq="5min")
        closes = np.array(
            [100.0, 101.0, 102.0, 104.0, 103.0, 101.0, 99.0, 98.0, 99.5, 97.5,
             103.5, 106.5, 108.0, 107.0, 105.0, 104.0, 103.0, 102.0, 96.0, 94.0,
             95.0, 96.0, 101.0, 104.0, 105.0, 106.0, 107.0, 106.5, 106.0, 105.5,
             106.0, 107.0, 108.0, 109.0, 110.0],
            dtype=np.float64,
        )
        opens = np.roll(closes, 1)
        opens[0] = 99.8
        highs = np.maximum(opens, closes) + 0.6
        lows = np.minimum(opens, closes) - 0.6
        df_bull = pd.DataFrame({"datetime": dts, "open": opens, "high": highs, "low": lows, "close": closes})
        df_bear = pd.DataFrame(
            {
                "datetime": dts,
                "open": 200.0 - opens,
                "high": 200.0 - lows,
                "low": 200.0 - highs,
                "close": 200.0 - closes,
            }
        )
        for fn in (
            smc_strategy.find_displacement_order_blocks,
            smc_strategy.find_breaker_blocks,
            smc_strategy.find_inversion_fvgs,
            smc_strategy.find_displacement_fvgs,
        ):
            z_buy = fn(df_bull, "buy")
            z_sell = fn(df_bear, "sell")
            self.assertEqual(len(z_buy), len(z_sell))
            for zb, zs in zip(z_buy, z_sell):
                self.assertAlmostEqual(zb.lower, 200.0 - zs.upper, places=8)
                self.assertAlmostEqual(zb.upper, 200.0 - zs.lower, places=8)

        class _PoolStub:
            def __init__(self, name: str, formed_at: Any) -> None:
                self.name = name
                self.formed_at = formed_at

        at_ts = pd.Timestamp("2026-12-20T12:00:00Z")
        mock_pools = [
            _PoolStub("past", "2026-12-20T11:55:00Z"),
            _PoolStub("exact_now", "2026-12-20T12:00:00Z"),
            _PoolStub("future", "2026-12-20T12:05:00Z"),
            _PoolStub("static_none", None),
        ]
        with patch.object(
            backtest_live_parity.liquidity_context,
            "get_external_liquidity_pools",
            return_value=mock_pools,
        ):
            filtered = backtest_live_parity._get_pit_external_pools("XAUUSDc", at_ts, df_bull)
        self.assertEqual([p.name for p in filtered], ["past", "static_none"])

    def test_mmap_bundle_ntfs_1m_vs_1M_vs_1w_roundtrip_and_ledger_nat_safety(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mmap_dir = Path(tmp) / "mmap_store"
            df_1m = pd.DataFrame(
                {
                    "datetime": pd.date_range("2026-12-01T00:00:00Z", periods=5, freq="1min"),
                    "open": [100.0, 101.0, 102.0, 103.0, 104.0],
                    "high": [101.0, 102.0, 103.0, 104.0, 105.0],
                    "low": [99.0, 100.0, 101.0, 102.0, 103.0],
                    "close": [100.5, 101.5, 102.5, 103.5, 104.5],
                    "volume": [10.0] * 5,
                }
            )
            df_1mo = pd.DataFrame(
                {
                    "datetime": pd.to_datetime(["2026-09-01T00:00:00Z", "2026-10-01T00:00:00Z", "2026-11-01T00:00:00Z"]),
                    "open": [2400.0, 2500.0, 2600.0],
                    "high": [2550.0, 2650.0, 2750.0],
                    "low": [2350.0, 2450.0, 2550.0],
                    "close": [2500.0, 2600.0, 2700.0],
                    "volume": [1000.0] * 3,
                }
            )
            df_1w = pd.DataFrame(
                {
                    "datetime": pd.date_range("2026-11-02T00:00:00Z", periods=4, freq="7D"),
                    "open": [2610.0, 2620.0, 2630.0, 2640.0],
                    "high": [2630.0, 2640.0, 2650.0, 2660.0],
                    "low": [2600.0, 2610.0, 2620.0, 2630.0],
                    "close": [2620.0, 2630.0, 2640.0, 2650.0],
                    "volume": [500.0] * 4,
                }
            )

            t_1m = dataframe_to_ohlcv_tensor("XAUUSDc", "1min", df_1m)
            t_1mo = dataframe_to_ohlcv_tensor("XAUUSDc", "1M", df_1mo)
            t_1w = dataframe_to_ohlcv_tensor("XAUUSDc", "1w", df_1w)

            MmapBundle.export(
                mmap_dir,
                {"XAUUSDC": {"1m": t_1m, "1M": t_1mo, "1w": t_1w}},
                {},
            )

            bundle = None
            loaded_1m = None
            loaded_1mo = None
            loaded_1w = None
            sliced = None
            try:
                bundle = MmapBundle.attach(mmap_dir)
                self.assertTrue(bundle.has_symbol("XAUUSDc"))
                self.assertFalse(bundle.has_symbol("NONEXISTENT"))

                loaded_1m = bundle.get_ohlcv_tensor("XAUUSDc", "1m")
                loaded_1mo = bundle.get_ohlcv_tensor("XAUUSDc", "1M")
                loaded_1w = bundle.get_ohlcv_tensor("XAUUSDc", "1w")

                self.assertIsNotNone(loaded_1m)
                self.assertIsNotNone(loaded_1mo)
                self.assertIsNotNone(loaded_1w)
                assert loaded_1m is not None and loaded_1mo is not None and loaded_1w is not None
                self.assertEqual(loaded_1m.size, 5)
                self.assertEqual(loaded_1mo.size, 3)
                self.assertEqual(loaded_1w.size, 4)
                self.assertEqual(loaded_1m.tf_ms, 60_000)
                self.assertEqual(loaded_1mo.tf_ms, 2_592_000_000)
                self.assertEqual(loaded_1w.tf_ms, 604_800_000)
                np.testing.assert_allclose(loaded_1m.close, [100.5, 101.5, 102.5, 103.5, 104.5])
                np.testing.assert_allclose(loaded_1mo.close, [2500.0, 2600.0, 2700.0])

                cutoff_ms = int(pd.Timestamp("2026-12-01T00:03:00Z").timestamp() * 1000)
                sliced = loaded_1m.slice_closed_up_to(cutoff_ms)
                if isinstance(sliced, int):
                    self.assertEqual(sliced, 3)
                    self.assertTrue(int(loaded_1m.close_msc[sliced - 1]) <= cutoff_ms)
                else:
                    self.assertEqual(sliced.size, 3)
                    self.assertTrue(int(sliced.close_msc[-1]) <= cutoff_ms)
            finally:
                del sliced, loaded_1m, loaded_1mo, loaded_1w, bundle
                gc.collect()

            trades_df = pd.DataFrame(
                {
                    "flow_id": ["X2", "X2", "X2"],
                    "symbol": ["XAUUSDc", "XAUUSDc", "XAUUSDc"],
                    "side": ["buy", "sell", "buy"],
                    "outcome": ["TP", "SL", "OPEN"],
                    "r_mult": [1.6, -1.0, 0.0],
                    "entry_utc": ["2026-12-10T10:00:00Z", "NOT_A_DATE", "2026-12-12T10:00:00Z"],
                    "exit_utc": ["2026-12-10T11:00:00Z", None, None],
                }
            )
            ledger = CanonicalTradeLedger.from_dataframe(trades_df)
            self.assertEqual(ledger.size, 3)
            self.assertEqual(int(ledger.entry_msc[1]), np.iinfo(np.int64).min)
            drift_from_ledger = ledger.sl_drift()
            self.assertEqual(drift_from_ledger["n"], 1)

            valid_ms = int(pd.Timestamp("2026-12-10T11:00:00Z").timestamp() * 1000)
            drift_res = compute_vector_sl_drift_from_arrays(
                np.array([valid_ms, np.iinfo(np.int64).min, 253_402_300_800_000], dtype=np.int64),
                np.array([0, 1, 1], dtype=np.int64),
            )
            self.assertEqual(drift_res["n"], 1)

    def test_portfolio_replay_zero_duration_open_exclusion_and_mixed_tz(self) -> None:
        raw_trades = [
            {
                "flow_id": "B2",
                "symbol": "BTCUSDc",
                "side": "buy",
                "entry_utc": "2026-12-15T10:00:00Z",
                "exit_utc": "2026-12-15T10:00:00Z",
                "outcome": "BE",
                "r_mult": 0.0,
            },
            {
                "flow_id": "B2",
                "symbol": "BTCUSDc",
                "side": "buy",
                "entry_utc": "2026-12-15T17:30:00+07:00",
                "exit_utc": "2026-12-15T11:30:00",
                "outcome": "TP",
                "r_mult": 1.6,
            },
            {
                "flow_id": "B2",
                "symbol": "BTCUSDc",
                "side": "sell",
                "entry_utc": "2026-12-15T12:00:00Z",
                "exit_utc": "2026-12-15T23:59:00Z",
                "outcome": "OPEN",
                "r_mult": -4.5,
            },
            {
                "flow_id": "B3",
                "symbol": "BTCUSDc",
                "side": "buy",
                "entry_utc": "2026-12-15T13:00:00Z",
                "exit_utc": "2026-12-15T14:00:00Z",
                "outcome": "TP",
                "r_mult": 1.5,
            },
        ]
        res = portfolio_replay.replay_portfolio(
            [SimpleNamespace(tick_exact=True, **d) for d in raw_trades],
            flow_daily_stop_r=-3.0,
        )
        self.assertEqual(len(res.accepted), 4)
        self.assertEqual(len(res.rejected), 0)
        self.assertGreater(res.final_equity, res.start_equity + 240.0)
        self.assertAlmostEqual(res.max_drawdown_pct, 0.0, places=6)
        self.assertEqual(res.peak_open, 2)

    def test_smc_auto_delta_fetch_and_experimental_tick_snap_and_reload_cursor(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            settings = Settings(_env_file=None, paper_db_path=str(db_path))
            md = MT5MarketDataService(settings, _SilentMT5())
            svc = PaperTradingService(store, md)
            eng = SMCAutoEngine(store, md, settings, svc, symbol="XAUUSDc")

            now_ts = pd.Timestamp(datetime.now(timezone.utc).replace(second=0, microsecond=0))
            self.assertEqual(eng._compute_delta_fetch_count("5min", None, now_ts), (False, 500))
            short_df = pd.DataFrame(
                {
                    "datetime": pd.date_range(now_ts - timedelta(minutes=95), periods=20, freq="5min"),
                    "open": [2600.0] * 20,
                    "high": [2601.0] * 20,
                    "low": [2599.0] * 20,
                    "close": [2600.5] * 20,
                }
            )
            self.assertEqual(eng._compute_delta_fetch_count("5min", short_df, now_ts), (False, 200))

            fresh_df = pd.DataFrame(
                {
                    "datetime": pd.date_range(now_ts - timedelta(minutes=295), periods=60, freq="5min"),
                    "open": [2600.0] * 60,
                    "high": [2601.0] * 60,
                    "low": [2599.0] * 60,
                    "close": [2600.5] * 60,
                }
            )
            self.assertEqual(eng._compute_delta_fetch_count("5min", fresh_df, now_ts), (True, 0))

            stale_df = pd.DataFrame(
                {
                    "datetime": pd.date_range(now_ts - timedelta(days=10), periods=60, freq="5min"),
                    "open": [2600.0] * 60,
                    "high": [2601.0] * 60,
                    "low": [2599.0] * 60,
                    "close": [2600.5] * 60,
                }
            )
            is_fresh_stale, cnt_stale = eng._compute_delta_fetch_count("5min", stale_df, now_ts)
            self.assertFalse(is_fresh_stale)
            self.assertGreater(cnt_stale, 2000)

            cfg = ExperimentalFlowConfig(
                flow_id="X2_TEST",
                name="Test X2",
                poi_kind="order_block",
                symbol="XAUUSDc",
                trigger_tf="5min",
                setup_tf="15min",
                macro_tf="1h",
                primary_rr=1.637,
                db_path=str(root / "x2_test.sqlite3"),
            )
            runner = ExperimentalFlowRunner(cfg, md, settings)
            trig_bars = pd.DataFrame(
                {
                    "datetime": pd.date_range("2026-12-20T08:00:00Z", periods=25, freq="5min"),
                    "open": [2650.0] * 25,
                    "high": [2653.17] * 25,
                    "low": [2647.13] * 25,
                    "close": [2651.11] * 25,
                }
            )
            tick_sz = Decimal(str(CENT_SYMBOL_SPECS["XAUUSDc"]["trade_tick_size"]))
            for side in ("buy", "sell"):
                zone = smc_strategy.SMCZone(
                    lower=2648.123,
                    upper=2652.456,
                    side=side,
                    kind="order_block",
                    formed_at=pd.Timestamp("2026-12-20T08:30:00Z"),
                )
                sl_tp = runner._compute_sl_tp(side, Decimal("2650.15"), zone, trig_bars)
                self.assertIsNotNone(sl_tp)
                assert sl_tp is not None
                sl_px, tp_px = sl_tp
                self.assertEqual(sl_px % tick_sz, Decimal("0"))
                self.assertEqual(tp_px % tick_sz, Decimal("0"))

            mgr = create_isolated_experimental_flow_manager(
                root, ExperimentalFlowManager, md, settings, config_store=store
            )
            r_x2 = mgr.runners["X2"]
            sentinel_ts = pd.Timestamp("2026-12-22T10:00:00Z")
            r_x2._last_trigger_at = sentinel_ts
            r_x2._ict_2022_seen_zones.add(("buy", sentinel_ts))

            mgr._apply_reloaded_overrides({"X2": {**asdict(r_x2.config), "primary_rr": 1.75}})
            self.assertEqual(r_x2._last_trigger_at, sentinel_ts)
            self.assertEqual(len(r_x2._ict_2022_seen_zones), 1)

            mgr._apply_reloaded_overrides({"X2": {**asdict(r_x2.config), "trigger_tf": "3min"}})
            self.assertIsNone(r_x2._last_trigger_at)
            self.assertEqual(len(r_x2._ict_2022_seen_zones), 0)

    def test_roster_ssot_unified_core_flow_precedence_matches_effective_config_1_to_1(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg_dir = root / "configs"
            cfg_dir.mkdir(parents=True, exist_ok=True)
            (cfg_dir / "flows_seed.json").write_text(
                json.dumps(
                    {
                        "B1": {"primary_rr": 1.72, "live_mode": False},
                        "E1": {"live_mode": True, "align_setup_bias": True, "htf_bias_tf": "1d"},
                        "G1": {"live_mode": True},
                    }
                ),
                encoding="utf-8",
            )

            roster_seed = get_flows_roster_ssot(root_dir=root)
            self.assertAlmostEqual(roster_seed["flows"]["B1"]["key_params"]["primary_rr"], 1.72)
            self.assertEqual(roster_seed["flows"]["B1"]["requested_mode"], "PAPER")
            self.assertEqual(roster_seed["flows"]["B1"]["config_sources"]["primary_rr"], "json_seed")
            self.assertEqual(roster_seed["flows"]["B1"]["config_sources"]["requested_mode"], "json_seed")

            main_db = root / "data" / "paper_trading.sqlite3"
            store = PaperStore(main_db)
            store.initialize(initial_balance=Decimal("4000"), leverage=500)

            gbp_state = store.get_auto_state("GBPUSDc")
            store.save_auto_state(
                replace(
                    gbp_state,
                    enabled=True,
                    baseline_date="2026-12-22",
                    baseline_equity=Decimal("4000"),
                    l1_live_mode=True,
                ),
                symbol="GBPUSDc",
            )
            eur_state = store.get_auto_state("EURUSDc")
            store.save_auto_state(
                replace(
                    eur_state,
                    l2_enabled=True,
                    l2_live_mode=True,
                    l2_allow_counter_setup=False,
                ),
                symbol="EURUSDc",
            )

            store.save_experimental_flow_config(
                "G1",
                {"live_mode": False, "enabled": True, "primary_rr": 1.65},
            )
            store.save_experimental_flow_config(
                "E1",
                {"live_mode": False, "align_setup_bias": False, "swing_left": 3, "htf_bias_tf": "4h"},
            )

            snap = resolve_effective_config_snapshot(db_path=main_db, root_dir=root)
            roster = get_flows_roster_ssot(root_dir=root)

            for fid in ("G1", "E1"):
                ec = snap.get(fid)
                self.assertIsNotNone(ec)
                assert ec is not None
                f_entry = roster["flows"][fid]
                self.assertEqual(f_entry["requested_mode"] == "LIVE", bool(ec.config.live_mode))
                self.assertEqual(f_entry["key_params"]["align_setup_bias"], bool(ec.config.align_setup_bias))
                self.assertEqual(f_entry["key_params"]["swing_left"], int(ec.config.swing_left))
                self.assertAlmostEqual(f_entry["key_params"]["primary_rr"], float(ec.config.primary_rr))
                self.assertEqual(f_entry["timeframes"]["htf_bias_tf"], ec.config.htf_bias_tf)

            self.assertEqual(roster["flows"]["G1"]["requested_mode"], "PAPER")
            self.assertEqual(roster["flows"]["E1"]["requested_mode"], "PAPER")
            self.assertFalse(roster["flows"]["E1"]["key_params"]["align_setup_bias"])

    def test_parity_drift_provable_timeframe_migration_and_strict_post_migration_guard(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tuning_dir = root / "data" / "tuning"
            tuning_dir.mkdir(parents=True, exist_ok=True)

            journal_rows = [
                {
                    "logged_at": "2026-12-22T01:05:07.194100+00:00",
                    "event": "blocked",
                    "symbol": "BTCUSDc",
                    "flow": "B11",
                    "gate": "mss_exhaustion",
                    "reason": "blocked",
                    "side": "sell",
                    "bar_time": "2026-12-22T01:00:00+00:00",
                },
                {
                    "logged_at": "2026-12-23T12:25:20.327429+00:00",
                    "event": "signal",
                    "symbol": "XAUUSDc",
                    "flow": "X10",
                    "position_id": "<MagicMock name='mock.open_position_with_risk().position_id'>",
                    "side": "buy",
                    "bar_time": "2026-07-15T17:30:00+00:00",
                    "params": {"trigger_tf": "15min"},
                },
                {
                    "logged_at": "2026-12-22T12:03:02.000000+00:00",
                    "event": "blocked",
                    "symbol": "BTCUSDc",
                    "flow": "B11",
                    "gate": "mss_exhaustion",
                    "reason": "blocked_on_3min",
                    "side": "buy",
                    "bar_time": "2026-12-22T12:00:00+00:00",
                },
            ]
            (tuning_dir / "live_journal.jsonl").write_text(
                "\n".join(json.dumps(r) for r in journal_rows) + "\n",
                encoding="utf-8",
            )

            res_patch = apply_verified_flow_update(
                "X9",
                {"enabled": False},
                root_dir=root,
                hot_reload=False,
            )
            self.assertTrue(res_patch["ok"])
            self.assertTrue((tuning_dir / "param_changes.jsonl").exists())

            with (tuning_dir / "param_changes.jsonl").open("a", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "logged_at": "2026-12-22T10:00:00+00:00",
                            "symbol": "XAUUSDc",
                            "flow": "X8",
                            "param": "trigger_tf",
                            "old": "15min",
                            "new": "5min",
                            "api_synced": True,
                        }
                    )
                    + "\n"
                )

            manifest = {
                "schema_version": 1,
                "run_id": "test_tf_mig",
                "start_utc": "2026-12-22T00:00:00+00:00",
                "generated_at_utc": "2026-12-22T18:00:00+00:00",
                "config_snapshot": {
                    "experimental_flows": {
                        "B11": {"trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "1h"},
                        "X8": {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"},
                        "X10": {"trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "45min"},
                    }
                },
                "trades": [
                    {
                        "flow_id": "B11",
                        "symbol": "BTCUSDc",
                        "side": "sell",
                        "entry_utc": "2026-12-22T02:27:00+00:00",
                        "exit_utc": "2026-12-22T03:00:00+00:00",
                        "entry": 95000.0,
                        "sl": 95500.0,
                        "tp": 94200.0,
                        "exit_px": 94200.0,
                        "outcome": "TP",
                        "r_mult": 1.6,
                        "tick_exact": True,
                    },
                    {
                        "flow_id": "B11",
                        "symbol": "BTCUSDc",
                        "side": "buy",
                        "entry_utc": "2026-12-22T14:06:00+00:00",
                        "exit_utc": "2026-12-22T14:30:00+00:00",
                        "entry": 95100.0,
                        "sl": 94600.0,
                        "tp": 95900.0,
                        "exit_px": 94600.0,
                        "outcome": "SL",
                        "r_mult": -1.0,
                        "tick_exact": True,
                    },
                    {
                        "flow_id": "X8",
                        "symbol": "XAUUSDc",
                        "side": "buy",
                        "entry_utc": "2026-12-22T06:05:00+00:00",
                        "exit_utc": "2026-12-22T07:00:00+00:00",
                        "entry": 2650.0,
                        "sl": 2640.0,
                        "tp": 2666.0,
                        "exit_px": 2666.0,
                        "outcome": "TP",
                        "r_mult": 1.6,
                        "tick_exact": True,
                    },
                    {
                        "flow_id": "X8",
                        "symbol": "XAUUSDc",
                        "side": "sell",
                        "entry_utc": "2026-12-22T11:15:00+00:00",
                        "exit_utc": "2026-12-22T12:00:00+00:00",
                        "entry": 2655.0,
                        "sl": 2665.0,
                        "tp": 2639.0,
                        "exit_px": 2665.0,
                        "outcome": "SL",
                        "r_mult": -1.0,
                        "tick_exact": True,
                    },
                    {
                        "flow_id": "X10",
                        "symbol": "XAUUSDc",
                        "side": "sell",
                        "entry_utc": "2026-12-22T08:12:00+00:00",
                        "exit_utc": "2026-12-22T09:00:00+00:00",
                        "entry": 2660.0,
                        "sl": 2670.0,
                        "tp": 2642.0,
                        "exit_px": 2642.0,
                        "outcome": "TP",
                        "r_mult": 1.8,
                        "tick_exact": True,
                    },
                ],
            }

            db_bundle = load_closed_and_open_db_trades(
                root_dir=root,
                start_utc="2026-12-22T00:00:00+00:00",
                end_utc="2026-12-22T18:00:00+00:00",
            )
            rep = classify_parity_drift(manifest, db_bundle, root_dir=root)
            by_key = {(it["flow_id"], it["bt_trade"]["entry_utc"]): it for it in rep["items"]}

            b11_pre = by_key[("B11", "2026-12-22T02:27:00+00:00")]
            self.assertEqual(b11_pre["category"], "BT_ONLY_DATA_OR_GATE")
            self.assertEqual(b11_pre["sub_category"], "timeframe_migrated_after_signal")

            b11_post = by_key[("B11", "2026-12-22T14:06:00+00:00")]
            self.assertEqual(b11_post["category"], "LOGIC_PARITY_ALERT")
            self.assertEqual(b11_post["sub_category"], "BT_ONLY_UNEXPLAINED")

            x8_pre = by_key[("X8", "2026-12-22T06:05:00+00:00")]
            self.assertEqual(x8_pre["category"], "BT_ONLY_DATA_OR_GATE")
            self.assertEqual(x8_pre["sub_category"], "timeframe_migrated_after_signal")

            x8_post = by_key[("X8", "2026-12-22T11:15:00+00:00")]
            self.assertEqual(x8_post["category"], "LOGIC_PARITY_ALERT")
            self.assertEqual(x8_post["sub_category"], "BT_ONLY_UNEXPLAINED")

            x10_unproven = by_key[("X10", "2026-12-22T08:12:00+00:00")]
            self.assertEqual(x10_unproven["category"], "LOGIC_PARITY_ALERT")
            self.assertEqual(x10_unproven["sub_category"], "BT_ONLY_UNEXPLAINED")


if __name__ == "__main__":
    unittest.main()

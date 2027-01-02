from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.configs import CENT_SYMBOL_SPECS, get_settings
from app.experimental_flows import (
    ExperimentalFlowConfig,
    ExperimentalFlowManager,
    ExperimentalFlowRunner,
    _get_live_pit_external_pools,
)
from app.indicators import adx, atr, fractals
from app.liquidity import FibLevel, _nearest_fib
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperStore
from app.paper_trading import Quote
from app.smc_auto import SMCAutoEngine
from app.smc_strategy import (
    LiquidityPool,
    SMCZone,
    confirmed_swings,
    find_breaker_blocks,
    find_displacement_fvgs,
    find_displacement_order_blocks,
    find_fvgs,
    find_inversion_fvgs,
    find_order_blocks,
    find_unbroken_order_blocks,
)
from app.vector_core import (
    CanonicalTradeLedger,
    MmapBundle,
    VectorFeatureBank,
    compute_causal_swings,
    compute_vector_sl_drift_from_arrays,
    dataframe_to_ohlcv_tensor,
    load_merged_symbol_frames,
    load_merged_symbol_tensors,
    timeframe_to_ms,
    vector_adx,
)
from tests.flow_test_support import create_isolated_experimental_flow_manager
import backtest_live_parity as blp
import portfolio_replay as pr


def _ref_atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    if df.empty:
        return pd.Series(dtype=float, index=df.index)
    high = df["high"]
    low = df["low"]
    close = df["close"]
    tr1 = high - low
    tr2 = (high - close.shift()).abs()
    tr3 = (low - close.shift()).abs()
    tr = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
    return tr.rolling(window=period, min_periods=1).mean()


def _ref_adx(df: pd.DataFrame, period: int = 14) -> pd.Series:
    if df.empty or len(df) < 2:
        return pd.Series(dtype=float, index=df.index)
    high = df["high"].astype(float)
    low = df["low"].astype(float)
    close = df["close"].astype(float)
    tr = pd.concat(
        [
            high - low,
            (high - close.shift(1)).abs(),
            (low - close.shift(1)).abs(),
        ],
        axis=1,
    ).max(axis=1)
    up_move = high.diff()
    down_move = -low.diff()
    plus_dm = pd.Series(
        np.where((up_move > down_move) & (up_move > 0), up_move, 0.0),
        index=df.index,
    )
    minus_dm = pd.Series(
        np.where((down_move > up_move) & (down_move > 0), down_move, 0.0),
        index=df.index,
    )
    alpha = 1.0 / max(int(period), 1)
    atr_w = tr.ewm(alpha=alpha, adjust=False).mean()
    plus_di = 100.0 * plus_dm.ewm(alpha=alpha, adjust=False).mean() / atr_w.replace(0.0, np.nan)
    minus_di = 100.0 * minus_dm.ewm(alpha=alpha, adjust=False).mean() / atr_w.replace(0.0, np.nan)
    dx = 100.0 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0.0, np.nan)
    return dx.ewm(alpha=alpha, adjust=False).mean()


def _ref_fractals(df: pd.DataFrame, window: int = 2) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=["fractal_high", "fractal_low"])
    highs = df["high"]
    lows = df["low"]
    size = window * 2 + 1
    high_cond = highs.rolling(size, center=True).apply(lambda x: x[window] == x.max(), raw=True)
    low_cond = lows.rolling(size, center=True).apply(lambda x: x[window] == x.min(), raw=True)
    return pd.DataFrame(
        {
            "fractal_high": high_cond.fillna(0).astype(bool),
            "fractal_low": low_cond.fillna(0).astype(bool),
        },
        index=df.index,
    )


def _make_ohlcv_df(n: int = 160, seed: int = 7, freq: str = "5min", base: float = 2500.0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    steps = rng.normal(0.0, 3.5, size=n)
    wave = 18.0 * np.sin(np.linspace(0.0, 7.0 * np.pi, n))
    mid = base + np.cumsum(steps) + wave
    body = rng.normal(0.0, 4.2, size=n)
    o = mid - 0.5 * body
    c = mid + 0.5 * body
    h = np.maximum(o, c) + rng.uniform(0.4, 5.5, size=n)
    l = np.minimum(o, c) - rng.uniform(0.4, 5.5, size=n)
    dt = pd.date_range("2026-12-01T00:00:00Z", periods=n, freq=freq)
    return pd.DataFrame(
        {
            "datetime": dt,
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "volume": rng.uniform(10.0, 200.0, size=n),
        }
    )


class TestIndicatorEquivalenceAndEdgeCases(unittest.TestCase):
    def test_atr_adx_fractals_exact_equivalence_clean_and_nan(self) -> None:
        df = _make_ohlcv_df(220, seed=19)
        df.index = pd.Index(range(100, 320))
        for period in (1, 5, 14, 21):
            s_new = atr(df, period=period)
            s_ref = _ref_atr(df, period=period)
            self.assertTrue(s_new.index.equals(s_ref.index))
            np.testing.assert_allclose(s_new.to_numpy(), s_ref.to_numpy(), rtol=0.0, atol=1e-12, equal_nan=True)

            a_new = adx(df, period=period)
            a_ref = _ref_adx(df, period=period)
            self.assertTrue(a_new.index.equals(a_ref.index))
            np.testing.assert_allclose(a_new.to_numpy(), a_ref.to_numpy(), rtol=0.0, atol=1e-12, equal_nan=True)
            np.testing.assert_allclose(
                vector_adx(df["high"], df["low"], df["close"], period=period),
                a_ref.to_numpy(),
                rtol=0.0,
                atol=1e-12,
                equal_nan=True,
            )

        for win in (1, 2, 3, 5):
            f_new = fractals(df, window=win)
            f_ref = _ref_fractals(df, window=win)
            pd.testing.assert_frame_equal(f_new, f_ref)

        df_nan = df.copy()
        df_nan.iloc[5, df_nan.columns.get_loc("high")] = np.nan
        df_nan.iloc[12, df_nan.columns.get_loc("low")] = np.nan
        df_nan.iloc[25, df_nan.columns.get_loc("close")] = np.nan
        df_nan.iloc[40, [df_nan.columns.get_loc("high"), df_nan.columns.get_loc("low"), df_nan.columns.get_loc("close")]] = np.nan

        np.testing.assert_allclose(
            atr(df_nan, 14).to_numpy(),
            _ref_atr(df_nan, 14).to_numpy(),
            rtol=0.0,
            atol=1e-12,
            equal_nan=True,
        )
        np.testing.assert_allclose(
            adx(df_nan, 14).to_numpy(),
            _ref_adx(df_nan, 14).to_numpy(),
            rtol=0.0,
            atol=1e-12,
            equal_nan=True,
        )
        pd.testing.assert_frame_equal(fractals(df_nan, window=2), _ref_fractals(df_nan, window=2))

    def test_empty_and_single_row_frames(self) -> None:
        empty = pd.DataFrame(columns=["datetime", "open", "high", "low", "close"])
        self.assertEqual(len(atr(empty, 14)), 0)
        self.assertEqual(len(adx(empty, 14)), 0)
        self.assertEqual(len(fractals(empty, 2)), 0)
        self.assertEqual(vector_adx(np.empty(0), np.empty(0), np.empty(0), 14).size, 0)

        one = _make_ohlcv_df(1)
        self.assertEqual(len(atr(one, 14)), 1)
        self.assertEqual(len(adx(one, 14)), 1)
        self.assertTrue(pd.isna(adx(one, 14).iloc[0]))
        v_one = vector_adx(one["high"], one["low"], one["close"], 14)
        self.assertEqual(v_one.shape, (1,))
        self.assertTrue(np.isnan(v_one[0]))


class TestSMCStrategyFixesAndSymmetry(unittest.TestCase):
    def test_confirmed_swings_nan_and_inf_left_right_symmetry(self) -> None:
        dt = pd.date_range("2026-12-01T00:00:00Z", periods=7, freq="5min")
        df_right_nan = pd.DataFrame(
            {
                "datetime": dt,
                "open": [100.0] * 7,
                "high": [98.0, 99.0, 105.0, 101.0, np.nan, 99.0, 98.0],
                "low": [95.0, 94.0, 88.0, 92.0, np.nan, 94.0, 95.0],
                "close": [100.0] * 7,
            }
        )
        df_left_nan = pd.DataFrame(
            {
                "datetime": dt,
                "open": [100.0] * 7,
                "high": [np.nan, 101.0, 105.0, 99.0, 98.0, 97.0, 96.0],
                "low": [np.nan, 92.0, 88.0, 94.0, 95.0, 96.0, 97.0],
                "close": [100.0] * 7,
            }
        )
        sw_r = confirmed_swings(df_right_nan, left=2, right=2)
        sw_l = confirmed_swings(df_left_nan, left=2, right=2)
        self.assertNotIn(2, [s.index for s in sw_r])
        self.assertNotIn(2, [s.index for s in sw_l])

        cs_r = compute_causal_swings(df_right_nan["high"], df_right_nan["low"], left=2, right=2)
        self.assertEqual(cs_r.high_indices.tolist(), [s.index for s in sw_r if s.kind == "high"])
        self.assertEqual(cs_r.low_indices.tolist(), [s.index for s in sw_r if s.kind == "low"])

        df_inf = pd.DataFrame(
            {
                "datetime": dt,
                "open": [100.0] * 7,
                "high": [98.0, 99.0, np.inf, 99.0, 98.0, 97.0, 96.0],
                "low": [95.0, 94.0, -np.inf, 94.0, 95.0, 96.0, 97.0],
                "close": [100.0] * 7,
            }
        )
        self.assertEqual(confirmed_swings(df_inf, left=2, right=2), [])
        cs_inf = compute_causal_swings(df_inf["high"], df_inf["low"], left=2, right=2)
        self.assertEqual(cs_inf.high_indices.size, 0)
        self.assertEqual(cs_inf.low_indices.size, 0)

    def test_poi_detectors_exact_reference_equivalence_and_buy_sell_symmetry(self) -> None:
        df = _make_ohlcv_df(180, seed=123)

        def _ref_unbroken(frame: pd.DataFrame, side: str) -> list[SMCZone]:
            obs = find_order_blocks(frame, side, left=2)
            times = pd.to_datetime(frame["datetime"], utc=True)
            closes = frame["close"].to_numpy(dtype=float)
            kept = []
            for ob in obs:
                ob_ts = pd.to_datetime(ob.formed_at, utc=True)
                mask = (times > ob_ts).to_numpy()
                if mask.any():
                    after_c = closes[mask]
                    if side == "buy" and (after_c < ob.lower).any():
                        continue
                    if side == "sell" and (after_c > ob.upper).any():
                        continue
                kept.append(ob)
            return kept

        def _ref_disp_ob(frame: pd.DataFrame, side: str) -> list[SMCZone]:
            obs = find_order_blocks(frame, side, left=2)
            atr_s = atr(frame, period=14)
            dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(frame["datetime"])}
            out = []
            for ob in obs:
                idx = dt_to_idx.get(pd.Timestamp(ob.formed_at))
                if idx is None:
                    continue
                cur_atr = float(atr_s.iloc[idx]) if pd.notna(atr_s.iloc[idx]) else 0.0
                if not np.isfinite(cur_atr) or cur_atr <= 0:
                    continue
                max_body = max(abs(float(frame.iloc[k]["close"]) - float(frame.iloc[k]["open"])) for k in range(idx, min(len(frame), idx + 3)))
                if max_body >= 0.6 * cur_atr:
                    out.append(SMCZone(lower=ob.lower, upper=ob.upper, side=side, kind="displacement_ob", formed_at=ob.formed_at, confirmed_at=ob.confirmed_at))
            return out

        def _ref_breakers(frame: pd.DataFrame, side: str) -> list[SMCZone]:
            opp = "sell" if side == "buy" else "buy"
            opp_obs = find_order_blocks(frame, opp, left=2)
            dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(frame["datetime"])}
            out = []
            for oob in opp_obs:
                o_idx = dt_to_idx.get(pd.Timestamp(oob.effective_confirmed_at))
                if o_idx is None:
                    continue
                for j in range(o_idx + 1, min(len(frame), o_idx + 30)):
                    c_j = float(frame.iloc[j]["close"])
                    if (side == "buy" and c_j > oob.upper) or (side == "sell" and c_j < oob.lower):
                        out.append(SMCZone(lower=oob.lower, upper=oob.upper, side=side, kind="breaker_ob", formed_at=pd.Timestamp(frame.iloc[j]["datetime"])))
                        break
            out.sort(key=lambda z: z.formed_at)
            return out

        def _ref_ifvg(frame: pd.DataFrame, side: str) -> list[SMCZone]:
            opp = "sell" if side == "buy" else "buy"
            opp_fvgs = find_fvgs(frame, opp)
            dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(frame["datetime"])}
            out = []
            for oz in opp_fvgs:
                o_idx = dt_to_idx.get(pd.Timestamp(oz.formed_at))
                if o_idx is None:
                    continue
                for j in range(o_idx + 1, min(len(frame), o_idx + 25)):
                    c_j = float(frame.iloc[j]["close"])
                    if (side == "buy" and c_j > oz.upper) or (side == "sell" and c_j < oz.lower):
                        out.append(SMCZone(lower=oz.lower, upper=oz.upper, side=side, kind="ifvg", formed_at=pd.Timestamp(frame.iloc[j]["datetime"])))
                        break
            out.sort(key=lambda z: z.formed_at)
            return out

        for side in ("buy", "sell"):
            self.assertEqual(find_unbroken_order_blocks(df, side, left=2), _ref_unbroken(df, side))
            self.assertEqual(find_displacement_order_blocks(df, side, left=2, min_body_atr=0.6), _ref_disp_ob(df, side))
            self.assertEqual(find_breaker_blocks(df, side, left=2), _ref_breakers(df, side))
            self.assertEqual(find_inversion_fvgs(df, side), _ref_ifvg(df, side))

        pivot = 5000.0
        mirror = pd.DataFrame(
            {
                "datetime": df["datetime"],
                "open": pivot - df["open"],
                "high": pivot - df["low"],
                "low": pivot - df["high"],
                "close": pivot - df["close"],
                "volume": df["volume"],
            }
        )
        b_br = find_breaker_blocks(df, "buy", left=2)
        s_br = find_breaker_blocks(mirror, "sell", left=2)
        self.assertEqual(len(b_br), len(s_br))
        for zb, zs in zip(b_br, s_br):
            self.assertEqual(zb.formed_at, zs.formed_at)
            self.assertAlmostEqual(zb.lower, pivot - zs.upper, places=9)
            self.assertAlmostEqual(zb.upper, pivot - zs.lower, places=9)

        b_dfvg = find_displacement_fvgs(df, "buy", min_body_atr=0.4, min_gap_atr=0.1)
        s_dfvg = find_displacement_fvgs(mirror, "sell", min_body_atr=0.4, min_gap_atr=0.1)
        self.assertEqual(len(b_dfvg), len(s_dfvg))

    def test_nearest_fib_guards_zero_negative_and_non_finite_price(self) -> None:
        fibs = [FibLevel(level=0.618, price=100.0, kind="Hồi quy", label="0.618", reason="r")]
        self.assertIsNone(_nearest_fib(0.0, fibs))
        self.assertIsNone(_nearest_fib(-10.0, fibs))
        self.assertIsNone(_nearest_fib(float("nan"), fibs))
        self.assertIsNone(_nearest_fib(float("inf"), fibs))
        self.assertEqual(_nearest_fib(100.1, fibs, tolerance=0.002), "0.618")


class TestVectorCoreFixes(unittest.TestCase):
    def test_timeframe_1m_vs_1M_and_1w_and_mmap_collision_safety(self) -> None:
        self.assertEqual(timeframe_to_ms("1min"), 60_000)
        self.assertEqual(timeframe_to_ms("1m"), 60_000)
        self.assertEqual(timeframe_to_ms("1M"), 2_592_000_000)
        self.assertEqual(timeframe_to_ms("1w"), 604_800_000)

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            main_dir = root / "ohlcv"
            bundle_dir = root / "mmap_bundle"
            for tf_dir, freq_str, px in (("1min", "1min", 100.0), ("1w", "7D", 200.0), ("1M", "30D", 300.0)):
                (main_dir / tf_dir / "XAUUSDC").mkdir(parents=True)
                pd.DataFrame(
                    {
                        "datetime": pd.date_range("2026-01-01T00:00:00Z", periods=3, freq=freq_str),
                        "open": [px, px + 1.0, px + 2.0],
                        "high": [px + 2.0, px + 3.0, px + 4.0],
                        "low": [px - 1.0, px, px + 1.0],
                        "close": [px + 0.5, px + 1.5, px + 2.5],
                        "volume": [1.0, 2.0, 3.0],
                    }
                ).to_parquet(main_dir / tf_dir / "XAUUSDC" / "data.parquet", index=False)

            frames = load_merged_symbol_frames("XAUUSDc", ("1min", "1w", "1M"), main_ohlcv_dir=main_dir)
            self.assertEqual(set(frames.keys()), {"1min", "1w", "1M"})
            tensors, _, stream = load_merged_symbol_tensors(
                "XAUUSDc",
                ("1min", "1w", "1M"),
                main_ohlcv_dir=main_dir,
            )
            self.assertEqual(tensors["1min"].tf_ms, 60_000)
            self.assertEqual(tensors["1w"].tf_ms, 604_800_000)
            self.assertEqual(tensors["1M"].tf_ms, 2_592_000_000)

            t_1m_alias = dataframe_to_ohlcv_tensor("XAUUSDc", "1m", frames["1min"])
            MmapBundle.export(
                bundle_dir,
                {"XAUUSDC": {"1m": t_1m_alias, "1M": tensors["1M"], "1w": tensors["1w"]}},
                {},
            )
            attached = MmapBundle.attach(bundle_dir)
            self.assertTrue(attached.has_symbol("XAUUSDc"))
            att_1m = attached.get_ohlcv_tensor("XAUUSDc", "1m")
            att_1mo = attached.get_ohlcv_tensor("XAUUSDc", "1M")
            self.assertIsNotNone(att_1m)
            self.assertIsNotNone(att_1mo)
            assert att_1m is not None and att_1mo is not None
            self.assertEqual(att_1m.tf_ms, 60_000)
            self.assertEqual(att_1mo.tf_ms, 2_592_000_000)
            self.assertAlmostEqual(float(att_1m.close[0]), 100.5)
            self.assertAlmostEqual(float(att_1mo.close[0]), 300.5)
            del attached, att_1m, att_1mo, stream
            MmapBundle.cleanup(bundle_dir)

    def test_non_nanosecond_datetime_units_and_single_bar_feature_bank_and_nat_ledger(self) -> None:
        base_iso = ["2026-12-22T01:00:00Z", "2026-12-22T01:05:00Z"]
        expected_msc = [
            int(pd.Timestamp(base_iso[0]).timestamp() * 1000),
            int(pd.Timestamp(base_iso[1]).timestamp() * 1000),
        ]
        for unit in ("s", "ms", "us", "ns"):
            dt_col = pd.to_datetime(base_iso, utc=True).as_unit(unit)
            df_u = pd.DataFrame(
                {
                    "datetime": dt_col,
                    "open": [10.0, 11.0],
                    "high": [12.0, 13.0],
                    "low": [9.0, 10.0],
                    "close": [11.0, 12.0],
                    "volume": [1.0, 1.0],
                }
            )
            tensor = dataframe_to_ohlcv_tensor("BTCUSDc", "5min", df_u)
            self.assertEqual(tensor.open_msc.tolist(), expected_msc)
            self.assertEqual(blp._series_to_epoch_msc(df_u["datetime"]).tolist(), expected_msc)

            ledger_df = pd.DataFrame(
                {
                    "flow_id": ["B11", "B11"],
                    "symbol": ["BTCUSDc", "BTCUSDc"],
                    "side": ["buy", "sell"],
                    "entry_utc": dt_col,
                    "exit_utc": dt_col + pd.Timedelta(minutes=15),
                    "entry": [90000.0, 90100.0],
                    "sl": [89500.0, 90600.0],
                    "tp": [90800.0, 89300.0],
                    "risk": [500.0, 500.0],
                    "r_mult": [1.6, -1.0],
                    "outcome": ["TP", "SL"],
                }
            )
            ledger = CanonicalTradeLedger.from_dataframe(ledger_df)
            self.assertEqual(ledger.entry_msc.tolist(), expected_msc)

        t_single = dataframe_to_ohlcv_tensor("BTCUSDc", "5min", _make_ohlcv_df(1))
        bank = VectorFeatureBank.from_tensor(t_single)
        self.assertEqual(bank.atr14.size, 1)
        self.assertEqual(bank.adx14.size, 1)

        nat_ledger_df = pd.DataFrame(
            {
                "flow_id": ["X10", "X10"],
                "symbol": ["XAUUSDc", "XAUUSDc"],
                "side": ["buy", "buy"],
                "entry_utc": [None, "2026-12-22T09:30:00Z"],
                "exit_utc": [None, "2026-12-22T10:00:00Z"],
                "entry": [2600.0, 2610.0],
                "sl": [2590.0, 2600.0],
                "tp": [2616.0, 2626.0],
                "risk": [10.0, 10.0],
                "r_mult": [-1.0, 1.6],
                "outcome": ["SL", "TP"],
            }
        )
        nat_ledger = CanonicalTradeLedger.from_dataframe(nat_ledger_df)
        drift = nat_ledger.sl_drift(include_daily_series=True)
        self.assertEqual(drift["n"], 1)
        self.assertEqual(len(drift["daily_series"]), 1)

        empty_invalid = compute_vector_sl_drift_from_arrays(
            np.array([np.iinfo(np.int64).min], dtype=np.int64),
            np.array([1], dtype=np.int64),
            include_daily_series=True,
        )
        self.assertEqual(empty_invalid["n"], 0)


class TestRuntimeHotReloadAndParityFixes(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_smc_auto_refresh_frames_heals_cold_switched_timeframe(self) -> None:
        settings = get_settings().model_copy(
            update={
                "ohlcv_dir": str(self.root / "ohlcv"),
                "parquet_dir": str(self.root / "ticks"),
            }
        )
        store = PaperStore(self.root / "main.sqlite3")
        store.initialize()
        market = MagicMock()
        market.connected = True
        market.get_quote_age_seconds.return_value = 0.1
        executor = MagicMock()
        executor.recovery_complete = True

        ohlcv_store = ParquetOHLCVStore(settings.ohlcv_dir)
        old_45m = _make_ohlcv_df(30, seed=5, freq="45min")
        old_45m["datetime"] = pd.date_range("2026-12-19T00:00:00Z", periods=30, freq="45min")
        ohlcv_store.save_frame("45min", "XAUUSDc", old_45m)

        fetch_calls: dict[str, int] = {}

        def _fake_fetch(symbol: str, tf: str, count: int = 200) -> pd.DataFrame:
            fetch_calls[tf] = int(count)
            freq_map = {"5min": "5min", "15min": "15min", "45min": "45min", "1h": "1h", "4h": "4h"}
            f_str = freq_map.get(tf, "5min")
            n_bars = min(int(count), 120)
            df = _make_ohlcv_df(n_bars, seed=11, freq=f_str)
            end_ts = pd.Timestamp("2026-12-22T23:15:00Z")
            step = pd.Timedelta(f_str)
            df["datetime"] = [end_ts - step * (n_bars - 1 - k) for k in range(n_bars)]
            return df

        market.fetch_rates_sync.side_effect = _fake_fetch

        exp_mgr = MagicMock()
        exp_mgr.required_timeframes.return_value = {"45min"}

        eng = SMCAutoEngine(
            store,
            market,
            settings,
            executor,
            symbol="XAUUSDc",
            experimental_flows=exp_mgr,
        )
        trig_tf = eng._trigger_tf
        warm_trig = _make_ohlcv_df(80, seed=3, freq=trig_tf)
        warm_trig["datetime"] = pd.date_range(
            end=pd.Timestamp("2026-12-22T23:15:00Z"),
            periods=80,
            freq=trig_tf,
        )
        for tf_k in eng._active_timeframes:
            if tf_k != "45min":
                f_str = tf_k if tf_k in ("3min", "5min", "9min", "15min", "1h", "4h") else "1h"
                w_df = _make_ohlcv_df(80, seed=4, freq=f_str)
                w_df["datetime"] = pd.date_range(
                    end=pd.Timestamp("2026-12-22T23:15:00Z"),
                    periods=80,
                    freq=f_str,
                )
                eng._frames[tf_k] = w_df
        eng._frames[trig_tf] = warm_trig
        now_msc = int(pd.Timestamp("2026-12-22T23:15:05Z").timestamp() * 1000)
        eng._last_quote = Quote(symbol="XAUUSDc", bid=Decimal("2600.00"), ask=Decimal("2600.20"), time_msc=now_msc, cursor="q")

        eng._refresh_frames(crossed_tfs={trig_tf})
        self.assertEqual(fetch_calls.get(trig_tf), 6)
        self.assertIn("45min", fetch_calls)
        self.assertGreaterEqual(fetch_calls["45min"], 200)
        self.assertGreaterEqual(len(eng._frames["45min"]), 120)

    def test_experimental_flow_hot_reload_resets_cursors_only_on_structural_change(self) -> None:
        settings = get_settings().model_copy(
            update={"ohlcv_dir": str(self.root / "ohlcv"), "parquet_dir": str(self.root / "ticks")}
        )
        cfg_store = PaperStore(self.root / "cfg.sqlite3")
        cfg_store.initialize()
        market = MagicMock()
        base_cfg = ExperimentalFlowConfig(
            flow_id="B11",
            name="BTC Unicorn",
            poi_kind="unicorn",
            symbol="BTCUSDc",
            trigger_tf="3min",
            setup_tf="9min",
            macro_tf="1h",
            db_path=str(self.root / "b11.sqlite3"),
        )
        with patch("app.experimental_flows.DEFAULT_EXPERIMENTAL_FLOWS", (base_cfg,)):
            mgr = create_isolated_experimental_flow_manager(
                self.root,
                ExperimentalFlowManager,
                market,
                settings,
                config_store=cfg_store,
                config_path=self.root / "overrides.json",
            )
            runner = mgr.runners["B11"]
            runner._last_trigger_at = pd.Timestamp("2026-12-22T10:12:00Z")
            runner._last_evaluated_bar_ts = pd.Timestamp("2026-12-22T10:12:00Z")
            runner._ict_2022_seen_zones.add(("buy", 90000.0, 90100.0))

            mgr._apply_reloaded_overrides({"B11": {"primary_rr": 1.8}})
            self.assertEqual(runner.config.primary_rr, 1.8)
            self.assertIsNotNone(runner._last_trigger_at)
            self.assertEqual(len(runner._ict_2022_seen_zones), 1)

            mgr._apply_reloaded_overrides({"B11": {"trigger_tf": "15min", "primary_rr": 1.8}})
            self.assertEqual(runner.config.trigger_tf, "15min")
            self.assertIsNone(runner._last_trigger_at)
            self.assertIsNone(runner._last_evaluated_bar_ts)
            self.assertEqual(len(runner._ict_2022_seen_zones), 0)

    def test_generic_poi_naive_vs_utc_timestamp_and_sl_tp_tick_snap_parity(self) -> None:
        settings = get_settings().model_copy(
            update={"ohlcv_dir": str(self.root / "ohlcv"), "parquet_dir": str(self.root / "ticks")}
        )
        market = MagicMock()
        market.get_quote_age_seconds.return_value = 0.1
        cfg = ExperimentalFlowConfig(
            flow_id="B11",
            name="BTC Unicorn",
            poi_kind="breaker_ob",
            symbol="BTCUSDc",
            trigger_tf="5min",
            setup_tf="15min",
            macro_tf="1h",
            db_path=str(self.root / "b11_tz.sqlite3"),
            primary_rr=1.53,
            max_sl_chase_atr=50.0,
        )
        runner = ExperimentalFlowRunner(cfg, market, settings)
        trig_df = _make_ohlcv_df(60, seed=21, freq="5min", base=90000.0)
        setup_naive = _make_ohlcv_df(60, seed=22, freq="15min", base=90000.0)
        setup_naive["datetime"] = setup_naive["datetime"].dt.tz_localize(None)
        macro_df = _make_ohlcv_df(60, seed=23, freq="1h", base=90000.0)

        fake_zone = SMCZone(
            lower=89950.0,
            upper=90020.0,
            side="buy",
            kind="breaker_ob",
            formed_at=pd.Timestamp("2026-12-01T02:00:00"),
        )
        with patch("app.experimental_flows.determine_structure_bias", return_value="buy"), patch(
            "app.experimental_flows.detect_poi_zones_by_kind", return_value=[fake_zone]
        ):
            runner._evaluate_closed_bar(
                None,
                trig_df,
                setup_naive,
                macro_df,
                pd.Timestamp(trig_df["datetime"].iloc[-1]),
                allow_open=False,
            )

        tick_sz = Decimal(str(CENT_SYMBOL_SPECS["BTCUSDc"]["trade_tick_size"]))
        entry_d = Decimal("90050.01")
        with patch("app.experimental_flows.liquidity_context.get_symbol_regime_atr_15m", return_value=250.0), patch(
            "scripts.backtest_live_parity.liquidity_context.get_symbol_regime_atr_15m", return_value=250.0
        ):
            live_sl_tp = runner._compute_sl_tp("buy", entry_d, fake_zone, trig_df)
            bt_sl_tp = blp._compute_live_sl_tp(
                "BTCUSDc",
                "B11",
                "buy",
                float(entry_d),
                fake_zone,
                trig_df,
                setup_naive.assign(datetime=pd.to_datetime(setup_naive["datetime"], utc=True)),
                macro_df,
                trig_tf="5min",
                setup_tf="15min",
                macro_tf="1h",
                swing_left=cfg.swing_left,
                buf_mult=cfg.buffer_atr_mult,
                primary_rr=cfg.primary_rr,
                use_select_target=False,
                adjust_tp_barriers=False,
                regime_atr_15m=250.0,
                max_sl_chase_atr=50.0,
            )
        self.assertIsNotNone(live_sl_tp)
        self.assertIsNotNone(bt_sl_tp)
        assert live_sl_tp is not None and bt_sl_tp is not None
        self.assertEqual(live_sl_tp[0] % tick_sz, Decimal("0"))
        self.assertEqual(live_sl_tp[1] % tick_sz, Decimal("0"))
        self.assertAlmostEqual(float(live_sl_tp[0]), bt_sl_tp[0], places=6)
        self.assertAlmostEqual(float(live_sl_tp[1]), bt_sl_tp[1], places=6)

    def test_pit_external_pools_blocks_future_formed_at_in_both_live_and_backtest(self) -> None:
        past_pool = LiquidityPool(
            price=2600.0,
            side="buy",
            kind="pdl",
            source_tf="1d",
            tier="major",
            priority=1,
            touch_count=1,
            score=3.2,
            formed_at=pd.Timestamp("2026-12-10T00:00:00Z"),
            name="PDL",
        )
        future_pool = LiquidityPool(
            price=2650.0,
            side="sell",
            kind="pdh",
            source_tf="1d",
            tier="major",
            priority=1,
            touch_count=1,
            score=3.2,
            formed_at=pd.Timestamp("2026-12-22T00:00:00Z"),
            name="Future PDH",
        )
        at_ts = pd.Timestamp("2026-12-15T12:00:00Z")
        htf_df = _make_ohlcv_df(20, freq="1h")
        with patch("app.liquidity_context.get_external_liquidity_pools", return_value=[past_pool, future_pool]):
            live_res = _get_live_pit_external_pools("XAUUSDc", at_ts, htf_df)
            bt_res = blp._get_pit_external_pools("XAUUSDc", at_ts, htf_df)
        self.assertEqual([p.price for p in live_res], [2600.0])
        self.assertEqual([p.price for p in bt_res], [2600.0])

    def test_portfolio_replay_zero_duration_mixed_tz_and_open_trade_handling(self) -> None:
        t_zero = SimpleNamespace(
            symbol="XAUUSDc",
            flow_id="X1",
            side="buy",
            outcome="BE",
            entry_utc=pd.Timestamp("2026-12-01T01:00:00Z"),
            exit_utc=pd.Timestamp("2026-12-01T01:00:00Z"),
            r_mult=0.0,
            tick_exact=True,
        )
        t_naive_later = SimpleNamespace(
            symbol="XAUUSDc",
            flow_id="X2",
            side="buy",
            outcome="TP",
            entry_utc=datetime(2026, 12, 1, 2, 0, 0),
            exit_utc=datetime(2026, 12, 1, 3, 0, 0),
            r_mult=1.5,
            tick_exact=True,
        )
        res = pr.replay_portfolio([t_zero, t_naive_later], start_equity=1000.0)
        self.assertEqual(len(res.accepted), 2)
        self.assertEqual(res.peak_open, 1)
        self.assertAlmostEqual(res.final_equity, 1030.0, places=6)

        t_open_floating_loss = SimpleNamespace(
            symbol="BTCUSDc",
            flow_id="B1",
            side="buy",
            outcome="OPEN",
            entry_utc=pd.Timestamp("2026-12-02T01:00:00Z"),
            exit_utc=pd.Timestamp("2026-12-02T04:00:00Z"),
            r_mult=-3.5,
            tick_exact=True,
        )
        t_same_flow_after = SimpleNamespace(
            symbol="BTCUSDc",
            flow_id="B1",
            side="buy",
            outcome="TP",
            entry_utc=pd.Timestamp("2026-12-02T05:00:00Z"),
            exit_utc=pd.Timestamp("2026-12-02T06:00:00Z"),
            r_mult=1.5,
            tick_exact=True,
        )
        res_open = pr.replay_portfolio([t_open_floating_loss, t_same_flow_after], start_equity=1000.0)
        self.assertEqual(len(res_open.accepted), 1)
        self.assertEqual(res_open.rejected[0][1], "flow_busy")
        self.assertAlmostEqual(res_open.final_equity, 1000.0, places=6)


if __name__ == "__main__":
    unittest.main()

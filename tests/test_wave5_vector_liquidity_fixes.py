from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import json
import math
from pathlib import Path
import tempfile
import unittest

import numpy as np
import pandas as pd

from app.config import Settings
from app.indicators import fractals, resample_ticks
from app.liquidity import (
    _accumulation_zones,
    _detect_divergences,
    _enrich_frames,
    _fib_levels,
    _reaction_flags,
)
from app.liquidity_context import (
    _prepare_htf_intact_arrays,
    adjust_tp_for_htf_barriers,
    check_htf_wall_room_gate,
    check_pre_news_shield,
    select_tiered_clear_path_dol_target,
)
from app.models import Zone
from app.smc_data_quality import filter_strategy_bars
from app.vector_core.event_jump import (
    batch_compute_trade_excursions,
    lifecycle_mfe_floor,
    windowed_first_true_offset,
)
from app.vector_core.feature_bank import (
    compute_candle_microstructure,
    compute_causal_swings,
    vector_adx,
    vector_atr,
)
from app.vector_core.market_tensor import (
    MmapBundle,
    PriceStreamTensor,
    build_subbar_fallback_arrays,
    slice_price_stream_after_with_mask,
)
from app.vector_core.trade_ledger import (
    CanonicalTradeLedger,
    DailyCumulativeRLedger,
)


class TestWave5VectorLiquidityFixes(unittest.TestCase):
    def test_event_jump_nan_inf_and_invalid_ts_safety(self) -> None:
        self.assertEqual(lifecycle_mfe_floor("PART50%", float("nan"), float("nan")), 0.0)
        self.assertEqual(lifecycle_mfe_floor("PART50%", float("inf"), float("inf")), 0.0)
        self.assertEqual(lifecycle_mfe_floor("BE1.2R", float("-inf"), 2.0), 1.2)

        with self.assertRaises(ValueError):
            windowed_first_true_offset(
                np.array([1000, 2000], dtype=np.int64),
                np.array([1.0], dtype=np.float64),
                1000,
                2000,
                is_buy=True,
                trig_px=1.0,
                floor_px=0.5,
            )

        stream = PriceStreamTensor(
            symbol="XAUUSD",
            spread_cost=0.2,
            slippage_cost=0.0,
            tick_msc=np.array([1_700_000_000_000, 1_700_000_060_000], dtype=np.int64),
            tick_bid=np.array([2000.0, 2002.0], dtype=np.float64),
            tick_ask=np.array([2000.2, 2002.2], dtype=np.float64),
            sub_msc=np.empty(0, dtype=np.int64),
            sub_bid=np.empty(0, dtype=np.float64),
            sub_ask=np.empty(0, dtype=np.float64),
        )
        i64_min = int(np.iinfo(np.int64).min)
        res = batch_compute_trade_excursions(
            entries_msc=[i64_min, 1_700_000_000_000],
            exits_msc=[i64_min, 1_700_000_030_000],
            sides_is_buy=[True, False],
            entries=[float("nan"), 2000.0],
            sls=[float("nan"), float("nan")],
            tps=[float("inf"), 1995.0],
            risks=[float("nan"), float("nan")],
            r_mults=[float("nan"), -1.0],
            outcomes=["SL", "SL"],
            lifecycle_notes=["PART50%", ""],
            stream=stream,
        )
        self.assertTrue(np.isfinite(res["mfe_r"]).all())
        self.assertTrue(np.isfinite(res["mae_r"]).all())
        self.assertTrue(np.isfinite(res["post_sl_extra_mae_r"]).all())
        self.assertEqual(res["sl_pathology"][0], "NO_LOCAL_PRICE_PATH")

    def test_feature_bank_length_validation_and_microstructure_nan_inf(self) -> None:
        with self.assertRaises(ValueError):
            vector_atr(np.array([1.0, 2.0]), np.array([1.0]), np.array([1.0, 2.0]))
        with self.assertRaises(ValueError):
            vector_adx(np.array([1.0, 2.0]), np.array([1.0, 2.0]), np.array([1.0]))
        with self.assertRaises(ValueError):
            compute_causal_swings(np.array([1.0, 2.0, 3.0]), np.array([1.0]))
        with self.assertRaises(ValueError):
            compute_candle_microstructure(
                np.array([1.0, 2.0]),
                np.array([2.0]),
                np.array([0.5, 1.5]),
                np.array([1.5, 1.8]),
                np.array([0.5, 0.5]),
            )

        micro = compute_candle_microstructure(
            open_arr=np.array([10.0, float("nan"), float("inf"), 10.0]),
            high_arr=np.array([12.0, 12.0, 12.0, 11.0]),
            low_arr=np.array([9.0, 9.0, 9.0, 9.0]),
            close_arr=np.array([11.0, 11.0, 11.0, 10.0]),
            atr_arr=np.array([2.0, 2.0, 2.0, 0.0]),
        )
        self.assertTrue(np.isfinite(micro.body_atr_ratio).all())
        self.assertTrue(np.isfinite(micro.upper_wick_body_ratio).all())
        self.assertTrue(np.isfinite(micro.lower_wick_body_ratio).all())
        self.assertAlmostEqual(float(micro.body_atr_ratio[0]), 0.5)
        self.assertEqual(float(micro.body_atr_ratio[1]), 0.0)
        self.assertEqual(float(micro.body_atr_ratio[2]), 0.0)
        self.assertEqual(float(micro.upper_wick_body_ratio[3]), 99.0)
        self.assertEqual(float(micro.lower_wick_body_ratio[3]), 99.0)

    def test_market_tensor_slice_overflow_and_subbar_nan_dedup(self) -> None:
        tk_t = np.array([1_700_000_000_000, 1_700_000_001_000], dtype=np.int64)
        tk_b = np.array([100.0, 101.0], dtype=np.float64)
        tk_a = np.array([100.1, 101.1], dtype=np.float64)
        empty_i = np.empty(0, dtype=np.int64)
        empty_f = np.empty(0, dtype=np.float64)

        i64_min = int(np.iinfo(np.int64).min)
        t_out, _, _, _ = slice_price_stream_after_with_mask(
            tk_t, tk_b, tk_a, empty_i, empty_f, empty_f, start_msc=i64_min - 5000, max_days=2
        )
        self.assertEqual(t_out.size, 0)

        t_huge, _, _, _ = slice_price_stream_after_with_mask(
            tk_t, tk_b, tk_a, empty_i, empty_f, empty_f, start_msc=1_700_000_000_000 - 500, max_days=10**12
        )
        self.assertEqual(t_huge.size, 2)

        bad_df = pd.DataFrame({"datetime": ["2026-01-01T00:00:00Z"], "close": [100.0]})
        sm, sb, sa = build_subbar_fallback_arrays({"1min": bad_df}, None, 0.1)
        self.assertEqual(sm.size, 0)

        dup_nan_df = pd.DataFrame(
            {
                "datetime": [
                    "2026-01-01T00:00:00Z",
                    "2026-01-01T00:00:00Z",
                    "2026-01-01T00:01:00Z",
                    "2026-01-01T00:02:00Z",
                ],
                "open": [10.0, 11.0, float("nan"), float("inf")],
                "high": [12.0, 13.0, 12.0, 12.0],
                "low": [9.0, 10.0, 9.0, 9.0],
                "close": [11.0, 12.0, 11.0, 11.0],
            }
        )
        sm2, sb2, sa2 = build_subbar_fallback_arrays({"1min": dup_nan_df}, None, 0.5)
        self.assertEqual(sm2.size, 4)
        self.assertTrue(np.isfinite(sb2).all())
        self.assertTrue(np.isfinite(sa2).all())
        self.assertEqual(float(sb2[0]), 11.0)
        self.assertEqual(float(sa2[0]), 11.5)

        with tempfile.TemporaryDirectory() as tmp:
            bdir = Path(tmp) / "bad_bundle"
            bdir.mkdir()
            (bdir / "manifest.json").write_text(json.dumps([1, 2, 3]), encoding="utf-8")
            with self.assertRaises(ValueError):
                MmapBundle.attach(bdir)

    def test_trade_ledger_numpy_array_events_and_manifest_validation(self) -> None:
        day1 = 1_700_000_000_000
        day2 = day1 + 86_400_000
        cl_arr = np.array([day2 + 5000, day1 + 2000, day1 + 1000, day2 + 1000], dtype=np.int64)
        r_arr = np.array([1.5, -1.0, 2.0, 0.5], dtype=np.float64)
        ledger = DailyCumulativeRLedger.from_events(cl_arr, r_arr)
        self.assertAlmostEqual(ledger.realized_r_at(day1 + 1000), 2.0)
        self.assertAlmostEqual(ledger.realized_r_at(day1 + 2000), 1.0)
        self.assertAlmostEqual(ledger.realized_r_at(day2 + 1000), 0.5)
        self.assertAlmostEqual(ledger.realized_r_at(day2 + 5000), 2.0)

        empty_ledger = DailyCumulativeRLedger.from_events(np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float64))
        self.assertEqual(empty_ledger.realized_r_at(day1), 0.0)

        with tempfile.TemporaryDirectory() as tmp:
            mp = Path(tmp) / "bad_manifest.json"
            mp.write_text(json.dumps(["not", "a", "dict"]), encoding="utf-8")
            with self.assertRaises(ValueError):
                CanonicalTradeLedger.from_manifest(mp)

    def test_indicators_resample_ticks_and_fractals_inf_guards(self) -> None:
        no_time_df = pd.DataFrame({"bid": [1.0, 2.0], "ask": [1.1, 2.1]})
        res_empty = resample_ticks(no_time_df, "1min")
        self.assertTrue(res_empty.empty)

        str_dt_df = pd.DataFrame(
            {
                "datetime": ["2026-01-01T00:00:05Z", "2026-01-01T00:00:15Z", "2026-01-01T00:00:25Z"],
                "bid": [100.0, float("inf"), 102.0],
                "ask": [100.2, 101.0, 102.2],
                "volume": ["bad", "1.5", "2.5"],
            }
        )
        res = resample_ticks(str_dt_df, "1min")
        self.assertEqual(len(res), 1)
        self.assertTrue(math.isfinite(float(res["high"].iloc[0])))
        self.assertAlmostEqual(float(res["high"].iloc[0]), 102.1)
        self.assertAlmostEqual(float(res["volume"].iloc[0]), 4.0)

        fr_df = pd.DataFrame(
            {
                "high": [10.0, 11.0, float("inf"), 11.0, 10.0],
                "low": [9.0, 8.0, float("-inf"), 8.0, 9.0],
            }
        )
        fr = fractals(fr_df, window=2)
        self.assertFalse(bool(fr["fractal_high"].iloc[2]))
        self.assertFalse(bool(fr["fractal_low"].iloc[2]))

    def test_smc_data_quality_non_numeric_ohlc_strings(self) -> None:
        df = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01T00:00:00Z", periods=6, freq="5min"),
                "open": [100.0, "bad", 100.5, 101.0, 101.5, 102.0],
                "high": [101.0, 101.0, 101.5, 102.0, 102.5, 103.0],
                "low": [99.5, 99.5, 100.0, 100.5, 101.0, 101.5],
                "close": [100.5, 100.5, 101.0, 101.5, 102.0, 102.5],
            }
        )
        q = filter_strategy_bars(df, "5min", min_clean_bars=5)
        self.assertFalse(q.ready)
        self.assertEqual(len(q.flagged_timestamps), 1)
        self.assertEqual(len(q.frame), 4)

    def test_liquidity_context_non_finite_decimals_and_primary_rr(self) -> None:
        htf = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01T00:00:00Z", periods=3, freq="1h"),
                "close": ["100.0", "bad", "102.0"],
            }
        )
        closes, dt_ns, is_sorted = _prepare_htf_intact_arrays(htf)
        self.assertIsNotNone(closes)
        self.assertEqual(len(closes), 2)
        self.assertTrue(np.isnan(closes[1]))
        self.assertIsNotNone(dt_ns)
        self.assertTrue(is_sorted)

        trig = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01T00:00:00Z", periods=5, freq="5min"),
                "open": [100.0] * 5,
                "high": [101.0] * 5,
                "low": [99.0] * 5,
                "close": [100.5] * 5,
            }
        )
        dol_nan = select_tiered_clear_path_dol_target(
            symbol="XAUUSD",
            poi_kind="fvg",
            side="buy",
            entry=100.0,
            risk=1.0,
            primary_rr=float("nan"),
            trig_df=trig,
            setup_df=None,
            cur_atr=1.0,
        )
        self.assertIsNone(dol_nan.target)
        self.assertEqual(dol_nan.rejected_gate, "invalid_risk_or_atr")

        dol_missing_hl = select_tiered_clear_path_dol_target(
            symbol="XAUUSD",
            poi_kind="fvg",
            side="buy",
            entry=100.0,
            risk=1.0,
            primary_rr=1.5,
            trig_df=pd.DataFrame({"close": [100.0]}),
            setup_df=None,
            cur_atr=1.0,
        )
        self.assertIsNone(dol_missing_hl.target)
        self.assertEqual(dol_missing_hl.rejected_gate, "invalid_last_bar")

        nan_d = Decimal("NaN")
        self.assertTrue(
            adjust_tp_for_htf_barriers("XAUUSD", "buy", nan_d, Decimal("105"), 1.0, external_pools=[]).is_finite()
        )
        self.assertIsNone(check_htf_wall_room_gate("XAUUSD", "buy", nan_d, Decimal("1"), external_pools=[]))
        with tempfile.TemporaryDirectory() as tmp:
            mp = Path(tmp) / "map.json"
            mp.write_text(
                json.dumps(
                    {
                        "news_blackout_windows": [
                            {
                                "title": "CPI",
                                "currencies": ["USD"],
                                "start_utc": "2026-01-01T12:00:00Z",
                                "end_utc": "2026-01-01T14:00:00Z",
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            trig_sh, new_sl, _ = check_pre_news_shield(
                "XAUUSD",
                "buy",
                Decimal("2000"),
                Decimal("1990"),
                nan_d,
                Decimal("10"),
                Decimal("1"),
                at_time=datetime(2026, 1, 1, 13, 0, tzinfo=timezone.utc),
                map_path=mp,
            )
            self.assertFalse(trig_sh)
            self.assertIsNone(new_sl)

    def test_liquidity_enrich_reaction_flags_nan_volume_and_nat_divergence(self) -> None:
        settings = Settings(_env_file=None)
        enriched = _enrich_frames(
            {
                "no_dt": pd.DataFrame({"open": [1.0], "high": [2.0], "low": [0.5], "close": [1.5]}),
                "no_ohlc": pd.DataFrame({"datetime": ["2026-01-01T00:00:00Z"], "close": [1.5]}),
            },
            settings,
        )
        self.assertTrue(enriched["no_dt"].empty)
        self.assertTrue(enriched["no_ohlc"].empty)

        df_rx = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01T12:00:00Z", periods=30, freq="15min"),
                "open": [100.0 + i * 0.1 for i in range(30)],
                "high": [100.5 + i * 0.1 for i in range(30)],
                "low": [99.5 + i * 0.1 for i in range(30)],
                "close": [100.2 + i * 0.1 for i in range(30)],
                "atr": [0.8] * 30,
                "volume": [10.0 if i % 5 != 0 else float("nan") for i in range(30)],
                "tick_count": [50] * 29 + [100],
                "ema_fast": [102.0] * 30,
                "ema_slow": [100.0] * 30,
            }
        )
        zones = [
            Zone(lower=102.5, upper=103.5, kind="swing", bias="buy", timeframe="15min"),
            Zone(lower=102.0, upper=103.8, kind="fib", bias="buy", timeframe="15min"),
        ]
        flags, info = _reaction_flags(df_rx, zones, settings, timeframe="15min")
        self.assertIsNotNone(info)
        self.assertTrue(flags["confluence"])
        self.assertTrue(flags["volume_spike"])

        df_div = pd.DataFrame(
            {
                "datetime": [pd.NaT] * 10,
                "close": [100.0, 105.0, 102.0, 108.0, 101.0, 95.0, 98.0, 92.0, 96.0, 90.0],
                "rsi": [60.0, 75.0, 65.0, 68.0, 50.0, 35.0, 42.0, 32.0, 40.0, 38.0],
                "macd_hist": [0.5, 1.2, 0.4, 0.8, -0.2, -0.8, -0.3, -0.9, -0.1, -0.4],
            }
        )
        swings = [(1, 105.0, "high"), (3, 108.0, "high"), (7, 92.0, "low"), (9, 90.0, "low")]
        sigs, _ = _detect_divergences(df_div, swings, [], settings, timeframe="15min")
        self.assertGreaterEqual(len(sigs), 2)
        for s in sigs:
            self.assertIsInstance(s.time, datetime)

        df_inf = pd.DataFrame(
            {
                "open": [10.0] * 15,
                "high": [float("inf")] * 15,
                "low": [9.0] * 15,
                "close": [10.0] * 15,
                "atr": [0.1] * 15,
            }
        )
        self.assertEqual(_accumulation_zones(df_inf, settings, "15min"), [])
        fibs, sw_rng = _fib_levels(df_inf, [(1, float("nan"), "low"), (2, 10.0, "high")], settings)
        self.assertEqual(fibs, [])
        self.assertIsNone(sw_rng)


if __name__ == "__main__":
    unittest.main()

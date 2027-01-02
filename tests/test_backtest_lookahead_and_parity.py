from __future__ import annotations

from decimal import Decimal
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pandas as pd

from app.indicators import rsi, wilder_rsi
from app.map_plan_archive import (
    MapPlanArchiveIndex,
    MapPlanAvoidZoneArchiveIndex,
    append_map_plan_snapshot,
    load_archived_thin_windows_pit_msc,
)
from app.vector_core.feature_bank import compute_session_masks, vector_wilder_rsi
from app.vector_core.market_tensor import (
    PriceStreamTensor,
    build_subbar_fallback_arrays,
    dataframe_to_ohlcv_tensor,
)
from app.vector_core.trade_ledger import compute_vector_metrics
from scripts import backtest_live_parity as blp
from scripts import portfolio_replay as pr
from scripts import tuning_build_dataset as tbd


class TestBacktestLookaheadAndParity(unittest.TestCase):
    def test_rsi_and_wilder_rsi_pure_uptrend_returns_100_not_50(self) -> None:
        up = pd.Series([float(100 + i) for i in range(30)], dtype="float64")
        flat = pd.Series([100.0] * 30, dtype="float64")
        r_sma = rsi(up, period=14)
        r_wilder = wilder_rsi(up, period=14)
        r_vec = vector_wilder_rsi(up, period=14)
        self.assertAlmostEqual(float(r_sma.iloc[-1]), 100.0, places=6)
        self.assertAlmostEqual(float(r_wilder.iloc[-1]), 100.0, places=6)
        self.assertAlmostEqual(float(r_vec[-1]), 100.0, places=6)
        self.assertAlmostEqual(float(rsi(flat, period=14).iloc[-1]), 50.0, places=6)
        self.assertAlmostEqual(float(wilder_rsi(flat, period=14).iloc[-1]), 50.0, places=6)
        self.assertAlmostEqual(float(vector_wilder_rsi(flat, period=14)[-1]), 50.0, places=6)

    def test_compute_vector_metrics_max_dd_includes_zero_baseline(self) -> None:
        m1 = compute_vector_metrics([-1.0])
        m3 = compute_vector_metrics([-1.0, -1.0, -1.0])
        self.assertEqual(m1["max_dd_r"], 1.0)
        self.assertEqual(m3["max_dd_r"], 3.0)

    def test_session_masks_rollover_end_hour_ge_1(self) -> None:
        ts_00_15 = int(pd.Timestamp("2026-12-15T00:15:00Z").timestamp() * 1000)
        ts_01_15 = int(pd.Timestamp("2026-12-15T01:15:00Z").timestamp() * 1000)
        ts_01_45 = int(pd.Timestamp("2026-12-15T01:45:00Z").timestamp() * 1000)
        masks = compute_session_masks(
            np.array([ts_00_15, ts_01_15, ts_01_45], dtype=np.int64),
            rollover_start_hour_utc=21,
            rollover_end_hour_utc=1,
            rollover_end_minute_utc=30,
        )
        self.assertEqual(list(masks.rollover_mask), [True, True, False])

    def test_monthly_ohlcv_tensor_close_msc_matches_calendar_month(self) -> None:
        df = pd.DataFrame(
            {
                "datetime": [pd.Timestamp("2026-01-01T00:00:00Z"), pd.Timestamp("2026-02-01T00:00:00Z")],
                "open": [100.0, 110.0],
                "high": [112.0, 120.0],
                "low": [98.0, 108.0],
                "close": [110.0, 115.0],
            }
        )
        tensor = dataframe_to_ohlcv_tensor("XAUUSDc", "1M", df)
        self.assertEqual(int(tensor.close_msc[0]), int(pd.Timestamp("2026-02-01T00:00:00Z").timestamp() * 1000))
        self.assertEqual(int(tensor.close_msc[1]), int(pd.Timestamp("2026-03-01T00:00:00Z").timestamp() * 1000))

    def test_build_subbar_fallback_preserves_coarser_bars_inside_interior_gap(self) -> None:
        t_day1 = pd.date_range("2026-12-10T00:00:00Z", periods=5, freq="1min")
        t_day3 = pd.date_range("2026-12-12T00:00:00Z", periods=5, freq="1min")
        f1 = pd.DataFrame(
            {
                "datetime": list(t_day1) + list(t_day3),
                "open": [100.0] * 10,
                "high": [101.0] * 10,
                "low": [99.0] * 10,
                "close": [100.5] * 10,
            }
        )
        t_gap = pd.date_range("2026-12-11T00:00:00Z", periods=4, freq="1h")
        f1h = pd.DataFrame(
            {
                "datetime": t_gap,
                "open": [200.0] * 4,
                "high": [205.0] * 4,
                "low": [195.0] * 4,
                "close": [202.0] * 4,
            }
        )
        sub_msc, sub_bid, _ = build_subbar_fallback_arrays(
            {"1min": f1, "1h": f1h},
            pd.Timestamp("2026-12-09T00:00:00Z"),
            0.2,
        )
        gap_start = int(pd.Timestamp("2026-12-11T00:00:00Z").timestamp() * 1000)
        gap_end = int(pd.Timestamp("2026-12-11T04:00:00Z").timestamp() * 1000)
        in_gap = (sub_msc >= gap_start) & (sub_msc <= gap_end)
        self.assertTrue(bool(in_gap.any()))
        self.assertAlmostEqual(float(sub_bid[in_gap][0]), 200.0, places=6)

    def test_price_stream_tensor_stitches_trailing_subbar_after_tick_stop(self) -> None:
        t0 = int(pd.Timestamp("2026-12-15T10:00:00Z").timestamp() * 1000)
        ps = PriceStreamTensor(
            symbol="XAUUSDc",
            spread_cost=0.2,
            slippage_cost=0.0,
            tick_msc=np.array([t0 + 1000, t0 + 2000], dtype=np.int64),
            tick_bid=np.array([2600.0, 2601.0], dtype=np.float64),
            tick_ask=np.array([2600.2, 2601.2], dtype=np.float64),
            sub_msc=np.array([t0 + 1500, t0 + 360_000, t0 + 600_000], dtype=np.int64),
            sub_bid=np.array([2600.5, 2610.0, 2620.0], dtype=np.float64),
            sub_ask=np.array([2600.7, 2610.2, 2620.2], dtype=np.float64),
        )
        m, b, _, tk_exact = ps.slice_after(t0, max_days=1)
        self.assertFalse(tk_exact)
        self.assertEqual(list(m), [t0 + 1000, t0 + 2000, t0 + 360_000, t0 + 600_000])
        self.assertEqual(list(b), [2600.0, 2601.0, 2610.0, 2620.0])

    def test_portfolio_replay_causal_tie_breaker_and_non_negative_equity(self) -> None:
        t_en = pd.Timestamp("2026-12-15T10:00:00Z")
        tr_early_exit = SimpleNamespace(
            symbol="XAUUSDc",
            flow_id="X1",
            side="sell",
            entry_utc=t_en,
            exit_utc=t_en + pd.Timedelta(minutes=10),
            outcome="TP",
            r_mult=2.0,
            tick_exact=True,
        )
        tr_late_exit = SimpleNamespace(
            symbol="XAUUSDc",
            flow_id="X1",
            side="buy",
            entry_utc=t_en,
            exit_utc=t_en + pd.Timedelta(hours=2),
            outcome="SL",
            r_mult=-1.0,
            tick_exact=True,
        )
        res = pr.replay_portfolio([tr_early_exit, tr_late_exit], start_equity=1000.0, risk_fraction=0.05)
        self.assertEqual(len(res.accepted), 1)
        self.assertEqual(res.accepted[0].side, "buy")
        self.assertEqual(res.risk_fraction, 0.05)
        self.assertIn("5%/lệnh", pr.format_replay_report(res))

        t_loss1 = SimpleNamespace(
            symbol="XAUUSDc",
            flow_id="X1",
            side="buy",
            entry_utc=t_en,
            exit_utc=t_en + pd.Timedelta(minutes=5),
            outcome="SL",
            r_mult=-2.0,
            tick_exact=True,
        )
        t_loss2 = SimpleNamespace(
            symbol="XAUUSDc",
            flow_id="X2",
            side="buy",
            entry_utc=t_en,
            exit_utc=t_en + pd.Timedelta(minutes=10),
            outcome="SL",
            r_mult=-2.0,
            tick_exact=True,
        )
        res_neg = pr.replay_portfolio([t_loss1, t_loss2], start_equity=100.0, risk_fraction=0.6)
        self.assertGreaterEqual(res_neg.final_equity, 0.0)

    def test_infer_frame_close_utc_immune_to_weekend_gap(self) -> None:
        df = pd.DataFrame(
            {
                "datetime": [
                    pd.Timestamp("2026-12-11T21:15:00Z"),
                    pd.Timestamp("2026-12-11T21:30:00Z"),
                    pd.Timestamp("2026-12-11T21:45:00Z"),
                    pd.Timestamp("2026-12-13T22:00:00Z"),
                ],
                "close": [1.0, 1.0, 1.0, 1.0],
            }
        )
        inferred = blp._infer_frame_close_utc(df)
        self.assertEqual(inferred, pd.Timestamp("2026-12-13T22:15:00Z"))

    def test_lookup_causal_regime_atr15_never_falls_back_to_live_map(self) -> None:
        with patch.object(blp.liquidity_context, "get_symbol_regime_atr_15m", return_value=99.9) as mocked:
            val = blp._lookup_causal_regime_atr15(
                pd.Timestamp("2026-12-01T00:00:00Z"),
                np.empty(0, dtype=np.int64),
                np.empty(0, dtype=np.float64),
                "XAUUSDc",
                2650.0,
            )
            self.assertIsNone(val)
            mocked.assert_not_called()

    def test_sim_forward_gap_slippage_and_same_tick_near_tp_and_news_overlap(self) -> None:
        stream = blp.SymbolPriceStream.__new__(blp.SymbolPriceStream)
        stream.symbol = "XAUUSDc"
        stream.rp = blp.get_risk_profile("XAUUSDc")
        stream.sub_msc = np.empty(0, dtype=np.int64)
        stream.sub_bid = np.empty(0, dtype=np.float64)
        stream.sub_ask = np.empty(0, dtype=np.float64)
        t0 = 1_796_300_000_000
        stream.tick_msc = np.array([t0 + 1000, t0 + 2000], dtype=np.int64)
        stream.tick_bid = np.array([2600.0, 2585.0], dtype=np.float64)
        stream.tick_ask = stream.tick_bid + 0.2
        sim_buy_gap = blp._sim_forward_live_parity(
            "XAUUSDc",
            stream,
            t0,
            "buy",
            2600.0,
            2590.0,
            2620.0,
            10.0,
            Decimal("0.01"),
            momentum_df=pd.DataFrame(),
            momentum_close_msc=np.empty(0, dtype=np.int64),
            opposing_walls=[],
            news_windows_msc=[],
        )
        self.assertEqual(sim_buy_gap["outcome"], "SL")
        self.assertAlmostEqual(sim_buy_gap["exit_px"], 2585.0, places=2)
        self.assertAlmostEqual(sim_buy_gap["r_mult"], -1.5, places=2)

        stream.tick_bid = np.array([2600.0, 2615.0], dtype=np.float64)
        stream.tick_ask = np.array([2600.0, 2615.0], dtype=np.float64)
        sim_sell_gap = blp._sim_forward_live_parity(
            "XAUUSDc",
            stream,
            t0,
            "sell",
            2600.0,
            2610.0,
            2580.0,
            10.0,
            Decimal("0.01"),
            momentum_df=pd.DataFrame(),
            momentum_close_msc=np.empty(0, dtype=np.int64),
            opposing_walls=[],
            news_windows_msc=[],
        )
        self.assertEqual(sim_sell_gap["outcome"], "SL")
        self.assertAlmostEqual(sim_sell_gap["exit_px"], 2615.0, places=2)
        self.assertAlmostEqual(sim_sell_gap["r_mult"], -1.5, places=2)

        stream.tick_msc = np.array([t0 + 1000, t0 + 10_000, t0 + 20_000, t0 + 30_000], dtype=np.int64)
        stream.tick_bid = np.array([2600.0, 2605.0, 2600.0, 2625.0], dtype=np.float64)
        stream.tick_ask = stream.tick_bid + 0.2
        win_late_known = (t0 + 5_000, t0 + 40_000, "WinA", t0 + 25_000, None)
        win_early_known = (t0 + 6_000, t0 + 40_000, "WinB", t0, None)
        sim_news_ov = blp._sim_forward_live_parity(
            "XAUUSDc",
            stream,
            t0,
            "buy",
            2600.0,
            2590.0,
            2620.0,
            10.0,
            Decimal("0.01"),
            momentum_df=pd.DataFrame(),
            momentum_close_msc=np.empty(0, dtype=np.int64),
            opposing_walls=[],
            news_windows_msc=[win_late_known, win_early_known],
        )
        self.assertEqual(sim_news_ov["outcome"], "BE")
        self.assertIn("WinB", sim_news_ov["lifecycle_note"])

    def test_archive_weekend_bridge_and_thin_windows_pit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            arch = Path(tmp)
            snap_fri = "2026-12-11T18:30:00+00:00"
            map_payload = {
                "generated_at": snap_fri,
                "symbols": {
                    "XAUUSDc": {
                        "key_levels": [
                            {
                                "price": 2700.0,
                                "side": "sell",
                                "kind": "pdh",
                                "name": "PDH",
                                "source_tf": "1d",
                                "formed_at": "2026-12-10T00:00:00+00:00",
                                "enabled": True,
                            }
                        ],
                        "avoid_zones": [{"lower": 2640.0, "upper": 2660.0, "min_pool_score": 4.2, "enabled": True}],
                    }
                },
                "news_windows": [],
                "thin_liquidity_windows": [
                    {
                        "title": "Bank Holiday",
                        "start_utc": "2026-12-14T00:00:00+00:00",
                        "end_utc": "2026-12-14T23:59:00+00:00",
                        "currencies": ["USD"],
                        "min_pool_score": 3.8,
                        "enabled": True,
                    }
                ],
            }
            append_map_plan_snapshot(map_payload, archive_dir=arch)
            idx_pools = MapPlanArchiveIndex("XAUUSDc", archive_dir=arch)
            mon_morning = pd.Timestamp("2026-12-14T06:00:00Z")
            pools_mon = idx_pools.get_pools_at(mon_morning)
            self.assertIsNotNone(pools_mon)
            self.assertEqual(len(pools_mon or []), 1)

            idx_az = MapPlanAvoidZoneArchiveIndex("XAUUSDc", archive_dir=arch)
            hit_az, az_sc, _ = idx_az.lookup_at(2650.0, mon_morning)
            self.assertTrue(hit_az)
            self.assertAlmostEqual(float(az_sc or 0.0), 4.2, places=2)

            thin_wins = load_archived_thin_windows_pit_msc("XAUUSDc", archive_dir=arch)
            self.assertEqual(len(thin_wins), 1)
            self.assertEqual(thin_wins[0][2], "Bank Holiday")
            self.assertAlmostEqual(thin_wins[0][3], 3.8, places=2)

    def test_ensure_tf_frame_and_merge_ticks_do_not_overwrite_complete_bars(self) -> None:
        f1 = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-12-15T12:30:00Z", periods=30, freq="1min"),
                "open": [10.0] * 30,
                "high": [12.0] * 30,
                "low": [9.0] * 30,
                "close": [11.0] * 30,
            }
        )
        f15 = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-12-15T12:00:00Z", periods=8, freq="15min"),
                "open": [100.0] * 8,
                "high": [120.0] * 8,
                "low": [90.0] * 8,
                "close": [110.0] * 8,
            }
        )
        frames = {"1min": f1, "15min": f15}
        res_1h = blp._ensure_tf_frame(frames, "1h")
        self.assertEqual(len(res_1h), 2)
        self.assertAlmostEqual(float(res_1h.iloc[0]["open"]), 100.0, places=6)

        with tempfile.TemporaryDirectory() as tmp:
            f_cur = pd.DataFrame(
                {
                    "datetime": [pd.Timestamp("2026-12-15T10:00:00Z")],
                    "open": [2600.0],
                    "high": [2610.0],
                    "low": [2590.0],
                    "close": [2605.0],
                    "volume": [500.0],
                }
            )
            frames_tk = {"1h": f_cur}
            stream = blp.SymbolPriceStream("XAUUSDc", frames_tk, pd.Timestamp("2026-12-15T10:00:00Z"), Path(tmp))
            t_mid = int(pd.Timestamp("2026-12-15T10:30:00Z").timestamp() * 1000)
            t_next = int(pd.Timestamp("2026-12-15T11:15:00Z").timestamp() * 1000)
            t_end = int(pd.Timestamp("2026-12-15T12:00:01Z").timestamp() * 1000)
            stream.tick_msc = np.array([t_mid, t_next, t_end], dtype=np.int64)
            stream.tick_bid = np.array([2500.0, 2610.0, 2620.0], dtype=np.float64)
            stream.tick_ask = stream.tick_bid + 0.2
            blp._merge_ohlcv_from_ticks(frames_tk, stream, {"1h"})
            out_1h = frames_tk["1h"]
            self.assertEqual(len(out_1h), 2)
            self.assertAlmostEqual(float(out_1h.iloc[0]["open"]), 2600.0, places=6)
            self.assertAlmostEqual(float(out_1h.iloc[0]["volume"]), 500.0, places=6)

    def test_backtest_range_mean_reversion_missing_tf_returns_empty(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            stream = blp.SymbolPriceStream("XAUUSDc", {}, pd.Timestamp("2026-12-15T00:00:00Z"), Path(tmp))
            res = blp.backtest_range_mean_reversion_flow(
                "XAUUSDc",
                "X9",
                "15min",
                "1h",
                "4h",
                {},
                stream,
                [],
                pd.Timestamp("2026-12-15T00:00:00Z"),
                swing_left=3,
                buf_mult=0.5,
                primary_rr=1.5,
            )
            self.assertEqual(res, [])

    def test_tuning_causal_regime_atr15_no_lookahead(self) -> None:
        idx = pd.date_range("2026-12-01T00:00:00Z", periods=100, freq="15min")
        ranges = [1.0] * 70 + [100.0] * 30
        f15 = pd.DataFrame(
            {
                "datetime": idx,
                "open": [2000.0] * 100,
                "high": [2000.0 + r for r in ranges],
                "low": [2000.0] * 100,
                "close": [2000.0 + r * 0.5 for r in ranges],
            }
        )
        msc, arr = tbd._build_tuning_f15_atr_lookup(f15)
        early = tbd._lookup_tuning_causal_regime_atr15(pd.Timestamp("2026-12-01T16:15:00Z"), msc, arr)
        self.assertIsNotNone(early)
        self.assertLess(float(early or 999.0), 5.0)
        too_early = tbd._lookup_tuning_causal_regime_atr15(pd.Timestamp("2026-12-01T02:00:00Z"), msc, arr)
        self.assertIsNone(too_early)

    def test_order_block_confirmed_at_is_break_bar_not_source_bar(self) -> None:
        from app.smc_strategy import find_order_blocks, find_unbroken_order_blocks

        dts = pd.date_range("2026-12-10T00:00:00Z", periods=10, freq="1h")
        df = pd.DataFrame(
            {
                "datetime": dts,
                "open": [100.0, 102.0, 104.0, 103.0, 101.0, 101.5, 100.5, 102.0, 105.0, 106.0],
                "high": [102.0, 104.0, 106.0, 104.0, 102.0, 102.5, 101.5, 104.0, 108.0, 108.5],
                "low": [99.0, 101.0, 103.0, 100.0, 99.5, 100.5, 99.0, 101.0, 104.0, 105.0],
                "close": [101.5, 103.5, 105.0, 101.0, 101.5, 101.0, 100.0, 103.5, 107.5, 107.0],
            }
        )
        obs = find_order_blocks(df, "buy", left=2, right=2)
        self.assertTrue(len(obs) >= 1)
        ob = obs[0]
        self.assertIsNotNone(ob.confirmed_at)
        self.assertGreater(pd.Timestamp(ob.effective_confirmed_at), pd.Timestamp(ob.formed_at))
        unbroken = find_unbroken_order_blocks(df, "buy", left=2, right=2)
        self.assertEqual(len(unbroken), len(obs))

    def test_estimate_position_volume_uses_currency_profit_and_base(self) -> None:
        v_jpy_usd = blp._estimate_position_volume("USDJPYc", "buy", 150.0, 149.0, live_cent_mode=True)
        v_eur_usd = blp._estimate_position_volume("EURUSDc", "buy", 1.1000, 1.0900, live_cent_mode=True)
        self.assertGreater(v_jpy_usd, Decimal("0"))
        self.assertGreater(v_eur_usd, Decimal("0"))

    def test_sim_forward_tick_exact_ignores_future_ohlc_splice_after_exit(self) -> None:
        t0 = int(pd.Timestamp("2026-12-28T00:00:00Z").timestamp() * 1000)
        ps = blp.SymbolPriceStream.__new__(blp.SymbolPriceStream)
        ps.symbol = "BTCUSDc"
        ps.rp = blp.get_risk_profile("BTCUSDc")
        ps.tick_msc = np.array(
            [
                t0 + 10_000,
                t0 + 20_000,
                t0 + 30_000,
                t0 + 40_000,
                t0 + 400_000,
            ],
            dtype=np.int64,
        )
        ps.tick_bid = np.array([50000.0, 49800.0, 49480.0, 49450.0, 49600.0], dtype=np.float64)
        ps.tick_ask = ps.tick_bid + 6.0
        ps.sub_msc = np.array([t0 + 100_000, t0 + 200_000, t0 + 300_000], dtype=np.int64)
        ps.sub_bid = np.array([49500.0, 49510.0, 49520.0], dtype=np.float64)
        ps.sub_ask = ps.sub_bid + 6.0

        sim_early_sl = blp._sim_forward_live_parity(
            "BTCUSDc",
            ps,
            t0,
            "buy",
            50000.0,
            49500.0,
            51000.0,
            500.0,
            Decimal("0.10"),
            momentum_df=pd.DataFrame(),
            momentum_close_msc=np.empty(0, dtype=np.int64),
            opposing_walls=[],
            news_windows_msc=[],
        )
        self.assertEqual(sim_early_sl["outcome"], "SL")
        self.assertTrue(sim_early_sl["tick_exact"])
        self.assertAlmostEqual(sim_early_sl["exit_px"], 49480.0, places=2)

        ps_cross = blp.SymbolPriceStream.__new__(blp.SymbolPriceStream)
        ps_cross.symbol = "BTCUSDc"
        ps_cross.rp = blp.get_risk_profile("BTCUSDc")
        ps_cross.tick_msc = np.array([t0 + 10_000, t0 + 400_000], dtype=np.int64)
        ps_cross.tick_bid = np.array([50000.0, 49400.0], dtype=np.float64)
        ps_cross.tick_ask = ps_cross.tick_bid + 6.0
        ps_cross.sub_msc = np.array([t0 + 100_000, t0 + 200_000, t0 + 300_000], dtype=np.int64)
        ps_cross.sub_bid = np.array([49900.0, 49850.0, 49800.0], dtype=np.float64)
        ps_cross.sub_ask = ps_cross.sub_bid + 6.0

        sim_cross_splice = blp._sim_forward_live_parity(
            "BTCUSDc",
            ps_cross,
            t0,
            "buy",
            50000.0,
            49500.0,
            51000.0,
            500.0,
            Decimal("0.10"),
            momentum_df=pd.DataFrame(),
            momentum_close_msc=np.empty(0, dtype=np.int64),
            opposing_walls=[],
            news_windows_msc=[],
        )
        self.assertEqual(sim_cross_splice["outcome"], "SL")
        self.assertFalse(sim_cross_splice["tick_exact"])
        self.assertAlmostEqual(sim_cross_splice["exit_px"], 49400.0, places=2)


if __name__ == "__main__":
    unittest.main()

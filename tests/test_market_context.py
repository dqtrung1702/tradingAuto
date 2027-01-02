from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from app.smc_strategy import (
    AccumulationBox,
    LargestAccumulationContext,
    MarketContextSnapshot,
    TrendOrigin,
    analyze_market_context,
    evaluate_flow_context_gate,
)


def _make_df(closes: list[float], *, spread: float = 1.0, tf_mins: int = 15, wick: float = 0.4) -> pd.DataFrame:
    n = len(closes)
    times = pd.date_range("2026-12-01 00:00:00+00:00", periods=n, freq=f"{tf_mins}min")
    opens = [closes[0]] + closes[:-1]
    highs = [c + spread * wick for c in closes]
    lows = [c - spread * wick for c in closes]
    return pd.DataFrame(
        {
            "datetime": times,
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
            "volume": [100.0] * n,
        }
    )


class TestMarketContext(unittest.TestCase):
    def test_empty_frames_fail_closed_safely(self) -> None:
        empty = pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "volume"])
        snap = analyze_market_context(
            empty,
            empty,
            empty,
            trigger_tf="5min",
            setup_tf="15min",
            macro_tf="1h",
        )
        self.assertIsNone(snap.macro_bias)
        self.assertEqual(snap.phase, "ACCUMULATION_COMPRESSION")
        self.assertIsNone(snap.origin.origin_price)
        self.assertIsNone(snap.accumulation.largest_box)

    def test_trend_origin_buy_and_sell_symmetry(self) -> None:
        buy_closes = [
            105.0, 103.0, 100.0, 102.0, 104.0, 107.0, 105.0, 103.0,
            106.0, 109.0, 112.0, 109.0, 106.0, 109.0, 113.0, 117.0,
            114.0, 111.0, 115.0, 119.0, 123.0, 120.0, 117.0, 121.0,
            125.0, 128.0,
        ]
        df_buy = _make_df(buy_closes, tf_mins=60)
        snap_buy = analyze_market_context(df_buy, df_buy, df_buy, trigger_tf="5min", setup_tf="15min", macro_tf="1h")
        self.assertEqual(snap_buy.macro_bias, "buy")
        self.assertIsNotNone(snap_buy.origin.origin_price)
        self.assertGreaterEqual(snap_buy.origin.leg_count, 1)

        sell_closes = [200.0 - (x - 100.0) for x in buy_closes]
        df_sell = _make_df(sell_closes, tf_mins=60)
        snap_sell = analyze_market_context(df_sell, df_sell, df_sell, trigger_tf="5min", setup_tf="15min", macro_tf="1h")
        self.assertEqual(snap_sell.macro_bias, "sell")
        self.assertIsNotNone(snap_sell.origin.origin_price)
        self.assertGreaterEqual(snap_sell.origin.leg_count, 1)

    def test_gate_mean_reversion_blocks_in_trend_allows_at_legs_zero(self) -> None:
        snap_trend = MarketContextSnapshot(
            macro_bias="buy",
            setup_bias="buy",
            trigger_bias="buy",
            origin=TrendOrigin("buy", 100.0, None, 10, 15, 2, 3.0, False, False),
            phase="EXPANSION",
            ema21_stretch_atr=1.2,
            has_exhaustion_div=False,
            accumulation=LargestAccumulationContext(None, (), False, False),
        )
        d1 = evaluate_flow_context_gate(snap_trend, poi_kind="range_mean_reversion", side="sell", trigger_tf="15min")
        self.assertFalse(d1.allowed)
        self.assertFalse(d1.origin_ok)

        snap_flat = MarketContextSnapshot(
            macro_bias=None,
            setup_bias=None,
            trigger_bias=None,
            origin=TrendOrigin(None, None, None, None, None, 0, 0.0, False, False),
            phase="ACCUMULATION_COMPRESSION",
            ema21_stretch_atr=0.0,
            has_exhaustion_div=False,
            accumulation=LargestAccumulationContext(None, (), False, False),
        )
        d2 = evaluate_flow_context_gate(snap_flat, poi_kind="range_mean_reversion", side="sell", trigger_tf="15min")
        self.assertTrue(d2.allowed)

    def test_gate_breakout_stretch_bounds(self) -> None:
        for stretch, expected in ((-0.2, False), (0.0, True), (1.8, True), (2.5, False), (3.1, False)):
            snap = MarketContextSnapshot(
                macro_bias="buy",
                setup_bias="buy",
                trigger_bias="buy",
                origin=TrendOrigin("buy", 100.0, None, 5, 10, 1, 2.0, False, False),
                phase="EXPANSION",
                ema21_stretch_atr=stretch,
                has_exhaustion_div=False,
                accumulation=LargestAccumulationContext(None, (), False, False),
            )
            dec = evaluate_flow_context_gate(snap, poi_kind="range_breakout", side="buy", trigger_tf="15min")
            self.assertEqual(dec.allowed, expected, f"stretch={stretch}")

    def test_gate_accumulation_box_rules_for_sweep_and_continuation(self) -> None:
        active_box = AccumulationBox("1h", 60.0, 100.0, 104.0, 1.8, 16, 960.0, "ACTIVE", None, 0.0, 480.0)
        snap_active = MarketContextSnapshot(
            macro_bias="buy",
            setup_bias="buy",
            trigger_bias="buy",
            origin=TrendOrigin("buy", 95.0, None, 5, 10, 1, 2.0, False, False),
            phase="EXPANSION",
            ema21_stretch_atr=1.0,
            has_exhaustion_div=False,
            accumulation=LargestAccumulationContext(active_box, (active_box,), True, False),
        )
        self.assertFalse(evaluate_flow_context_gate(snap_active, poi_kind="sfp_sweep", side="buy", trigger_tf="5min").allowed)
        self.assertTrue(evaluate_flow_context_gate(snap_active, poi_kind="ema_pullback", side="buy", trigger_tf="15min").allowed)
        self.assertTrue(evaluate_flow_context_gate(snap_active, poi_kind="strong_ob", side="buy", trigger_tf="5min").allowed)

        broken_up = AccumulationBox("1h", 60.0, 100.0, 104.0, 1.8, 16, 960.0, "BROKEN_UP", 40, 120.0, 480.0)
        snap_brk = MarketContextSnapshot(
            macro_bias="buy",
            setup_bias="buy",
            trigger_bias="buy",
            origin=TrendOrigin("buy", 95.0, None, 5, 10, 1, 2.0, False, False),
            phase="EXPANSION",
            ema21_stretch_atr=1.0,
            has_exhaustion_div=False,
            accumulation=LargestAccumulationContext(broken_up, (broken_up,), False, True),
        )
        self.assertFalse(evaluate_flow_context_gate(snap_brk, poi_kind="sfp_sweep", side="buy", trigger_tf="5min").allowed)
        self.assertTrue(evaluate_flow_context_gate(snap_brk, poi_kind="sfp_sweep", side="sell", trigger_tf="5min").allowed)
        self.assertFalse(evaluate_flow_context_gate(snap_brk, poi_kind="ema_pullback", side="sell", trigger_tf="15min").allowed)
        self.assertTrue(evaluate_flow_context_gate(snap_brk, poi_kind="ema_pullback", side="buy", trigger_tf="15min").allowed)

    def test_detects_active_box_and_broken_box_on_frames(self) -> None:
        rng = np.random.default_rng(42)
        base = [100.0 + float(np.sin(i * 0.9)) * 0.6 + float(rng.normal(0, 0.1)) for i in range(36)]
        df_active = _make_df(base, spread=1.2, wick=0.8, tf_mins=60)
        snap_a = analyze_market_context(df_active, df_active, df_active, trigger_tf="5min", setup_tf="15min", macro_tf="1h")
        self.assertIsNotNone(snap_a.accumulation.largest_box)
        self.assertEqual(snap_a.accumulation.largest_box.status, "ACTIVE")
        self.assertTrue(snap_a.accumulation.price_inside_largest)


if __name__ == "__main__":
    unittest.main()

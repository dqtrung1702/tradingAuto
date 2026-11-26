from __future__ import annotations

import unittest

import pandas as pd

from app.config import Settings
from app.liquidity import _reaction_flags, build_pools_for_frame
from app.models import Zone


class ReactionFlagsTests(unittest.TestCase):
    def test_short_volume_profile_frame_does_not_require_unset_tick_volume_flag(self) -> None:
        frame = pd.DataFrame(
            {
                "datetime": pd.date_range("2025-01-01T12:00:00Z", periods=4, freq="min"),
                "open": [9.5, 19.5, 29.5, 39.5],
                "high": [10.0, 20.0, 30.0, 40.1],
                "low": [9.0, 19.0, 29.0, 39.0],
                "close": [10.0, 20.0, 30.0, 40.0],
                "volume": [10.0, 10.0, 10.0, 1.0],
            }
        )
        zone = Zone(lower=39.0, upper=41.0, bias="buy", timeframe="20min")

        flags, reaction = _reaction_flags(
            frame,
            [zone],
            Settings(_env_file=None),
            timeframe="20min",
        )

        self.assertFalse(flags["bos_volume"])
        self.assertIsNotNone(reaction)

    def test_build_pools_for_frame_excludes_fib_zones(self) -> None:
        frame = pd.DataFrame(
            {
                "datetime": pd.date_range("2025-01-01T12:00:00Z", periods=20, freq="min"),
                "open": [10.0] * 20,
                "high": [11.0] * 20,
                "low": [9.0] * 20,
                "close": [10.0] * 20,
                "atr": [1.0] * 20,
                "tick_count": [100] * 20,
            }
        )
        zones = [
            Zone(lower=9.5, upper=10.5, kind="swing", bias="buy", timeframe="20min"),
            Zone(lower=9.8, upper=10.2, kind="fib", bias="neutral", timeframe="20min"),
        ]

        pools, state = build_pools_for_frame(frame, zones, timeframe="20min")

        pool_kinds = [p.kind for p in pools]
        self.assertIn("swing", pool_kinds)
        self.assertNotIn("fib", pool_kinds)

    def test_detect_market_regime_accumulation_and_impulse(self) -> None:
        from app.liquidity import _detect_market_regime

        # Frame with normal candles and accumulation zone
        frame = pd.DataFrame(
            {
                "datetime": pd.date_range("2025-01-01T12:00:00Z", periods=10, freq="min"),
                "open": [10.0] * 10,
                "high": [10.2] * 10,
                "low": [9.8] * 10,
                "close": [10.0] * 10,
                "atr": [0.5] * 10,
            }
        )
        zones = [
            Zone(lower=9.5, upper=10.5, kind="accumulation", bias="neutral", timeframe="10min"),
        ]
        regime = _detect_market_regime(frame, zones, Settings(_env_file=None))
        self.assertIn("Tích luỹ", regime)

        # Frame with strong impulse
        frame.loc[9, "close"] = 15.0
        frame.loc[9, "open"] = 10.0
        regime_impulse = _detect_market_regime(frame, zones, Settings(_env_file=None))
        self.assertIn("Sóng đẩy", regime_impulse)

    def test_detect_divergences_regular_bearish_and_bullish(self) -> None:
        from app.liquidity import _detect_divergences
        from app.models import DivergenceSignal

        # Frame with 10 bars
        df = pd.DataFrame(
            {
                "datetime": pd.date_range("2025-01-01T12:00:00Z", periods=10, freq="min"),
                "close": [100.0, 105.0, 102.0, 108.0, 101.0, 95.0, 98.0, 92.0, 96.0, 90.0],
                "rsi": [60.0, 75.0, 65.0, 68.0, 50.0, 35.0, 42.0, 32.0, 40.0, 28.0],
                "macd_hist": [0.5, 1.2, 0.4, 0.8, -0.2, -0.8, -0.3, -0.9, -0.1, -1.0],
            }
        )

        # Swings: highs at idx 1 (price 105, rsi 75) and idx 3 (price 108, rsi 68) -> Regular Bearish
        # Swings: lows at idx 7 (price 92, rsi 32) and idx 9 (price 90, rsi 28 -> wait, price 90 is lower, let's make rsi 38 so rsi is higher -> Regular Bullish)
        df.loc[9, "rsi"] = 38.0
        df.loc[9, "macd_hist"] = -0.4

        swings = [
            (1, 105.0, "high"),
            (3, 108.0, "high"),
            (7, 92.0, "low"),
            (9, 90.0, "low"),
        ]

        signals, notes = _detect_divergences(df, swings, fibs=[], settings=Settings(_env_file=None), timeframe="15min")
        self.assertGreaterEqual(len(signals), 2)

        bear_sig = next((s for s in signals if s.type == "regular_bearish"), None)
        self.assertIsNotNone(bear_sig)
        self.assertEqual(bear_sig.direction, "sell")
        self.assertEqual(bear_sig.indicator, "both")

        bull_sig = next((s for s in signals if s.type == "regular_bullish"), None)
        self.assertIsNotNone(bull_sig)
        self.assertEqual(bull_sig.direction, "buy")
        self.assertEqual(bull_sig.indicator, "both")

        self.assertTrue(any("Phân kỳ đỉnh" in n for n in notes))
        self.assertTrue(any("Phân kỳ đáy" in n for n in notes))

    def test_reaction_flags_with_divergence(self) -> None:
        from app.models import DivergenceSignal
        from datetime import datetime

        frame = pd.DataFrame(
            {
                "datetime": pd.date_range("2025-01-01T12:00:00Z", periods=4, freq="min"),
                "open": [9.5, 19.5, 29.5, 39.5],
                "high": [10.0, 20.0, 30.0, 40.1],
                "low": [9.0, 19.0, 29.0, 39.0],
                "close": [10.0, 20.0, 30.0, 40.0],
                "volume": [10.0, 10.0, 10.0, 1.0],
            }
        )
        zone = Zone(lower=39.0, upper=41.0, bias="sell", timeframe="20min")
        div = DivergenceSignal(
            time=datetime.utcnow(),
            type="regular_bearish",
            indicator="both",
            price=40.0,
            osc_value=70.0,
            description="Bearish div",
            direction="sell",
            timeframe="20min",
        )
        flags, reaction = _reaction_flags(
            frame,
            [zone],
            Settings(_env_file=None),
            timeframe="20min",
            divergences=[div],
        )
        self.assertTrue(flags["divergence_signal"])


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

import unittest
from unittest.mock import patch

import pandas as pd

from app import smc_strategy
from app.indicators import atr
from app.smc_strategy import (
    confirmed_swings,
    determine_h4_bias,
    find_fvgs,
    find_order_blocks,
    has_mss_displacement,
)


def ohlc_frame(highs: list[float], lows: list[float]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "datetime": pd.date_range("2026-01-01", periods=len(highs), freq="4h", tz="UTC"),
            "open": [(high + low) / 2 for high, low in zip(highs, lows)],
            "high": highs,
            "low": lows,
            "close": [(high + low) / 2 for high, low in zip(highs, lows)],
        }
    )


class ConfirmedSwingsTests(unittest.TestCase):
    def test_confirmed_swings_require_two_bars_on_each_side(self) -> None:
        frame = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 16, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 6, 7, 8],
        )

        swings = confirmed_swings(frame)

        self.assertEqual(
            [(swing.index, swing.price, swing.kind) for swing in swings],
            [(2, 15.0, "high"), (4, 5.0, "low"), (6, 16.0, "high"), (7, 6.0, "low")],
        )

    def test_h4_bias_requires_confirmed_hh_hl_or_ll_lh(self) -> None:
        bullish = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 16, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 6, 7, 8],
        )
        bearish = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 14, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 4, 6, 7],
        )

        self.assertEqual(determine_h4_bias(bullish), "buy")
        self.assertEqual(determine_h4_bias(bearish), "sell")

    def test_local_structure_bias_uses_confirmed_hh_hl_or_ll_lh(self) -> None:
        bullish = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 16, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 6, 7, 8],
        )
        bearish = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 14, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 4, 6, 7],
        )

        self.assertEqual(smc_strategy.determine_structure_bias(bullish), "buy")
        self.assertEqual(smc_strategy.determine_structure_bias(bearish), "sell")

    def test_local_structure_bias_rejects_ambiguous_or_insufficient_swings(self) -> None:
        ambiguous = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 16, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 4, 6, 7],
        )
        incomplete = ohlc_frame([10, 12, 15, 13], [8, 7, 9, 8])

        self.assertIsNone(smc_strategy.determine_structure_bias(ambiguous))
        self.assertIsNone(smc_strategy.determine_structure_bias(incomplete))

    def test_h4_bias_compatibility_wrapper_delegates_to_structure_bias(self) -> None:
        frame = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 16, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 6, 7, 8],
        )

        with patch.object(smc_strategy, "determine_structure_bias", return_value="buy") as bias:
            self.assertEqual(determine_h4_bias(frame), "buy")

        bias.assert_called_once_with(frame)

    def test_unconfirmed_or_ambiguous_h4_structure_has_no_bias(self) -> None:
        ambiguous = ohlc_frame(
            [10, 12, 15, 13, 12, 11, 16, 13, 12, 11],
            [8, 7, 9, 8, 5, 8, 7, 4, 6, 7],
        )
        incomplete = ohlc_frame([10, 12, 15, 13], [8, 7, 9, 8])

        self.assertIsNone(determine_h4_bias(ambiguous))
        self.assertIsNone(determine_h4_bias(incomplete))


class SignalZoneTests(unittest.TestCase):
    def test_fvg_uses_three_candle_gap(self) -> None:
        frame = ohlc_frame([10, 11, 13], [8, 9, 12])

        bullish = find_fvgs(frame, "buy")
        bearish = find_fvgs(ohlc_frame([12, 11, 9], [10, 8, 7]), "sell")

        self.assertEqual([(zone.lower, zone.upper) for zone in bullish], [(10.0, 12.0)])
        self.assertEqual([(zone.lower, zone.upper) for zone in bearish], [(9.0, 10.0)])
        self.assertEqual(bullish[0].kind, "fvg")
        self.assertEqual(bullish[0].formed_at, frame.iloc[2]["datetime"])

    def test_order_block_is_last_opposite_candle_before_9m_swing_break(self) -> None:
        frame = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01", periods=7, freq="9min", tz="UTC"),
                "open": [9, 10, 14, 11, 10, 14, 14],
                "high": [10, 12, 15, 12, 11, 14, 17],
                "low": [8, 9, 8, 9, 8, 11, 13],
                "close": [9, 11, 14, 10, 9, 12, 16],
            }
        )

        zones = find_order_blocks(frame, "buy")

        self.assertEqual(len(zones), 1)
        self.assertEqual((zones[0].lower, zones[0].upper), (11.0, 14.0))
        self.assertEqual(zones[0].side, "buy")
        self.assertEqual(zones[0].kind, "order_block")
        self.assertEqual(zones[0].formed_at, frame.iloc[5]["datetime"])

    def test_order_block_only_uses_first_confirmed_break(self) -> None:
        frame = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01", periods=10, freq="9min", tz="UTC"),
                "open": [9, 10, 14, 11, 12, 14, 15, 14, 16, 15],
                "high": [10, 12, 15, 13, 12, 16, 16, 17, 18, 18],
                "low": [8, 9, 8, 9, 8, 13, 12, 13, 14, 14],
                "close": [9, 11, 14, 10, 11, 16, 14, 16, 15, 17],
            }
        )

        zones = find_order_blocks(frame, "buy")

        self.assertEqual(len(zones), 1)
        self.assertEqual(zones[0].formed_at, frame.iloc[4]["datetime"])

    def test_displacement_requires_body_at_least_one_point_five_atr(self) -> None:
        import inspect
        default_mult = float(
            inspect.signature(has_mss_displacement).parameters["displacement_atr"].default
        )
        highs = [10.0] * 16
        lows = [9.0] * 16
        highs[12], lows[12] = 12.0, 9.0
        highs[15], lows[15] = 16.0, 12.0
        frame = ohlc_frame(highs, lows)
        frame.loc[15, "close"] = 16.0
        threshold = default_mult * float(atr(frame, 14).iloc[-1])

        frame.loc[15, "open"] = 16.0 - threshold
        self.assertTrue(has_mss_displacement(frame, "buy"))

        frame.loc[15, "open"] = 16.0 - threshold + 0.0001
        self.assertFalse(has_mss_displacement(frame, "buy"))

    def test_displacement_rejects_counter_directional_body(self) -> None:
        highs = [10.0] * 16
        lows = [9.0] * 16
        highs[12], lows[12] = 12.0, 9.0
        highs[15], lows[15] = 22.0, 12.0
        frame = ohlc_frame(highs, lows)
        frame.loc[15, ["open", "close"]] = [22.0, 18.0]

        self.assertFalse(has_mss_displacement(frame, "buy"))

    def test_mss_requires_close_beyond_confirmed_swing(self) -> None:
        highs = [10.0] * 16
        lows = [9.0] * 16
        highs[12], lows[12] = 12.0, 9.0
        highs[15], lows[15] = 12.0, 8.0
        frame = ohlc_frame(highs, lows)
        frame.loc[15, ["open", "close"]] = [9.0, 11.9]

        self.assertFalse(has_mss_displacement(frame, "buy"))


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

import unittest

import pandas as pd

from app.smc_data_quality import filter_strategy_bars


def bars_frame(
    bars: list[tuple[float, float, float, float]], frequency: str
) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "datetime": pd.date_range(
                "2026-01-01", periods=len(bars), freq=frequency, tz="UTC"
            ),
            "open": [bar[0] for bar in bars],
            "high": [bar[1] for bar in bars],
            "low": [bar[2] for bar in bars],
            "close": [bar[3] for bar in bars],
        }
    )


def stable_bars(
    count: int, close: float, range_size: float = 1.0
) -> list[tuple[float, float, float, float]]:
    return [
        (close, close + range_size / 2, close - range_size / 2, close)
        for _ in range(count)
    ]


class StrategyBarQualityTests(unittest.TestCase):
    def test_exact_discontinuity_formula_for_each_strategy_timeframe(self) -> None:
        for timeframe, frequency in (("3min", "3min"), ("9min", "9min"), ("4h", "4h")):
            for close, baseline_range, threshold in (
                (1000.0, 3.0, 30.0),
                (3900.0, 1.0, 78.0),
            ):
                with self.subTest(timeframe=timeframe, threshold=threshold):
                    previous_bars = stable_bars(20, close, baseline_range)
                    at_threshold = bars_frame(
                        previous_bars
                        + [(close, close + threshold / 2, close - threshold / 2, close)],
                        frequency,
                    )
                    above_threshold = bars_frame(
                        previous_bars
                        + [
                            (
                                close,
                                close + threshold / 2 + 0.01,
                                close - threshold / 2 - 0.01,
                                close,
                            )
                        ],
                        frequency,
                    )

                    self.assertEqual(
                        filter_strategy_bars(at_threshold, timeframe).flagged_timestamps,
                        (),
                    )
                    self.assertEqual(
                        filter_strategy_bars(above_threshold, timeframe).flagged_timestamps,
                        (pd.Timestamp(above_threshold.iloc[-1]["datetime"]),),
                    )

    def test_large_price_scale_discontinuity_uses_flagged_close_as_next_reference(self) -> None:
        bars = stable_bars(20, 3900.0)
        discontinuity_index = len(bars)
        bars.append((2000.0, 2000.5, 1999.5, 2000.0))
        bars.append((2000.0, 2000.5, 1999.5, 2000.0))
        frame = bars_frame(bars, "3min")

        quality = filter_strategy_bars(frame, "3min")

        self.assertEqual(
            quality.flagged_timestamps,
            (pd.Timestamp(frame.iloc[discontinuity_index]["datetime"]),),
        )
        self.assertEqual(
            quality.frame["datetime"].tolist(), [frame.iloc[-1]["datetime"]]
        )

    def test_flagged_bar_does_not_inflate_baseline_for_later_bar(self) -> None:
        bars = stable_bars(10, 3900.0, range_size=1.0)
        bars.extend(stable_bars(10, 3900.0, range_size=10.0))
        flagged_position = len(bars)
        bars.append((3900.0, 3950.0, 3850.0, 3900.0))
        later_position = len(bars)
        bars.append((3900.0, 3945.0, 3855.0, 3900.0))
        frame = bars_frame(bars, "3min")

        quality = filter_strategy_bars(frame, "3min")

        self.assertEqual(
            quality.flagged_timestamps,
            (
                pd.Timestamp(frame.iloc[flagged_position]["datetime"]),
                pd.Timestamp(frame.iloc[later_position]["datetime"]),
            ),
        )

    def test_only_bars_after_latest_discontinuity_are_returned_and_twenty_make_ready(self) -> None:
        bars = stable_bars(20, 3900.0)
        bars.append((2000.0, 2000.5, 1999.5, 2000.0))
        bars.extend(stable_bars(20, 2000.0))
        latest_discontinuity_index = len(bars)
        bars.append((3900.0, 3900.5, 3899.5, 3900.0))
        bars.extend(stable_bars(20, 3900.0))
        frame = bars_frame(bars, "9min")

        quality = filter_strategy_bars(frame, "9min")

        self.assertEqual(len(quality.flagged_timestamps), 2)
        self.assertEqual(len(quality.frame), 20)
        self.assertEqual(
            quality.frame.iloc[0]["datetime"],
            frame.iloc[latest_discontinuity_index + 1]["datetime"],
        )
        self.assertTrue(quality.ready)
        self.assertIsNone(quality.reason)

    def test_filter_stays_unready_with_nineteen_clean_bars_after_discontinuity(self) -> None:
        bars = stable_bars(20, 3900.0)
        bars.append((2000.0, 2000.5, 1999.5, 2000.0))
        bars.extend(stable_bars(19, 2000.0))
        frame = bars_frame(bars, "4h")

        quality = filter_strategy_bars(frame, "4h")

        self.assertFalse(quality.ready)
        self.assertIsNotNone(quality.reason)
        self.assertIn("20", quality.reason)
        self.assertEqual(len(quality.frame), 19)

    def test_ordinary_volatility_under_the_two_percent_floor_is_preserved(self) -> None:
        bars = stable_bars(20, 3900.0)
        bars.append((3900.0, 3925.0, 3875.0, 3900.0))
        frame = bars_frame(bars, "3min")
        original = frame.copy(deep=True)

        quality = filter_strategy_bars(frame, "3min")

        self.assertEqual(quality.flagged_timestamps, ())
        self.assertTrue(quality.ready)
        self.assertEqual(len(quality.frame), len(frame))
        pd.testing.assert_frame_equal(frame, original)


if __name__ == "__main__":
    unittest.main()

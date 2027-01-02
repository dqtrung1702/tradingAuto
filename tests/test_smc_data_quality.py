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

        quality = filter_strategy_bars(frame, "4h", min_clean_bars=20)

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

    def test_session_break_preserves_historical_bars_across_market_closure(self) -> None:
        # 14 nến trước khi thị trường đóng cửa (từ 04:00 đến 04:39)
        pre_times = pd.date_range("2026-01-01 04:00:00", periods=14, freq="3min", tz="UTC")
        pre_bars = [(3900.0, 3901.0, 3899.0, 3900.0) for _ in range(14)]

        # Thị trường đóng cửa hơn 1 tiếng và mở lại lúc 06:00 với khoảng gap giá và giãn spread
        post_times = pd.date_range("2026-01-01 06:00:00", periods=5, freq="3min", tz="UTC")
        # Nến mở phiên lúc 06:00 nhảy giá lớn (gap = 100 điểm, vượt ngưỡng 78)
        post_bars = [(4100.0, 4120.0, 4080.0, 4100.0)] + [(4100.0, 4101.0, 4099.0, 4100.0) for _ in range(4)]

        all_times = pre_times.append(post_times)
        all_bars = pre_bars + post_bars
        frame = pd.DataFrame(
            {
                "datetime": all_times,
                "open": [b[0] for b in all_bars],
                "high": [b[1] for b in all_bars],
                "low": [b[2] for b in all_bars],
                "close": [b[3] for b in all_bars],
            }
        )

        quality = filter_strategy_bars(frame, "3min", min_clean_bars=14)

        # Gap phiên nghỉ không bị đánh dấu là lỗi làm xoá mất 14 nến lịch sử trước phiên nghỉ
        self.assertEqual(quality.flagged_timestamps, ())
        self.assertEqual(len(quality.frame), 19)
        self.assertTrue(quality.ready)

    def test_all_23_timeframes_supported_in_quality_filter(self) -> None:
        from app.smc_auto import TIMEFRAMES
        from app.smc_data_quality import VALID_STRATEGY_TIMEFRAMES
        self.assertEqual(len(VALID_STRATEGY_TIMEFRAMES), 23)
        self.assertEqual(len(TIMEFRAMES), 23)
        for tf in TIMEFRAMES:
            self.assertIn(tf, VALID_STRATEGY_TIMEFRAMES)
            dates = pd.date_range("2026-01-01", periods=10, freq="1min")
            df = pd.DataFrame({
                "datetime": dates,
                "open": [100.0] * 10,
                "high": [101.0] * 10,
                "low": [99.0] * 10,
                "close": [100.0] * 10,
            })
            res = filter_strategy_bars(df, tf)
            self.assertIsNotNone(res)

    def test_all_23_timeframes_strictly_increasing(self) -> None:
        from app.ingestion import ALL_23_TIMEFRAMES, _MT5_TIMEFRAME_MAP, _CUSTOM_RESAMPLE_MAP
        from app.smc_auto import TIMEFRAMES
        self.assertEqual(len(ALL_23_TIMEFRAMES), 23)
        self.assertEqual(len(_MT5_TIMEFRAME_MAP), 21)
        self.assertEqual(len(_CUSTOM_RESAMPLE_MAP), 2)
        durations = [TIMEFRAMES[tf] for tf in ALL_23_TIMEFRAMES]
        for i in range(len(durations) - 1):
            self.assertLess(durations[i], durations[i + 1])

    def test_filter_strategy_bars_handles_non_range_index_with_datetime_column(self) -> None:
        dates = pd.date_range("2026-01-01", periods=12, freq="15min", tz="UTC")
        df = pd.DataFrame(
            {
                "datetime": dates,
                "open": [100.0] * 12,
                "high": [101.0] * 12,
                "low": [99.0] * 12,
                "close": [100.5] * 12,
            },
            index=pd.Index(range(100, 112)),
        )
        res = filter_strategy_bars(df, "15min", min_clean_bars=5)
        self.assertTrue(res.ready)
        self.assertEqual(len(res.frame), 12)
        self.assertEqual(res.flagged_timestamps, ())


if __name__ == "__main__":
    unittest.main()

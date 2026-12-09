from __future__ import annotations

import unittest
import warnings

import pandas as pd

from app.indicators import resample_ticks, wilder_rsi


class ResampleTicksTests(unittest.TestCase):
    def test_monthly_timeframe_uses_month_end_without_deprecation_warning(self) -> None:
        ticks = pd.DataFrame(
            {
                "datetime": pd.to_datetime(
                    ["2025-01-15T12:00:00Z", "2025-02-02T12:00:00Z"],
                    utc=True,
                ),
                "bid": [100.0, 110.0],
                "ask": [100.2, 110.2],
                "volume": [1.0, 1.0],
                "volume_real": [1.0, 1.0],
                "time_msc": [1, 2],
            }
        )

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", FutureWarning)
            result = resample_ticks(ticks, "1M")

        self.assertEqual(len(result), 2)
        self.assertEqual(
            result["datetime"].tolist(),
            [
                pd.Timestamp("2025-01-31T00:00:00Z"),
                pd.Timestamp("2025-02-28T00:00:00Z"),
            ],
        )
        self.assertEqual(
            [warning for warning in caught if "deprecated" in str(warning.message).lower()],
            [],
        )

    def test_wilder_rsi_zero_lookahead_and_bounds(self) -> None:
        closes = [100.0 + (i % 5) - (0.4 * i if i < 20 else -0.6 * (i - 20)) for i in range(50)]
        s_full = pd.Series(closes, dtype=float)
        r_full = wilder_rsi(s_full, period=14)
        self.assertEqual(len(r_full), 50)
        self.assertTrue(((r_full >= 0.0) & (r_full <= 100.0)).all())
        # Warm-up trước đủ 14 kỳ trả fallback 50.0
        self.assertTrue((r_full.iloc[:13] == 50.0).all())

        # Bất biến prefix (0-lookahead): sửa toàn bộ nến tương lai >= 35 không làm thay đổi giá trị <= 34
        s_mut = s_full.copy()
        s_mut.iloc[35:] = 9999.0
        r_mut = wilder_rsi(s_mut, period=14)
        pd.testing.assert_series_equal(r_full.iloc[:35], r_mut.iloc[:35])


if __name__ == "__main__":
    unittest.main()

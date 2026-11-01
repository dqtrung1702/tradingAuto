from __future__ import annotations

import unittest
import warnings

import pandas as pd

from app.indicators import resample_ticks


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


if __name__ == "__main__":
    unittest.main()

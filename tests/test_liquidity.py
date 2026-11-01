from __future__ import annotations

import unittest

import pandas as pd

from app.config import Settings
from app.liquidity import _reaction_flags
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


if __name__ == "__main__":
    unittest.main()

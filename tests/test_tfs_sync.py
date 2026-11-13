import sys
import unittest
from unittest.mock import MagicMock, patch
import pandas as pd

from app.ingestion import ALL_23_TIMEFRAMES, _MT5_TIMEFRAME_MAP, _CUSTOM_RESAMPLE_MAP, MT5Feed
from app.smc_auto import TIMEFRAMES
from app.config import Settings


class TimeframeSyncTests(unittest.TestCase):
    def test_all_23_timeframes_count_and_mapping(self):
        self.assertEqual(len(ALL_23_TIMEFRAMES), 23)
        self.assertEqual(len(_MT5_TIMEFRAME_MAP), 21)  # 21 khung chuẩn có sẵn trong MT5
        self.assertEqual(len(_CUSTOM_RESAMPLE_MAP), 2)  # 9min và 45min resample
        # Check all 23 are in TIMEFRAMES dictionary
        for tf in ALL_23_TIMEFRAMES:
            self.assertIn(tf, TIMEFRAMES, f"Missing {tf} in TIMEFRAMES")

    def test_timeframes_strictly_increasing(self):
        # Verify timedelta durations are sorted
        durations = [TIMEFRAMES[tf] for tf in ALL_23_TIMEFRAMES]
        for i in range(len(durations) - 1):
            self.assertLess(durations[i], durations[i + 1], f"{ALL_23_TIMEFRAMES[i]} >= {ALL_23_TIMEFRAMES[i+1]}")

    def test_sync_all_ohlcv_calls_all_23(self):
        settings = Settings(_env_file=None)
        feed = MT5Feed(settings)
        dummy_df = pd.DataFrame({
            "datetime": [pd.Timestamp("2026-11-13 12:00:00+00:00")],
            "open": [2000.0],
            "high": [2005.0],
            "low": [1995.0],
            "close": [2002.0],
            "volume": [10.0],
            "volume_real": [10.0],
            "tick_count": [10],
        })

        with patch.object(feed, "fetch_rates", return_value=dummy_df):
            with patch("app.ohlcv_store.ParquetOHLCVStore.save_frame") as mock_save:
                results = feed.sync_all_ohlcv("XAUUSDc", count=10)
                self.assertEqual(len(results), 23)
                self.assertEqual(mock_save.call_count, 23)
                for tf in ALL_23_TIMEFRAMES:
                    self.assertEqual(results[tf], 1)

    def test_diagnostics_use_dynamic_timeframes(self):
        from app.smc_auto import SMCAutoEngine, _PendingSetup
        from app.smc_strategy import SMCZone
        from app.paper_trading import Quote

        store = MagicMock()
        market_data = MagicMock()
        settings = Settings(_env_file=None)
        executor = MagicMock()
        executor.selected_symbol = "XAUUSDc"

        engine = SMCAutoEngine(store=store, market_data=market_data, settings=settings, executor=executor)
        engine._trigger_timeframe = "4min"
        engine._setup_timeframe = "6min"
        engine._macro_timeframe = "20min"
        engine._bias = "sell"
        engine._setup = _PendingSetup(
            zone=SMCZone(lower=3890.0, upper=3895.0, side="sell", kind="ob", formed_at=pd.Timestamp("2026-11-13 12:00:00+00:00")),
            stage="candidate",
        )

        dummy_f4 = pd.DataFrame({
            "datetime": [pd.Timestamp("2026-11-13 12:04:00+00:00")],
            "open": [3892.0],
            "high": [3894.0],
            "low": [3891.0],
            "close": [3893.0],
        })
        dummy_f6 = pd.DataFrame({"datetime": [pd.Timestamp("2026-11-13 12:06:00+00:00")]})
        dummy_f20 = pd.DataFrame({"datetime": [pd.Timestamp("2026-11-13 12:20:00+00:00")]})
        quote = Quote(symbol="XAUUSDc", bid=3892.0, ask=3892.5, time_msc=1731500000000, cursor=1)

        engine._try_mss_entry(quote, dummy_f4, dummy_f6, dummy_f20)
        self.assertTrue(len(engine._diagnostics) > 0)
        last_diag = engine._diagnostics[-1]
        reason = last_diag["measurements"].get("reason", "")
        self.assertIn("4min", reason)
        self.assertNotIn("3m", reason)
        self.assertNotIn("9m", reason)


if __name__ == "__main__":
    unittest.main()

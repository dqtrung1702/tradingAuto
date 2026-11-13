from decimal import Decimal
import os
import tempfile
import unittest
from pathlib import Path
from dataclasses import dataclass
import pandas as pd

from app.config import get_settings, Settings
from app.paper_store import PaperStore
from app.smc_auto import SMCAutoEngine, TIMEFRAMES
from app.smc_data_quality import filter_strategy_bars, VALID_STRATEGY_TIMEFRAMES

@dataclass
class FakeMarketData:
    settings: Settings
    quote_age: float | None = 0.0
    connected: bool = True

    def get_quote_age_seconds(self, symbol: str) -> float | None:
        return self.quote_age

class FakeExecutor:
    def __init__(self) -> None:
        self.selected_symbol = "BTCUSD"
        self.equity = Decimal("10000")
        self.recovery_complete = True
        self.positions = []

    def current_equity(self) -> Decimal:
        return self.equity

    def open_positions(self, symbol: str):
        return []

class TestBiasLoading(unittest.TestCase):
    def test_all_23_timeframes_supported_in_quality_filter(self):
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

    def test_macro_bias_computed_even_if_lower_tf_not_ready(self):
        with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
            tmp_path = Path(tmp.name)
        try:
            settings = get_settings()
            store = PaperStore(tmp_path)
            store.initialize()
            market_data = FakeMarketData(settings)
            executor = FakeExecutor()
            engine = SMCAutoEngine(store, market_data, settings, executor)
            engine.initialize()

            # Create bars with higher highs and higher lows with left=2, right=2 clearance
            # Peak 1: index 3 (high=120)
            # Trough 1: index 6 (low=105)
            # Peak 2: index 9 (high=130 > 120)
            # Trough 2: index 12 (low=115 > 105)
            # Buffer bars to clear right=2
            highs = [100, 102, 105, 120, 110, 108, 107, 112, 118, 130, 122, 120, 118, 125, 126]
            lows  = [ 95,  98, 100, 110, 106, 105, 104, 106, 110, 120, 116, 115, 114, 118, 120]
            dates = pd.date_range("2026-01-01", periods=len(highs), freq="45min")
            macro_df = pd.DataFrame({
                "datetime": dates,
                "open": lows,
                "high": highs,
                "low": lows,
                "close": highs,
            })
            engine._frames["45min"] = macro_df
            engine._macro_timeframe = "45min"

            # Provide trigger frame with only 2 bars (not ready)
            trigger_dates = pd.date_range("2026-01-01", periods=2, freq="3min")
            engine._frames["3min"] = pd.DataFrame({
                "datetime": trigger_dates,
                "open": [130, 130],
                "high": [131, 131],
                "low": [129, 129],
                "close": [130, 130],
            })

            now_msc = int(dates[-1].timestamp() * 1000) + 10000000
            engine._warm_up_closed_frames(now_msc)

            # Macro bias should be computed as "buy" despite trigger not having enough clean bars!
            self.assertEqual(engine._advisory_h1_bias, "buy")
            self.assertEqual(engine._bias, "buy")
            self.assertEqual(engine.status().bias, "buy")
        finally:
            if tmp_path.exists():
                try:
                    os.unlink(tmp_path)
                except Exception:
                    pass

if __name__ == "__main__":
    unittest.main()

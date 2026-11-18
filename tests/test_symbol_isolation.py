from __future__ import annotations

from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from app.config import Settings
from app.paper_store import PaperStore, PaperAutoState, PaperPosition
from app.smc_auto import SMCAutoManager, SMCAutoEngine
from app import notifier


class SymbolIsolationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "test_isolation.sqlite3"
        self.store = PaperStore(self.db_path)
        self.store.initialize()

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def test_paper_store_persists_symbols_independently(self) -> None:
        btc_state = PaperAutoState(
            enabled=True,
            setup_json='{"symbol": "BTCUSDc", "stage": "candidate"}',
            baseline_date="2026-11-16",
            baseline_equity=Decimal("500"),
            trigger_tf="1min",
            setup_tf="3min",
            macro_tf="9min",
            displacement_mult=0.4,
        )
        xau_state = PaperAutoState(
            enabled=True,
            setup_json='{"symbol": "XAUUSDc", "stage": "retest"}',
            baseline_date="2026-11-16",
            baseline_equity=Decimal("500"),
            trigger_tf="3min",
            setup_tf="9min",
            macro_tf="45min",
            displacement_mult=0.8,
        )

        self.store.save_auto_state(btc_state, symbol="BTCUSDc")
        self.store.save_auto_state(xau_state, symbol="XAUUSDc")

        loaded_btc = self.store.get_auto_state(symbol="BTCUSDc")
        loaded_xau = self.store.get_auto_state(symbol="XAUUSDc")

        self.assertEqual(loaded_btc.trigger_tf, "1min")
        self.assertEqual(loaded_btc.setup_tf, "3min")
        self.assertEqual(loaded_btc.macro_tf, "9min")
        self.assertEqual(loaded_btc.displacement_mult, 0.4)

        self.assertEqual(loaded_xau.trigger_tf, "3min")
        self.assertEqual(loaded_xau.setup_tf, "9min")
        self.assertEqual(loaded_xau.macro_tf, "45min")
        self.assertEqual(loaded_xau.displacement_mult, 0.8)

    def test_smc_auto_manager_dispatches_timeframes_per_symbol(self) -> None:
        settings = Settings(_env_file=None)
        market_data = MagicMock()
        service = MagicMock()
        service.selected_symbol = "BTCUSDc"

        manager = SMCAutoManager(
            self.store, market_data, settings, service, active_symbols=["BTCUSDc", "XAUUSDc"]
        )
        btc_engine = manager.get_engine("BTCUSDc")
        xau_engine = manager.get_engine("XAUUSDc")

        self.assertIsNotNone(btc_engine)
        self.assertIsNotNone(xau_engine)

        with patch.object(btc_engine, "_sync_rates_from_mt5_or_store"), \
             patch.object(btc_engine, "_warm_up_closed_frames"), \
             patch.object(xau_engine, "_sync_rates_from_mt5_or_store"), \
             patch.object(xau_engine, "_warm_up_closed_frames"):

            # Set BTC to 1m / 3m / 9m, Disp 0.40
            manager.set_custom_timeframes(
                trigger_tf="1min",
                setup_tf="3min",
                macro_tf="9min",
                displacement_mult=0.40,
                symbol="BTCUSDc",
            )

            # Set XAU to 3m / 9m / 45m, Disp 0.75
            manager.set_custom_timeframes(
                trigger_tf="3min",
                setup_tf="9min",
                macro_tf="45min",
                displacement_mult=0.75,
                symbol="XAUUSDc",
            )

            self.assertEqual(btc_engine._trigger_tf, "1min")
            self.assertEqual(btc_engine._setup_tf, "3min")
            self.assertEqual(btc_engine._macro_tf, "9min")
            self.assertEqual(btc_engine._displacement_mult, 0.40)

            self.assertEqual(xau_engine._trigger_tf, "3min")
            self.assertEqual(xau_engine._setup_tf, "9min")
            self.assertEqual(xau_engine._macro_tf, "45min")
            self.assertEqual(xau_engine._displacement_mult, 0.75)

            # Check DB persistence isolation
            saved_btc = self.store.get_auto_state(symbol="BTCUSDc")
            saved_xau = self.store.get_auto_state(symbol="XAUUSDc")

            self.assertEqual(saved_btc.trigger_tf, "1min")
            self.assertEqual(saved_btc.displacement_mult, 0.40)
            self.assertEqual(saved_xau.trigger_tf, "3min")
            self.assertEqual(saved_xau.displacement_mult, 0.75)

    def test_notifier_anti_spam_does_not_fire_continuously(self) -> None:
        notifier.reset_smc_plan_alert_cache()
        settings = Settings(_env_file=None)

        xau_setup = {
            "symbol": "XAUUSDc",
            "stage": "retest",
            "zone": {"side": "buy", "lower": 4005.0, "upper": 4015.0, "kind": "ob"},
            "retest_at": "2026-11-16T12:00:00Z",
            "trigger_tf": "3min",
            "setup_tf": "9min",
            "macro_tf": "45min",
            "displacement_mult": 0.8,
        }

        with patch.object(notifier, "_find_matching_plan_items", return_value=[{"type": "key", "key_type": "support", "level": 4010.0, "note": "Test"}]):
            with patch.object(notifier, "dispatch_telegram_notify") as mock_dispatch:
                # First check -> message generated and dispatched
                msg1 = notifier.check_and_dispatch_l4_plan_alert(settings, setup=xau_setup, last_price=4010.0)
                self.assertIsNotNone(msg1)
                self.assertEqual(mock_dispatch.call_count, 1)

                # Next 10 continuous ticks on XAU -> completely suppressed (0 additional dispatches)
                for _ in range(10):
                    msg = notifier.check_and_dispatch_l4_plan_alert(settings, setup=xau_setup, last_price=4010.0)
                    self.assertIsNone(msg)
                self.assertEqual(mock_dispatch.call_count, 1)

    def test_open_position_on_xau_does_not_block_btc_timeframe_change(self) -> None:
        market_data = MagicMock()
        service = MagicMock()
        service.selected_symbol = "BTCUSDc"
        service.current_equity.return_value = Decimal("10000.0")
        settings = Settings(_env_file=None)

        manager = SMCAutoManager(
            self.store, market_data, settings, service, active_symbols=["BTCUSDc", "XAUUSDc"]
        )
        btc_engine = manager.get_engine("BTCUSDc")
        xau_engine = manager.get_engine("XAUUSDc")

        self.assertIsNotNone(btc_engine)
        self.assertIsNotNone(xau_engine)

        # Open an auto position on XAUUSDc
        xau_pos = PaperPosition(
            position_id="xau-pos-1",
            symbol="XAUUSDc",
            side="buy",
            volume=Decimal("0.1"),
            entry_price=Decimal("2600.00"),
            stop_loss=Decimal("2590.00"),
            take_profit=Decimal("2620.00"),
            opened_at_msc=1700000000000,
            margin_used=Decimal("100.0"),
        )
        self.store.open_position(xau_pos, origin="auto_smc")

        with patch.object(btc_engine, "_sync_rates_from_mt5_or_store"), \
             patch.object(btc_engine, "_warm_up_closed_frames"), \
             patch.object(xau_engine, "_sync_rates_from_mt5_or_store"), \
             patch.object(xau_engine, "_warm_up_closed_frames"):

            # BTC config change MUST SUCCEED even when XAU has an open position
            manager.set_custom_timeframes(
                trigger_tf="1min",
                setup_tf="3min",
                macro_tf="9min",
                displacement_mult=0.40,
                symbol="BTCUSDc",
            )
            self.assertEqual(btc_engine._trigger_tf, "1min")
            self.assertEqual(btc_engine._setup_tf, "3min")
            self.assertEqual(btc_engine._macro_tf, "9min")

            # XAU config change MUST FAIL because XAU itself has an open auto position
            with self.assertRaises(ValueError) as ctx:
                manager.set_custom_timeframes(
                    trigger_tf="5min",
                    setup_tf="15min",
                    macro_tf="1h",
                    symbol="XAUUSDc",
                )
            self.assertIn("vị thế Auto mở", str(ctx.exception))
            self.assertIn("XAUUSDc", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()

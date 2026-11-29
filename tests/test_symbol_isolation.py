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

    def test_max_five_concurrent_positions_and_max_one_per_symbol(self) -> None:
        from app.paper_trading import Quote

        symbols = ["BTCUSDc", "XAUUSDc", "EURUSDc", "USDJPYc", "EURJPYc", "ETHUSDc"]
        market_data = MagicMock()
        market_data.connected = True
        market_data.get_quote_age_seconds.return_value = 0.5
        service = MagicMock()
        service.recovery_complete = True
        service.selected_symbol = "BTCUSDc"
        service.current_equity.return_value = Decimal("10000.0")
        settings = Settings(_env_file=None)

        manager = SMCAutoManager(
            self.store, market_data, settings, service, active_symbols=symbols
        )
        for s in symbols:
            eng = manager.get_engine(s)
            assert eng is not None
            eng._initialized = True
            eng._history_ready = True
            eng._enabled = True
            eng._baseline_equity = Decimal("10000.0")

        # Mở 4 vị thế Auto trên 4 mã đầu tiên -> Mã thứ 5 (EURJPYc) vẫn ĐƯỢC PHÉP mở lệnh,
        # nhưng 4 mã đã có lệnh thì BỊ CHẶN (tối đa 1 lệnh/mã)
        for idx, sym in enumerate(symbols[:4], start=1):
            p = PaperPosition(
                position_id=f"auto-{idx}",
                symbol=sym,
                side="buy",
                volume=Decimal("0.05"),
                entry_price=Decimal("100.0"),
                stop_loss=Decimal("95.0"),
                take_profit=Decimal("110.0"),
                opened_at_msc=1700000000000 + idx * 1000,
                margin_used=Decimal("10.0"),
            )
            self.store.upsert_live_position(p, origin="auto_smc")

        btc_eng = manager.get_engine("BTCUSDc")
        eurjpy_eng = manager.get_engine("EURJPYc")
        eth_eng = manager.get_engine("ETHUSDc")
        assert btc_eng and eurjpy_eng and eth_eng

        q_btc = Quote("BTCUSDc", 1700000050000, Decimal("60000"), Decimal("60005"), "c")
        q_ej = Quote("EURJPYc", 1700000050000, Decimal("174.50"), Decimal("174.52"), "c")
        q_eth = Quote("ETHUSDc", 1700000050000, Decimal("3000"), Decimal("3001"), "c")
        btc_eng._last_quote = q_btc
        eurjpy_eng._last_quote = q_ej
        eth_eng._last_quote = q_eth

        # Mã BTCUSDc đã có 1 lệnh -> chặn không cho mở lệnh thứ 2 trên cùng mã
        self.assertIn("already open", btc_eng._entry_gate_reason(q_btc) or "")
        # Đang có 4 lệnh mở -> mã thứ 5 (EURJPYc) được phép mở (trước đây giới hạn 3 sẽ bị chặn)
        self.assertIsNone(eurjpy_eng._entry_gate_reason(q_ej))

        # Mở nốt lệnh thứ 5 trên EURJPYc -> tổng đủ 5 lệnh Auto -> mã thứ 6 (ETHUSDc) bị chặn
        p5 = PaperPosition(
            position_id="auto-5",
            symbol="EURJPYc",
            side="buy",
            volume=Decimal("0.05"),
            entry_price=Decimal("174.52"),
            stop_loss=Decimal("174.20"),
            take_profit=Decimal("175.10"),
            opened_at_msc=1700000006000,
            margin_used=Decimal("10.0"),
        )
        self.store.upsert_live_position(p5, origin="auto_smc")
        reason_6th = eth_eng._entry_gate_reason(q_eth)
        self.assertIsNotNone(reason_6th)
        self.assertIn("Maximum concurrent positions (5)", reason_6th or "")

    def test_forex_l2_specialization_and_blocked_l1_falls_back_to_same_bar_l2(self) -> None:
        import pandas as pd
        from app.paper_trading import Quote
        from app.smc_auto import _PendingSetup, is_forex_l2_only_symbol
        from app.smc_strategy import LiquidityPool, SFPSweepResult, SMCSwing, SMCZone

        self.assertTrue(is_forex_l2_only_symbol("EURUSDc"))
        self.assertTrue(is_forex_l2_only_symbol("USDJPYc"))
        self.assertTrue(is_forex_l2_only_symbol("EURJPYc"))
        self.assertFalse(is_forex_l2_only_symbol("BTCUSDc"))
        self.assertFalse(is_forex_l2_only_symbol("XAUUSDc"))

        market_data = MagicMock()
        service = MagicMock()
        service.selected_symbol = "XAUUSDc"
        service.current_equity.return_value = Decimal("30000.0")
        settings = Settings(_env_file=None)

        xau_eng = SMCAutoEngine(self.store, market_data, settings, service, symbol="XAUUSDc")
        fx_eng = SMCAutoEngine(self.store, market_data, settings, service, symbol="USDJPYc")
        self.assertIn("Chuyên biệt Luồng 2", fx_eng.status().poi_status or "")

        times = [pd.Timestamp("2026-11-25 13:00:00+00:00") + pd.Timedelta(minutes=9 * i) for i in range(20)]
        frame3 = pd.DataFrame({
            "datetime": times,
            "open": [3605.0] * 20,
            "high": [3612.0] * 20,
            "low": [3600.0] * 20,
            "close": [3608.0] * 20,
            "volume": [10.0] * 20,
        })
        xau_eng._bias = "buy"
        xau_eng._setup = _PendingSetup(
            zone=SMCZone(lower=3601.0, upper=3606.0, side="buy", kind="fvg", formed_at=times[5]),
            stage="retest",
            retest_at=times[10],
        )
        swept = SMCSwing(index=12, price=3600.5, kind="low")
        target_sw = SMCSwing(index=8, price=3625.0, kind="high")
        sfp_mock = SFPSweepResult(
            is_sweep=True,
            side="buy",
            swept_swing=swept,
            sweep_price=3599.2,
            rejection_wick=5.8,
            body=3.0,
            atr_val=12.0,
            target_swing=target_sw,
            liquidity_pool=LiquidityPool(
                kind="major_low", price=3600.5, side="buy", tier="major", source_tf="45min",
                formed_at=times[12], score=2.9, name="45m SSL",
            ),
        )
        quote = Quote("XAUUSDc", 1700000050000, Decimal("3607.80"), Decimal("3608.00"), "c")

        # Giả lập L1 có MSS nhưng bị Khiên Chống Bẫy chặn (fvg_inducement_under_ob), còn L2 hợp lệ trên cùng nến -> L2 KHÔNG bị nuốt!
        def mock_shield(symbol, side, flow, *args, **kwargs):
            if flow == "L1":
                return ("fvg_inducement_under_ob", "Blocked L1 trap")
            return (None, None)

        with patch("app.smc_auto.has_mss_displacement", return_value=True), \
             patch("app.smc_auto.find_standalone_sfp_sweep", return_value=sfp_mock), \
             patch("app.smc_auto.check_smart_antitrap_shield", side_effect=mock_shield), \
             patch("app.smc_auto.tuning_journal.append_event"):
            xau_eng._try_mss_entry(quote, frame3, frame3, frame3)

        self.assertIsNotNone(xau_eng._ready_to_open)
        self.assertIsNone(xau_eng._entry_block_reason)
        self.assertEqual((xau_eng._ready_ctx or {}).get("flow"), "L2")

    def test_multi_zone_poi_stack_preserves_deep_origin_ob_when_shallow_fvg_breaks(self) -> None:
        import pandas as pd
        from app.paper_trading import Quote
        from app.smc_auto import _PendingSetup
        from app.smc_strategy import SMCZone

        market_data = MagicMock()
        service = MagicMock()
        service.selected_symbol = "BTCUSDc"
        service.current_equity.return_value = Decimal("30000.0")
        settings = Settings(_env_file=None)

        btc_eng = SMCAutoEngine(self.store, market_data, settings, service, symbol="BTCUSDc")
        btc_eng._bias = "buy"

        times = [pd.Timestamp("2026-11-26 10:00:00+00:00") + pd.Timedelta(minutes=15 * i) for i in range(20)]
        shallow_fvg = _PendingSetup(
            zone=SMCZone(lower=60500.0, upper=60600.0, side="buy", kind="fvg", formed_at=times[8]),
            stage="candidate",
            dr_pos=0.72,
        )
        deep_origin_ob = _PendingSetup(
            zone=SMCZone(lower=59900.0, upper=60100.0, side="buy", kind="order_block", formed_at=times[3]),
            stage="candidate",
            has_ob_fvg_overlap=True,
            dr_pos=0.18,
        )
        btc_eng._setup_stack = [shallow_fvg, deep_origin_ob]
        btc_eng._sync_primary_setup()
        btc_eng._persist_state()

        # Kiểm tra khôi phục từ SQLite bảo toàn đủ 2 tầng POI trong stack
        btc_reloaded = SMCAutoEngine(self.store, market_data, settings, service, symbol="BTCUSDc")
        btc_reloaded._restore_setup(self.store.get_auto_state("BTCUSDc").setup_json)
        self.assertEqual(len(btc_reloaded._setup_stack), 2)

        # Nến 18 đâm thủng FVG nông (close=60050 < 60500) nhưng chạm vào Origin OB sâu [59900, 60100]!
        frame3 = pd.DataFrame({
            "datetime": times,
            "open": [60400.0] * 20,
            "high": [60550.0] * 20,
            "low": [60200.0] * 20,
            "close": [60450.0] * 20,
            "volume": [10.0] * 20,
        })
        frame3.loc[18, ["open", "high", "low", "close"]] = [60520.0, 60530.0, 59980.0, 60050.0]
        btc_eng._maybe_promote_3m_retest(frame3.iloc[:19])
        # FVG nông đã bị loại, còn Origin OB sâu được thăng hạng lên 'retest'!
        self.assertEqual(len(btc_eng._setup_stack), 1)
        self.assertEqual(btc_eng._setup_stack[0].zone.kind, "order_block")
        self.assertEqual(btc_eng._setup_stack[0].stage, "retest")

        # Nến 19 xác nhận MSS bật tăng từ Origin OB -> Khớp lệnh L1 thành công!
        frame3.loc[19, ["open", "high", "low", "close"]] = [60050.0, 60480.0, 60020.0, 60460.0]
        quote = Quote("BTCUSDc", 1700000090000, Decimal("60458.0"), Decimal("60460.0"), "c")
        with patch("app.smc_auto.has_mss_displacement", return_value=True), \
             patch("app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)), \
             patch("app.smc_auto.tuning_journal.append_event"):
            btc_eng._try_mss_entry(quote, frame3, frame3, frame3)

        self.assertIsNotNone(btc_eng._ready_to_open)
        self.assertEqual((btc_eng._ready_ctx or {}).get("flow"), "L1")
        self.assertEqual((btc_eng._ready_ctx or {}).get("zone_kind"), "order_block")


if __name__ == "__main__":
    unittest.main()

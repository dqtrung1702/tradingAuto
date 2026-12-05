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

        symbols = ["BTCUSDc", "XAUUSDc", "EURUSDc", "USDJPYc", "GBPUSDc", "ETHUSDc"]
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

        # Mở 4 vị thế Auto trên 4 mã đầu tiên -> Mã thứ 5 (GBPUSDc) vẫn ĐƯỢC PHÉP mở lệnh,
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
        gbpusd_eng = manager.get_engine("GBPUSDc")
        eth_eng = manager.get_engine("ETHUSDc")
        assert btc_eng and gbpusd_eng and eth_eng

        q_btc = Quote("BTCUSDc", 1700000050000, Decimal("60000"), Decimal("60005"), "c")
        q_gu = Quote("GBPUSDc", 1700000050000, Decimal("1.30950"), Decimal("1.30965"), "c")
        q_eth = Quote("ETHUSDc", 1700000050000, Decimal("3000"), Decimal("3001"), "c")
        btc_eng._last_quote = q_btc
        gbpusd_eng._last_quote = q_gu
        eth_eng._last_quote = q_eth

        # Mã BTCUSDc đã có 1 lệnh -> chặn không cho mở lệnh thứ 2 trên cùng mã
        self.assertIn("already open", btc_eng._entry_gate_reason(q_btc) or "")
        # Đang có 4 lệnh mở -> GBPUSDc (chưa có lệnh) vẫn được phép mở (luồng độc lập, không trần tổng)
        self.assertIsNone(gbpusd_eng._entry_gate_reason(q_gu))

        # Mở nốt lệnh thứ 5 trên GBPUSDc -> các luồng độc lập hoàn toàn: KHÔNG có trần tổng, mã thứ 6 (ETHUSDc) vẫn được phép
        p5 = PaperPosition(
            position_id="auto-5",
            symbol="GBPUSDc",
            side="buy",
            volume=Decimal("0.05"),
            entry_price=Decimal("1.30965"),
            stop_loss=Decimal("1.30800"),
            take_profit=Decimal("1.31300"),
            opened_at_msc=1700000006000,
            margin_used=Decimal("10.0"),
        )
        self.store.upsert_live_position(p5, origin="auto_smc")
        self.assertIsNone(eth_eng._entry_gate_reason(q_eth))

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
        self.assertFalse(is_forex_l2_only_symbol("GBPUSDc"))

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

        with patch("app.smc_auto.ENABLE_LUONG_2", True), \
             patch("app.smc_auto.has_mss_displacement", return_value=True), \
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

        # Nến 19 xác nhận MSS bật tăng từ Origin OB (khi cấu trúc Setup 1H đã đồng pha 'buy') -> Khớp lệnh L1 thành công!
        frame3.loc[19, ["open", "high", "low", "close"]] = [60050.0, 60480.0, 60020.0, 60460.0]
        quote = Quote("BTCUSDc", 1700000090000, Decimal("60458.0"), Decimal("60460.0"), "c")
        with patch("app.smc_auto.determine_structure_bias", return_value="buy"), \
             patch("app.smc_auto.has_mss_displacement", return_value=True), \
             patch("app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)), \
             patch("app.smc_auto.tuning_journal.append_event"):
            btc_eng._try_mss_entry(quote, frame3, frame3, frame3)

        self.assertIsNotNone(btc_eng._ready_to_open)
        self.assertEqual((btc_eng._ready_ctx or {}).get("flow"), "B1")
        self.assertEqual((btc_eng._ready_ctx or {}).get("zone_kind"), "order_block")

    def test_l1_runaway_chase_guard_blocks_distant_mss_and_expires_stale_retest(self) -> None:
        import pandas as pd
        from app.paper_trading import Quote
        from app.smc_auto import _PendingSetup
        from app.smc_strategy import SMCZone

        market_data = MagicMock()
        service = MagicMock()
        service.selected_symbol = "BTCUSDc"
        service.current_equity.return_value = Decimal("28123.48")
        settings = Settings(_env_file=None)

        btc_eng = SMCAutoEngine(self.store, market_data, settings, service, symbol="BTCUSDc")
        btc_eng._bias = "buy"

        # Tái hiện đúng kịch bản lệnh #81114012: 1H FVG ở đáy [58593.81, 58934.26] đã chạm từ 5 tiếng trước,
        # sau đó giá đã bay vọt lên 60686 (+8.0x ATR_15m) mới nổ cây nến MSS cao trào -> BẮT BUỘC CHẶN & HỦY RETEST!
        times = [pd.Timestamp("2026-11-29 13:45:00+00:00") + pd.Timedelta(minutes=15 * i) for i in range(20)]
        stale_fvg = _PendingSetup(
            zone=SMCZone(lower=58593.81, upper=58934.26, side="buy", kind="fvg", formed_at=times[0]),
            stage="retest",
            retest_at=times[1],
            dr_pos=0.15,
        )
        btc_eng._setup_stack = [stale_fvg]
        btc_eng._sync_primary_setup()

        frame3 = pd.DataFrame({
            "datetime": times,
            "open": [59950.0] * 20,
            "high": [60080.0] * 20,
            "low": [59860.0] * 20,
            "close": [60010.0] * 20,
            "volume": [10.0] * 20,
        })
        # Nến cuối đóng tại 60686.24 (cách mép trên 58934.26 = +1752 giá ~ 7.3x ATR > 4.5x ATR)
        frame3.loc[19, ["open", "high", "low", "close"]] = [60124.22, 60948.16, 60124.22, 60686.24]
        quote = Quote("BTCUSDc", 1700000100000, Decimal("60684.98"), Decimal("60690.40"), "c")

        with patch("app.smc_auto.has_mss_displacement", return_value=True), \
             patch("app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)), \
             patch("app.smc_auto.tuning_journal.append_event"):
            btc_eng._try_mss_entry(quote, frame3, frame3, frame3)

        self.assertIsNone(btc_eng._ready_to_open)
        self.assertEqual(len(btc_eng._setup_stack), 0)
        self.assertIsNone(btc_eng._setup)

        # Tái hiện kịch bản #81874227: Đang chờ SELL FVG [60170, 60278], nến 15m đóng XANH tăng giá (O=59796 -> C=59856)
        # quét đỉnh nhỏ giữa không trung -> SFP nội khu L1 TUYỆT ĐỐI KHÔNG được bóp cò SELL trên nến xanh!
        sell_fvg = _PendingSetup(
            zone=SMCZone(lower=60170.35, upper=60277.81, side="sell", kind="fvg", formed_at=times[0]),
            stage="retest",
            retest_at=times[2],
            dr_pos=0.72,
        )
        btc_eng._bias = "sell"
        btc_eng._setup_stack = [sell_fvg]
        btc_eng._sync_primary_setup()
        frame_green = frame3.copy()
        frame_green.loc[19, ["open", "high", "low", "close"]] = [59796.0, 60093.0, 59745.0, 59856.0]
        q_sell = Quote("BTCUSDc", 1700000120000, Decimal("59854.42"), Decimal("59859.00"), "c")

        from app.smc_strategy import SFPSweepResult, SMCSwing
        fake_sfp = SFPSweepResult(
            is_sweep=True, side="sell", swept_swing=SMCSwing(12, 60055.0, "high"),
            sweep_price=60093.0, rejection_wick=237.0, body=60.0, atr_val=220.0,
        )
        with patch("app.smc_auto.has_mss_displacement", return_value=False), \
             patch("app.smc_auto.check_sfp_sweep_trigger", return_value=fake_sfp), \
             patch("app.smc_auto.find_standalone_sfp_sweep") as mock_l2, \
             patch("app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)):
            mock_l2.return_value = SFPSweepResult(False, None, None, 0.0, 0.0, 0.0, 220.0)
            btc_eng._try_mss_entry(q_sell, frame_green, frame_green, frame_green)

        self.assertIsNone(btc_eng._ready_to_open)

    def test_l1_hardening_ob_only_mandatory_mss_and_exhaustion_cap(self) -> None:
        import pandas as pd
        from app.paper_trading import Quote
        from app.smc_auto import _PendingSetup
        from app.smc_strategy import SFPSweepResult, SMCSwing, SMCZone

        market_data = MagicMock()
        service = MagicMock()
        service.selected_symbol = "XAUUSDc"
        service.current_equity.return_value = Decimal("4000.0")
        settings = Settings(_env_file=None)

        xau_eng = SMCAutoEngine(self.store, market_data, settings, service, symbol="XAUUSDc")
        xau_eng._bias = "sell"
        times = [pd.Timestamp("2026-12-01 08:00:00+00:00") + pd.Timedelta(minutes=9 * i) for i in range(20)]

        # 1. XAUUSDc (l1_ob_only=True) tự động gạt bỏ FVG khi khôi phục từ SQLite và không bóp cò L1 trên FVG
        fvg_item = _PendingSetup(
            zone=SMCZone(lower=3648.0, upper=3655.0, side="sell", kind="fvg", formed_at=times[2]),
            stage="retest",
            retest_at=times[5],
        )
        xau_eng._setup = fvg_item
        xau_eng._setup_stack = [fvg_item]
        xau_eng._persist_state()

        xau_reloaded = SMCAutoEngine(self.store, market_data, settings, service, symbol="XAUUSDc")
        xau_reloaded._restore_setup(self.store.get_auto_state("XAUUSDc").setup_json)
        self.assertEqual(len(xau_reloaded._setup_stack), 0)
        self.assertIsNone(xau_reloaded._setup)

        # 2. Khi có Order Block hợp lệ nhưng chỉ có SFP râu nhỏ (không có MSS) -> BỊ CHẶN (khóa cửa sau #87810749)!
        ob_item = _PendingSetup(
            zone=SMCZone(lower=3648.0, upper=3656.0, side="sell", kind="order_block", formed_at=times[3]),
            stage="retest",
            retest_at=times[6],
        )
        xau_eng._setup = ob_item
        xau_eng._setup_stack = [ob_item]
        frame3 = pd.DataFrame({
            "datetime": times,
            "open": [3650.0] * 20,
            "high": [3655.0] * 20,
            "low": [3645.0] * 20,
            "close": [3649.0] * 20,
            "volume": [10.0] * 20,
        })
        q_xau = Quote("XAUUSDc", 1700000200000, Decimal("3648.80"), Decimal("3649.00"), "c")
        sfp_doji = SFPSweepResult(
            is_sweep=True, side="sell", swept_swing=SMCSwing(10, 3654.0, "high"),
            sweep_price=3655.5, rejection_wick=5.0, body=1.2, atr_val=10.0,
        )
        empty_l2 = SFPSweepResult(False, "sell", None, 0.0, 0.0, 0.0, 10.0)
        with patch("app.smc_auto.has_mss_displacement", return_value=False), \
             patch("app.smc_auto.check_sfp_sweep_trigger", return_value=sfp_doji), \
             patch("app.smc_auto.find_standalone_sfp_sweep", return_value=empty_l2):
            xau_eng._try_mss_entry(q_xau, frame3, frame3, frame3)
        self.assertIsNone(xau_eng._ready_to_open)

        # 3. Nến MSS dãn biên cực đại (> 1.65x ATR: ATR=10, thân nến = 22.0 = 2.2x ATR) -> BỊ CHẶN chống bán đáy!
        frame_exhaust = frame3.copy()
        frame_exhaust.loc[19, ["open", "high", "low", "close"]] = [3654.0, 3655.0, 3631.0, 3632.0]
        q_exhaust = Quote("XAUUSDc", 1700000210000, Decimal("3631.80"), Decimal("3632.00"), "c")
        with patch("app.smc_auto.has_mss_displacement", return_value=True), \
             patch("app.smc_auto.find_standalone_sfp_sweep", return_value=empty_l2):
            xau_eng._try_mss_entry(q_exhaust, frame_exhaust, frame_exhaust, frame_exhaust)
        self.assertIsNone(xau_eng._ready_to_open)

        # 4. Nến MSS chuẩn mực (thân = 9.0 ~ 0.90x ATR <= 1.65x ATR) tại Order Block -> KHỚP LỆNH L1!
        frame_clean = frame3.copy()
        frame_clean.loc[19, ["open", "high", "low", "close"]] = [3653.0, 3654.0, 3643.5, 3644.0]
        q_clean = Quote("XAUUSDc", 1700000220000, Decimal("3643.80"), Decimal("3644.00"), "c")
        with patch("app.smc_auto.has_mss_displacement", return_value=True), \
             patch("app.smc_auto.find_standalone_sfp_sweep", return_value=empty_l2), \
             patch("app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)), \
             patch("app.smc_auto.tuning_journal.append_event"):
            xau_eng._try_mss_entry(q_clean, frame_clean, frame_clean, frame_clean)
        self.assertIsNotNone(xau_eng._ready_to_open)
        self.assertEqual((xau_eng._ready_ctx or {}).get("flow"), "L1")
        self.assertEqual((xau_eng._ready_ctx or {}).get("zone_kind"), "order_block")

    def test_pause_luong_2_blocks_l2_entries_and_keeps_l1_active(self) -> None:
        import pandas as pd
        from app.paper_trading import Quote
        from app.smc_auto import _PendingSetup
        from app.smc_strategy import SMCZone

        market_data = MagicMock()
        service = MagicMock()
        service.selected_symbol = "EURUSDc"
        service.current_equity.return_value = Decimal("4000.0")
        settings = Settings(_env_file=None)

        times = [pd.Timestamp("2026-12-01 08:00:00+00:00") + pd.Timedelta(minutes=15 * i) for i in range(20)]
        frame3 = pd.DataFrame({
            "datetime": times,
            "open": [1.1000] * 20,
            "high": [1.1010] * 20,
            "low": [1.0990] * 20,
            "close": [1.1005] * 20,
            "volume": [10.0] * 20,
        })

        # 1. Khi ENABLE_LUONG_2=False, mã chuyên L2 (EURUSDc) KHÔNG gọi find_standalone_sfp_sweep và không mở lệnh
        eur_eng = SMCAutoEngine(self.store, market_data, settings, service, symbol="EURUSDc")
        eur_eng._bias = "buy"
        q_eur = Quote("EURUSDc", 1700000300000, Decimal("1.10040"), Decimal("1.10050"), "c")
        with patch("app.smc_auto.ENABLE_LUONG_2", False), \
             patch("app.smc_auto.find_standalone_sfp_sweep") as mock_l2:
            eur_eng._try_mss_entry(q_eur, frame3, frame3, frame3)
        mock_l2.assert_not_called()
        self.assertIsNone(eur_eng._ready_to_open)
        self.assertEqual(eur_eng._latest_sfp_status, "⏸️ Luồng 2 đang tạm dừng")

        # 2. Luồng 1 trên XAUUSDc vẫn hoạt động bình thường khi Luồng 2 tạm dừng
        xau_eng = SMCAutoEngine(self.store, market_data, settings, service, symbol="XAUUSDc")
        xau_eng._bias = "sell"
        xau_eng._setup = _PendingSetup(
            zone=SMCZone(lower=3648.0, upper=3656.0, side="sell", kind="order_block", formed_at=times[3]),
            stage="retest",
            retest_at=times[6],
        )
        xau_eng._setup_stack = [xau_eng._setup]
        xau_frame = pd.DataFrame({
            "datetime": times,
            "open": [3650.0] * 20,
            "high": [3655.0] * 20,
            "low": [3645.0] * 20,
            "close": [3649.0] * 20,
            "volume": [10.0] * 20,
        })
        xau_frame.loc[19, ["open", "high", "low", "close"]] = [3653.0, 3654.0, 3643.5, 3644.0]
        q_xau = Quote("XAUUSDc", 1700000310000, Decimal("3643.80"), Decimal("3644.00"), "c")
        with patch("app.smc_auto.ENABLE_LUONG_2", False), \
             patch("app.smc_auto.has_mss_displacement", return_value=True), \
             patch("app.smc_auto.find_standalone_sfp_sweep") as mock_l2_xau, \
             patch("app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)), \
             patch("app.smc_auto.tuning_journal.append_event"):
            xau_eng._try_mss_entry(q_xau, xau_frame, xau_frame, xau_frame)
        mock_l2_xau.assert_not_called()
        self.assertIsNotNone(xau_eng._ready_to_open)
        self.assertEqual((xau_eng._ready_ctx or {}).get("flow"), "L1")

    def test_isolated_l2_paper_mode_routes_l2_to_paper_and_l1_to_live(self) -> None:
        import pandas as pd
        from app.paper_trading import Quote
        from app.smc_auto import _PendingSetup
        from app.smc_strategy import LiquidityPool, SFPSweepResult, SMCSwing, SMCZone

        l2_db_path = Path(self.temp_dir.name) / "test_l2_paper.sqlite3"
        l2_store = PaperStore(l2_db_path)
        l2_store.initialize(initial_balance=Decimal("4000"), leverage=500)

        market_data = MagicMock()
        market_data.connected = True
        market_data.get_quote_age_seconds.return_value = 0.5

        live_exec = MagicMock()
        live_exec.selected_symbol = "XAUUSDc"
        live_exec.recovery_complete = True
        live_exec.current_equity.return_value = Decimal("4000.0")
        live_pos = PaperPosition(
            position_id="live-l1-1",
            symbol="XAUUSDc",
            side="sell",
            volume=Decimal("0.02"),
            entry_price=Decimal("3644.00"),
            stop_loss=Decimal("3656.00"),
            take_profit=Decimal("3622.40"),
            opened_at_msc=1700000400000,
            margin_used=Decimal("20.0"),
        )
        def _save_live_pos(*args, **kwargs):
            self.store.open_position(live_pos, origin="auto_smc")
            return live_pos

        live_exec.open_position_with_risk.side_effect = _save_live_pos

        l2_exec = MagicMock()
        l2_exec.selected_symbol = "XAUUSDc"
        l2_exec.recovery_complete = True
        l2_exec.current_equity.return_value = Decimal("4000.0")
        l2_pos = PaperPosition(
            position_id="paper-l2-1",
            symbol="XAUUSDc",
            side="sell",
            volume=Decimal("0.02"),
            entry_price=Decimal("3644.00"),
            stop_loss=Decimal("3656.00"),
            take_profit=Decimal("3622.40"),
            opened_at_msc=1700000400000,
            margin_used=Decimal("20.0"),
        )

        def _save_l2_pos(*args, **kwargs):
            l2_store.open_position(l2_pos, origin="auto_smc")
            return l2_pos

        l2_exec.open_position_with_risk.side_effect = _save_l2_pos

        settings = Settings(_env_file=None)
        manager = SMCAutoManager(
            self.store,
            market_data,
            settings,
            live_exec,
            active_symbols=["XAUUSDc"],
            l2_executor=l2_exec,
            l2_store=l2_store,
        )
        xau_eng = manager.get_engine("XAUUSDc")
        assert xau_eng is not None
        self.assertTrue(xau_eng._l2_live_mode)
        xau_eng._l2_live_mode = False
        xau_eng._initialized = True
        xau_eng._history_ready = True
        xau_eng._enabled = True
        xau_eng._baseline_date = "2026-12-02"
        xau_eng._baseline_equity = Decimal("4000.0")
        xau_eng._bias = "sell"
        q_xau = Quote("XAUUSDc", 1700000400000, Decimal("3643.80"), Decimal("3644.00"), "c")
        xau_eng._last_quote = q_xau

        times = [pd.Timestamp("2026-12-02 01:00:00+00:00") + pd.Timedelta(minutes=9 * i) for i in range(20)]
        frame = pd.DataFrame({
            "datetime": times,
            "open": [3650.0] * 20,
            "high": [3655.0] * 20,
            "low": [3645.0] * 20,
            "close": [3649.0] * 20,
            "volume": [10.0] * 20,
        })
        frame.loc[19, ["open", "high", "low", "close"]] = [3653.0, 3655.5, 3643.5, 3644.0]
        xau_eng._setup = _PendingSetup(
            zone=SMCZone(lower=3648.0, upper=3656.0, side="sell", kind="order_block", formed_at=times[3]),
            stage="retest",
            retest_at=times[6],
        )
        xau_eng._setup_stack = [xau_eng._setup]

        sfp_mock = SFPSweepResult(
            is_sweep=True,
            side="sell",
            swept_swing=SMCSwing(12, 3654.0, "high"),
            sweep_price=3655.5,
            rejection_wick=2.5,
            body=9.0,
            atr_val=10.0,
            target_swing=SMCSwing(8, 3622.0, "low"),
            liquidity_pool=LiquidityPool(
                kind="major_high", price=3654.0, side="sell", tier="major", source_tf="45min",
                formed_at=times[12], score=3.5, name="45m BSL",
            ),
        )

        with patch("app.smc_auto.ENABLE_LUONG_2", True), \
             patch("app.smc_auto.L2_PAPER_MODE", True), \
             patch("app.smc_auto.has_mss_displacement", return_value=True), \
             patch("app.smc_auto.find_standalone_sfp_sweep", return_value=sfp_mock), \
             patch("app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)), \
             patch("app.smc_auto.tuning_journal.append_event"):
            xau_eng._try_mss_entry(q_xau, frame, frame, frame)
            xau_eng._try_entry(q_xau)

        # Cả L1 Live và L2 Paper đều được thực thi độc lập trên đúng executor của mình!
        live_exec.open_position_with_risk.assert_called_once()
        l2_exec.open_position_with_risk.assert_called_once()
        self.assertEqual(l2_store.get_position_origin("paper-l2-1"), "auto_smc")
        self.assertEqual(self.store.get_position_origin("live-l1-1"), "auto_smc")
        self.assertEqual(len(l2_store.get_open_positions()), 1)
        self.assertEqual(len(self.store.get_open_positions()), 1)

    def test_l1_blocked_entry_preserves_poi_stack_and_filled_entry_keeps_deeper_origin_ob(self) -> None:
        import pandas as pd
        from app.paper_trading import PaperTrade, Quote
        from app.smc_auto import _PendingSetup
        from app.smc_strategy import SMCZone

        market_data = MagicMock()
        market_data.connected = True
        market_data.get_quote_age_seconds.return_value = 0.5
        service = MagicMock()
        service.selected_symbol = "BTCUSDc"
        service.recovery_complete = True
        service.current_equity.return_value = Decimal("4000.0")
        settings = Settings(_env_file=None)

        btc_eng = SMCAutoEngine(self.store, market_data, settings, service, symbol="BTCUSDc")
        btc_eng._initialized = True
        btc_eng._history_ready = True
        btc_eng._enabled = True
        btc_eng._baseline_date = "2026-12-02"
        btc_eng._baseline_equity = Decimal("4000.0")
        btc_eng._bias = "buy"

        times = [pd.Timestamp("2026-12-02 01:00:00+00:00") + pd.Timedelta(minutes=15 * i) for i in range(20)]
        shallow_ob = _PendingSetup(
            zone=SMCZone(lower=60400.0, upper=60500.0, side="buy", kind="order_block", formed_at=times[8]),
            stage="retest",
            retest_at=times[12],
            dr_pos=0.45,
        )
        deep_ob = _PendingSetup(
            zone=SMCZone(lower=59900.0, upper=60050.0, side="buy", kind="order_block", formed_at=times[3]),
            stage="candidate",
            dr_pos=0.15,
        )
        btc_eng._setup_stack = [shallow_ob, deep_ob]
        btc_eng._sync_primary_setup()

        frame = pd.DataFrame({
            "datetime": times,
            "open": [60420.0] * 20,
            "high": [60550.0] * 20,
            "low": [60390.0] * 20,
            "close": [60480.0] * 20,
            "volume": [10.0] * 20,
        })
        frame.loc[19, ["open", "high", "low", "close"]] = [60430.0, 60620.0, 60420.0, 60600.0]
        q_btc = Quote("BTCUSDc", 1700000500000, Decimal("60598.0"), Decimal("60600.0"), "c")
        btc_eng._last_quote = q_btc

        # 1. Nếu _try_entry bị gate chặn (ví dụ đang có 1 lệnh mở khác), POI KHÔNG được phép bị xóa mất khỏi stack!
        existing_pos = PaperPosition(
            position_id="btc-existing", symbol="BTCUSDc", side="buy", volume=Decimal("0.01"),
            entry_price=Decimal("60300"), stop_loss=Decimal("60000"), take_profit=Decimal("60900"),
            opened_at_msc=1700000400000, margin_used=Decimal("10.0"),
        )
        self.store.open_position(existing_pos, origin="auto_smc")
        with patch("app.smc_auto.ENABLE_LUONG_2", False), \
             patch("app.smc_auto.determine_structure_bias", return_value="buy"), \
             patch("app.smc_auto.has_mss_displacement", return_value=True), \
             patch("app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)), \
             patch("app.smc_auto.tuning_journal.append_event"):
            btc_eng._try_mss_entry(q_btc, frame, frame, frame)
            btc_eng._try_entry(q_btc)

        service.open_position_with_risk.assert_not_called()
        self.assertEqual(len(btc_eng._setup_stack), 2)

        # 2. Khi lệnh cũ đã đóng và _try_entry khớp lệnh thành công ở shallow_ob -> chỉ xóa shallow_ob, GIỮ LẠI deep_ob!
        self.store.close_position(
            existing_pos.position_id,
            PaperTrade(
                position=existing_pos,
                exit_price=Decimal("60500"),
                closed_at_msc=1700000450000,
                reason="manual",
                realized_pnl=Decimal("2.0"),
            ),
        )
        new_pos = PaperPosition(
            position_id="btc-new-l1", symbol="BTCUSDc", side="buy", volume=Decimal("0.01"),
            entry_price=Decimal("60600"), stop_loss=Decimal("60300"), take_profit=Decimal("61140"),
            opened_at_msc=1700000500000, margin_used=Decimal("10.0"),
        )
        service.open_position_with_risk.return_value = new_pos
        with patch("app.smc_auto.ENABLE_LUONG_2", False), \
             patch("app.smc_auto.determine_structure_bias", return_value="buy"), \
             patch("app.smc_auto.has_mss_displacement", return_value=True), \
             patch("app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)), \
             patch("app.smc_auto.tuning_journal.append_event"):
            btc_eng._try_mss_entry(q_btc, frame, frame, frame)
            btc_eng._try_entry(q_btc)

        service.open_position_with_risk.assert_called_once()
        self.assertEqual(len(btc_eng._setup_stack), 1)
        self.assertEqual(btc_eng._setup_stack[0].zone.lower, 59900.0)

        # 3. Khi cấu trúc Setup 1H đang ngược pha ('sell') hoặc sideway (None) so với Macro ('buy'), BTC L1 khóa bóp cò chống bắt dao rơi!
        btc_eng._setup_stack[0].stage = "retest"
        btc_eng._setup_stack[0].retest_at = times[12]
        for bad_setup_bias in ("sell", None):
            with patch("app.smc_auto.ENABLE_LUONG_2", False), \
                 patch("app.smc_auto.determine_structure_bias", return_value=bad_setup_bias), \
                 patch("app.smc_auto.has_mss_displacement", return_value=True), \
                 patch("app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)), \
                 patch("app.smc_auto.tuning_journal.append_event"):
                btc_eng._try_mss_entry(q_btc, frame, frame, frame)
            self.assertIsNone(btc_eng._ready_to_open)
            self.assertEqual((btc_eng._latest_gate or {}).get("gate"), "local_bias")

    def test_l2_params_completely_independent_from_l1(self) -> None:
        settings = Settings(_env_file=None)
        market_data = MagicMock()
        service = MagicMock()
        service.selected_symbol = "BTCUSDc"
        btc_eng = SMCAutoEngine(self.store, market_data, settings, service, symbol="BTCUSDc")
        btc_eng._trigger_timeframe = "15min"
        btc_eng._setup_timeframe = "1h"
        btc_eng._macro_timeframe = "4h"
        btc_eng._displacement_mult = 0.65
        btc_eng._buffer_atr_mult = 0.85
        btc_eng._swing_left = 3

        # Cấu hình L2 khác hoàn toàn L1 (khung 5m/15m/1h, SL buffer 0.55x, swing 2, RR 2.2)
        st = btc_eng.set_l2_config(
            l2_enabled=False,
            l2_trigger_tf="5min",
            l2_setup_tf="15min",
            l2_macro_tf="1h",
            l2_buffer_atr_mult=0.55,
            l2_swing_left=2,
            max_penetration_atr=0.75,
            min_wick_body_ratio=1.6,
            eqh_tolerance_atr=0.08,
            l2_min_penetration_atr=0.04,
            l2_primary_rr=2.2,
            l2_min_opposing_rr=1.4,
            l2_max_opposing_rr=2.8,
            l2_min_pool_score=3.2,
            l2_allow_counter_setup=True,
        )
        # Kiểm tra L1 không hề bị thay đổi
        self.assertEqual(st.trigger_tf, "15min")
        self.assertEqual(st.setup_tf, "1h")
        self.assertEqual(st.macro_tf, "4h")
        self.assertEqual(st.displacement_mult, 0.65)
        self.assertEqual(st.buffer_atr_mult, 0.85)
        self.assertEqual(st.swing_left, 3)

        # Kiểm tra L2 mang đúng cấu hình độc lập
        self.assertFalse(st.l2_enabled)
        self.assertEqual(st.l2_trigger_tf, "5min")
        self.assertEqual(st.l2_setup_tf, "15min")
        self.assertEqual(st.l2_macro_tf, "1h")
        self.assertEqual(st.l2_buffer_atr_mult, 0.55)
        self.assertEqual(st.l2_swing_left, 2)
        self.assertEqual(st.max_penetration_atr, 0.75)
        self.assertEqual(st.min_wick_body_ratio, 1.6)
        self.assertEqual(st.eqh_tolerance_atr, 0.08)
        self.assertEqual(st.l2_min_penetration_atr, 0.04)
        self.assertEqual(st.l2_primary_rr, 2.2)
        self.assertEqual(st.l2_min_opposing_rr, 1.4)
        self.assertEqual(st.l2_max_opposing_rr, 2.8)
        self.assertEqual(st.l2_min_pool_score, 3.2)
        self.assertTrue(st.l2_allow_counter_setup)
        self.assertTrue(btc_eng._uses_independent_l2_timeframes())
        self.assertFalse(btc_eng._is_l2_enabled())
        self.assertTrue(btc_eng._allows_l2_counter_setup())

        # Kiểm tra reload từ SQLite bảo toàn 100% tách biệt L1 vs L2
        btc_reloaded = SMCAutoEngine(self.store, market_data, settings, service, symbol="BTCUSDc")
        btc_reloaded.sync_from_db_if_changed()
        st2 = btc_reloaded.status()
        self.assertEqual(st2.trigger_tf, "15min")
        self.assertEqual(st2.buffer_atr_mult, 0.85)
        self.assertEqual(st2.swing_left, 3)
        self.assertEqual(st2.l2_trigger_tf, "5min")
        self.assertEqual(st2.l2_buffer_atr_mult, 0.55)
        self.assertEqual(st2.l2_swing_left, 2)
        self.assertEqual(st2.l2_primary_rr, 2.2)
        self.assertEqual(st2.l2_min_pool_score, 3.2)

        # Kiểm tra chiều ngược lại: cập nhật L1 via set_custom_timeframes KHÔNG được ghi đè bất kỳ tham số L2 nào!
        st3 = btc_eng.set_custom_timeframes(
            trigger_tf="9min",
            setup_tf="45min",
            macro_tf="3h",
            displacement_mult=0.90,
            buffer_atr_mult=1.10,
            swing_left=4,
        )
        self.assertEqual(st3.trigger_tf, "9min")
        self.assertEqual(st3.setup_tf, "45min")
        self.assertEqual(st3.macro_tf, "3h")
        self.assertEqual(st3.displacement_mult, 0.90)
        self.assertEqual(st3.buffer_atr_mult, 1.10)
        self.assertEqual(st3.swing_left, 4)
        # Toàn bộ L2 giữ nguyên 100%
        self.assertFalse(st3.l2_enabled)
        self.assertEqual(st3.l2_trigger_tf, "5min")
        self.assertEqual(st3.l2_setup_tf, "15min")
        self.assertEqual(st3.l2_macro_tf, "1h")
        self.assertEqual(st3.l2_buffer_atr_mult, 0.55)
        self.assertEqual(st3.l2_swing_left, 2)
        self.assertEqual(st3.max_penetration_atr, 0.75)
        self.assertEqual(st3.min_wick_body_ratio, 1.6)
        self.assertEqual(st3.eqh_tolerance_atr, 0.08)
        self.assertEqual(st3.l2_min_penetration_atr, 0.04)
        self.assertEqual(st3.l2_primary_rr, 2.2)
        self.assertEqual(st3.l2_min_opposing_rr, 1.4)
        self.assertEqual(st3.l2_max_opposing_rr, 2.8)
        self.assertEqual(st3.l2_min_pool_score, 3.2)
        self.assertTrue(st3.l2_allow_counter_setup)

        # Kiểm tra _stop_price dùng buffer khác nhau cho L1 vs L2 trên cùng nến
        import pandas as pd
        from app.smc_strategy import SMCZone
        times = [pd.Timestamp("2026-12-02 01:00:00+00:00") + pd.Timedelta(minutes=5 * i) for i in range(20)]
        frame = pd.DataFrame({
            "datetime": times,
            "open": [60000.0] * 20,
            "high": [60200.0] * 20,
            "low": [59800.0] * 20,
            "close": [60050.0] * 20,
            "volume": [10.0] * 20,
        })
        zone = SMCZone(lower=59850.0, upper=59950.0, side="buy", kind="order_block", formed_at=times[10])
        sl_l1 = btc_eng._stop_price(zone, frame, flow_tag="L1")
        sl_l2 = btc_eng._stop_price(zone, frame, flow_tag="L2")
        # L1 buffer=1.10 > L2 buffer=0.55 => SL buy của L1 nằm sâu hơn (nhỏ hơn) SL buy của L2
        self.assertLess(sl_l1, sl_l2)

    def test_experimental_flows_5_isolated_paper_runners(self) -> None:
        from app.experimental_flows import ExperimentalFlowManager

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            xau_cfg_path = tmp_path / "xau_flows.json"
            btc_cfg_path = tmp_path / "btc_flows.json"
            settings = Settings(_env_file=None)
            market_data = MagicMock()
            mgr = ExperimentalFlowManager(
                market_data, settings, config_path=xau_cfg_path, btc_config_path=btc_cfg_path
            )
            # Đảm bảo 6 luồng XAU (L4..L10) và 3 luồng BTC (B3..B5) tách bạch định danh & file cấu hình
            self.assertEqual(
                list(mgr.runners.keys()),
                ["L4", "L5", "L7", "L8", "L9", "L10", "B3", "B4", "B5"],
            )
            for fid, runner in mgr.runners.items():
                runner.config.db_path = str(tmp_path / f"{fid.lower()}.sqlite3")

            # Cập nhật cấu hình L5 (XAU) & B3 (BTC) lưu vào đúng 2 file cấu hình riêng biệt, không trộn lẫn
            snap_l5 = mgr.update_flow_config("L5", enabled=False, primary_rr=2.1, buffer_atr_mult=0.65)
            snap_b3 = mgr.update_flow_config("B3", primary_rr=1.75)
            self.assertFalse(snap_l5["enabled"])
            self.assertEqual(snap_l5["primary_rr"], 2.1)
            self.assertEqual(snap_l5["buffer_atr_mult"], 0.65)
            self.assertEqual(snap_b3["primary_rr"], 1.75)
            self.assertTrue(mgr.runners["L4"].config.enabled)
            self.assertEqual(mgr.runners["L4"].config.primary_rr, 1.6)
            import json as _json
            xau_saved = _json.loads(xau_cfg_path.read_text(encoding="utf-8"))
            btc_saved = _json.loads(btc_cfg_path.read_text(encoding="utf-8"))
            self.assertEqual(set(xau_saved.keys()), {"L4", "L5", "L7", "L8", "L9", "L10"})
            self.assertEqual(set(btc_saved.keys()), {"B3", "B4", "B5"})

            # required_timeframes("XAUUSDc") và ("BTCUSDc") cô lập đúng theo từng mã
            tfs = mgr.required_timeframes("XAUUSDc")
            self.assertIn("9min", tfs)
            self.assertIn("45min", tfs)
            self.assertIn("3h", tfs)
            self.assertIn("15min", tfs)
            self.assertIn("1h", tfs)
            self.assertIn("4h", tfs)
            self.assertNotIn("20min", tfs)

            btc_tfs = mgr.required_timeframes("BTCUSDc")
            self.assertIn("20min", btc_tfs)
            self.assertIn("9min", btc_tfs)
            self.assertIn("5min", btc_tfs)

            # Kiểm tra cô lập hoàn toàn giữa các luồng: chỉnh L4 không làm thay đổi L7, L8, L9
            mgr.update_flow_config(
                "L4",
                symbol="BTCUSDc",
                trigger_tf="5min",
                setup_tf="15min",
                macro_tf="1h",
                displacement_mult=0.85,
                swing_left=4,
                max_chase_atr=2.4,
                max_mss_body_atr=1.4,
                zone_ttl_bars=24,
                retest_window_bars=6,
            )
            self.assertEqual(mgr.runners["L4"].config.symbol, "BTCUSDc")
            self.assertEqual(mgr.runners["L4"].config.trigger_tf, "5min")
            self.assertEqual(mgr.runners["L4"].config.swing_left, 4)
            self.assertEqual(mgr.runners["L4"].config.max_chase_atr, 2.4)
            self.assertEqual(mgr.runners["L4"].config.zone_ttl_bars, 24)
            self.assertEqual(mgr.runners["L7"].config.symbol, "XAUUSDc")
            self.assertEqual(mgr.runners["L7"].config.trigger_tf, "9min")
            self.assertEqual(mgr.runners["L7"].config.swing_left, 2)
            self.assertEqual(mgr.runners["L7"].config.max_chase_atr, 3.5)
            self.assertEqual(mgr.runners["L7"].config.zone_ttl_bars, 48)
            self.assertEqual(mgr.runners["L8"].config.trigger_tf, "3min")
            self.assertEqual(mgr.runners["L9"].config.trigger_tf, "15min")

            # Kiểm tra _determine_macro_bias và _select_target dùng đúng tham số riêng khi truyền swing_left/TF của L2
            eng = SMCAutoEngine(self.store, market_data, settings, MagicMock(), symbol="XAUUSDc")
            eng.set_custom_timeframes(trigger_tf="15min", setup_tf="1h", macro_tf="4h", swing_left=5)
            eng.set_l2_config(l2_trigger_tf="3min", l2_setup_tf="9min", l2_macro_tf="1h", l2_swing_left=2)
            self.assertEqual(eng._swing_left, 5)
            self.assertEqual(eng._l2_swing_left, 2)
            self.assertEqual(eng._trigger_tf, "15min")
            self.assertEqual(eng._l2_trigger_tf, "3min")
            self.assertEqual(eng._setup_tf, "1h")
            self.assertEqual(eng._l2_setup_tf, "9min")

    def test_refresh_frames_preserves_htf_ohlc_when_recent_ticks_truncate_bar_start(self) -> None:
        import pandas as pd

        settings = Settings(_env_file=None)
        market_data = MagicMock()
        market_data.connected = False
        eng = SMCAutoEngine(self.store, market_data, settings, MagicMock(), symbol="XAUUSDc")
        eng._rates_synced = True
        eng._frames["1h"] = pd.DataFrame({
            "datetime": pd.to_datetime(["2026-12-04 02:00:00Z"]),
            "open": [3745.0],
            "high": [3754.2],
            "low": [3710.5],
            "close": [3720.0],
            "volume": [100.0],
        })
        # Giả lập _ticks chỉ còn phủ 10 phút cuối cây nến 1h (02:50..02:55Z) ở vùng giá 3715..3718
        eng._ticks = pd.DataFrame({
            "time_msc": [int(pd.Timestamp("2026-12-04 02:50:00Z").timestamp() * 1000), int(pd.Timestamp("2026-12-04 02:55:00Z").timestamp() * 1000)],
            "bid": [3718.0, 3715.0],
            "ask": [3718.2, 3715.2],
            "last": [0.0, 0.0],
            "volume": [1.0, 1.0],
            "volume_real": [1.0, 1.0],
            "datetime": pd.to_datetime(["2026-12-04 02:50:00Z", "2026-12-04 02:55:00Z"]),
        })
        eng._refresh_frames()
        bar = eng._frames["1h"].iloc[-1]
        self.assertAlmostEqual(float(bar["open"]), 3745.0)
        self.assertAlmostEqual(float(bar["high"]), 3754.2)
        self.assertAlmostEqual(float(bar["low"]), 3710.5)
        self.assertAlmostEqual(float(bar["close"]), 3715.1)

    def test_l1_and_l2_live_are_independent_peers_when_l1_disabled_or_paused(self) -> None:
        from app.paper_trading import Quote

        settings = Settings(_env_file=None, trading_mode="live")
        market_data = MagicMock()
        market_data.connected = True
        market_data.get_quote_age_seconds.return_value = 1.0
        executor = MagicMock()
        executor.selected_symbol = "BTCUSDc"
        executor.current_equity.return_value = Decimal("4000.0")
        pos_l2 = PaperPosition(
            position_id="live-l2-1",
            symbol="BTCUSDc",
            side="buy",
            volume=Decimal("0.05"),
            entry_price=Decimal("60000"),
            stop_loss=Decimal("59500"),
            take_profit=Decimal("60800"),
            opened_at_msc=1700000000000,
            margin_used=Decimal("10"),
        )
        executor.open_position_with_risk.return_value = pos_l2

        eng = SMCAutoEngine(self.store, market_data, settings, executor, symbol="BTCUSDc")
        eng._initialized = True
        eng._history_ready = True
        eng._enabled = False  # Tắt L1 hoàn toàn
        eng._l2_enabled = True  # L2 vẫn đang bật (l2_live_mode=True)
        eng._l2_live_mode = True

        quote = Quote("BTCUSDc", 1700000050000, Decimal("59995"), Decimal("60000"), "c")
        eng._last_quote = quote

        # 1) Khi B1 đã tắt nhưng B2 có tín hiệu -> B2 vẫn khớp bình thường qua Live executor (origin='auto_b2')
        eng._ready_to_open = ("buy", Decimal("59500"), Decimal("60800"))
        eng._ready_ctx = {"flow": "B2", "side": "buy"}
        eng._try_entry(quote)
        executor.open_position_with_risk.assert_called_once_with(
            "BTCUSDc", "buy", Decimal("59500"), Decimal("60800"), origin="auto_b2"
        )

        # 2) Khi B1 đã tắt mà còn tín hiệu B1 -> B1 bị chặn, không khớp
        executor.open_position_with_risk.reset_mock()
        eng._ready_to_open = ("buy", Decimal("59500"), Decimal("60800"))
        eng._ready_ctx = {"flow": "B1", "side": "buy"}
        eng._try_entry(quote)
        executor.open_position_with_risk.assert_not_called()

        # 3) Khi B1 bật -> BTCUSDc phát lệnh với origin='auto_b1'
        eng._enabled = True
        eng._baseline_date = "2026-12-05"
        eng._baseline_equity = Decimal("4000.0")
        eng._ready_to_open = ("buy", Decimal("59500"), Decimal("60800"))
        eng._ready_ctx = {"flow": "B1", "side": "buy"}
        eng._try_entry(quote)
        executor.open_position_with_risk.assert_called_once_with(
            "BTCUSDc", "buy", Decimal("59500"), Decimal("60800"), origin="auto_b1"
        )


if __name__ == "__main__":
    unittest.main()

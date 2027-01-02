from __future__ import annotations

from decimal import Decimal
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from app.config import Settings, get_settings
from app.paper_store import PaperStore, PaperAutoState, PaperPosition
from app.smc_auto import SMCAutoManager, SMCAutoEngine
from app import notifier
from tests.flow_test_support import create_isolated_experimental_flow_manager


class SymbolIsolationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "test_isolation.sqlite3"
        self._settings_environment = patch.dict(
            os.environ,
            {
                "OHLCV_DIR": str(Path(self.temp_dir.name) / "ohlcv"),
                "PARQUET_DIR": str(Path(self.temp_dir.name) / "parquet_ticks"),
                "PAPER_DB_PATH": str(self.db_path),
            },
        )
        self._settings_environment.start()
        self.addCleanup(self._settings_environment.stop)
        get_settings.cache_clear()
        self.addCleanup(get_settings.cache_clear)
        self.store = PaperStore(self.db_path)
        self.store.initialize()
        self._journal_patcher = patch(
            "app.tuning_journal.DEFAULT_JOURNAL_PATH",
            Path(self.temp_dir.name) / "test_live_journal.jsonl",
        )
        self._journal_patcher.start()
        self.addCleanup(self._journal_patcher.stop)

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
        settings = Settings(
            _env_file=None,
            ohlcv_dir=str(Path(self.temp_dir.name) / "ohlcv"),
        )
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
        settings = Settings(_env_file=None, telegram_bot_token="TOK", telegram_chat_id=12345)
        map_payload = {
            "macro_summary": "Plan đầu phiên",
            "symbols": {
                "XAUUSDc": {
                    "last_price": 4010.0,
                    "key_levels": [{"price": 4025.0, "side": "sell", "kind": "pdh", "label": "PDH 4025"}],
                    "avoid_zones": [],
                }
            },
        }
        with patch.object(notifier, "dispatch_telegram_notify") as mock_dispatch:
            # First Map Plan update -> message generated and dispatched
            sent1 = notifier.notify_liquidity_map_updated(settings, map_payload, source="Automation")
            self.assertEqual(len(sent1), 1)
            self.assertEqual(mock_dispatch.call_count, 1)

            # Next 10 identical calls -> completely suppressed (0 additional dispatches)
            for _ in range(10):
                sent_dup = notifier.notify_liquidity_map_updated(settings, map_payload, source="Automation")
                self.assertEqual(len(sent_dup), 0)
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
        settings = Settings(
            _env_file=None,
            ohlcv_dir=str(Path(self.temp_dir.name) / "ohlcv"),
        )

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
        from app.configs import get_symbol_profile
        from app.smc_auto import _PendingSetup, is_forex_l2_only_symbol
        from app.smc_strategy import LiquidityPool, SFPSweepResult, SMCSwing, SMCZone

        self.assertTrue(is_forex_l2_only_symbol("EURUSDc"))
        self.assertTrue(is_forex_l2_only_symbol("USDJPYc"))
        self.assertTrue(is_forex_l2_only_symbol("EURJPYc"))
        self.assertFalse(is_forex_l2_only_symbol("BTCUSDc"))
        self.assertFalse(is_forex_l2_only_symbol("XAUUSDc"))
        self.assertFalse(is_forex_l2_only_symbol("GBPUSDc"))

        jpy_prof = get_symbol_profile("USDJPYc")
        self.assertIsNotNone(jpy_prof)
        self.assertFalse(jpy_prof.enable_luong_1)
        self.assertFalse(jpy_prof.enable_luong_2)
        self.assertTrue(jpy_prof.l1_ob_only)
        self.assertTrue(jpy_prof.l1_align_setup)
        self.assertAlmostEqual(float(jpy_prof.default_primary_rr), 1.5)
        self.assertFalse(jpy_prof.l1_live_mode)
        self.assertTrue(get_symbol_profile("EURUSDc").l2_live_mode)
        self.assertFalse(get_symbol_profile("GBPUSDc").l1_live_mode)
        self.assertAlmostEqual(float(jpy_prof.l1_sl_min_dist or 0.0), 0.14)
        self.assertAlmostEqual(float(jpy_prof.l1_sl_max_dist or 0.0), 0.28)
        self.assertAlmostEqual(float(jpy_prof.l1_tp_floor or 0.0), 0.20)
        self.assertAlmostEqual(float(jpy_prof.l1_tp_ceiling or 0.0), 0.45)
        self.assertAlmostEqual(float(jpy_prof.l1_max_sl_atr or 0.0), 3.8)
        self.assertAlmostEqual(float(jpy_prof.l1_max_sl_chase_atr or 0.0), 5.3)

        market_data = MagicMock()
        service = MagicMock()
        service.selected_symbol = "XAUUSDc"
        service.current_equity.return_value = Decimal("30000.0")
        settings = Settings(
            _env_file=None,
            ohlcv_dir=str(Path(self.temp_dir.name) / "ohlcv"),
        )

        xau_eng = SMCAutoEngine(self.store, market_data, settings, service, symbol="XAUUSDc")
        fx_eng = SMCAutoEngine(self.store, market_data, settings, service, symbol="EURUSDc")
        jpy_eng = SMCAutoEngine(self.store, market_data, settings, service, symbol="USDJPYc")
        self.assertIn("Chuyên biệt Luồng 2", fx_eng.status().poi_status or "")
        self.assertFalse(jpy_eng._is_l2_enabled())
        self.assertEqual(jpy_eng._public_flow_label(False), "J1")
        self.assertEqual(jpy_eng._primary_origin_for_flow(False), "auto_j1")
        self.assertEqual(jpy_eng._matching_origins_for_flow(False), ("auto_j1", "auto_smc"))
        with self.assertRaisesRegex(ValueError, "Luồng L2 đã bị loại bỏ"):
            jpy_eng.set_l2_config(l2_enabled=True)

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
        self.assertEqual((xau_eng._ready_ctx or {}).get("flow"), "X5")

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
        xau_eng._local_bias = "sell"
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
             patch("app.smc_auto.determine_structure_bias", return_value="sell"), \
             patch("app.smc_auto.find_standalone_sfp_sweep", return_value=empty_l2), \
             patch("app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)), \
             patch("app.smc_auto.tuning_journal.append_event"):
            xau_eng._try_mss_entry(q_clean, frame_clean, frame_clean, frame_clean)
        self.assertIsNotNone(xau_eng._ready_to_open)
        self.assertEqual((xau_eng._ready_ctx or {}).get("flow"), "X1")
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
        xau_eng._local_bias = "sell"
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
             patch("app.smc_auto.determine_structure_bias", return_value="sell"), \
             patch("app.smc_auto.find_standalone_sfp_sweep") as mock_l2_xau, \
             patch("app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)), \
             patch("app.smc_auto.tuning_journal.append_event"):
            xau_eng._try_mss_entry(q_xau, xau_frame, xau_frame, xau_frame)
        mock_l2_xau.assert_not_called()
        self.assertIsNotNone(xau_eng._ready_to_open)
        self.assertEqual((xau_eng._ready_ctx or {}).get("flow"), "X1")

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
        xau_eng._local_bias = "sell"
        q_xau = Quote("XAUUSDc", 1700000400000, Decimal("3643.80"), Decimal("3644.00"), "c")
        xau_eng._last_quote = q_xau

        times = [pd.Timestamp("2026-12-02 08:00:00+00:00") + pd.Timedelta(minutes=9 * i) for i in range(20)]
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
             patch("app.smc_auto.determine_structure_bias", return_value="sell"), \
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
            mgr = create_isolated_experimental_flow_manager(
                tmp_path,
                ExperimentalFlowManager,
                market_data, settings, config_path=xau_cfg_path, btc_config_path=btc_cfg_path
            )
            self.assertEqual(
                list(mgr.runners.keys()),
                ["X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11", "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12", "T1", "O1", "O2", "O3", "E1", "E2", "E3", "G1", "G2", "G4", "J1"],
            )
            for fid, runner in mgr.runners.items():
                runner.config.db_path = str(tmp_path / f"{fid.lower()}.sqlite3")

            snap_x7 = mgr.update_flow_config("X7", enabled=False, primary_rr=2.1, buffer_atr_mult=0.65)
            snap_b2 = mgr.update_flow_config("B2", primary_rr=1.75)
            self.assertFalse(snap_x7["enabled"])
            self.assertEqual(snap_x7["primary_rr"], 2.1)
            self.assertEqual(snap_x7["buffer_atr_mult"], 0.65)
            self.assertEqual(snap_b2["primary_rr"], 1.75)
            self.assertTrue(mgr.runners["X6"].config.enabled)
            self.assertEqual(mgr.runners["X6"].config.primary_rr, 1.3)
            import json as _json
            xau_saved = _json.loads(xau_cfg_path.read_text(encoding="utf-8"))
            btc_saved = _json.loads(btc_cfg_path.read_text(encoding="utf-8"))
            self.assertEqual(set(xau_saved.keys()), {"X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11"})
            self.assertEqual(set(btc_saved.keys()), {"B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12"})

            tfs = mgr.required_timeframes("XAUUSDc")
            self.assertIn("3min", tfs)
            self.assertIn("5min", tfs)
            self.assertIn("9min", tfs)
            self.assertIn("45min", tfs)
            self.assertIn("15min", tfs)
            self.assertIn("1h", tfs)
            self.assertIn("4h", tfs)
            self.assertNotIn("20min", tfs)

            btc_tfs = mgr.required_timeframes("BTCUSDc")
            self.assertEqual(btc_tfs, {"3min", "5min", "9min", "15min", "1h", "4h", "1d"})
            self.assertIn("5min", mgr.required_timeframes("USTECc"))
            self.assertIn("5min", mgr.required_timeframes("USOILc"))

            mgr.update_flow_config(
                "X8",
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
            self.assertEqual(mgr.runners["X8"].config.symbol, "BTCUSDc")
            self.assertEqual(mgr.runners["X8"].config.trigger_tf, "5min")
            self.assertEqual(mgr.runners["X8"].config.swing_left, 4)
            self.assertEqual(mgr.runners["X8"].config.max_chase_atr, 2.4)
            self.assertEqual(mgr.runners["X8"].config.zone_ttl_bars, 24)
            self.assertEqual(mgr.runners["B3"].config.symbol, "BTCUSDc")
            self.assertEqual(mgr.runners["B3"].config.trigger_tf, "5min")
            self.assertEqual(mgr.runners["X6"].config.symbol, "XAUUSDc")
            self.assertEqual(mgr.runners["X6"].config.trigger_tf, "3min")
            self.assertEqual(mgr.runners["X7"].config.trigger_tf, "15min")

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
        executor.selected_symbol = "XAUUSDc"
        executor.current_equity.return_value = Decimal("4000.0")
        pos_l2 = PaperPosition(
            position_id="live-l2-1",
            symbol="XAUUSDc",
            side="buy",
            volume=Decimal("0.05"),
            entry_price=Decimal("3800"),
            stop_loss=Decimal("3785"),
            take_profit=Decimal("3824"),
            opened_at_msc=1700000000000,
            margin_used=Decimal("10"),
        )
        executor.open_position_with_risk.return_value = pos_l2

        eng = SMCAutoEngine(self.store, market_data, settings, executor, symbol="XAUUSDc")
        eng._initialized = True
        eng._history_ready = True
        eng._enabled = False  # Tắt L1/X1 hoàn toàn
        eng._l2_enabled = True  # L2 vẫn đang bật (l2_live_mode=True)
        eng._l2_live_mode = True

        quote = Quote("XAUUSDc", 1700000050000, Decimal("3799.5"), Decimal("3800.0"), "c")
        eng._last_quote = quote

        eng._ready_to_open = ("buy", Decimal("3785"), Decimal("3824"))
        eng._ready_ctx = {"flow": "X5", "side": "buy"}
        eng._try_entry(quote)
        executor.open_position_with_risk.assert_called_once_with(
            "XAUUSDc", "buy", Decimal("3785"), Decimal("3824"), origin="auto_x5"
        )

        # 2) Khi X1 đã tắt mà còn tín hiệu X1 -> X1 bị chặn, không khớp
        executor.open_position_with_risk.reset_mock()
        eng._ready_to_open = ("buy", Decimal("3785"), Decimal("3824"))
        eng._ready_ctx = {"flow": "X1", "side": "buy"}
        eng._try_entry(quote)
        executor.open_position_with_risk.assert_not_called()

        # 3) Khi X1 bật -> XAUUSDc phát lệnh với origin='auto_x1'
        eng._enabled = True
        eng._baseline_date = "2026-12-05"
        eng._baseline_equity = Decimal("4000.0")
        eng._ready_to_open = ("buy", Decimal("3785"), Decimal("3824"))
        eng._ready_ctx = {"flow": "X1", "side": "buy"}
        eng._try_entry(quote)
        executor.open_position_with_risk.assert_called_once_with(
            "XAUUSDc", "buy", Decimal("3785"), Decimal("3824"), origin="auto_x1"
        )

    def _make_exp_manager(self, tmp_path, live_executor, live_requested=True):
        from app.experimental_flows import ExperimentalFlowManager
        from app.paper_api import PaperTradingService
        from app.paper_store import PaperStore

        mgr = create_isolated_experimental_flow_manager(
            tmp_path,
            ExperimentalFlowManager,
            MagicMock(), Settings(_env_file=None),
            config_path=tmp_path / "xau_flows.json", btc_config_path=tmp_path / "btc_flows.json",
            live_executor=live_executor,
        )
        for fid, runner in mgr.runners.items():
            iso_db = tmp_path / f"{fid.lower()}.sqlite3"
            runner.config.db_path = str(iso_db)
            runner.config.live_mode = bool(live_requested)
            runner.store = PaperStore(iso_db)
            runner.store.initialize(initial_balance=Decimal(str(runner.config.initial_balance)), leverage=500)
            runner.service = PaperTradingService(runner.store, runner.market_data, isolated_paper_label=fid)
        return mgr

    @staticmethod
    def _make_live_executor(snapshot):
        executor = MagicMock()
        executor.live_account_snapshot.return_value = snapshot
        executor.open_positions.return_value = []
        executor.store = MagicMock()
        executor.store.get_history.return_value = []
        executor.store.get_position_origins_bulk.return_value = {}
        return executor

    def test_experimental_flows_default_to_paper_when_config_missing(self) -> None:
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS

        self.assertTrue(DEFAULT_EXPERIMENTAL_FLOWS)
        for cfg in DEFAULT_EXPERIMENTAL_FLOWS:
            if cfg.flow_id == "T1":
                self.assertTrue(cfg.live_mode, cfg.flow_id)
            else:
                self.assertFalse(cfg.live_mode, cfg.flow_id)

    def test_experimental_flows_live_balance_and_equity_come_from_mt5_and_are_shared(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            executor = self._make_live_executor(
                {"ok": True, "error": None, "balance": 1000.0, "equity": 1250.5, "currency": "USD"}
            )
            mgr = self._make_exp_manager(Path(tmp_dir), executor)
            flows = mgr.status_all()["flows"]
            self.assertTrue(flows)
            for f in flows:
                self.assertEqual(f["balance"], 1000.0)   # balance KHÔNG phải equity
                self.assertEqual(f["equity"], 1250.5)
                self.assertEqual(f["account_currency"], "USD")
                self.assertEqual(f["account_source"], "mt5_live")
                self.assertEqual(f["execution_mode"], "live")
                self.assertEqual(f["effective_mode"], "LIVE")
                self.assertTrue(f["account_ok"])
            # Một lần trả trạng thái = một snapshot tài khoản dùng chung cho mọi flow
            self.assertEqual(executor.live_account_snapshot.call_count, 1)

    def test_experimental_flows_live_requested_without_executor_is_blocked_not_paper(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            mgr = self._make_exp_manager(Path(tmp_dir), None)
            for f in mgr.status_all()["flows"]:
                self.assertTrue(f["live_mode"])
                self.assertFalse(f["live_available"])
                self.assertEqual(f["execution_mode"], "live")
                self.assertEqual(f["effective_mode"], "BLOCKED")
                self.assertIn("Live MT5", f["effective_reason"])
                self.assertIn("BLOCKED", f["status"])

    def test_experimental_flow_blocked_does_not_open_any_position(self) -> None:
        import pandas as pd

        with tempfile.TemporaryDirectory() as tmp_dir:
            mgr = self._make_exp_manager(Path(tmp_dir), None)
            runner = mgr.runners["B2"]
            open_before = len(runner.store.get_open_positions())
            hist_before = len(runner.store.get_history())
            empty = pd.DataFrame()
            runner._evaluate_closed_bar(None, empty, empty, empty, pd.Timestamp("2026-12-01", tz="UTC"))
            self.assertIn("BLOCKED", runner._latest_status)
            self.assertEqual(len(runner.store.get_open_positions()), open_before)
            self.assertEqual(len(runner.store.get_history()), hist_before)

    def test_experimental_flows_effective_mode_matrix_and_independence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            executor = self._make_live_executor(
                {"ok": True, "error": None, "balance": 1000.0, "equity": 1000.0, "currency": "USD"}
            )
            mgr = self._make_exp_manager(Path(tmp_dir), executor, live_requested=False)
            self.assertEqual({f["effective_mode"] for f in mgr.status_all()["flows"]}, {"PAPER"})
            mgr.update_flow_config("B2", execution_mode="live")
            by_id = {f["flow_id"]: f for f in mgr.status_all()["flows"]}
            self.assertEqual(by_id["B2"]["effective_mode"], "LIVE")
            self.assertEqual(by_id["B3"]["effective_mode"], "PAPER")
            self.assertEqual(by_id["X6"]["effective_mode"], "PAPER")
            mgr.update_flow_config("B2", enabled=False)
            by_id = {f["flow_id"]: f for f in mgr.status_all()["flows"]}
            self.assertEqual(by_id["B2"]["effective_mode"], "OFF")
            self.assertEqual(by_id["B2"]["execution_mode"], "live")
            mgr.update_flow_config("B2", enabled=True)
            executor.live_account_snapshot.return_value = {
                "ok": False, "error": "mt5.account_info() trả None", "balance": None, "equity": None, "currency": None,
            }
            b2 = {f["flow_id"]: f for f in mgr.status_all()["flows"]}["B2"]
            self.assertEqual(b2["effective_mode"], "BLOCKED")
            self.assertIn("account_info", b2["effective_reason"])
            self.assertIsNone(b2["balance"])
            self.assertEqual(mgr.update_flow_config("B2", execution_mode="paper")["effective_mode"], "PAPER")

    def test_experimental_flow_cannot_request_live_without_executor(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            mgr = self._make_exp_manager(Path(tmp_dir), None, live_requested=False)
            with self.assertRaises(ValueError):
                mgr.update_flow_config("B2", execution_mode="live")
            self.assertFalse(mgr.runners["B2"].config.live_mode)

    def test_engine_l1_l2_effective_mode_and_fail_closed_gate(self) -> None:
        from app.paper_api import PaperTradingService
        from app.paper_store import PaperStore
        from app.paper_trading import Quote

        market_data = MagicMock()
        market_data.connected = True
        market_data.get_quote_age_seconds.return_value = 1.0
        quote = Quote("XAUUSDc", 1700000050000, Decimal("3799.5"), Decimal("3800.0"), "c")
        settings = Settings(_env_file=None)

        with tempfile.TemporaryDirectory() as iso_dir:
            l1_store = PaperStore(Path(iso_dir) / "l1_xauusdc.sqlite3")
            l1_store.initialize(initial_balance=Decimal("4000"), leverage=500)
            l1_paper = PaperTradingService(l1_store, market_data, isolated_paper_label="X1_XAUUSDC")
            l1_paper.recovery_complete = True

            l2_store = PaperStore(Path(iso_dir) / "l2_xauusdc.sqlite3")
            l2_store.initialize(initial_balance=Decimal("4000"), leverage=500)
            l2_paper = PaperTradingService(l2_store, market_data, isolated_paper_label="L2_XAUUSDC")
            l2_paper.recovery_complete = True

            # 1) Live executor chưa sẵn sàng (MT5 lỗi): luồng chọn Live = BLOCKED, luồng chọn Paper = PAPER độc lập!
            live_down = MagicMock()
            live_down.live_account_snapshot.return_value = {"ok": False, "error": "MT5 mất kết nối"}
            live_down.ensure_ready.return_value = (False, "MT5 mất kết nối")
            live_down.selected_symbol = "XAUUSDc"
            eng = SMCAutoEngine(
                self.store, market_data, settings, live_down, symbol="XAUUSDc",
                l1_executor=l1_paper, l1_store=l1_store,
                l2_executor=l2_paper, l2_store=l2_store,
            )
            eng._initialized = True
            eng._history_ready = True
            eng._enabled = True
            eng._l1_live_mode = False  # X1 chạy Paper cô lập
            eng._l2_enabled = True
            eng._l2_live_mode = True   # L2 yêu cầu Live khi MT5 mất kết nối
            self.assertEqual(eng._l1_mode_info()["effective_mode"], "PAPER")
            self.assertEqual(eng._l2_mode_info()["effective_mode"], "BLOCKED")
            eng._last_quote = quote
            eng._ready_ctx = {"flow": "L2", "side": "buy"}
            self.assertIn("Execution blocked", eng._entry_gate_reason(quote) or "")
            # Bật X1 sang Live khi MT5 lỗi -> phải từ chối ValueError
            with self.assertRaises(ValueError):
                eng.set_l1_config(l1_live_mode=True)
            self.assertFalse(eng._l1_live_mode)

            # X1 Paper gửi lệnh qua _try_l1_paper_entry CHỈ ghi vào l1_store, KHÔNG bao giờ chạm self.store (DB Live)!
            eng._l1_ready_to_open = ("buy", Decimal("3785"), Decimal("3824"))
            eng._l1_ready_ctx = {"flow": "X1", "side": "buy"}
            with patch("app.smc_auto.tuning_journal.append_event"), \
                 patch.object(l1_paper, "open_position_with_risk", return_value=PaperPosition(
                     position_id="p-x1-iso", symbol="XAUUSDc", side="buy", volume=Decimal("0.05"),
                     entry_price=Decimal("3800"), stop_loss=Decimal("3785"), take_profit=Decimal("3824"),
                     opened_at_msc=1700000050000, margin_used=Decimal("10"),
                 )) as mock_l1_open:
                eng._try_l1_paper_entry(quote)
            mock_l1_open.assert_called_once()
            live_down.open_position_with_risk.assert_not_called()
            self.assertEqual(len(self.store.get_open_positions()), 0)

            # 2) MT5 kết nối lại -> B1 và B2 đều bật được LIVE độc lập với nhau!
            live_down.live_account_snapshot.return_value = {"ok": True, "balance": 1000.0, "equity": 1000.0, "currency": "USC"}
            live_down.ensure_ready.return_value = (True, None)
            eng.set_l1_config(l1_live_mode=True)
            self.assertEqual(eng._l1_mode_info()["effective_mode"], "LIVE")
            self.assertEqual(eng._l2_mode_info()["effective_mode"], "LIVE")
            # Tắt B1 sang Paper trong khi giữ B2 Live
            eng.set_l1_config(l1_live_mode=False)
            self.assertEqual(eng._l1_mode_info()["effective_mode"], "PAPER")
            self.assertEqual(eng._l2_mode_info()["effective_mode"], "LIVE")

        # 3) Executor Live có nhưng thiếu L1 isolated paper -> Paper request phải BLOCKED fail-closed
        from app.live_trading import LiveMT5TradingService

        live_exec = MagicMock(spec=LiveMT5TradingService)
        live_exec.live_account_snapshot.return_value = {"ok": True}
        live_exec.selected_symbol = "BTCUSDc"
        eng_missing_iso = SMCAutoEngine(self.store, market_data, settings, live_exec, symbol="BTCUSDc")
        eng_missing_iso._enabled = True
        eng_missing_iso._l1_live_mode = False
        self.assertEqual(eng_missing_iso._l1_mode_info()["effective_mode"], "BLOCKED")

    def test_experimental_flow_runner_journals_signal_blocked_filled_and_skips_warmup(self) -> None:
        from datetime import datetime, timezone
        import pandas as pd
        from app import tuning_journal
        from app.experimental_flows import ExperimentalFlowConfig, ExperimentalFlowRunner
        from app.paper_trading import PaperTradingError, Quote
        from app.smc_strategy import SMCZone

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            j_path = tmp_path / "exp_journal.jsonl"
            cfg = ExperimentalFlowConfig(
                flow_id="L4",
                name="Test L4",
                poi_kind="breaker_ob",
                symbol="XAUUSDc",
                trigger_tf="9min",
                setup_tf="45min",
                macro_tf="3h",
                db_path=str(tmp_path / "l4.sqlite3"),
                live_mode=False,
            )
            market_data = MagicMock()
            runner = ExperimentalFlowRunner(
                cfg, market_data, Settings(_env_file=None), live_executor=None, journal_path=j_path
            )
            times = pd.date_range("2026-12-06 08:00", periods=30, freq="9min", tz="UTC")
            trig_df = pd.DataFrame(
                {
                    "datetime": times,
                    "open": [2650.0] * 30,
                    "high": [2654.0] * 30,
                    "low": [2648.0] * 30,
                    "close": [2652.0] * 30,
                }
            )
            setup_df = trig_df.copy()

            # 1) warm_up (allow_open=False) tuyệt đối KHÔNG ghi vào journal
            runner.warm_up("XAUUSDc", {"9min": trig_df, "45min": setup_df, "3h": setup_df})
            self.assertEqual(tuning_journal.read_events(j_path), [])

            zone = SMCZone(
                lower=2648.0,
                upper=2651.0,
                side="buy",
                kind="breaker_ob",
                formed_at=times[-2],
            )
            # 2) Dead rollover (22:00 UTC) -> blocked gate='dead_rollover'
            q_roll = Quote(
                "XAUUSDc",
                int(datetime(2026, 12, 6, 22, 0, tzinfo=timezone.utc).timestamp() * 1000),
                Decimal("2651.8"),
                Decimal("2652.0"),
                "r1",
            )
            runner._execute_entry(
                side="buy", zone=zone, quote=q_roll, trig_df=trig_df, setup_df=setup_df,
                use_live=False, origin_tag="auto_l4", adjust_tp_barriers=False,
            )

            # 3) Phiên thường (10:00 UTC) + mở lệnh Paper thành công -> ghi 'signal' + 'filled'
            q_ok = Quote(
                "XAUUSDc",
                int(datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc).timestamp() * 1000),
                Decimal("2651.8"),
                Decimal("2652.0"),
                "r2",
            )
            fake_pos = PaperPosition(
                position_id="p-l4-ok",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.01"),
                entry_price=Decimal("2652.0"),
                stop_loss=Decimal("2644.0"),
                take_profit=Decimal("2665.0"),
                opened_at_msc=q_ok.time_msc,
                margin_used=Decimal("5"),
            )
            with patch.object(runner.service, "open_position_with_risk", return_value=fake_pos):
                runner._execute_entry(
                    side="buy", zone=zone, quote=q_ok, trig_df=trig_df, setup_df=setup_df,
                    use_live=False, origin_tag="auto_l4", adjust_tp_barriers=False,
                )

            # 4) Lỗi daily_loss từ executor -> ghi 'signal' + 'blocked' gate='daily_loss'
            with patch.object(
                runner.service,
                "open_position_with_risk",
                side_effect=PaperTradingError("Daily loss limit reached"),
            ):
                runner._execute_entry(
                    side="buy", zone=zone, quote=q_ok, trig_df=trig_df, setup_df=setup_df,
                    use_live=False, origin_tag="auto_l4", adjust_tp_barriers=False,
                )

            events = tuning_journal.read_events(j_path)
            self.assertEqual(
                [e["event"] for e in events],
                ["blocked", "signal", "filled", "signal", "blocked"],
            )
            self.assertEqual(events[0]["gate"], "dead_rollover")
            self.assertEqual(events[0]["flow"], "L4")
            self.assertEqual(events[1]["flow"], "L4")
            self.assertEqual(events[2]["position_id"], "p-l4-ok")
            self.assertEqual(events[4]["gate"], "daily_loss")

    def test_update_flow_config_rejects_mode_switch_when_position_open_and_commits_atomically(self) -> None:
        from app.paper_api import PaperTradingService
        from app.paper_store import PaperStore

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            executor = self._make_live_executor(
                {"ok": True, "error": None, "balance": 1000.0, "equity": 1000.0, "currency": "USD"}
            )
            executor.ensure_ready.return_value = (True, None)
            mgr = self._make_exp_manager(tmp_path, executor, live_requested=False)
            runner = mgr.runners["X7"]

            runner.config.enabled = False
            runner.config.live_mode = False
            executor.ensure_ready.return_value = (False, "MT5 down")
            with self.assertRaises(ValueError):
                mgr.update_flow_config("X7", enabled=True, execution_mode="live", displacement_mult=0.77)
            self.assertFalse(runner.config.enabled)
            self.assertFalse(runner.config.live_mode)
            self.assertEqual(runner.config.displacement_mult, 0.60)

            with self.assertRaises(ValueError):
                mgr.update_flow_config("X7", enabled=True, trigger_tf="1h", setup_tf="15min", primary_rr=2.2)
            self.assertFalse(runner.config.enabled)
            self.assertEqual(runner.config.trigger_tf, "15min")
            self.assertEqual(runner.config.primary_rr, 1.4)

            executor.ensure_ready.return_value = (True, None)
            mgr.update_flow_config("X7", enabled=True)
            p_open = PaperPosition(
                position_id="p-x7-open", symbol="XAUUSDc", side="buy", volume=Decimal("0.01"),
                entry_price=Decimal("2650"), stop_loss=Decimal("2640"), take_profit=Decimal("2666"),
                opened_at_msc=1700000000000, margin_used=Decimal("5"),
            )
            runner.store.open_position(p_open, origin="auto_smc")
            with self.assertRaisesRegex(ValueError, "Đang có vị thế Paper"):
                mgr.update_flow_config("X7", execution_mode="live")
            self.assertFalse(runner.config.live_mode)

            runner.store.initialize(initial_balance=Decimal("4000"), leverage=500)
            from app.paper_trading import PaperTrade
            runner.store.close_position(
                "p-x7-open",
                PaperTrade(p_open, Decimal("2666"), 1700000060000, "take_profit", Decimal("1.6")),
            )
            mgr.update_flow_config("X7", execution_mode="live")
            self.assertTrue(runner.config.live_mode)

            live_pos = PaperPosition(
                position_id="9001", symbol="XAUUSDc", side="buy", volume=Decimal("0.01"),
                entry_price=Decimal("2650"), stop_loss=Decimal("2640"), take_profit=Decimal("2666"),
                opened_at_msc=1700000100000, margin_used=Decimal("0"),
            )
            executor.store.get_open_positions.return_value = [live_pos]
            executor.store.get_position_origin.return_value = "auto_x7"
            with self.assertRaisesRegex(ValueError, "Đang có vị thế LIVE MT5"):
                mgr.update_flow_config("X7", execution_mode="paper")
            self.assertTrue(runner.config.live_mode)
            executor.store.get_open_positions.return_value = []
            executor.open_positions.return_value = []
            mgr.update_flow_config("X7", execution_mode="paper")
            self.assertFalse(runner.config.live_mode)

            # 5) Kiểm tra tương tự cho L1 & L2 trong SMCAutoEngine (atomic + open-position mode guard)
            l1_store = PaperStore(tmp_path / "l1_xau.sqlite3")
            l1_store.initialize(initial_balance=Decimal("4000"), leverage=500)
            l1_paper = PaperTradingService(l1_store, MagicMock(), isolated_paper_label="L1_XAUUSDC")
            l2_store = PaperStore(tmp_path / "l2_xau.sqlite3")
            l2_store.initialize(initial_balance=Decimal("4000"), leverage=500)
            l2_paper = PaperTradingService(l2_store, MagicMock(), isolated_paper_label="L2_XAUUSDC")

            live_exec = self._make_live_executor(
                {"ok": False, "error": "MT5 down", "balance": None, "equity": None, "currency": None}
            )
            live_exec.ensure_ready.return_value = (False, "MT5 down")
            live_exec.selected_symbol = "XAUUSDc"
            eng = SMCAutoEngine(
                self.store, MagicMock(), Settings(_env_file=None), live_exec, symbol="XAUUSDc",
                l1_executor=l1_paper, l1_store=l1_store,
                l2_executor=l2_paper, l2_store=l2_store,
            )
            eng._enabled = False
            eng._l1_live_mode = False
            eng._l2_enabled = False
            eng._l2_live_mode = False
            with self.assertRaises(ValueError):
                eng.set_l1_config(enabled=True, execution_mode="live")
            self.assertFalse(eng._enabled)
            self.assertFalse(eng._l1_live_mode)

            with self.assertRaises(ValueError):
                eng.set_l2_config(l2_enabled=True, l2_buffer_atr_mult=1.25, execution_mode="live")
            self.assertFalse(eng._l2_enabled)
            self.assertEqual(eng._l2_buffer_atr_mult, 0.8)

            live_exec.ensure_ready.return_value = (True, None)
            live_exec.live_account_snapshot.return_value = {"ok": True, "balance": 1000.0, "equity": 1000.0, "currency": "USD"}
            l1_store.open_position(p_open, origin="auto_smc")
            with self.assertRaisesRegex(ValueError, "Đang có vị thế Paper"):
                eng.set_l1_config(execution_mode="live")
            self.assertFalse(eng._l1_live_mode)

    def test_live_close_enforces_ticket_ownership_and_rejects_foreign_tickets(self) -> None:
        from fastapi import HTTPException
        import app.main as main_mod

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            executor = self._make_live_executor(
                {"ok": True, "error": None, "balance": 1000.0, "equity": 1000.0, "currency": "USD"}
            )
            executor.ensure_ready.return_value = (True, None)
            executor.open_positions.return_value = [
                {"position_id": "101", "symbol": "XAUUSDc", "origin": "manual"},
                {"position_id": "102", "symbol": "XAUUSDc", "origin": "auto_x6"},
                {"position_id": "103", "symbol": "BTCUSDc", "origin": "auto_smc"},
                {"position_id": "104", "symbol": "XAUUSDc", "origin": "auto_x7"},
            ]
            mgr = self._make_exp_manager(tmp_path, executor, live_requested=True)
            mgr.runners["X6"].config.live_mode = True

            for bad_pid in ("101", "103", "104"):
                with self.assertRaises(PermissionError):
                    mgr.close_position("X6", bad_pid)
            with self.assertRaises(LookupError):
                mgr.close_position("X6", "9999")
            executor.close_position.assert_not_called()

            mgr.close_position("X6", "102")
            executor.close_position.assert_called_once_with("102")

            # Slot 1/2 Live close ownership check via _slot_flow_close
            executor.close_position.reset_mock()
            mock_eng = MagicMock()
            mock_eng._l1_live_mode = True
            mock_auto_mgr = MagicMock()
            mock_auto_mgr.get_engine.return_value = mock_eng
            old_state = (
                getattr(main_mod.app.state, "smc_auto_engine", None),
                getattr(main_mod.app.state, "live_service", None),
                getattr(main_mod.app.state, "live_ready", False),
            )
            try:
                main_mod.app.state.smc_auto_engine = mock_auto_mgr
                main_mod.app.state.live_service = executor
                main_mod.app.state.live_ready = True

                # 101 is manual, 103 is BTCUSDc -> must raise HTTP 409; 9999 missing -> HTTP 404
                with self.assertRaises(HTTPException) as cm_man:
                    main_mod._slot_flow_close(1, "101", "XAUUSDc")
                self.assertEqual(cm_man.exception.status_code, 409)

                with self.assertRaises(HTTPException) as cm_sym:
                    main_mod._slot_flow_close(1, "103", "XAUUSDc")
                self.assertEqual(cm_sym.exception.status_code, 409)

                with self.assertRaises(HTTPException) as cm_miss:
                    main_mod._slot_flow_close(1, "9999", "XAUUSDc")
                self.assertEqual(cm_miss.exception.status_code, 404)

                executor.close_position.assert_not_called()
            finally:
                main_mod.app.state.smc_auto_engine, main_mod.app.state.live_service, main_mod.app.state.live_ready = old_state

    def test_hot_reload_blocks_mode_switch_with_open_positions_and_preserves_mtime_on_bad_json(self) -> None:
        import json as _json
        import os
        from app.paper_api import PaperTradingService
        from app.paper_trading import Quote

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            executor = self._make_live_executor(
                {"ok": True, "error": None, "balance": 1000.0, "equity": 1000.0, "currency": "USD"}
            )
            executor.ensure_ready.return_value = (True, None)
            mgr = self._make_exp_manager(tmp_path, executor, live_requested=False)
            runner = mgr.runners["X7"]

            mgr._save_overrides()
            prev_mtime = mgr._last_config_mtime
            mgr.config_path.write_text("{broken-json", encoding="utf-8")
            future_ts = (prev_mtime[0] if prev_mtime[0] > 0 else 1700000000.0) + 5.0
            os.utime(mgr.config_path, (future_ts, future_ts))
            with self.assertLogs("app.experimental_flows", level="WARNING") as cm_bad:
                changed = mgr.sync_from_disk_if_changed()
            self.assertFalse(changed)
            self.assertEqual(mgr._last_config_mtime, prev_mtime)
            self.assertIn("HOT-RELOAD ERROR", cm_bad.output[0])

            p_open = PaperPosition(
                position_id="p-x7-hold", symbol="XAUUSDc", side="buy", volume=Decimal("0.01"),
                entry_price=Decimal("2650"), stop_loss=Decimal("2640"), take_profit=Decimal("2666"),
                opened_at_msc=1700000000000, margin_used=Decimal("5"),
            )
            runner.store.open_position(p_open, origin="auto_smc")
            mgr.config_path.write_text(
                _json.dumps({"X7": {"live_mode": True, "displacement_mult": 0.72}}),
                encoding="utf-8",
            )
            os.utime(mgr.config_path, (future_ts + 5.0, future_ts + 5.0))
            with self.assertLogs("app.experimental_flows", level="WARNING") as cm_blk:
                mgr.sync_from_disk_if_changed()
            self.assertFalse(runner.config.live_mode)
            self.assertAlmostEqual(runner.config.displacement_mult, 0.72, places=2)
            self.assertIn("HOT-RELOAD BLOCKED", cm_blk.output[0])

            self.assertTrue(mgr.runners["B2"].config.align_setup_bias)
            self.assertTrue(mgr.runners["X7"].config.align_setup_bias)
            with self.assertRaisesRegex(ValueError, "ema_pullback"):
                mgr.update_flow_config("B2", align_setup_bias=False)

            mgr.runners["X6"].process_tick = MagicMock(side_effect=RuntimeError("boom-tick"))
            mgr.runners["X7"].process_tick = MagicMock()
            q_tick = Quote(symbol="XAUUSDc", bid=Decimal("2650"), ask=Decimal("2650.2"), time_msc=1700000010000, cursor="")
            with self.assertLogs("app.experimental_flows", level="WARNING") as cm_tk:
                mgr.process_tick(q_tick)
            self.assertIn("boom-tick", mgr.runners["X6"]._latest_status)
            self.assertIn("FLOW TICK ERROR", cm_tk.output[0])
            mgr.runners["X7"].process_tick.assert_called_once_with(q_tick)

            # 5) DB sync in SMCAutoEngine blocks L1/L2 live_mode change when open position exists
            l1_store = PaperStore(tmp_path / "l1_x.sqlite3")
            l1_store.initialize(initial_balance=Decimal("4000"), leverage=500)
            l1_svc = PaperTradingService(l1_store, MagicMock(), isolated_paper_label="L1_XAUUSDC")
            l2_store = PaperStore(tmp_path / "l2_x.sqlite3")
            l2_store.initialize(initial_balance=Decimal("4000"), leverage=500)
            l2_svc = PaperTradingService(l2_store, MagicMock(), isolated_paper_label="L2_XAUUSDC")
            from dataclasses import replace as _dc_replace

            eng = SMCAutoEngine(
                self.store, MagicMock(), Settings(_env_file=None), executor, symbol="XAUUSDc",
                l1_executor=l1_svc, l1_store=l1_store, l2_executor=l2_svc, l2_store=l2_store,
            )
            eng._l1_live_mode = False
            eng._l2_live_mode = False
            l1_store.open_position(p_open, origin="auto_smc")
            st_db = _dc_replace(self.store.get_auto_state("XAUUSDc"), l1_live_mode=True)
            self.store.save_auto_state(st_db, symbol="XAUUSDc")
            with self.assertLogs("app.smc_auto", level="WARNING") as cm_db:
                eng.sync_from_db_if_changed()
            self.assertFalse(eng._l1_live_mode)
            self.assertIn("Từ chối hot-reload đổi L1 live_mode", cm_db.output[0])

    def test_b6_v_reversal_breakout_signal_and_filters(self) -> None:
        from datetime import datetime, timezone
        import pandas as pd
        from app.experimental_flows import ExperimentalFlowManager
        from app.paper_api import PaperTradingService
        from app.paper_trading import Quote

        def _make_trend_frame(
            prices: list[float],
            freq: str,
            end_utc: str,
            spread: float = 300.0,
        ) -> pd.DataFrame:
            idx = pd.date_range(end=end_utc, periods=len(prices), freq=freq, tz="UTC")
            rows = []
            for i, p in enumerate(prices):
                prev_p = prices[i - 1] if i > 0 else p
                hi = p + spread * 0.5
                lo = p - spread * 0.5
                rows.append({"datetime": idx[i], "open": prev_p, "high": hi, "low": lo, "close": p, "volume": 100.0})
            return pd.DataFrame(rows)

        # 4H frame (left=3) downtrend: LH + LL so determine_structure_bias(..., left=3) == "sell"
        p4_sell = [
            52000, 52200, 52400, 53500, 52400, 52000, 51500,  # peak 1 @ idx 3
            51000, 50500, 49000, 50200, 50600, 50800, 51000,  # trough 1 @ idx 9
            51800, 51500, 51200, 50400, 49500, 48500, 47000,  # peak 2 @ idx 14 (LH)
            46000, 44500, 45200, 45600, 45800, 45400, 44800,  # trough 2 @ idx 22 (LL), stay < 51800
            44500, 44200, 44000,
        ]
        # 4H frame (left=3) uptrend: HH + HL so determine_structure_bias(..., left=3) == "buy"
        p4_buy = [
            42000, 41800, 41600, 40500, 41600, 42000, 42500,  # trough 1 @ idx 3
            43000, 43500, 45000, 43800, 43400, 43200, 43000,  # peak 1 @ idx 9
            42200, 42500, 42800, 43600, 44500, 45500, 46500,  # trough 2 @ idx 14 (HL)
            47200, 47800, 47100, 46700, 46500, 46900, 47200,  # peak 2 @ idx 22 (HH)
            47400, 47600, 47800,
        ]
        # 1H frame (left=2) flips BUY (LH+LL then close breaks > LH 45000) with deep stretch <= 41000
        p1_buy_stretch = [
            45000, 45200, 45500, 45200, 44900, 44600,  # peak 1 @ idx 2 = 45500
            44300, 44000, 44300, 44600, 44800,         # trough 1 @ idx 7 = 44000
            45000, 44700, 44100, 43000, 42000,         # peak 2 @ idx 11 = 45000 (LH)
            41000, 41500, 42200, 42800, 43400,         # trough 2 @ idx 16 = 41000 (LL)
            44000, 44500, 44800, 45100, 45200, 45250, 45280, 45300, 45350,  # breaks > 45000 + above EMA21
        ]
        # 1H frame (left=2) flips BUY without capitulation stretch (lows stay near ~47200 >= 4H EMA21)
        p1_buy_shallow = [x + 6200 for x in p1_buy_stretch]

        # 15m frame: 28 tight box bars around [44800..45100], last bar breaks out above 45100 cleanly
        t_idx = pd.date_range("2026-12-06 03:00", periods=30, freq="15min", tz="UTC")
        t_rows = []
        for i in range(29):
            base = 44900.0 + (40.0 if i % 2 == 0 else -40.0)
            t_rows.append({
                "datetime": t_idx[i],
                "open": base,
                "high": 45080.0,
                "low": 44820.0,
                "close": base + 20.0,
                "volume": 50.0,
            })
        t_rows.append({
            "datetime": t_idx[29],
            "open": 44980.0,
            "high": 45300.0,
            "low": 44950.0,
            "close": 45260.0,  # breaks > 45080, body=280, chase=180
            "volume": 120.0,
        })
        df_15m = pd.DataFrame(t_rows)
        df_4h_sell = _make_trend_frame(p4_sell, "4h", "2026-12-06 08:00", spread=600.0)
        df_4h_buy = _make_trend_frame(p4_buy, "4h", "2026-12-06 08:00", spread=600.0)
        df_1h_stretch = _make_trend_frame(p1_buy_stretch, "1h", "2026-12-06 09:00", spread=250.0)
        df_1h_shallow = _make_trend_frame(p1_buy_shallow, "1h", "2026-12-06 09:00", spread=250.0)

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            q_ms = int(datetime(2026, 12, 6, 10, 30, tzinfo=timezone.utc).timestamp() * 1000)
            q_live = Quote(
                symbol="BTCUSDc",
                time_msc=q_ms,
                bid=Decimal("45255.0"),
                ask=Decimal("45260.0"),
                cursor="c",
            )
            mgr = create_isolated_experimental_flow_manager(
                tmp_path,
                ExperimentalFlowManager,
                MagicMock(),
                Settings(_env_file=None),
                config_path=tmp_path / "xau.json",
                btc_config_path=tmp_path / "btc.json",
                journal_path=tmp_path / "journal.jsonl",
            )
            b4 = mgr.runners["B4"]
            b4.config.db_path = str(tmp_path / "b4.sqlite3")
            b4.store = PaperStore(Path(b4.config.db_path))
            b4.store.initialize(initial_balance=Decimal("4000"), leverage=500)
            b4.service = PaperTradingService(b4.store, MagicMock(), isolated_paper_label="B4")
            self.assertFalse(b4.config.live_mode)
            self.assertEqual(b4.config.poi_kind, "v_reversal_breakout")
            self.assertEqual(b4.config.breakout_lookback, 18)
            self.assertEqual(b4.config.min_stretch_atr, 1.0)
            self.assertEqual(b4.config.swing_left, 2)
            self.assertEqual(b4.config.macro_swing_left, 3)
            self.assertEqual(b4.config.min_opposing_htf_ob_room_r, 0.6)

            opened_calls: list[tuple[str, str, Decimal, Decimal]] = []

            def _fake_open_with_risk(sym: str, side: str, stop: Decimal, target: Decimal) -> PaperPosition:
                opened_calls.append((sym, side, stop, target))
                pos = PaperPosition(
                    position_id="p-b4-vrev",
                    symbol=sym,
                    side=side,
                    volume=Decimal("0.10"),
                    entry_price=Decimal("45260.0"),
                    stop_loss=stop,
                    take_profit=target,
                    opened_at_msc=q_ms,
                    margin_used=Decimal("9.0"),
                )
                b4.store.open_position(pos, origin="auto_b4")
                return pos

            with patch.object(b4.service, "open_position_with_risk", side_effect=_fake_open_with_risk):
                b4._evaluate_closed_bar(
                    q_live, df_15m, df_1h_stretch, df_4h_buy, pd.Timestamp(t_idx[-1]), allow_open=True
                )
                self.assertEqual(opened_calls, [])
                self.assertIn("nhường B1..B3", b4._latest_status)

                b4._evaluate_closed_bar(
                    q_live, df_15m, df_1h_shallow, df_4h_sell, pd.Timestamp(t_idx[-1]), allow_open=True
                )
                self.assertEqual(opened_calls, [])
                self.assertIn("chưa đủ sóng V", b4._latest_status)

                b4._evaluate_closed_bar(
                    q_live, df_15m, df_1h_stretch, df_4h_sell, pd.Timestamp(t_idx[-1]), allow_open=True
                )
                self.assertEqual(len(opened_calls), 1, msg=f"status={b4._latest_status} err={b4._last_error}")
                sym_c, side_c, sl_c, tp_c = opened_calls[0]
                self.assertEqual(sym_c, "BTCUSDc")
                self.assertEqual(side_c, "buy")
                self.assertGreaterEqual(float(Decimal("45260.0") - sl_c), 420.0)
                self.assertLessEqual(float(Decimal("45260.0") - sl_c), 1150.0)
                self.assertGreaterEqual(float(tp_c - Decimal("45260.0")), 700.0)
                self.assertLessEqual(float(tp_c - Decimal("45260.0")), 1900.0)
                opens = b4.store.get_open_positions()
                self.assertEqual(len(opens), 1)
                self.assertEqual(b4.store.get_position_origin(opens[0].position_id), "auto_b4")

            snap_b4 = mgr.update_flow_config("B4", min_stretch_atr=1.5, macro_swing_left=3)
            self.assertEqual(snap_b4["min_stretch_atr"], 1.5)
            self.assertEqual(snap_b4["macro_swing_left"], 3)

            from app.smc_strategy import SMCZone
            b4._latest_closed_frames["1h"] = df_1h_stretch.copy()
            b4._latest_closed_frames["4h"] = df_4h_sell.copy()
            b4.service.open_position_with_risk = MagicMock(side_effect=_fake_open_with_risk)
            opened_calls.clear()
            ob_near_buy = [SMCZone(lower=45400.0, upper=45600.0, side="sell", kind="ob", formed_at=t_idx[-2])]
            with patch("app.experimental_flows.find_unbroken_order_blocks", return_value=ob_near_buy):
                b4._execute_entry(
                    side="buy",
                    zone=SMCZone(lower=45100.0, upper=45260.0, side="buy", kind="range_breakout", formed_at=t_idx[-1]),
                    quote=q_live,
                    trig_df=df_15m,
                    setup_df=df_1h_stretch,
                    use_live=False,
                    origin_tag="auto_b4",
                    adjust_tp_barriers=False,
                )
            self.assertEqual(len(opened_calls), 0)
            self.assertIn("Chặn sát cản OB", b4._latest_status)

            ob_near_sell = [SMCZone(lower=44950.0, upper=45150.0, side="buy", kind="ob", formed_at=t_idx[-2])]
            with patch("app.experimental_flows.find_unbroken_order_blocks", return_value=ob_near_sell):
                b4._execute_entry(
                    side="sell",
                    zone=SMCZone(lower=45240.0, upper=45400.0, side="sell", kind="range_breakout", formed_at=t_idx[-1]),
                    quote=q_live,
                    trig_df=df_15m,
                    setup_df=df_1h_stretch,
                    use_live=False,
                    origin_tag="auto_b4",
                    adjust_tp_barriers=False,
                )
            self.assertEqual(len(opened_calls), 0)
            self.assertIn("Chặn sát cản OB", b4._latest_status)

    def test_b7_swing_sweep_div_signal_and_filters(self) -> None:
        from datetime import datetime, timezone
        import pandas as pd
        from app.experimental_flows import ExperimentalFlowManager
        from app.indicators import wilder_rsi
        from app.paper_api import PaperTradingService
        from app.paper_trading import Quote

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            t_idx = pd.date_range("2026-12-05T00:00:00Z", periods=90, freq="15min")
            s_idx = pd.date_range("2026-12-03T00:00:00Z", periods=40, freq="1h")
            m_idx = pd.date_range("2026-11-28T00:00:00Z", periods=30, freq="4h")

            # Tạo khung Setup 1h & Macro 4h đi ngang (neutral macro_bias=None để kiểm tra B7 vẫn hoạt động)
            df_1h = pd.DataFrame(
                {
                    "datetime": s_idx,
                    "open": [44500.0] * 40,
                    "high": [44800.0 + (20.0 if i % 2 == 0 else 0.0) for i in range(40)],
                    "low": [44200.0 - (20.0 if i % 2 == 0 else 0.0) for i in range(40)],
                    "close": [44500.0] * 40,
                }
            )
            df_4h = pd.DataFrame(
                {
                    "datetime": m_idx,
                    "open": [44500.0] * 30,
                    "high": [45000.0] * 30,
                    "low": [44000.0] * 30,
                    "close": [44500.0] * 30,
                }
            )

            # Xây bộ nến 15m chuẩn: p1=72 là đáy swing left=2 sau nhịp bán mạnh -> Wilder RSI[72] <= 38
            closes = [45800.0] * 55 + [45800.0 - 95.0 * (i - 54) for i in range(55, 73)]
            # Từ bar 73..88 phục hồi cao dần (close > 44090) và giữ low >= 44150 để đáy 72 nguyên vẹn
            closes += [44150.0 + 75.0 * (i - 72) for i in range(73, 86)] + [44950.0, 44750.0, 44550.0, 44160.0]
            self.assertEqual(len(closes), 90)
            highs = [c + 120.0 for c in closes]
            lows = [c - 120.0 for c in closes]
            opens = [closes[0]] + closes[:-1]
            # Đặt đáy p1=72 chuẩn pivot 5 nến (44000), bar 89 rút râu quét qua 44000 về 43880 và đóng ở 44160
            lows[70], lows[71], lows[72], lows[73], lows[74] = 44220.0, 44180.0, 44000.0, 44170.0, 44240.0
            opens[89], highs[89], lows[89], closes[89] = 44130.0, 44210.0, 43880.0, 44160.0
            rsi_check = wilder_rsi(pd.Series(closes, dtype=float), period=14)
            self.assertLessEqual(float(rsi_check.iloc[72]), 38.0)
            self.assertGreater(float(rsi_check.iloc[89]), float(rsi_check.iloc[72]) + 2.0)

            df_valid = pd.DataFrame({"datetime": t_idx, "open": opens, "high": highs, "low": lows, "close": closes})
            # Biến thể 1: Đáy p1=72 đã bị phá tại bar 80 (xuống dưới 43880 để không tự tạo đáy intact mới bị bar 89 quét)
            df_broken = df_valid.copy()
            df_broken.loc[80, "low"] = 43800.0
            # Biến thể 2: Giữ nguyên cấu trúc đáy p1=72..89 như df_valid (không tạo nến phẳng), chỉ cho đoạn 0..72 đi lên -> RSI[72] cao (> 50)
            up_closes = [42000.0 + 32.0 * i for i in range(73)] + closes[73:]
            up_highs = [c + 120.0 for c in up_closes[:70]] + highs[70:]
            up_lows = [c - 120.0 for c in up_closes[:70]] + lows[70:]
            up_opens = [up_closes[0]] + up_closes[:-1]
            up_opens[89] = opens[89]
            df_no_ext = pd.DataFrame(
                {"datetime": t_idx, "open": up_opens, "high": up_highs, "low": up_lows, "close": up_closes}
            )
            # Biến thể 3 (SELL dính chùm bull-flag như sáng 07/12): có sweep đỉnh p1=85 & RSI>=62 & ΔRSI>=2, nhưng giữa chỉ hạ nhiệt < 6đ -> chặn phân kỳ giả
            nc_closes = [45000.0 + (30.0 if k % 2 == 0 else -25.0) for k in range(60)]
            for k in range(60, 86):
                nc_closes.append(nc_closes[-1] + (140.0 if k % 3 != 0 else -45.0))
            nc_closes += [nc_closes[-1] - 25.0, nc_closes[-1] - 35.0, nc_closes[-1] - 30.0, nc_closes[-1] - 260.0]
            nc_highs = [c + 110.0 for c in nc_closes]
            nc_lows = [c - 110.0 for c in nc_closes]
            nc_opens = [nc_closes[0]] + nc_closes[:-1]
            p1_h = max(nc_highs[83:88]) + 60.0
            nc_highs[85] = p1_h
            nc_highs[86], nc_highs[87], nc_highs[88] = p1_h - 40.0, p1_h - 50.0, p1_h - 45.0
            nc_opens[89], nc_highs[89], nc_lows[89], nc_closes[89] = (
                nc_closes[88],
                p1_h + 150.0,
                nc_closes[88] - 270.0,
                p1_h - 240.0,
            )
            df_no_cool = pd.DataFrame(
                {"datetime": t_idx, "open": nc_opens, "high": nc_highs, "low": nc_lows, "close": nc_closes}
            )

            q_ms = int(datetime(2026, 12, 6, 10, 30, tzinfo=timezone.utc).timestamp() * 1000)
            q_live = Quote(
                symbol="BTCUSDc",
                time_msc=q_ms,
                bid=Decimal("44155.0"),
                ask=Decimal("44160.0"),
                cursor="c",
            )
            mgr = create_isolated_experimental_flow_manager(
                tmp_path,
                ExperimentalFlowManager,
                MagicMock(),
                Settings(_env_file=None),
                config_path=tmp_path / "xau.json",
                btc_config_path=tmp_path / "btc.json",
                journal_path=tmp_path / "journal.jsonl",
            )
            b5 = mgr.runners["B5"]
            b5.config.db_path = str(tmp_path / "b5.sqlite3")
            b5.store = PaperStore(Path(b5.config.db_path))
            b5.store.initialize(initial_balance=Decimal("4000"), leverage=500)
            b5.service = PaperTradingService(b5.store, MagicMock(), isolated_paper_label="B5")
            self.assertFalse(b5.config.live_mode)
            self.assertEqual(b5.config.poi_kind, "swing_sweep_div")
            self.assertEqual(b5.config.swing_left, 2)
            self.assertEqual(b5.config.rsi_period, 14)
            self.assertEqual(b5.config.rsi_extreme_low, 30.0)
            self.assertEqual(b5.config.rsi_extreme_high, 70.0)
            self.assertEqual(b5.config.min_rsi_mid_cool, 6.0)

            opened_calls: list[tuple[str, str, Decimal, Decimal]] = []

            def _fake_open_with_risk(sym: str, side: str, stop: Decimal, target: Decimal) -> PaperPosition:
                opened_calls.append((sym, side, stop, target))
                pos = PaperPosition(
                    position_id="p-b5-swdiv",
                    symbol=sym,
                    side=side,
                    volume=Decimal("0.10"),
                    entry_price=Decimal("44160.0"),
                    stop_loss=stop,
                    take_profit=target,
                    opened_at_msc=q_ms,
                    margin_used=Decimal("9.0"),
                )
                b5.store.open_position(pos, origin="auto_b5")
                return pos

            with patch.object(b5.service, "open_position_with_risk", side_effect=_fake_open_with_risk):
                b5._evaluate_closed_bar(q_live, df_broken, df_1h, df_4h, pd.Timestamp(t_idx[-1]), allow_open=True)
                self.assertEqual(opened_calls, [])
                self.assertIn("Rình quét Intact Swing", b5._latest_status)

                b5._evaluate_closed_bar(q_live, df_no_ext, df_1h, df_4h, pd.Timestamp(t_idx[-1]), allow_open=True)
                self.assertEqual(opened_calls, [])
                self.assertIn("thiếu phân kỳ RSI cực trị", b5._latest_status)

                b5._evaluate_closed_bar(q_live, df_no_cool, df_1h, df_4h, pd.Timestamp(t_idx[-1]), allow_open=True)
                self.assertEqual(opened_calls, [])
                self.assertIn("Chặn phân kỳ giả dính chùm", b5._latest_status)

                b5._evaluate_closed_bar(q_live, df_valid, df_1h, df_4h, pd.Timestamp(t_idx[-1]), allow_open=True)
                self.assertEqual(len(opened_calls), 1, msg=f"status={b5._latest_status} err={b5._last_error}")
                sym_c, side_c, sl_c, tp_c = opened_calls[0]
                self.assertEqual(sym_c, "BTCUSDc")
                self.assertEqual(side_c, "buy")
                self.assertGreaterEqual(float(Decimal("44160.0") - sl_c), 420.0)
                self.assertLessEqual(float(Decimal("44160.0") - sl_c), 1150.0)
                self.assertGreaterEqual(float(tp_c - Decimal("44160.0")), 700.0)
                self.assertLessEqual(float(tp_c - Decimal("44160.0")), 1900.0)
                opens = b5.store.get_open_positions()
                self.assertEqual(len(opens), 1)
                self.assertEqual(b5.store.get_position_origin(opens[0].position_id), "auto_b5")

            snap_b5 = mgr.update_flow_config(
                "B5", min_rsi_diff=3.0, rsi_extreme_low=35.0, rsi_extreme_high=65.0, min_rsi_mid_cool=7.5
            )
            self.assertEqual(snap_b5["min_rsi_diff"], 3.0)
            self.assertEqual(snap_b5["rsi_extreme_low"], 35.0)
            self.assertEqual(snap_b5["rsi_extreme_high"], 65.0)
            self.assertEqual(snap_b5["min_rsi_mid_cool"], 7.5)
            with self.assertRaises(ValueError):
                mgr.update_flow_config("B5", rsi_extreme_low=70.0, rsi_extreme_high=60.0)

    def test_b5_counter_htf_min_macro_stretch_filter(self) -> None:
        from datetime import datetime, timezone
        import pandas as pd
        from app.experimental_flows import ExperimentalFlowManager
        from app.indicators import atr, wilder_rsi
        from app.paper_api import PaperTradingService
        from app.paper_trading import Quote
        from app.smc_strategy import determine_structure_bias

        def _make_trend_df(idx: pd.DatetimeIndex, base: float, step: float, spread: float = 120.0) -> pd.DataFrame:
            closes = []
            cur = base
            for i in range(len(idx)):
                phase = i % 8
                delta = step * (2.2 if phase < 5 else -1.5)
                cur += delta
                closes.append(cur)
            highs = [c + spread for c in closes]
            lows = [c - spread for c in closes]
            opens = [closes[0] - step] + closes[:-1]
            return pd.DataFrame({"datetime": idx, "open": opens, "high": highs, "low": lows, "close": closes})

        def _make_buy_trig(t_idx: pd.DatetimeIndex, base_hi: float) -> pd.DataFrame:
            closes = [base_hi] * 55 + [base_hi - 95.0 * (i - 54) for i in range(55, 73)]
            low_p1 = closes[-1]
            closes += [low_p1 + 75.0 * (i - 72) for i in range(73, 86)] + [
                low_p1 + 875.0,
                low_p1 + 675.0,
                low_p1 + 475.0,
                low_p1 + 85.0,
            ]
            highs = [c + 120.0 for c in closes]
            lows = [c - 120.0 for c in closes]
            opens = [closes[0]] + closes[:-1]
            p1_low = low_p1 - 75.0
            lows[70], lows[71], lows[72], lows[73], lows[74] = (
                p1_low + 220.0,
                p1_low + 180.0,
                p1_low,
                p1_low + 170.0,
                p1_low + 240.0,
            )
            opens[89], highs[89], lows[89], closes[89] = (
                p1_low + 130.0,
                p1_low + 210.0,
                p1_low - 120.0,
                p1_low + 160.0,
            )
            rsi_s = wilder_rsi(pd.Series(closes, dtype=float), period=14)
            self.assertLessEqual(float(rsi_s.iloc[72]), 38.0)
            self.assertGreater(float(rsi_s.iloc[89]), float(rsi_s.iloc[72]) + 2.0)
            return pd.DataFrame({"datetime": t_idx, "open": opens, "high": highs, "low": lows, "close": closes})

        def _make_sell_trig(t_idx: pd.DatetimeIndex, base_lo: float) -> pd.DataFrame:
            closes = [base_lo + (15.0 if i % 2 == 0 else -15.0) for i in range(55)] + [
                base_lo + 95.0 * (i - 54) for i in range(55, 73)
            ]
            hi_p1 = closes[-1]
            closes += [hi_p1 - 75.0 * (i - 72) for i in range(73, 86)] + [
                hi_p1 - 875.0,
                hi_p1 - 675.0,
                hi_p1 - 475.0,
                hi_p1 - 85.0,
            ]
            highs = [c + 120.0 for c in closes]
            lows = [c - 120.0 for c in closes]
            opens = [closes[0]] + closes[:-1]
            p1_high = hi_p1 + 75.0
            highs[70], highs[71], highs[72], highs[73], highs[74] = (
                p1_high - 220.0,
                p1_high - 180.0,
                p1_high,
                p1_high - 170.0,
                p1_high - 240.0,
            )
            opens[89], highs[89], lows[89], closes[89] = (
                p1_high - 130.0,
                p1_high + 120.0,
                p1_high - 210.0,
                p1_high - 160.0,
            )
            rsi_s = wilder_rsi(pd.Series(closes, dtype=float), period=14)
            self.assertGreaterEqual(float(rsi_s.iloc[72]), 62.0)
            self.assertLess(float(rsi_s.iloc[89]), float(rsi_s.iloc[72]) - 2.0)
            return pd.DataFrame({"datetime": t_idx, "open": opens, "high": highs, "low": lows, "close": closes})

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            t_idx = pd.date_range("2026-12-05T00:00:00Z", periods=90, freq="15min")
            s_idx = pd.date_range("2026-12-03T00:00:00Z", periods=40, freq="1h")
            m_idx = pd.date_range("2026-11-28T00:00:00Z", periods=30, freq="4h")

            mgr = create_isolated_experimental_flow_manager(
                tmp_path,
                ExperimentalFlowManager,
                MagicMock(),
                Settings(_env_file=None),
                config_path=tmp_path / "xau.json",
                btc_config_path=tmp_path / "btc.json",
                journal_path=tmp_path / "journal.jsonl",
            )
            b5 = mgr.runners["B5"]
            self.assertEqual(b5.config.counter_htf_min_macro_stretch_atr, 1.5)
            self.assertIsNone(mgr.runners["T1"].config.counter_htf_min_macro_stretch_atr)

            b5.config.db_path = str(tmp_path / "b5.sqlite3")
            b5.store = PaperStore(Path(b5.config.db_path))
            b5.store.initialize(initial_balance=Decimal("4000"), leverage=500)
            b5.service = PaperTradingService(b5.store, MagicMock(), isolated_paper_label="B5")

            df_s_buy = _make_trend_df(s_idx, 42000.0, 80.0)
            df_m_buy = _make_trend_df(m_idx, 42000.0, 120.0)
            self.assertEqual(determine_structure_bias(df_s_buy, left=2), "buy")
            self.assertEqual(determine_structure_bias(df_m_buy, left=2), "buy")
            m_e21_buy = float(df_m_buy["close"].astype(float).ewm(span=21, adjust=False).mean().iloc[-1])
            m_atr_buy = float(atr(df_m_buy, period=14).iloc[-1])

            df_sell_near = _make_sell_trig(t_idx, base_lo=m_e21_buy - 1200.0)
            c_near = float(df_sell_near["close"].iloc[-1])
            self.assertLess((c_near - m_e21_buy) / m_atr_buy, 1.5)

            df_sell_far = _make_sell_trig(t_idx, base_lo=m_e21_buy + 2.5 * m_atr_buy - 1200.0)
            c_far = float(df_sell_far["close"].iloc[-1])
            self.assertGreaterEqual((c_far - m_e21_buy) / m_atr_buy, 1.5)

            df_s_neutral = pd.DataFrame(
                {
                    "datetime": s_idx,
                    "open": [44500.0] * 40,
                    "high": [44800.0] * 40,
                    "low": [44200.0] * 40,
                    "close": [44500.0] * 40,
                }
            )

            q_ms = int(datetime(2026, 12, 6, 10, 30, tzinfo=timezone.utc).timestamp() * 1000)
            opened_sides: list[str] = []

            def _fake_open(sym: str, side: str, stop: Decimal, target: Decimal) -> PaperPosition:
                opened_sides.append(side)
                return PaperPosition(
                    position_id=f"p-{len(opened_sides)}",
                    symbol=sym,
                    side=side,
                    volume=Decimal("0.10"),
                    entry_price=Decimal(str(c_far)),
                    stop_loss=stop,
                    take_profit=target,
                    opened_at_msc=q_ms,
                    margin_used=Decimal("9.0"),
                )

            q_near = Quote(symbol="BTCUSDc", time_msc=q_ms, bid=Decimal(str(c_near)), ask=Decimal(str(c_near + 5.0)), cursor="c1")
            q_far = Quote(symbol="BTCUSDc", time_msc=q_ms, bid=Decimal(str(c_far)), ask=Decimal(str(c_far + 5.0)), cursor="c2")

            with patch.object(b5.service, "open_position_with_risk", side_effect=_fake_open):
                b5._evaluate_closed_bar(q_near, df_sell_near, df_s_buy, df_m_buy, pd.Timestamp(t_idx[-1]), allow_open=True)
                self.assertEqual(
                    opened_sides,
                    [],
                    msg=f"status={b5._latest_status} bias={b5._bias} setup={b5._setup_bias} stretch={(c_near - m_e21_buy)/m_atr_buy:.3f}",
                )
                self.assertIn("Chặn SELL cản tàu", b5._latest_status)

                b5._evaluate_closed_bar(q_near, df_sell_near, df_s_buy, df_m_buy.tail(20).reset_index(drop=True), pd.Timestamp(t_idx[-1]), allow_open=True)
                self.assertEqual(opened_sides, [])
                self.assertIn("thiếu dữ liệu", b5._latest_status)

                b5._evaluate_closed_bar(q_far, df_sell_far, df_s_buy, df_m_buy, pd.Timestamp(t_idx[-1]), allow_open=True)
                self.assertEqual(opened_sides, ["sell"])

                b5._evaluate_closed_bar(q_near, df_sell_near, df_s_neutral, df_m_buy, pd.Timestamp(t_idx[-1]), allow_open=True)
                self.assertEqual(opened_sides, ["sell", "sell"])

            df_s_sell = _make_trend_df(s_idx, 48000.0, -80.0)
            df_m_sell = _make_trend_df(m_idx, 48000.0, -120.0)
            self.assertEqual(determine_structure_bias(df_s_sell, left=2), "sell")
            self.assertEqual(determine_structure_bias(df_m_sell, left=2), "sell")
            m_e21_sell = float(df_m_sell["close"].astype(float).ewm(span=21, adjust=False).mean().iloc[-1])
            m_atr_sell = float(atr(df_m_sell, period=14).iloc[-1])

            df_buy_near = _make_buy_trig(t_idx, base_hi=m_e21_sell + 1200.0)
            cb_near = float(df_buy_near["close"].iloc[-1])
            self.assertLess((m_e21_sell - cb_near) / m_atr_sell, 1.5)

            df_buy_far = _make_buy_trig(t_idx, base_hi=m_e21_sell - 2.5 * m_atr_sell + 1200.0)
            cb_far = float(df_buy_far["close"].iloc[-1])
            self.assertGreaterEqual((m_e21_sell - cb_far) / m_atr_sell, 1.5)

            qb_near = Quote(symbol="BTCUSDc", time_msc=q_ms, bid=Decimal(str(cb_near - 5.0)), ask=Decimal(str(cb_near)), cursor="c3")
            qb_far = Quote(symbol="BTCUSDc", time_msc=q_ms, bid=Decimal(str(cb_far - 5.0)), ask=Decimal(str(cb_far)), cursor="c4")

            with patch.object(b5.service, "open_position_with_risk", side_effect=_fake_open):
                b5._evaluate_closed_bar(qb_near, df_buy_near, df_s_sell, df_m_sell, pd.Timestamp(t_idx[-1]), allow_open=True)
                self.assertEqual(opened_sides, ["sell", "sell"])
                self.assertIn("Chặn BUY cản tàu", b5._latest_status)

                b5._evaluate_closed_bar(qb_far, df_buy_far, df_s_sell, df_m_sell, pd.Timestamp(t_idx[-1]), allow_open=True)
                self.assertEqual(opened_sides, ["sell", "sell", "buy"])

    def test_pre_london_13vn_unlock_and_xau_l1_session_filter(self) -> None:
        from datetime import datetime, timezone
        import pandas as pd
        from app.configs import (
            LONDON_NY_SESSION_END_HOUR_UTC,
            LONDON_NY_SESSION_START_HOUR_UTC,
            get_symbol_profile,
        )
        from app.experimental_flows import ExperimentalFlowManager
        from app.paper_api import PaperTradingService
        from app.paper_trading import Quote

        self.assertEqual(LONDON_NY_SESSION_START_HOUR_UTC, 6)
        self.assertEqual(LONDON_NY_SESSION_END_HOUR_UTC, 20)
        self.assertTrue(get_symbol_profile("XAUUSDc").l1_london_ny_only)
        self.assertFalse(get_symbol_profile("BTCUSDc").l1_london_ny_only)
        self.assertFalse(get_symbol_profile("GBPUSDc").l1_london_ny_only)

        def _make_bull_df(freq: str, end_iso: str, periods: int = 80, step: float = 2.0) -> pd.DataFrame:
            idx = pd.date_range(end=end_iso, periods=periods, freq=freq, tz="UTC")
            wave = [0.0, 2.5, 5.0, 2.0, -0.5, 1.5]
            closes = [3700.0 + step * i + step * 1.5 * wave[i % 6] for i in range(periods)]
            return pd.DataFrame(
                {
                    "datetime": idx,
                    "open": [c - 0.5 for c in closes],
                    "high": [c + 2.5 for c in closes],
                    "low": [c - 2.5 for c in closes],
                    "close": closes,
                }
            )

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            mgr = create_isolated_experimental_flow_manager(
                tmp_path,
                ExperimentalFlowManager,
                MagicMock(),
                Settings(_env_file=None),
                config_path=tmp_path / "xau.json",
                btc_config_path=tmp_path / "btc.json",
                journal_path=tmp_path / "journal.jsonl",
            )
            x7 = mgr.runners["X7"]
            x7.config.db_path = str(tmp_path / "x7.sqlite3")
            x7.store = PaperStore(Path(x7.config.db_path))
            x7.store.initialize(initial_balance=Decimal("4000"), leverage=500)
            x7.service = PaperTradingService(x7.store, MagicMock(), isolated_paper_label="X7")

            ts_0530 = pd.Timestamp("2026-12-07T05:30:00Z")
            df_15m_locked = _make_bull_df("15min", "2026-12-07T05:30:00Z")
            df_1h = _make_bull_df("1h", "2026-12-07T05:00:00Z", step=4.0)
            df_4h = _make_bull_df("4h", "2026-12-07T04:00:00Z", step=8.0)
            q_lock = Quote(
                symbol="XAUUSDc",
                time_msc=int(datetime(2026, 12, 7, 5, 45, tzinfo=timezone.utc).timestamp() * 1000),
                bid=Decimal("3820.0"),
                ask=Decimal("3820.3"),
                cursor="c1",
            )
            x7._evaluate_closed_bar(q_lock, df_15m_locked, df_1h, df_4h, ts_0530, allow_open=False)
            self.assertIn("Chờ phiên Âu–Mỹ (06:00–20:00 UTC)", x7._latest_status)

            ts_0545 = pd.Timestamp("2026-12-07T05:45:00Z")
            df_15m_open = _make_bull_df("15min", "2026-12-07T05:45:00Z")
            q_open = Quote(
                symbol="XAUUSDc",
                time_msc=int(datetime(2026, 12, 7, 6, 0, tzinfo=timezone.utc).timestamp() * 1000),
                bid=Decimal("3822.0"),
                ask=Decimal("3822.3"),
                cursor="c2",
            )
            x7._evaluate_closed_bar(q_open, df_15m_open, df_1h, df_4h, ts_0545, allow_open=False)
            self.assertNotIn("Chờ phiên Âu–Mỹ", x7._latest_status)

    def test_l1_l2_db_hot_reload_and_experimental_sqlite_ssot(self) -> None:
        from dataclasses import asdict
        from app.experimental_flows import ExperimentalFlowManager, load_all_flow_overrides

        settings = Settings(_env_file=None)
        market_data = MagicMock()
        service = MagicMock()
        service.selected_symbol = "USDJPYc"
        eng = SMCAutoEngine(self.store, market_data, settings, service, symbol="USDJPYc")
        eng.initialize()

        # 1. Lưu & nạp override L1/L2 + clear-to-default + hot-reload từ SQLite khác phiên
        st = eng.set_custom_timeframes(
            trigger_tf="5min",
            setup_tf="15min",
            macro_tf="1h",
            primary_rr=1.45,
            max_chase_atr=3.1,
            max_mss_body_atr=1.4,
            l1_sl_min_dist=0.14,
            l1_sl_max_dist=0.28,
            l1_tp_floor=0.20,
            l1_tp_ceiling=0.45,
            l1_max_sl_atr=3.8,
            l1_max_sl_chase_atr=5.3,
            l1_ob_only=True,
            l1_align_setup=True,
            l1_london_ny_only=True,
        )
        self.assertEqual(st.primary_rr, 1.45)
        self.assertEqual(st.l1_sl_min_dist, 0.14)
        self.assertIs(st.l1_london_ny_only, True)
        self.assertTrue(eng._requires_l1_london_ny_only())
        self.assertEqual(eng._flow_sl_tp_overrides(False)["tp_ceiling"], 0.45)

        # Kiểm tra validation từ chối sl_min > sl_max
        with self.assertRaises(ValueError):
            eng.set_custom_timeframes("5min", "15min", "1h", l1_sl_min_dist=0.50, l1_sl_max_dist=0.20)

        # Hot-reload từ 1 engine thứ 2 trên cùng SQLite (không restart)
        eng2 = SMCAutoEngine(self.store, market_data, settings, service, symbol="USDJPYc")
        self.assertTrue(eng2.sync_from_db_if_changed())
        self.assertEqual(eng2._primary_rr, 1.45)
        self.assertEqual(eng2._flow_sl_tp_overrides(False)["sl_max_dist"], 0.28)
        self.assertTrue(eng2._requires_l1_london_ny_only())

        # Clear về mặc định hồ sơ (USDJPYc mặc định l1_london_ny_only=True)
        st_clr = eng.set_custom_timeframes("5min", "15min", "1h", clear_l1_london_ny_only=True, clear_l1_sl_min_dist=True)
        self.assertIsNone(st_clr.l1_london_ny_only)
        self.assertIsNone(st_clr.l1_sl_min_dist)
        self.assertTrue(eng._requires_l1_london_ny_only())
        self.assertTrue(eng2.sync_from_db_if_changed())
        self.assertTrue(eng2._requires_l1_london_ny_only())

        # 2. ExperimentalFlowManager SQLite SSOT mode: auto-seed, bảo toàn B7 min_rsi_mid_cool & hot-reload không restart
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cfg_db = tmp_path / "ssot_cfg.sqlite3"
            cfg_store = PaperStore(cfg_db)
            cfg_store.initialize()
            mgr = create_isolated_experimental_flow_manager(
                tmp_path,
                ExperimentalFlowManager,
                market_data,
                settings,
                config_store=cfg_store,
                journal_path=tmp_path / "j.jsonl",
            )
            self.assertEqual(len(cfg_store.get_experimental_flow_configs()), 34)
            self.assertEqual(mgr.runners["B5"].config.min_rsi_mid_cool, 6.0)
            self.assertIn("T1", mgr.runners)
            self.assertIn("O1", mgr.runners)
            self.assertEqual(mgr.runners["T1"].config.symbol, "USTECc")
            self.assertEqual(mgr.runners["T1"].config.session_start_utc, 6)
            self.assertEqual(mgr.runners["T1"].config.session_end_utc, 13)
            self.assertFalse(mgr.runners["T1"].config.live_mode)
            self.assertEqual(mgr.runners["O1"].config.symbol, "USOILc")
            self.assertEqual(mgr.runners["O1"].config.session_start_utc, 13)
            self.assertEqual(mgr.runners["O1"].config.session_end_utc, 20)
            self.assertFalse(mgr.runners["O1"].config.live_mode)

            mgr.update_flow_config("X6", sl_min_dist=13.5, sl_max_dist=26.0, exclude_htf_swing=False)
            self.assertEqual(load_all_flow_overrides(cfg_db)["X6"]["sl_min_dist"], 13.5)

            cur_b5 = asdict(mgr.runners["B5"].config)
            cur_b5["min_rsi_mid_cool"] = 7.5
            cfg_store.save_experimental_flow_config("B5", cur_b5)
            self.assertTrue(mgr.sync_from_disk_if_changed())
            self.assertEqual(mgr.runners["B5"].config.min_rsi_mid_cool, 7.5)

            snap_clr = mgr.update_flow_config("X6", clear_sl_min_dist=True)
            self.assertIsNone(snap_clr["sl_min_dist"])
            with self.assertRaises(ValueError):
                mgr.update_flow_config("X6", sl_min_dist=30.0, sl_max_dist=20.0)

            # Kiểm tra in_session_window & update_flow_config session_start_utc/session_end_utc cho T1 & U1
            from app.experimental_flows import in_session_window

            self.assertTrue(in_session_window(6, london_ny_only=True, session_start_utc=6, session_end_utc=13))
            self.assertTrue(in_session_window(12, london_ny_only=True, session_start_utc=6, session_end_utc=13))
            self.assertFalse(in_session_window(5, london_ny_only=True, session_start_utc=6, session_end_utc=13))
            self.assertFalse(in_session_window(13, london_ny_only=True, session_start_utc=6, session_end_utc=13))
            self.assertTrue(in_session_window(13, london_ny_only=True, session_start_utc=13, session_end_utc=20))
            self.assertTrue(in_session_window(19, london_ny_only=True, session_start_utc=13, session_end_utc=20))
            self.assertFalse(in_session_window(12, london_ny_only=True, session_start_utc=13, session_end_utc=20))
            self.assertFalse(in_session_window(20, london_ny_only=True, session_start_utc=13, session_end_utc=20))
            self.assertTrue(in_session_window(23, london_ny_only=True, session_start_utc=22, session_end_utc=2))
            self.assertTrue(in_session_window(1, london_ny_only=True, session_start_utc=22, session_end_utc=2))
            self.assertFalse(in_session_window(3, london_ny_only=True, session_start_utc=22, session_end_utc=2))

            snap_t1 = mgr.update_flow_config("T1", session_start_utc=7, session_end_utc=14)
            self.assertEqual(snap_t1["session_start_utc"], 7)
            self.assertEqual(snap_t1["session_end_utc"], 14)
            with self.assertRaises(ValueError):
                mgr.update_flow_config("T1", session_start_utc=24)
            with self.assertRaises(ValueError):
                mgr.update_flow_config("T1", session_end_utc=-1)
            snap_t1_clr = mgr.update_flow_config("T1", clear_session_start_utc=True, clear_session_end_utc=True)
            self.assertIsNone(snap_t1_clr["session_start_utc"])
            self.assertIsNone(snap_t1_clr["session_end_utc"])

    def test_specialized_only_symbols_lock_l1_l2_and_live_news_blackout(self) -> None:
        from datetime import datetime, timezone
        from unittest.mock import patch
        import pandas as pd
        from app.execution_mode import collect_runtime_flow_modes
        from app.experimental_flows import ExperimentalFlowManager
        from app.market_data import Quote
        from app.paper_store import PaperAutoState, PaperStore
        from app.smc_auto import SMCAutoEngine, SMCAutoManager
        from app.smc_strategy import SMCZone

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            db_path = tmp_path / "live.sqlite3"
            store = PaperStore(db_path)
            store.initialize(initial_balance=Decimal("4000"), leverage=100)
            # Giả lập dòng DB cũ bị nhiễm enabled=True, l1_live_mode=True trên USTECc
            store.save_auto_state(
                PaperAutoState(
                    enabled=True,
                    setup_json=None,
                    baseline_date="2026-12-08",
                    baseline_equity=Decimal("4000"),
                    l1_live_mode=True,
                    l2_enabled=True,
                    l2_live_mode=True,
                ),
                symbol="USTECc",
            )
            settings = Settings(_env_file=None, paper_db_path=str(db_path))
            market_data = MagicMock()
            executor = MagicMock()
            executor.live_account_snapshot.return_value = {"ok": True, "balance": 4000.0, "equity": 4000.0}
            eng = SMCAutoEngine(store, market_data, settings, executor, symbol="USTECc")
            eng.initialize()
            st = eng.status()
            self.assertFalse(st.enabled)
            self.assertFalse(st.l2_enabled)
            self.assertEqual(st.mode, "off")
            self.assertEqual(st.l1_effective_mode, "OFF")
            self.assertEqual(st.l2_effective_mode, "OFF")
            with self.assertRaises(ValueError):
                eng.set_l1_config(enabled=True)

            exp_mgr = create_isolated_experimental_flow_manager(
                tmp_path,
                ExperimentalFlowManager,
                market_data,
                settings,
                live_executor=executor,
                config_store=store,
            )
            for r in exp_mgr.runners.values():
                r.config.db_path = str(tmp_path / f"{r.config.flow_id.lower()}.sqlite3")
            auto_mgr = SMCAutoManager(store, market_data, settings, executor, experimental_flows=exp_mgr)
            modes = collect_runtime_flow_modes(auto_mgr, exp_mgr)
            self.assertEqual(len(modes), 34)
            mode_keys = set(modes.keys())
            self.assertIn("USDJPYc:J1", mode_keys)
            self.assertNotIn("GBPUSDc:L2", mode_keys)
            self.assertNotIn("btcusdc:B2", mode_keys)
            self.assertIn("BTCUSDc:B2", mode_keys)
            mode_keys_lower = {k.lower() for k in mode_keys}
            self.assertIn("xauusdc:x1", mode_keys_lower)
            self.assertIn("xauusdc:x5", mode_keys_lower)
            self.assertIn("gbpusdc:g1", mode_keys_lower)
            self.assertIn("eurusdc:e1", mode_keys_lower)
            self.assertIn("XAUUSDc:X2", mode_keys)
            self.assertIn("XAUUSDc:X3", mode_keys)
            self.assertIn("XAUUSDc:X6", mode_keys)
            self.assertIn("XAUUSDc:X7", mode_keys)
            self.assertIn("XAUUSDc:X8", mode_keys)
            self.assertIn("BTCUSDc:B6", mode_keys)
            self.assertIn("BTCUSDc:B7", mode_keys)
            self.assertNotIn("XAUUSDc:L8", mode_keys)
            self.assertIn("BTCUSDc:B8", mode_keys)
            self.assertIn("BTCUSDc:B9", mode_keys)
            self.assertIn("BTCUSDc:B10", mode_keys)
            self.assertNotIn("BTCUSDc:B99", mode_keys)
            self.assertNotIn("ustecc:L1", mode_keys)
            self.assertNotIn("usoilc:L1", mode_keys)
            self.assertIn("USTECc:T1", mode_keys)
            self.assertIn("USOILc:O1", mode_keys)
            self.assertIn("USOILc:O2", mode_keys)
            self.assertNotIn("USOILc:U1", mode_keys)

            # Kiểm tra ExperimentalFlowRunner chặn vào lệnh LIVE khi dính check_news_blackout
            t1_runner = exp_mgr.runners["T1"]
            t1_runner.config.live_mode = True
            market_data.get_quote_age_seconds.return_value = 1.0
            q_ustec = Quote(
                symbol="USTECc",
                bid=Decimal("21500.00"),
                ask=Decimal("21501.50"),
                time_msc=int(datetime(2026, 12, 8, 13, 30, tzinfo=timezone.utc).timestamp() * 1000),
                cursor="c1",
            )
            z_ustec = SMCZone(
                lower=21480.0,
                upper=21495.0,
                side="buy",
                kind="sfp_sweep",
                formed_at=pd.Timestamp("2026-12-08 13:25:00+00:00"),
            )
            f5 = pd.DataFrame(
                {
                    "datetime": pd.date_range("2026-12-08 11:00:00+00:00", periods=30, freq="5min"),
                    "open": [21480.0 + i for i in range(30)],
                    "high": [21495.0 + i for i in range(30)],
                    "low": [21465.0 + i for i in range(30)],
                    "close": [21488.0 + i for i in range(30)],
                }
            )
            with patch("app.liquidity_context.check_news_blackout", return_value="News blackout active for USTECc (US CPI)"):
                t1_runner._execute_entry(
                    side="buy",
                    zone=z_ustec,
                    quote=q_ustec,
                    trig_df=f5,
                    setup_df=f5,
                    use_live=True,
                    origin_tag="auto_t1",
                    adjust_tp_barriers=True,
                )
            executor.open_position_with_risk.assert_not_called()
            self.assertIn("News blackout", t1_runner._latest_status)

    def test_xau_x1_composite_poi_and_dynamic_rolling_atr_sl_tp_scaling(self) -> None:
        import json as _json
        import pandas as pd
        from app.configs import (
            compute_regime_scale_factor,
            resolve_dynamic_sl_tp_bounds,
        )
        from app.smc_auto import SMCAutoEngine
        from app.smc_strategy import allowed_l1_zone_kinds

        # 1. XAU X1 identity, origin & Composite POI zone filtering (keeps 4 institutional kinds, drops plain fvg)
        settings = Settings(_env_file=None)
        market_data = MagicMock()
        eng_xau = SMCAutoEngine(self.store, market_data, settings, MagicMock(), symbol="XAUUSDc")
        self.assertEqual(eng_xau._public_flow_label(False), "X1")
        self.assertEqual(eng_xau._primary_origin_for_flow(False), "auto_x1")
        self.assertEqual(eng_xau._matching_origins_for_flow(False), ("auto_x1", "auto_l1", "auto_smc"))
        self.assertEqual(eng_xau._public_flow_label(True), "X5")
        self.assertEqual(eng_xau._primary_origin_for_flow(True), "auto_x5")
        self.assertEqual(eng_xau._matching_origins_for_flow(True), ("auto_x5", "auto_l2"))
        self.assertEqual(
            allowed_l1_zone_kinds(ob_only=True, composite_poi=True),
            frozenset({"order_block", "breaker_ob", "ifvg", "displacement_fvg"}),
        )
        t_iso = pd.Timestamp("2026-12-08 08:00:00+00:00").isoformat()
        # X1 hiện chỉ còn Strong OB thuần (Breaker tách thành X4): giữ OB, loại bỏ breaker/ifvg/disp_fvg/fvg
        for kind_i, expect_i in (("order_block", ["order_block"]), ("breaker_ob", []), ("ifvg", []), ("displacement_fvg", [])):
            item_good = {"zone": {"lower": 3740.0, "upper": 3745.0, "side": "buy", "kind": kind_i, "formed_at": t_iso}, "stage": "candidate"}
            item_plain_fvg = {"zone": {"lower": 3710.0, "upper": 3715.0, "side": "buy", "kind": "fvg", "formed_at": t_iso}, "stage": "candidate"}
            eng_xau._restore_setup(_json.dumps({"symbol": "XAUUSDc", **item_good, "stack": [item_good, item_plain_fvg]}))
            self.assertEqual([it.zone.kind for it in eng_xau._setup_stack], expect_i)

        # 2. Dynamic Rolling ATR_15m scaling: ±10% deadband -> 1.0, +40% / -35% scaling, and % price floor guard
        self.assertEqual(compute_regime_scale_factor("XAUUSDc", regime_atr_15m=8.90, current_price=3770.0), 1.0)
        self.assertEqual(compute_regime_scale_factor("XAUUSDc", regime_atr_15m=9.60, current_price=3850.0), 1.0)  # +7.8% inside deadband
        scale_up = compute_regime_scale_factor("XAUUSDc", regime_atr_15m=8.90 * 1.40, current_price=5200.0)
        self.assertAlmostEqual(scale_up, 1.40, places=3)
        scale_down = compute_regime_scale_factor("XAUUSDc", regime_atr_15m=8.90 * 0.65, current_price=2450.0)
        self.assertAlmostEqual(scale_down, 0.65, places=3)
        # If BTC price doubles to $95k (2.0x ref_price) even in a quiet volatility lull, price floor prevents shrinking below 1.5x
        scale_btc_bull = compute_regime_scale_factor("BTCUSDc", regime_atr_15m=220.0, current_price=95000.0)
        self.assertGreaterEqual(scale_btc_bull, 1.50)

        # XAU L8 [12..25] / [20..40] scales to [16.8..35.0] / [28.0..56.0] when ATR_15m increases +40%
        b_l8 = resolve_dynamic_sl_tp_bounds(
            "XAUUSDc",
            sl_min_override=12.0,
            sl_max_override=25.0,
            tp_floor_override=20.0,
            tp_ceiling_override=40.0,
            regime_atr_15m=8.90 * 1.40,
            current_price=5200.0,
        )
        self.assertAlmostEqual(b_l8["sl_min_override"], 16.8, places=2)  # type: ignore[arg-type]
        self.assertAlmostEqual(b_l8["sl_max_dist"], 35.0, places=2)
        self.assertAlmostEqual(b_l8["tp_floor"], 28.0, places=2)
        self.assertAlmostEqual(b_l8["tp_ceiling"], 56.0, places=2)

    def test_live_auto_engine_baseline_uses_boundary_equity_and_fails_closed_without_current_equity_fallback(
        self,
    ) -> None:
        from datetime import datetime
        from zoneinfo import ZoneInfo
        from app.live_trading import LiveMT5TradingService
        from app.paper_api import TradingUnavailableError
        from app.paper_trading import Quote

        hcm = ZoneInfo("Asia/Ho_Chi_Minh")
        boundary_dt = datetime(2026, 12, 8, 7, 0, tzinfo=hcm)
        boundary_msc = int(boundary_dt.timestamp() * 1000)
        restart_msc = boundary_msc + 2 * 3600 * 1000  # 09:00 VN sau khi đã lỗ -450 USC lúc 08:00

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            store = PaperStore(tmp_path / "live_main.sqlite3")
            store.initialize()
            settings = Settings(
                _env_file=None,
                parquet_dir=str(tmp_path / "parquet"),
                ohlcv_dir=str(tmp_path / "ohlcv"),
                paper_db_path=str(tmp_path / "live_main.sqlite3"),
                trading_mode="live",
            )
            market_data = MagicMock()
            market_data.connected = True
            market_data.get_quote_age_seconds.return_value = 0.5
            q_now = Quote("BTCUSDc", restart_msc, Decimal("48000.0"), Decimal("48002.0"), "q-restart")
            market_data.get_latest_quote.return_value = q_now

            live_exec = MagicMock(spec=LiveMT5TradingService)
            live_exec.live_account_snapshot.return_value = {
                "ok": True,
                "error": None,
                "balance": 4550.0,
                "equity": 4550.0,
                "currency": "USC",
            }
            live_exec.ensure_ready.return_value = (True, None)
            live_exec.recovery_complete = True
            live_exec.current_equity.return_value = Decimal("4550.00")

            # 1) Fail-closed: khi equity_at(07:00) không dựng được baseline đáng tin cậy -> KHÔNG được lấy 4,550 làm baseline
            live_exec.equity_at.side_effect = TradingUnavailableError("MT5 deal history unavailable")
            eng = SMCAutoEngine(store, market_data, settings, live_exec, symbol="BTCUSDc")
            eng._initialized = True
            eng._history_ready = True
            eng._l1_live_mode = True
            eng._l2_live_mode = True
            eng._last_quote = q_now

            st_blocked = eng.set_l1_config(enabled=True)
            self.assertFalse(eng._enabled)
            self.assertIsNone(eng._baseline_equity)
            self.assertIn("Daily baseline unavailable", st_blocked.entry_block_reason or "")
            self.assertIsNone(st_blocked.day_pnl)
            persisted_blocked = store.get_auto_state("BTCUSDc")
            self.assertFalse(persisted_blocked.enabled)
            self.assertIsNone(persisted_blocked.baseline_equity)

            # 2) Khi equity_at(07:00) tái dựng được 5,000.00 USC -> baseline lưu đúng 5,000.00 và day_pnl ghi nhận đủ -450.00 USC
            live_exec.equity_at.side_effect = None
            live_exec.equity_at.return_value = Decimal("5000.00")
            st_ok = eng.set_l1_config(enabled=True)
            live_exec.equity_at.assert_called_with(boundary_msc)
            self.assertTrue(eng._enabled)
            self.assertEqual(eng._baseline_date, "2026-12-08T07:00")
            self.assertEqual(eng._baseline_equity, Decimal("5000.00"))
            self.assertEqual(st_ok.day_pnl, Decimal("-450.00"))

    def test_x1_profile_bounds_and_live_paper_conversion_quote_race(self) -> None:
        from app.paper_api import PaperTradingService
        from app.paper_store import PaperStore
        from app.paper_trading import Quote

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            store = PaperStore(tmp_path / "x1_conv.sqlite3")
            store.initialize(initial_balance=Decimal("4000"), leverage=500)
            market_data = MagicMock()
            market_data.connected = True
            market_data.get_quote_age_seconds.return_value = 0.2
            market_data.get_symbols.return_value = []

            eng_xau = SMCAutoEngine(store, market_data, Settings(_env_file=None), MagicMock(), symbol="XAUUSDc")
            self.assertEqual(eng_xau._max_chase_atr, 2.0)
            self.assertTrue(eng_xau._requires_l1_setup_alignment())
            ov_x1 = eng_xau._flow_sl_tp_overrides(is_l2=False)
            self.assertEqual(ov_x1["sl_min_dist"], 10.0)
            self.assertEqual(ov_x1["sl_max_dist"], 22.0)
            self.assertEqual(ov_x1["tp_floor"], 15.0)
            self.assertEqual(ov_x1["tp_ceiling"], 34.0)

            # 2) _conversion_quote(live=True) không đánh rớt báo giá mới vừa nhảy thêm 15ms sau as_of_msc,
            #    nhưng _conversion_quote(live=False) vẫn chặn chặt quote.time_msc > as_of_msc khi dựng lịch sử.
            svc = PaperTradingService(store, market_data, isolated_paper_label="B6")
            t0_msc = 1796745000000
            newer_tick = Quote("BTCUSDc", t0_msc + 15, Decimal("48114.0"), Decimal("48116.0"), "c-new")
            market_data.get_latest_quote.return_value = newer_tick
            self.assertEqual(svc._conversion_quote("BTCUSDc", t0_msc, live=True), newer_tick)
            self.assertIsNone(svc._conversion_quote("BTCUSDc", t0_msc, live=False))

    def test_liq_breakout_and_liq_flip_retest_runners_fire_on_broken_map_pool(self) -> None:
        from dataclasses import replace
        from unittest.mock import patch
        import pandas as pd
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, ExperimentalFlowRunner
        from app.paper_trading import Quote
        from app.smc_strategy import LiquidityPool

        def _make_uptrend_df(start_str: str, freq: str, n: int, base: float = 3600.0) -> pd.DataFrame:
            idx = pd.date_range(start_str, periods=n, freq=freq, tz="UTC")
            rows = []
            for k, ts in enumerate(idx):
                # Tạo sóng zigzag tăng dần để determine_structure_bias trả về "buy"
                cyc = k % 8
                offset = [0.0, 4.0, 8.0, 5.0, 2.0, 6.0, 11.0, 14.0][cyc]
                c_px = base + (k // 8) * 10.0 + offset
                o_px = c_px - 1.5
                rows.append({
                    "datetime": ts,
                    "open": o_px,
                    "high": c_px + 2.0,
                    "low": o_px - 2.0,
                    "close": c_px,
                    "volume": 100.0,
                })
            return pd.DataFrame(rows)

        cfg_map = {c.flow_id: c for c in DEFAULT_EXPERIMENTAL_FLOWS}
        self.assertEqual(cfg_map["X2"].poi_kind, "liq_breakout")
        self.assertEqual(cfg_map["X3"].poi_kind, "liq_flip_retest")
        self.assertEqual(cfg_map["B6"].poi_kind, "liq_breakout")
        self.assertEqual(cfg_map["B7"].poi_kind, "liq_flip_retest")

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            market_data = MagicMock()
            market_data.connected = True
            settings = Settings(_env_file=None)

            # 1) Kiểm tra X2 (liq_breakout): nến xung lực đóng xuyên mốc BSL PDH (3690.0, score=3.2) -> mở BUY
            x2_cfg = replace(cfg_map["X2"], db_path=str(tmp_path / "x2.sqlite3"), london_ny_only=False)
            r_x2 = ExperimentalFlowRunner(x2_cfg, market_data, settings)
            r_x2.service.open_position_with_risk = MagicMock(
                return_value=PaperPosition(
                    position_id="p-x2-1", symbol="XAUUSDc", side="buy", volume=Decimal("0.04"),
                    entry_price=Decimal("3691.5"), stop_loss=Decimal("3678.0"), take_profit=Decimal("3709.7"),
                    opened_at_msc=1796800000000, margin_used=Decimal("20"),
                )
            )
            trig_5m = _make_uptrend_df("2026-12-08 06:00:00", "5min", 60, base=3610.0)
            setup_15m = _make_uptrend_df("2026-12-07 06:00:00", "15min", 60, base=3590.0)
            macro_1h = _make_uptrend_df("2026-12-05 00:00:00", "1h", 60, base=3550.0)
            # Đặt 10 nến sát cuối tích lũy quanh 3686..3688.8 dưới mốc BSL 3690.0, riêng nến cuối bứt phá đóng @ 3692.4
            trig_5m.loc[trig_5m.index[:-1], "high"] = trig_5m.loc[trig_5m.index[:-1], "high"].clip(upper=3689.2)
            trig_5m.loc[trig_5m.index[:-1], "close"] = trig_5m.loc[trig_5m.index[:-1], "close"].clip(upper=3688.5)
            for idx_c in trig_5m.index[-10:-1]:
                trig_5m.loc[idx_c, ["open", "low", "high", "close"]] = [3687.4, 3686.6, 3688.9, 3688.0]
            trig_5m.loc[trig_5m.index[-1], ["open", "low", "high", "close"]] = [3688.0, 3687.8, 3692.6, 3692.4]

            ext_pdh = [
                LiquidityPool(
                    price=3690.0, side="sell", kind="pdh", tier="major", priority=2,
                    score=3.2, name="PDH Map", source_tf="1d",
                )
            ]
            last_ts = pd.Timestamp(trig_5m.iloc[-1]["datetime"])
            q_bo = Quote("XAUUSDc", int((last_ts + pd.Timedelta(minutes=5)).timestamp() * 1000), Decimal("3692.2"), Decimal("3692.4"), "q-x2")
            r_x2._latest_closed_frames = {"2h": _make_uptrend_df("2026-11-25 00:00:00", "2h", 90, base=3450.0)}
            with patch("app.liquidity_context.get_external_liquidity_pools", return_value=ext_pdh), patch(
                "app.liquidity_context.check_htf_wall_room_gate", return_value=None
            ):
                r_x2._evaluate_closed_bar(q_bo, trig_5m, setup_15m, macro_1h, last_ts, allow_open=True)
            r_x2.service.open_position_with_risk.assert_called_once()
            self.assertEqual(r_x2.service.open_position_with_risk.call_args.args[1], "buy")

            # 2) Kiểm tra X3 (liq_flip_retest): nến b = i-3 phá mốc 3690.0, sau đó hồi chạm 3689.8 rồi đóng bật xanh @ 3692.2 -> mở BUY
            x3_cfg = replace(cfg_map["X3"], db_path=str(tmp_path / "x3.sqlite3"), london_ny_only=False)
            r_x3 = ExperimentalFlowRunner(x3_cfg, market_data, settings)
            r_x3.service.open_position_with_risk = MagicMock(
                return_value=PaperPosition(
                    position_id="p-x3-1", symbol="XAUUSDc", side="buy", volume=Decimal("0.04"),
                    entry_price=Decimal("3691.5"), stop_loss=Decimal("3679.0"), take_profit=Decimal("3709.0"),
                    opened_at_msc=1796810000000, margin_used=Decimal("20"),
                )
            )
            trig_15m = _make_uptrend_df("2026-12-07 12:00:00", "15min", 60, base=3610.0)
            setup_1h = _make_uptrend_df("2026-12-05 00:00:00", "1h", 60, base=3560.0)
            macro_4h = _make_uptrend_df("2026-11-28 00:00:00", "4h", 60, base=3500.0)
            trig_15m.loc[trig_15m.index[:-4], "high"] = trig_15m.loc[trig_15m.index[:-4], "high"].clip(upper=3689.0)
            trig_15m.loc[trig_15m.index[:-4], "close"] = trig_15m.loc[trig_15m.index[:-4], "close"].clip(upper=3688.2)
            for idx_c in trig_15m.index[-12:-4]:
                trig_15m.loc[idx_c, ["open", "low", "high", "close"]] = [3687.2, 3686.5, 3688.8, 3688.0]
            # b = -4: nến xung lực phá 3690.0 lên 3693.5
            trig_15m.loc[trig_15m.index[-4], ["open", "low", "high", "close"]] = [3688.0, 3687.8, 3694.0, 3693.5]
            # -3 & -2: nhịp hồi nhẹ giữ trên mốc 3690.0
            trig_15m.loc[trig_15m.index[-3], ["open", "low", "high", "close"]] = [3693.5, 3691.2, 3693.8, 3691.6]
            trig_15m.loc[trig_15m.index[-2], ["open", "low", "high", "close"]] = [3691.6, 3689.7, 3691.8, 3690.4]
            # -1 (i): retest S/R Flip rút chân đóng xanh @ 3692.2
            trig_15m.loc[trig_15m.index[-1], ["open", "low", "high", "close"]] = [3690.4, 3689.8, 3692.5, 3692.2]
            last_ts_15 = pd.Timestamp(trig_15m.iloc[-1]["datetime"])
            q_fl = Quote("XAUUSDc", int((last_ts_15 + pd.Timedelta(minutes=15)).timestamp() * 1000), Decimal("3692.0"), Decimal("3692.2"), "q-x3")
            with patch("app.liquidity_context.get_external_liquidity_pools", return_value=ext_pdh), patch(
                "app.liquidity_context.check_htf_wall_room_gate", return_value=None
            ):
                r_x3._evaluate_closed_bar(q_fl, trig_15m, setup_1h, macro_4h, last_ts_15, allow_open=True)
            r_x3.service.open_position_with_risk.assert_called_once()
            self.assertEqual(r_x3.service.open_position_with_risk.call_args.args[1], "buy")

            from app.smc_strategy import SMCZone

            b7_cfg = replace(cfg_map["B7"], db_path=str(tmp_path / "b7.sqlite3"))
            self.assertEqual(b7_cfg.min_opposing_htf_ob_room_r, 0.90)
            r_b7 = ExperimentalFlowRunner(b7_cfg, market_data, settings)
            self.assertIn("1h", r_b7.required_timeframes())
            self.assertIn("4h", r_b7.required_timeframes())
            r_b7.service.open_position_with_risk = MagicMock(
                return_value=PaperPosition(
                    position_id="p-b7-1", symbol="BTCUSDc", side="sell", volume=Decimal("10.0"),
                    entry_price=Decimal("49000.0"), stop_loss=Decimal("49380.0"), take_profit=Decimal("48449.0"),
                    opened_at_msc=1796870000000, margin_used=Decimal("20"),
                )
            )
            t5_b7 = pd.DataFrame({
                "datetime": pd.date_range("2026-12-10 00:00:00", periods=30, freq="5min", tz="UTC"),
                "open": [49100.0] * 30,
                "high": [49180.0] * 30,
                "low": [49020.0] * 30,
                "close": [49050.0] * 30,
                "volume": [10.0] * 30,
            })
            h1_ob_df = pd.DataFrame({
                "datetime": pd.date_range("2026-12-08 00:00:00", periods=35, freq="1h", tz="UTC"),
                "open": [48500.0] * 35,
                "high": [48600.0] * 35,
                "low": [48400.0] * 35,
                "close": [48550.0] * 35,
                "volume": [50.0] * 35,
            })
            r_b7._latest_closed_frames = {"1h": h1_ob_df, "4h": pd.DataFrame()}
            q_b7 = Quote("BTCUSDc", int(pd.Timestamp("2026-12-10 02:35:00Z").timestamp() * 1000), Decimal("49000.0"), Decimal("49015.0"), "q-b7")
            z_b7 = SMCZone(lower=49050.0, upper=49120.0, side="sell", kind="liq_flip_retest", formed_at=t5_b7.iloc[-1]["datetime"])

            near_ob = [SMCZone(lower=48620.0, upper=48750.0, side="buy", kind="order_block", formed_at=h1_ob_df.iloc[-5]["datetime"])]
            with patch("app.liquidity_context.check_htf_wall_room_gate", return_value=None), patch(
                "app.experimental_flows.find_unbroken_order_blocks", return_value=near_ob
            ):
                r_b7._execute_entry(
                    side="sell", zone=z_b7, quote=q_b7, trig_df=t5_b7, setup_df=t5_b7,
                    use_live=False, origin_tag="auto_b7", adjust_tp_barriers=False,
                )
            r_b7.service.open_position_with_risk.assert_not_called()
            self.assertIn("OB 1H BUY", r_b7._latest_status)

            far_ob = [SMCZone(lower=48100.0, upper=48300.0, side="buy", kind="order_block", formed_at=h1_ob_df.iloc[-5]["datetime"])]
            with patch("app.liquidity_context.check_htf_wall_room_gate", return_value=None), patch(
                "app.experimental_flows.find_unbroken_order_blocks", return_value=far_ob
            ):
                r_b7._execute_entry(
                    side="sell", zone=z_b7, quote=q_b7, trig_df=t5_b7, setup_df=t5_b7,
                    use_live=False, origin_tag="auto_b7", adjust_tp_barriers=False,
                )
            r_b7.service.open_position_with_risk.assert_called_once()

    def test_liq_breakout_htf_bias_gate_symmetry_fail_closed_and_config(self) -> None:
        from dataclasses import replace
        from unittest.mock import patch
        import pandas as pd
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, ExperimentalFlowManager, ExperimentalFlowRunner
        from app.paper_trading import Quote
        from app.smc_strategy import LiquidityPool, determine_structure_bias

        def _up(start_str: str, freq: str, n: int, base: float) -> pd.DataFrame:
            idx = pd.date_range(start_str, periods=n, freq=freq, tz="UTC")
            rows = []
            for k, ts in enumerate(idx):
                offset = [0.0, 4.0, 8.0, 5.0, 2.0, 6.0, 11.0, 14.0][k % 8]
                c_px = base + (k // 8) * 10.0 + offset
                o_px = c_px - 1.5
                rows.append({"datetime": ts, "open": o_px, "high": c_px + 2.0, "low": o_px - 2.0, "close": c_px, "volume": 100.0})
            return pd.DataFrame(rows)

        def _mirror(df: pd.DataFrame, k: float = 7380.0) -> pd.DataFrame:
            out = df.copy()
            out["open"] = k - df["open"]
            out["close"] = k - df["close"]
            out["high"] = k - df["low"]
            out["low"] = k - df["high"]
            return out

        cfg_map = {c.flow_id: c for c in DEFAULT_EXPERIMENTAL_FLOWS}
        self.assertEqual(cfg_map["X2"].htf_bias_tf, "2h")
        self.assertEqual(cfg_map["E1"].htf_bias_tf, "1d")
        for fid in ("O2", "G2"):
            self.assertEqual(cfg_map[fid].htf_bias_tf, "4h")
        for c in DEFAULT_EXPERIMENTAL_FLOWS:
            if c.flow_id not in ("X2", "O2", "G2", "E1"):
                self.assertIsNone(c.htf_bias_tf, c.flow_id)

        from app.configs.symbol_profiles import get_symbol_profile
        from app.paper_api import ExperimentalFlowConfigRequest
        self.assertEqual(get_symbol_profile("GBPUSDc").l1_default_max_chase_atr, 1.75)
        self.assertEqual(get_symbol_profile("USDJPYc").l1_default_max_chase_atr, 1.75)
        req_dto = ExperimentalFlowConfigRequest(htf_bias_tf="4h", clear_htf_bias_tf=False)
        self.assertEqual(req_dto.htf_bias_tf, "4h")

        trig_buy = _up("2026-12-08 06:00:00", "5min", 60, 3610.0)
        trig_buy.loc[trig_buy.index[:-1], "high"] = trig_buy.loc[trig_buy.index[:-1], "high"].clip(upper=3689.2)
        trig_buy.loc[trig_buy.index[:-1], "close"] = trig_buy.loc[trig_buy.index[:-1], "close"].clip(upper=3688.5)
        for idx_c in trig_buy.index[-10:-1]:
            trig_buy.loc[idx_c, ["open", "low", "high", "close"]] = [3687.4, 3686.6, 3688.9, 3688.0]
        trig_buy.loc[trig_buy.index[-1], ["open", "low", "high", "close"]] = [3688.0, 3687.8, 3692.6, 3692.4]
        setup_buy = _up("2026-12-07 06:00:00", "15min", 60, 3590.0)
        macro_buy = _up("2026-12-05 00:00:00", "1h", 60, 3550.0)
        trig_sell, setup_sell, macro_sell = _mirror(trig_buy), _mirror(setup_buy), _mirror(macro_buy)
        h4_up = _up("2026-11-20 00:00:00", "4h", 90, 3400.0)
        h4_dn = _mirror(h4_up)
        self.assertEqual(determine_structure_bias(h4_up.tail(80).reset_index(drop=True), left=2), "buy")
        self.assertEqual(determine_structure_bias(h4_dn.tail(80).reset_index(drop=True), left=2), "sell")
        self.assertEqual(determine_structure_bias(macro_sell.tail(80).reset_index(drop=True), left=2), "sell")

        pool_buy = [LiquidityPool(price=3690.0, side="sell", kind="pdh", tier="major", priority=2, score=3.2, name="PDH Map", source_tf="1d")]
        pool_sell = [LiquidityPool(price=3690.0, side="buy", kind="pdl", tier="major", priority=2, score=3.2, name="PDL Map", source_tf="1d")]
        last_ts = pd.Timestamp(trig_buy.iloc[-1]["datetime"])
        q_ms = int((last_ts + pd.Timedelta(minutes=5)).timestamp() * 1000)

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            market_data = MagicMock()
            market_data.connected = True
            settings = Settings(_env_file=None)
            counter = {"n": 0}

            def _run(side: str, frames_htf: dict, htf_tf: str | None):
                counter["n"] += 1
                cfg = replace(cfg_map["X2"], db_path=str(tmp_path / f"x2_{counter['n']}.sqlite3"), london_ny_only=False, htf_bias_tf=htf_tf, tp_mode="legacy_rr")
                r = ExperimentalFlowRunner(cfg, market_data, settings)
                entry_px = Decimal("3691.5") if side == "buy" else Decimal("3688.5")
                r.service.open_position_with_risk = MagicMock(
                    return_value=PaperPosition(
                        position_id=f"p-x2-{counter['n']}", symbol="XAUUSDc", side=side, volume=Decimal("0.04"),
                        entry_price=entry_px, stop_loss=entry_px - Decimal("13") if side == "buy" else entry_px + Decimal("13"),
                        take_profit=entry_px + Decimal("18") if side == "buy" else entry_px - Decimal("18"),
                        opened_at_msc=q_ms, margin_used=Decimal("20"),
                    )
                )
                r._latest_closed_frames = frames_htf
                if side == "buy":
                    t_df, s_df, m_df, pools = trig_buy, setup_buy, macro_buy, pool_buy
                    q = Quote("XAUUSDc", q_ms, Decimal("3692.2"), Decimal("3692.4"), "q-b")
                else:
                    t_df, s_df, m_df, pools = trig_sell, setup_sell, macro_sell, pool_sell
                    q = Quote("XAUUSDc", q_ms, Decimal("3687.6"), Decimal("3687.8"), "q-s")
                with patch("app.liquidity_context.get_external_liquidity_pools", return_value=pools), patch(
                    "app.liquidity_context.check_htf_wall_room_gate", return_value=None
                ):
                    r._evaluate_closed_bar(q, t_df, s_df, m_df, last_ts, allow_open=True)
                return r

            r_ok_buy = _run("buy", {"4h": h4_up}, "4h")
            r_ok_buy.service.open_position_with_risk.assert_called_once()
            self.assertEqual(r_ok_buy.service.open_position_with_risk.call_args.args[1], "buy")
            self.assertIn("4h", r_ok_buy.required_timeframes())

            r_blk_buy = _run("buy", {"4h": h4_dn}, "4h")
            r_blk_buy.service.open_position_with_risk.assert_not_called()
            self.assertIn("Khiên HTF 4h", r_blk_buy._latest_status)
            self.assertIn("SELL", r_blk_buy._latest_status)

            r_missing = _run("buy", {}, "4h")
            r_missing.service.open_position_with_risk.assert_not_called()
            self.assertIn("Chờ đủ dữ liệu 4h", r_missing._latest_status)

            r_short = _run("buy", {"4h": h4_up.tail(11).reset_index(drop=True)}, "4h")
            r_short.service.open_position_with_risk.assert_not_called()
            self.assertIn("Chờ đủ dữ liệu 4h", r_short._latest_status)

            r_none = _run("buy", {"4h": h4_dn}, None)
            r_none.service.open_position_with_risk.assert_called_once()
            self.assertNotIn("4h", r_none.required_timeframes())

            r_ok_sell = _run("sell", {"4h": h4_dn}, "4h")
            r_ok_sell.service.open_position_with_risk.assert_called_once()
            self.assertEqual(r_ok_sell.service.open_position_with_risk.call_args.args[1], "sell")

            r_blk_sell = _run("sell", {"4h": h4_up}, "4h")
            r_blk_sell.service.open_position_with_risk.assert_not_called()
            self.assertIn("Khiên HTF 4h", r_blk_sell._latest_status)
            self.assertIn("BUY", r_blk_sell._latest_status)

            x3_cfg = replace(cfg_map["X3"], db_path=str(tmp_path / "x3.sqlite3"), htf_bias_tf="1d")
            self.assertNotIn("1d", ExperimentalFlowRunner(x3_cfg, market_data, settings).required_timeframes())

            mgr = create_isolated_experimental_flow_manager(
                tmp_path,
                ExperimentalFlowManager,
                market_data, settings, config_path=tmp_path / "xau.json", btc_config_path=tmp_path / "btc.json"
            )
            for fid, runner in mgr.runners.items():
                runner.config.db_path = str(tmp_path / f"m_{fid.lower()}.sqlite3")
            self.assertIn("4h", mgr.required_timeframes("USOILc"))
            self.assertIn("2h", mgr.required_timeframes("XAUUSDc"))
            self.assertEqual(mgr.runners["X2"].config.htf_bias_tf, "2h")
            with self.assertRaises(ValueError):
                mgr.update_flow_config("X2", htf_bias_tf="15min")
            with self.assertRaises(ValueError):
                mgr.update_flow_config("X2", htf_bias_tf="7h")
            self.assertEqual(mgr.runners["X2"].config.htf_bias_tf, "2h")
            snap_clr = mgr.update_flow_config("X2", clear_htf_bias_tf=True)
            self.assertIsNone(snap_clr["htf_bias_tf"])
            self.assertIsNone(mgr.runners["X2"].config.htf_bias_tf)
            snap_set = mgr.update_flow_config("X2", htf_bias_tf="3h")
            self.assertEqual(snap_set["htf_bias_tf"], "3h")
            snap_eq = mgr.update_flow_config("X2", htf_bias_tf="1h")
            self.assertEqual(snap_eq["htf_bias_tf"], "1h")
            with self.assertRaises(ValueError):
                mgr.update_flow_config("X2", macro_tf="4h")
            self.assertEqual(mgr.runners["X2"].config.macro_tf, "1h")
            import json as _json
            saved = _json.loads((tmp_path / "xau.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["X2"]["htf_bias_tf"], "1h")

    def test_simultaneous_live_x1_and_l2_both_fill_alongside_manual_position(self) -> None:
        from app.paper_trading import Quote

        market_data = MagicMock()
        market_data.get_quote_age_seconds.return_value = 1.0
        executor = MagicMock()
        executor.recovery_complete = True
        executor.current_equity.return_value = Decimal("4000")
        executor.live_account_snapshot.return_value = {"ok": True, "balance": 4000.0, "equity": 4000.0, "currency": "USD"}

        def _fake_open(symbol, side, stop, target, origin="auto_smc"):
            return PaperPosition(
                position_id=f"pos-{origin}",
                symbol=symbol,
                side=side,
                volume=Decimal("0.02"),
                entry_price=Decimal("3680.0"),
                stop_loss=stop,
                take_profit=target,
                opened_at_msc=1700000050000,
                margin_used=Decimal("0"),
            )

        executor.open_position_with_risk.side_effect = _fake_open
        settings = Settings(_env_file=None)
        manual_open = PaperPosition(
            position_id="manual-xau-1",
            symbol="XAUUSDc",
            side="sell",
            volume=Decimal("0.05"),
            entry_price=Decimal("3690.0"),
            stop_loss=Decimal("3700.0"),
            take_profit=Decimal("3660.0"),
            opened_at_msc=1700000000000,
            margin_used=Decimal("0"),
        )
        self.store.upsert_live_position(manual_open, origin="manual")

        eng = SMCAutoEngine(self.store, market_data, settings, executor, symbol="XAUUSDc")
        eng._initialized = True
        eng._history_ready = True
        eng._enabled = True
        eng._l2_enabled = True
        eng._l1_live_mode = True
        eng._l2_live_mode = True
        eng._baseline_equity = Decimal("4000")

        eng._ready_to_open = ("buy", Decimal("3668.0"), Decimal("3698.0"))
        eng._ready_ctx = {"symbol": "XAUUSDc", "flow": "X1", "side": "buy"}
        eng._l2_live_ready_to_open = ("buy", Decimal("3665.0"), Decimal("3702.0"))
        eng._l2_live_ready_ctx = {"symbol": "XAUUSDc", "flow": "X5", "side": "buy"}

        q = Quote("XAUUSDc", 1700000050000, Decimal("3679.8"), Decimal("3680.0"), "c")
        eng._last_quote = q
        with patch("app.smc_auto.liquidity_context.check_news_blackout", return_value=None):
            eng._try_entry(q)

        self.assertEqual(executor.open_position_with_risk.call_count, 2)
        called_origins = {call.kwargs.get("origin") for call in executor.open_position_with_risk.call_args_list}
        self.assertEqual(called_origins, {"auto_x1", "auto_x5"})

    def test_experimental_flow_quote_freshness_immediate_tick_retry_and_late_bar_lock(self) -> None:
        import pandas as pd
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, ExperimentalFlowRunner
        from app.paper_api import TradingUnavailableError
        from app.paper_trading import Quote
        from app.smc_strategy import SMCZone

        b5_cfg = next(c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id == "B5")
        from dataclasses import replace as _dc_replace
        cfg = _dc_replace(
            b5_cfg,
            db_path=str(Path(self.temp_dir.name) / "b5_retry_test.sqlite3"),
            live_mode=False,
            enabled=True,
        )
        market_data = MagicMock()
        market_data.connected = True
        settings = Settings(_env_file=None)
        runner = ExperimentalFlowRunner(cfg, market_data, settings)

        t15 = pd.DataFrame({
            "datetime": pd.date_range("2026-12-13 00:00:00", periods=32, freq="15min", tz="UTC"),
            "open": [48600.0] * 32,
            "high": [48680.0] * 32,
            "low": [48520.0] * 32,
            "close": [48590.0] * 32,
            "volume": [10.0] * 32,
        })
        h2 = pd.DataFrame({
            "datetime": pd.date_range("2026-12-11 00:00:00", periods=30, freq="2h", tz="UTC"),
            "open": [48600.0] * 30,
            "high": [48800.0] * 30,
            "low": [48400.0] * 30,
            "close": [48590.0] * 30,
            "volume": [50.0] * 30,
        })
        h4 = pd.DataFrame({
            "datetime": pd.date_range("2026-12-08 00:00:00", periods=30, freq="4h", tz="UTC"),
            "open": [48600.0] * 30,
            "high": [49000.0] * 30,
            "low": [48200.0] * 30,
            "close": [48590.0] * 30,
            "volume": [100.0] * 30,
        })
        frames_prev = {"15min": t15.iloc[:-1].reset_index(drop=True), "1h": h2, "2h": h2, "4h": h4}
        runner.warm_up("BTCUSDc", frames_prev)

        frames_now = {"15min": t15, "1h": h2, "2h": h2, "4h": h4}
        bar_close_ts = pd.Timestamp(t15.iloc[-1]["datetime"]) + pd.Timedelta(minutes=15)
        bar_close_msc = int(bar_close_ts.timestamp() * 1000)

        fake_zone = SMCZone(
            lower=48630.0,
            upper=48670.0,
            side="sell",
            kind="sfp_sweep",
            formed_at=t15.iloc[-1]["datetime"],
        )

        def _fake_eval(quote, trig_df, setup_df, macro_df, latest_ts, *, allow_open=True):
            runner._last_error = None
            if not allow_open or quote is None:
                runner._latest_status = "⚡ Tín hiệu trên nến cũ — chờ nến mới"
                return
            runner._execute_entry(
                side="sell",
                zone=fake_zone,
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                use_live=False,
                origin_tag="auto_b5",
                adjust_tp_barriers=False,
            )

        open_mock = MagicMock()
        filled_pos = PaperPosition(
            position_id="pos-b7-fresh",
            symbol="BTCUSDc",
            side="sell",
            volume=Decimal("10.0"),
            entry_price=Decimal("48595.0"),
            stop_loss=Decimal("49015.0"),
            take_profit=Decimal("47895.0"),
            opened_at_msc=bar_close_msc + 3000,
            margin_used=Decimal("10"),
        )
        open_mock.side_effect = [
            TradingUnavailableError("Báo giá BTCUSDc đã cũ; không thể giao dịch."),
            filled_pos,
        ]
        runner.service.open_position_with_risk = open_mock

        with patch.object(runner, "_evaluate_closed_bar", side_effect=_fake_eval):
            market_data.get_quote_age_seconds.return_value = 18.3
            q1 = Quote("BTCUSDc", bar_close_msc + 1000, Decimal("48591.21"), Decimal("48597.61"), "q1")
            runner.on_quote(q1, frames_now)
            self.assertEqual(open_mock.call_count, 1)
            self.assertTrue(runner.has_pending_quote_retry())

            market_data.get_quote_age_seconds.return_value = 16.5
            q2 = Quote("BTCUSDc", bar_close_msc + 2000, Decimal("48592.00"), Decimal("48598.40"), "q2")
            runner.process_tick(q2)
            self.assertEqual(open_mock.call_count, 1)
            self.assertTrue(runner.has_pending_quote_retry())

            market_data.get_quote_age_seconds.return_value = 0.4
            q3 = Quote("BTCUSDc", bar_close_msc + 3000, Decimal("48595.00"), Decimal("48601.40"), "q3")
            runner.process_tick(q3)
            self.assertEqual(open_mock.call_count, 2)
            self.assertFalse(runner.has_pending_quote_retry())

        runner2 = ExperimentalFlowRunner(
            _dc_replace(cfg, db_path=str(Path(self.temp_dir.name) / "b7_late_test.sqlite3")),
            market_data,
            settings,
        )
        runner2.warm_up("BTCUSDc", frames_prev)
        runner2.service.open_position_with_risk = MagicMock(return_value=filled_pos)

        def _fake_eval2(quote, trig_df, setup_df, macro_df, latest_ts, *, allow_open=True):
            runner2._last_error = None
            if not allow_open or quote is None:
                runner2._latest_status = "⚡ Tín hiệu trên nến cũ — chờ nến mới"
                return
            runner2._execute_entry(
                side="sell",
                zone=fake_zone,
                quote=quote,
                trig_df=trig_df,
                setup_df=setup_df,
                use_live=False,
                origin_tag="auto_b5",
                adjust_tp_barriers=False,
            )

        with patch.object(runner2, "_evaluate_closed_bar", side_effect=_fake_eval2):
            market_data.get_quote_age_seconds.return_value = 0.5
            q_late = Quote("BTCUSDc", bar_close_msc + 181_000, Decimal("48605.71"), Decimal("48612.11"), "qlate")
            runner2.on_quote(q_late, frames_now)
            runner2.service.open_position_with_risk.assert_not_called()
            self.assertFalse(runner2.has_pending_quote_retry())

    def test_btc_b2_climax_body_cap_and_b4_macro_overshoot_symmetry(self) -> None:
        from dataclasses import replace as _dc_replace
        import json
        import pandas as pd
        from app.experimental_flows import DEFAULT_BTC_FLOWS, FLOWS_SEED_CONFIG_PATH, ExperimentalFlowRunner
        from app.indicators import atr
        from app.market_data import Quote

        btc_map = {c.flow_id: c for c in DEFAULT_BTC_FLOWS}
        self.assertAlmostEqual(btc_map["B2"].max_mss_body_atr, 1.60, places=2)
        self.assertAlmostEqual(float(btc_map["B4"].max_macro_e21_overshoot_atr or 0.0), 0.55, places=2)

        seed_json = json.loads(FLOWS_SEED_CONFIG_PATH.read_text(encoding="utf-8"))
        self.assertAlmostEqual(float(seed_json["B2"]["max_mss_body_atr"]), 1.60, places=2)
        self.assertAlmostEqual(float(seed_json["B4"]["max_macro_e21_overshoot_atr"]), 0.55, places=2)

        settings = Settings(_env_file=None)
        market_data = MagicMock()
        market_data.get_quote_age_seconds.return_value = 0.2

        for side in ("buy", "sell"):
            b2_cfg = _dc_replace(
                btc_map["B2"],
                live_mode=False,
                db_path=str(Path(self.temp_dir.name) / f"b2_{side}.sqlite3"),
            )
            r_b2 = ExperimentalFlowRunner(b2_cfg, market_data, settings)
            r_b2._setup_bias = side
            idx_15 = pd.date_range("2026-12-10 01:00", periods=60, freq="15min", tz="UTC")
            slope = 18.0 if side == "buy" else -18.0
            base_px = 50000.0 + slope * pd.Series(range(60), dtype=float).to_numpy()
            df_15 = pd.DataFrame({
                "datetime": idx_15,
                "open": base_px - (10.0 if side == "buy" else -10.0),
                "high": base_px + 60.0,
                "low": base_px - 60.0,
                "close": base_px + (10.0 if side == "buy" else -10.0),
                "volume": 100.0,
            })
            e21_last = float(df_15["close"].ewm(span=21, adjust=False).mean().iloc[-2])
            atr_ref = float(atr(df_15.iloc[:-1], period=14).iloc[-1])

            df_ok = df_15.copy()
            if side == "buy":
                o_ok = e21_last + 2.0
                c_ok = o_ok + 1.45 * atr_ref
                df_ok.loc[59, ["open", "low", "high", "close"]] = [o_ok, e21_last - 5.0, c_ok + 5.0, c_ok]
            else:
                o_ok = e21_last - 2.0
                c_ok = o_ok - 1.45 * atr_ref
                df_ok.loc[59, ["open", "high", "low", "close"]] = [o_ok, e21_last + 5.0, c_ok - 5.0, c_ok]

            q = Quote("BTCUSDc", int(idx_15[-1].timestamp() * 1000), Decimal("50000"), Decimal("50006"), "qb2")
            with patch.object(r_b2, "_execute_entry") as exec_ok:
                r_b2._evaluate_ema_pullback(
                    quote=q,
                    trig_df=df_ok,
                    setup_df=df_ok,
                    macro_bias=side,
                    latest_ts=idx_15[-1],
                    allow_open=True,
                    use_live=False,
                    origin_tag="auto_b2",
                )
                self.assertEqual(exec_ok.call_count, 1)

            df_climax = df_15.copy()
            if side == "buy":
                o_bad = e21_last + 2.0
                c_bad = o_bad + 1.72 * atr_ref
                df_climax.loc[59, ["open", "low", "high", "close"]] = [o_bad, e21_last - 5.0, c_bad + 5.0, c_bad]
            else:
                o_bad = e21_last - 2.0
                c_bad = o_bad - 1.72 * atr_ref
                df_climax.loc[59, ["open", "high", "low", "close"]] = [o_bad, e21_last + 5.0, c_bad - 5.0, c_bad]

            with patch.object(r_b2, "_execute_entry") as exec_bad:
                r_b2._evaluate_ema_pullback(
                    quote=q,
                    trig_df=df_climax,
                    setup_df=df_climax,
                    macro_bias=side,
                    latest_ts=idx_15[-1],
                    allow_open=True,
                    use_live=False,
                    origin_tag="auto_b2",
                )
                exec_bad.assert_not_called()

        for side in ("buy", "sell"):
            macro_opp = "sell" if side == "buy" else "buy"
            b4_cfg = _dc_replace(
                btc_map["B4"],
                live_mode=False,
                db_path=str(Path(self.temp_dir.name) / f"b4_{side}.sqlite3"),
            )
            r_b4 = ExperimentalFlowRunner(b4_cfg, market_data, settings)
            r_b4._setup_bias = side

            idx_m = pd.date_range("2026-12-01", periods=35, freq="4h", tz="UTC")
            df_m = pd.DataFrame({
                "datetime": idx_m,
                "open": 50000.0,
                "high": 50250.0,
                "low": 49750.0,
                "close": 50000.0,
                "volume": 100.0,
            })
            m_atr = float(atr(df_m, period=14).iloc[-1])

            idx_s = pd.date_range("2026-12-05", periods=35, freq="1h", tz="UTC")
            s_base = 50000.0 + (20.0 if side == "buy" else -20.0)
            df_s = pd.DataFrame({
                "datetime": idx_s,
                "open": 50000.0,
                "high": 50000.0 + (100.0 if side == "buy" else 1.5 * m_atr),
                "low": 50000.0 - (1.5 * m_atr if side == "buy" else 100.0),
                "close": s_base,
                "volume": 100.0,
            })
            df_s.loc[34, "close"] = 50150.0 if side == "buy" else 49850.0

            idx_t = pd.date_range("2026-12-10 01:00", periods=30, freq="15min", tz="UTC")
            q4 = Quote("BTCUSDc", int(idx_t[-1].timestamp() * 1000), Decimal("50000"), Decimal("50006"), "qb4")

            df_t_ok = pd.DataFrame({
                "datetime": idx_t,
                "open": 50050.0 if side == "buy" else 49950.0,
                "high": 50120.0 if side == "buy" else 50020.0,
                "low": 49980.0 if side == "buy" else 49880.0,
                "close": 50080.0 if side == "buy" else 49920.0,
                "volume": 100.0,
            })
            if side == "buy":
                df_t_ok.loc[29, ["open", "low", "high", "close"]] = [50080.0, 50070.0, 50210.0, 50200.0]
            else:
                df_t_ok.loc[29, ["open", "high", "low", "close"]] = [49920.0, 49930.0, 49790.0, 49800.0]

            with patch.object(r_b4, "_execute_entry") as exec4_ok:
                r_b4._evaluate_v_reversal_breakout(
                    quote=q4,
                    trig_df=df_t_ok,
                    setup_df=df_s,
                    macro_df=df_m,
                    macro_bias=macro_opp,
                    latest_ts=idx_t[-1],
                    allow_open=True,
                    use_live=False,
                    origin_tag="auto_b4",
                )
                self.assertEqual(exec4_ok.call_count, 1)

            df_t_ov = df_t_ok.copy()
            if side == "buy":
                far_px = 50000.0 + 0.70 * m_atr
                df_t_ov.loc[10:28, ["open", "low", "high", "close"]] = [far_px - 60.0, far_px - 80.0, far_px - 10.0, far_px - 20.0]
                df_t_ov.loc[29, ["open", "low", "high", "close"]] = [far_px - 20.0, far_px - 25.0, far_px + 70.0, far_px + 60.0]
            else:
                far_px = 50000.0 - 0.70 * m_atr
                df_t_ov.loc[10:28, ["open", "low", "high", "close"]] = [far_px + 60.0, far_px + 10.0, far_px + 80.0, far_px + 20.0]
                df_t_ov.loc[29, ["open", "high", "low", "close"]] = [far_px + 20.0, far_px + 25.0, far_px - 70.0, far_px - 60.0]

            with patch.object(r_b4, "_execute_entry") as exec4_bad:
                r_b4._evaluate_v_reversal_breakout(
                    quote=q4,
                    trig_df=df_t_ov,
                    setup_df=df_s,
                    macro_df=df_m,
                    macro_bias=macro_opp,
                    latest_ts=idx_t[-1],
                    allow_open=True,
                    use_live=False,
                    origin_tag="auto_b4",
                )
                exec4_bad.assert_not_called()
                self.assertIn("bỏ qua đuổi cuối sóng V", r_b4._latest_status)

    def test_l1_l2_strict_macro_bias_no_ema_cross_tf_or_sticky_fallback_and_fail_closed(self) -> None:
        import pandas as pd
        from app.paper_trading import Quote
        from app.smc_auto import _PendingSetup
        from app.smc_strategy import SMCZone, determine_structure_bias

        def _candle_row(ts_val: pd.Timestamp, o: float, c: float) -> dict[str, object]:
            h = (c + 2.0) if c >= o else (o + 0.5)
            l = (c - 2.0) if c <= o else (o - 0.5)
            return {"datetime": ts_val, "open": o, "high": h, "low": l, "close": c, "volume": 100.0}

        def _build_trend_frame(end_iso: str, freq: str, direction: str, n_bars: int = 48) -> pd.DataFrame:
            ts = pd.date_range(end=end_iso, periods=n_bars, freq=freq, tz="UTC")
            zigzag = [0.0, 12.0, 24.0, 14.0, 4.0, 10.0]
            rows = []
            base = 3500.0 if direction == "buy" else 4100.0
            prev_c = base
            for idx in range(n_bars):
                cyc = idx // 6
                off = zigzag[idx % 6]
                c = (base + cyc * 12.0 + off) if direction == "buy" else (base - (cyc * 12.0 + off))
                o = c if idx == 0 else prev_c
                rows.append(_candle_row(ts[idx], o, c))
                prev_c = c
            return pd.DataFrame(rows)

        def _append_contracting_triangle(df: pd.DataFrame, freq: str, direction: str) -> pd.DataFrame:
            last_ts = pd.Timestamp(df["datetime"].iloc[-1])
            step = pd.Timedelta(freq)
            c0 = float(df["close"].iloc[-1])
            seq = [-10.0, -20.0, -12.0, -2.0, +8.0, +1.0, -6.0, -13.0, -7.0, +2.0, -2.0, -5.0, -3.0, -2.0]
            extra = []
            prev_c = c0
            for k, val in enumerate(seq):
                dlt = -val if direction == "sell" else val
                c = c0 + dlt
                extra.append(_candle_row(last_ts + step * (k + 1), prev_c, c))
                prev_c = c
            return pd.concat([df, pd.DataFrame(extra)], ignore_index=True)

        settings = Settings(_env_file=None)
        market_data = MagicMock()
        market_data.connected = False

        for side in ("sell", "buy"):
            base_4h = _build_trend_frame("2026-12-13 00:00:00Z", "4h", side, n_bars=40)
            tri_4h = _append_contracting_triangle(base_4h, "4h", side)
            self.assertIsNone(determine_structure_bias(tri_4h, left=2))
            e20 = float(tri_4h["close"].ewm(span=20).mean().iloc[-1])
            e50 = float(tri_4h["close"].ewm(span=50).mean().iloc[-1])
            lc = float(tri_4h["close"].iloc[-1])
            if side == "sell":
                self.assertTrue(lc < e50 and e20 < e50)
            else:
                self.assertTrue(lc > e50 and e20 > e50)

            end_bar_iso = str((pd.Timestamp(tri_4h["datetime"].iloc[-1]) + pd.Timedelta(hours=3)).isoformat())
            trend_1h = _build_trend_frame(end_bar_iso, "1h", side, n_bars=60)
            trend_1d = _build_trend_frame("2026-12-14 00:00:00Z", "1D", side, n_bars=40)
            trend_15m = _build_trend_frame(end_bar_iso, "15min", side, n_bars=80)
            trend_5m = _build_trend_frame(end_bar_iso, "5min", side, n_bars=120)
            self.assertEqual(determine_structure_bias(trend_1h, left=2), side)
            self.assertEqual(determine_structure_bias(trend_1d, left=2), side)

            eng = SMCAutoEngine(self.store, market_data, settings, MagicMock(), symbol="XAUUSDc")
            eng.set_custom_timeframes(trigger_tf="5min", setup_tf="1h", macro_tf="4h", swing_left=2)
            eng.set_l2_config(l2_trigger_tf="15min", l2_setup_tf="1h", l2_macro_tf="4h", l2_swing_left=2)
            eng._frames = {
                "5min": trend_5m,
                "15min": trend_15m,
                "1h": trend_1h,
                "4h": tri_4h,
                "1d": trend_1d,
            }
            self.assertIsNone(eng._determine_macro_bias(tri_4h, "4h", swing_left=2))
            self.assertIsNone(eng._determine_local_bias(tri_4h, swing_left=2))

            dummy_zone = SMCZone(lower=3700.0, upper=3710.0, side=side, kind="order_block", formed_at=pd.Timestamp("2026-12-05T00:00:00Z"))
            eng._bias = side
            eng._l2_bias = side
            eng._setup = _PendingSetup(zone=dummy_zone, stage="retest", retest_at=pd.Timestamp("2026-12-06T00:00:00Z"))
            eng._setup_stack = [eng._setup]

            now_msc = int((pd.Timestamp(tri_4h["datetime"].iloc[-1]) + pd.Timedelta(hours=5)).timestamp() * 1000)
            eng._warm_up_closed_frames(now_msc)
            self.assertIsNone(eng._bias)
            self.assertIsNone(eng._l2_bias)
            self.assertIsNone(eng._setup)
            self.assertEqual(len(eng._setup_stack), 0)

            eng._bias = side
            eng._l2_bias = side
            eng._setup = _PendingSetup(zone=dummy_zone, stage="retest", retest_at=pd.Timestamp("2026-12-06T00:00:00Z"))
            eng._setup_stack = [eng._setup]
            eng._last_closed_at["4h"] = pd.Timestamp(tri_4h["datetime"].iloc[-2])
            q = Quote("XAUUSDc", now_msc, Decimal("3705.00"), Decimal("3705.20"), "c")
            eng._process_closed_frames(q)
            self.assertIsNone(eng._bias)
            self.assertIsNone(eng._l2_bias)
            self.assertIsNone(eng._setup)
            self.assertEqual(len(eng._setup_stack), 0)

        eng_empty_4h = SMCAutoEngine(self.store, market_data, settings, MagicMock(), symbol="XAUUSDc")
        eng_empty_4h.set_custom_timeframes(trigger_tf="5min", setup_tf="1h", macro_tf="4h", swing_left=2)
        eng_empty_4h._frames = {
            "5min": _build_trend_frame("2026-12-11 00:00:00Z", "5min", "buy", n_bars=80),
            "1h": _build_trend_frame("2026-12-01 00:00:00Z", "1h", "buy", n_bars=60),
            "4h": pd.DataFrame(),
        }
        with self.assertRaises(RuntimeError) as ctx_err:
            eng_empty_4h._verify_warmup_history()
        self.assertIn("4h requires", str(ctx_err.exception))

    def test_manager_per_symbol_maps_do_not_leak_fallback_and_status_day_pnl_matches_baseline_source(self) -> None:
        settings = Settings(_env_file=None)
        market_data = MagicMock()
        market_data.connected = True
        market_data.get_quote_age_seconds.return_value = 1.0

        live_exec = MagicMock()
        live_exec.selected_symbol = "BTCUSDc"
        live_exec.live_account_snapshot.return_value = {
            "ok": True,
            "error": None,
            "balance": 4460.58,
            "equity": 4462.30,
            "currency": "USC",
        }
        live_exec.current_equity.return_value = Decimal("4462.30")

        xau_l1_exec = MagicMock()
        xau_l1_exec.current_equity.return_value = Decimal("4000.00")
        xau_l1_store = PaperStore(Path(self.temp_dir.name) / "xau_l1_iso.sqlite3")
        xau_l1_store.initialize(initial_balance=Decimal("4000.00"), leverage=500)

        xau_l2_exec = MagicMock()
        xau_l2_exec.current_equity.return_value = Decimal("4000.00")
        xau_l2_store = PaperStore(Path(self.temp_dir.name) / "xau_l2_iso.sqlite3")
        xau_l2_store.initialize(initial_balance=Decimal("4000.00"), leverage=500)

        eur_l2_exec = MagicMock()
        eur_l2_exec.current_equity.return_value = Decimal("3933.41")
        eur_l2_store = PaperStore(Path(self.temp_dir.name) / "eur_l2_iso.sqlite3")
        eur_l2_store.initialize(initial_balance=Decimal("4000.00"), leverage=500)

        mgr = SMCAutoManager(
            self.store,
            market_data,
            settings,
            live_exec,
            active_symbols=["XAUUSDc", "BTCUSDc", "EURUSDc"],
            l1_executor=xau_l1_exec,
            l1_store=xau_l1_store,
            l1_executors_by_symbol={"xauusdc": xau_l1_exec},
            l1_stores_by_symbol={"xauusdc": xau_l1_store},
            l2_executor=xau_l2_exec,
            l2_store=xau_l2_store,
            l2_executors_by_symbol={"xauusdc": xau_l2_exec, "eurusdc": eur_l2_exec},
            l2_stores_by_symbol={"xauusdc": xau_l2_store, "eurusdc": eur_l2_store},
        )

        eur_eng = mgr.get_engine("EURUSDc")
        btc_eng = mgr.get_engine("BTCUSDc")
        xau_eng = mgr.get_engine("XAUUSDc")
        assert eur_eng is not None and btc_eng is not None and xau_eng is not None

        self.assertIsNone(eur_eng._l1_executor)
        self.assertIsNone(eur_eng._l1_store)
        self.assertIs(eur_eng._l2_executor, eur_l2_exec)
        self.assertIsNone(btc_eng._l2_executor)
        self.assertIsNone(btc_eng._l2_store)

        eur_eng._l2_enabled = True
        eur_eng._l2_live_mode = True
        eur_eng._baseline_equity = Decimal("4460.58")
        self.assertEqual(eur_eng.status().day_pnl, Decimal("1.72"))

        eur_eng._l2_live_mode = False
        eur_eng._baseline_equity = Decimal("3933.41")
        self.assertEqual(eur_eng.status().day_pnl, Decimal("0.00"))

        xau_eng._enabled = True
        xau_eng._l1_live_mode = False
        xau_eng._l2_enabled = True
        xau_eng._l2_live_mode = True
        xau_eng._baseline_equity = Decimal("4460.58")
        self.assertEqual(xau_eng.status().day_pnl, Decimal("1.72"))

    def test_xau_x1_defaults_lock_max_chase_and_align_setup(self) -> None:
        import pandas as pd
        from app.configs import get_symbol_profile
        from app.paper_trading import Quote
        from app.smc_auto import _PendingSetup
        from app.smc_strategy import SFPSweepResult, SMCZone

        prof = get_symbol_profile("XAUUSDc")
        self.assertIsNotNone(prof)
        assert prof is not None
        self.assertAlmostEqual(float(prof.l1_default_max_chase_atr), 2.0)
        self.assertTrue(prof.l1_align_setup)

        settings = Settings(_env_file=None)
        market_data = MagicMock()
        market_data.connected = True
        eng = SMCAutoEngine(self.store, market_data, settings, MagicMock(), symbol="XAUUSDc")
        self.assertAlmostEqual(float(eng._max_chase_atr), 2.0)
        self.assertTrue(eng._requires_l1_setup_alignment())

        times = [pd.Timestamp("2026-12-01 08:00:00+00:00") + pd.Timedelta(minutes=5 * i) for i in range(20)]
        frame = pd.DataFrame({
            "datetime": times,
            "open": [3650.0] * 20,
            "high": [3655.0] * 20,
            "low": [3645.0] * 20,
            "close": [3649.0] * 20,
            "volume": [10.0] * 20,
        })
        empty_l2 = SFPSweepResult(False, "sell", None, 0.0, 0.0, 0.0, 10.0)
        for macro_side, opp_side, bar_vals in (
            ("sell", "buy", [3653.0, 3654.0, 3643.5, 3644.0]),
            ("buy", "sell", [3647.0, 3656.5, 3646.0, 3656.0]),
        ):
            f_case = frame.copy()
            f_case.loc[19, ["open", "high", "low", "close"]] = bar_vals
            eng._bias = macro_side
            eng._ready_to_open = None
            eng._setup = _PendingSetup(
                zone=SMCZone(lower=3648.0, upper=3656.0, side=macro_side, kind="order_block", formed_at=times[3]),
                stage="retest",
                retest_at=times[6],
            )
            eng._setup_stack = [eng._setup]
            q = Quote("XAUUSDc", 1700000500000, Decimal(str(bar_vals[3] - 0.2)), Decimal(str(bar_vals[3])), "c")
            with patch("app.smc_auto.has_mss_displacement", return_value=True), \
                 patch("app.smc_auto.determine_structure_bias", return_value=opp_side), \
                 patch("app.smc_auto.find_standalone_sfp_sweep", return_value=empty_l2), \
                 patch("app.smc_auto.check_smart_antitrap_shield", return_value=(None, None)), \
                 patch("app.smc_auto.tuning_journal.append_event"):
                eng._try_mss_entry(q, f_case, f_case, f_case)
            self.assertIsNone(eng._ready_to_open)

    def test_b10_range_mean_reversion_signal_symmetry_and_guards(self) -> None:
        import math
        import numpy as np
        import pandas as pd
        from app.experimental_flows import evaluate_range_mean_reversion_signal

        def _make_df(closes: list[float], spread: float = 80.0, freq: str = "15min") -> pd.DataFrame:
            idx = pd.date_range("2026-12-01 00:00", periods=len(closes), freq=freq, tz="UTC")
            c = np.array(closes, dtype=float)
            o = np.roll(c, 1)
            o[0] = c[0]
            return pd.DataFrame({
                "datetime": idx,
                "open": o,
                "high": np.maximum(o, c) + spread * 0.5,
                "low": np.minimum(o, c) - spread * 0.5,
                "close": c,
            })

        osc = [46000.0 + 300.0 * math.sin(i * 0.8) for i in range(40)]
        osc_setup = [46000.0 + 450.0 * math.sin(i * 0.8) for i in range(40)]
        macro_range = _make_df(osc, spread=200.0, freq="4h")
        setup_range = _make_df(osc_setup, spread=120.0, freq="1h")
        trig_sell = _make_df(osc[:-2] + [46950.0, 46480.0], spread=60.0, freq="15min")
        trig_sell.loc[trig_sell.index[-2], ["open", "high", "low", "close"]] = [46700.0, 47200.0, 46680.0, 46950.0]
        trig_sell.loc[trig_sell.index[-1], ["open", "high", "low", "close"]] = [46900.0, 46920.0, 46450.0, 46480.0]

        d1_down = _make_df([52000.0 - 200.0 * i for i in range(35)], spread=400.0, freq="1D")
        side_s, z_s, msg_s = evaluate_range_mean_reversion_signal(
            trig_df=trig_sell, setup_df=setup_range, macro_df=macro_range, d1_df=d1_down,
        )
        self.assertEqual(side_s, "sell", msg_s)
        self.assertIsNotNone(z_s)

        trig_buy = _make_df(osc[:-2] + [45050.0, 45520.0], spread=60.0, freq="15min")
        trig_buy.loc[trig_buy.index[-2], ["open", "high", "low", "close"]] = [45300.0, 45320.0, 44800.0, 45050.0]
        trig_buy.loc[trig_buy.index[-1], ["open", "high", "low", "close"]] = [45100.0, 45550.0, 45080.0, 45520.0]

        side_blocked, _, reason_d1 = evaluate_range_mean_reversion_signal(
            trig_df=trig_buy, setup_df=setup_range, macro_df=macro_range, d1_df=d1_down,
        )
        self.assertIsNone(side_blocked)
        self.assertIn("Khiên 1D", reason_d1)

        d1_flat = _make_df(osc[:35], spread=400.0, freq="1D")
        side_b, z_b, msg_b = evaluate_range_mean_reversion_signal(
            trig_df=trig_buy, setup_df=setup_range, macro_df=macro_range, d1_df=d1_flat,
        )
        self.assertEqual(side_b, "buy", msg_b)
        self.assertIsNotNone(z_b)

        macro_trend = _make_df([40000.0 + 300.0 * i for i in range(40)], spread=120.0, freq="4h")
        side_adx_blk, _, reason_adx = evaluate_range_mean_reversion_signal(
            trig_df=trig_sell, setup_df=setup_range, macro_df=macro_trend, d1_df=d1_flat,
        )
        self.assertIsNone(side_adx_blk)
        self.assertIn("ADX", reason_adx)

    def test_new_o3_g4_j2_flow_defaults_and_mr_backtest_need_ob_gate_defined(self) -> None:
        import inspect
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS
        import scripts.backtest_live_parity as blp

        by_id = {c.flow_id: c for c in DEFAULT_EXPERIMENTAL_FLOWS}
        self.assertIn("O3", by_id)
        self.assertIn("G4", by_id)
        self.assertIn("J1", by_id)

        self.assertEqual(by_id["O3"].symbol, "USOILc")
        self.assertEqual(by_id["O3"].poi_kind, "breaker_ob")
        self.assertEqual(by_id["O3"].trigger_tf, "5min")
        self.assertEqual(by_id["O3"].setup_tf, "15min")
        self.assertEqual(by_id["O3"].macro_tf, "1h")
        self.assertEqual(by_id["O3"].max_chase_atr, 2.5)
        self.assertEqual(by_id["O3"].session_start_utc, 12)
        self.assertEqual(by_id["O3"].session_end_utc, 20)
        self.assertFalse(by_id["O3"].align_setup_bias)
        self.assertTrue(by_id["O3"].london_ny_only)
        self.assertFalse(by_id["O3"].live_mode)

        self.assertEqual(by_id["G4"].symbol, "GBPUSDc")
        self.assertEqual(by_id["G4"].poi_kind, "breaker_ob")
        self.assertTrue(by_id["G4"].align_setup_bias)
        self.assertTrue(by_id["G4"].london_ny_only)
        self.assertFalse(by_id["G4"].live_mode)

        self.assertEqual(by_id["J1"].symbol, "USDJPYc")
        self.assertEqual(by_id["J1"].poi_kind, "range_mean_reversion")
        self.assertEqual(by_id["J1"].swing_left, 3)
        self.assertFalse(by_id["J1"].london_ny_only)
        self.assertFalse(by_id["J1"].live_mode)

        sig = inspect.signature(blp.backtest_range_mean_reversion_flow)
        self.assertIn("min_opposing_htf_ob_room_r", sig.parameters)
        self.assertIsNone(sig.parameters["min_opposing_htf_ob_room_r"].default)

    def test_o3_ssot_seed_session_boundaries_and_live_backtest_parity(self) -> None:
        from dataclasses import asdict, replace
        import json
        import tempfile
        from unittest.mock import patch
        import pandas as pd
        from app.config import Settings
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, ExperimentalFlowRunner, in_session_window
        from app.paper_trading import Quote
        from app.smc_strategy import SMCZone
        import scripts.backtest_live_parity as blp

        by_id = {c.flow_id: c for c in DEFAULT_EXPERIMENTAL_FLOWS}
        o3_code = by_id["O3"]
        seed_raw = json.loads((Path(__file__).resolve().parent.parent / "configs" / "flows_seed.json").read_text(encoding="utf-8"))
        o3_seed = seed_raw["O3"]
        for key, val in asdict(o3_code).items():
            self.assertIn(key, o3_seed)
            self.assertEqual(o3_seed[key], val, f"O3 seed mismatch on {key}")

        with tempfile.TemporaryDirectory() as td:
            tmp_cfg = replace(o3_code, db_path=str(Path(td) / "o3_test.sqlite3"))
            runner = ExperimentalFlowRunner(tmp_cfg, MagicMock(), Settings(paper_db_path=str(Path(td) / "main.sqlite3")))
            for hr in (0, 6, 11, 20, 21, 23):
                self.assertFalse(runner._in_allowed_session(hr, weekday_utc=2))
                self.assertFalse(
                    blp.in_session_window(
                        hr,
                        london_ny_only=o3_code.london_ny_only,
                        asia_weekend_only=o3_code.asia_weekend_only,
                        weekday_utc=2,
                        session_start_utc=o3_code.session_start_utc,
                        session_end_utc=o3_code.session_end_utc,
                    )
                )
            for hr in (12, 13, 16, 19):
                self.assertTrue(runner._in_allowed_session(hr, weekday_utc=2))
                self.assertTrue(
                    in_session_window(
                        hr,
                        london_ny_only=o3_code.london_ny_only,
                        asia_weekend_only=o3_code.asia_weekend_only,
                        weekday_utc=2,
                        session_start_utc=o3_code.session_start_utc,
                        session_end_utc=o3_code.session_end_utc,
                    )
                )
                self.assertTrue(
                    blp.in_session_window(
                        hr,
                        london_ny_only=o3_code.london_ny_only,
                        asia_weekend_only=o3_code.asia_weekend_only,
                        weekday_utc=2,
                        session_start_utc=o3_code.session_start_utc,
                        session_end_utc=o3_code.session_end_utc,
                    )
                )
            self.assertEqual(runner._allowed_session_text(), "12:00–20:00 UTC (19:00–03:00 VN)")

            for side in ("buy", "sell"):
                base_ts = pd.Timestamp("2026-10-14 08:00:00+00:00")
                trig_rows = []
                for idx in range(40):
                    ts = base_ts + pd.Timedelta(minutes=5 * idx)
                    px = 80.0
                    o_px = px - 0.12 if side == "buy" else px + 0.12
                    c_px = px + 0.12 if side == "buy" else px - 0.12
                    trig_rows.append({"datetime": ts, "open": o_px, "high": px + 0.15, "low": px - 0.15, "close": c_px, "volume": 100})
                trig_df = pd.DataFrame(trig_rows)
                setup_df = pd.DataFrame(
                    [{"datetime": base_ts - pd.Timedelta(minutes=15 * (30 - k)), "open": 80.0, "high": 80.2, "low": 79.8, "close": 80.0, "volume": 200} for k in range(30)]
                )
                macro_df = pd.DataFrame(
                    [{"datetime": base_ts - pd.Timedelta(hours=30 - k), "open": 80.0, "high": 80.4, "low": 79.6, "close": 80.0, "volume": 500} for k in range(30)]
                )
                zone = SMCZone(
                    lower=79.90 if side == "buy" else 80.00,
                    upper=80.00 if side == "buy" else 80.10,
                    side=side,
                    kind="breaker_ob",
                    formed_at=base_ts,
                )
                last_ts = pd.Timestamp(trig_df.iloc[-1]["datetime"])
                bar_close = last_ts + pd.Timedelta(minutes=5)
                q = Quote(symbol="USOILc", bid=Decimal("80.11"), ask=Decimal("80.13"), time_msc=int(bar_close.timestamp() * 1000), cursor=1)

                with (
                    patch("app.experimental_flows.determine_structure_bias", return_value=side),
                    patch("app.experimental_flows.detect_poi_zones_by_kind", return_value=[zone]),
                    patch("app.experimental_flows.has_mss_displacement", return_value=True),
                    patch.object(runner, "_execute_entry", return_value=True) as mock_exec,
                ):
                    runner._evaluate_closed_bar(q, trig_df, setup_df, macro_df, last_ts, allow_open=True)
                    self.assertEqual(mock_exec.call_count, 0)
                    self.assertIn("Chờ phiên", runner._latest_status)

                ny_base_ts = pd.Timestamp("2026-10-14 11:45:00+00:00")
                trig_ny = trig_df.copy()
                trig_ny["datetime"] = [ny_base_ts + pd.Timedelta(minutes=5 * idx) for idx in range(40)]
                last_ny_ts = pd.Timestamp(trig_ny.iloc[-1]["datetime"])
                ny_close = last_ny_ts + pd.Timedelta(minutes=5)
                q_ny = Quote(symbol="USOILc", bid=Decimal("80.11"), ask=Decimal("80.13"), time_msc=int(ny_close.timestamp() * 1000), cursor=2)
                zone_ny = replace(zone, formed_at=ny_base_ts)

                with (
                    patch("app.experimental_flows.determine_structure_bias", return_value=side),
                    patch("app.experimental_flows.detect_poi_zones_by_kind", return_value=[zone_ny]),
                    patch("app.experimental_flows.has_mss_displacement", return_value=True),
                    patch.object(runner, "_execute_entry", return_value=True) as mock_exec_ok,
                ):
                    runner._evaluate_closed_bar(q_ny, trig_ny, setup_df, macro_df, last_ny_ts, allow_open=True)
                    self.assertEqual(mock_exec_ok.call_count, 1)

                trig_chased = trig_ny.copy()
                last_i = len(trig_chased) - 1
                if side == "buy":
                    trig_chased.loc[last_i, ["open", "high", "low", "close"]] = [80.75, 81.05, 80.70, 80.98]
                else:
                    trig_chased.loc[last_i, ["open", "high", "low", "close"]] = [79.25, 79.30, 78.95, 79.02]
                with (
                    patch("app.experimental_flows.determine_structure_bias", return_value=side),
                    patch("app.experimental_flows.detect_poi_zones_by_kind", return_value=[zone_ny]),
                    patch("app.experimental_flows.has_mss_displacement", return_value=True),
                    patch.object(runner, "_execute_entry", return_value=True) as mock_exec_chase,
                ):
                    runner._evaluate_closed_bar(q_ny, trig_chased, setup_df, macro_df, last_ny_ts, allow_open=True)
                    self.assertEqual(mock_exec_chase.call_count, 0)
                    self.assertIn("Chặn đuổi giá", runner._latest_status)


class AuditRegressionTests(unittest.TestCase):
    @staticmethod
    def _make_mgr(tmp_path: Path, symbols: list[str]) -> SMCAutoManager:
        store = PaperStore(tmp_path / "test_audit.sqlite3")
        store.initialize()
        md = MagicMock()
        md.connected = False
        md.get_quote_age_seconds.return_value = 0.1
        settings = Settings(parquet_dir=str(tmp_path / "parquet"))
        executor = MagicMock()
        return SMCAutoManager(store, md, settings, executor, active_symbols=symbols)

    def test_get_engine_unknown_symbol_returns_none(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mgr = self._make_mgr(Path(tmp), ["BTCUSDc", "XAUUSDc"])
            self.assertIsNone(mgr.get_engine("UNKNOWN_SYMBOL"))
            btc_before = mgr.get_engine("BTCUSDc").status().enabled
            xau_before = mgr.get_engine("XAUUSDc").status().enabled
            mgr.set_enabled(False, symbol="UNKNOWN_SYMBOL")
            self.assertEqual(mgr.get_engine("BTCUSDc").status().enabled, btc_before)
            self.assertEqual(mgr.get_engine("XAUUSDc").status().enabled, xau_before)

    def test_process_closed_frames_throttled_when_bias_is_none(self) -> None:
        from app.paper_trading import Quote

        with tempfile.TemporaryDirectory() as tmp:
            mgr = self._make_mgr(Path(tmp), ["BTCUSDc"])
            eng = mgr.get_engine("BTCUSDc")
            self.assertIsNotNone(eng)
            eng.initialize()
            eng._bias = None
            calls = {"n": 0}
            orig = eng._process_closed_frames

            def _counting(quote):
                calls["n"] += 1
                return orig(quote)

            setattr(eng, "_process_closed_frames", _counting)
            base_msc = 1_767_225_600_000
            for k in range(10):
                q = Quote(
                    symbol="BTCUSDc",
                    bid=Decimal("90000"),
                    ask=Decimal("90010"),
                    time_msc=base_msc + k * 100,
                    cursor=k,
                )
                eng.process_tick(q)
            self.assertLessEqual(calls["n"], 2)

    def test_backtest_liq_breakout_checks_opposing_htf_ob_room_and_range_mr_rollover(self) -> None:
        import inspect
        import scripts.backtest_live_parity as blp

        src = inspect.getsource(blp.backtest_liq_breakout_flow)
        self.assertIn("need_ob_gate", src)
        self.assertIn("_is_blocked_by_opposing_htf_ob", src)
        self.assertIn("find_unbroken_order_blocks", inspect.getsource(blp._is_blocked_by_opposing_htf_ob))
        src_mr = inspect.getsource(blp.backtest_range_mean_reversion_flow)
        self.assertIn("_in_rollover(bc)", src_mr)
        self.assertIn("bc <= in_pos_until", src_mr)
        src_poi = inspect.getsource(blp.backtest_experimental_poi_flow)
        self.assertIn("<= bar_open", src_poi)
        src_stop = inspect.getsource(SMCAutoEngine._stop_price)
        self.assertNotIn('"BTC", "ETH"', src_stop)

    def test_experimental_range_mean_reversion_none_quote_safe(self) -> None:
        import pandas as pd
        from app.experimental_flows import ExperimentalFlowConfig, ExperimentalFlowRunner
        from app.smc_strategy import SMCZone

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "paper.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            svc = MagicMock()
            cfg = ExperimentalFlowConfig(
                flow_id="TEST_MR",
                name="Test MR",
                symbol="USDJPYc",
                trigger_tf="15m",
                setup_tf="1h",
                macro_tf="4h",
                poi_kind="range_mean_reversion",
                enabled=True,
                live_mode=False,
            )
            runner = ExperimentalFlowRunner(cfg, store, svc)
            dates = pd.date_range("2026-01-01 08:00", periods=40, freq="15min", tz="UTC")
            df = pd.DataFrame({
                "datetime": dates,
                "open": [150.0] * 40,
                "high": [150.2] * 40,
                "low": [149.8] * 40,
                "close": [150.0] * 40,
            })
            with patch(
                "app.experimental_flows.evaluate_range_mean_reversion_signal",
                return_value=("buy", SMCZone(149.8, 150.0, "buy", "range_mean_reversion", dates[-1]), "OK"),
            ):
                runner._evaluate_range_mean_reversion(
                    quote=None,
                    trig_df=df,
                    setup_df=df,
                    macro_df=df,
                    latest_ts=dates[-1],
                    allow_open=True,
                    use_live=False,
                    origin_tag="auto_test_mr",
                )

    def test_execute_entry_refreshes_quote_before_computing_sl_tp(self) -> None:
        import pandas as pd
        from app.experimental_flows import ExperimentalFlowConfig, ExperimentalFlowRunner
        from app.paper_store import PaperStore
        from app.paper_trading import Quote
        from app.smc_strategy import SMCZone

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "paper.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            svc = MagicMock()
            live_exec = MagicMock()
            cfg = ExperimentalFlowConfig(
                flow_id="B5",
                name="Test B5",
                symbol="BTCUSDc",
                trigger_tf="15min",
                setup_tf="1h",
                macro_tf="4h",
                poi_kind="swing_sweep_div",
                enabled=True,
                live_mode=True,
                sl_min_dist=420.0,
                sl_max_dist=1150.0,
                tp_floor=700.0,
                tp_ceiling=1900.0,
            )
            runner = ExperimentalFlowRunner(cfg, store, svc, live_executor=live_exec)
            dates = pd.date_range("2026-12-21 00:00", periods=30, freq="15min", tz="UTC")
            df = pd.DataFrame({
                "datetime": dates,
                "open": [45900.0] * 30,
                "high": [46000.0] * 30,
                "low": [45700.0] * 30,
                "close": [45830.0] * 30,
            })

            t0_msc = int(pd.Timestamp("2026-12-21T02:45:00+00:00").timestamp() * 1000)
            t1_msc = t0_msc + 1000
            for side, stale_px, fresh_px in (
                ("buy", Quote("BTCUSDc", t0_msc, Decimal("45829.87"), Decimal("45836.27"), "c"), Quote("BTCUSDc", t1_msc, Decimal("45818.89"), Decimal("45825.29"), "c")),
                ("sell", Quote("BTCUSDc", t0_msc, Decimal("45800.00"), Decimal("45806.40"), "c"), Quote("BTCUSDc", t1_msc, Decimal("45812.00"), Decimal("45818.40"), "c")),
            ):
                live_exec.reset_mock()
                live_exec.market_data.get_latest_quote.return_value = fresh_px
                zone = SMCZone(45700.0, 45900.0, side, "sfp_sweep", dates[-1])
                expected_entry = fresh_px.ask if side == "buy" else fresh_px.bid
                with patch("app.experimental_flows.liquidity_context.check_news_blackout", return_value=None):
                    runner._execute_entry(
                        side=side,
                        zone=zone,
                        quote=stale_px,
                        trig_df=df,
                        setup_df=df,
                        use_live=True,
                        origin_tag="auto_b5",
                        adjust_tp_barriers=False,
                    )
                live_exec.open_position_with_risk.assert_called_once()
                _, _, stop_arg, target_arg = live_exec.open_position_with_risk.call_args[0]
                expected_stop, expected_target = runner._compute_sl_tp(side, expected_entry, zone, df)
                self.assertEqual(stop_arg, expected_stop)
                self.assertEqual(target_arg, expected_target)

    def test_e1_sfp_adx_and_htf_non_counter_shield_symmetry_and_backtest_parity(self) -> None:
        from dataclasses import replace
        import pandas as pd
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, ExperimentalFlowRunner
        from app.indicators import adx
        from app.paper_trading import Quote
        from app.smc_strategy import LiquidityPool, SFPSweepResult, SMCSwing
        import scripts.backtest_live_parity as blp

        cfg_map = {c.flow_id: c for c in DEFAULT_EXPERIMENTAL_FLOWS}
        e1_base = cfg_map["E1"]
        self.assertEqual(e1_base.htf_bias_tf, "1d")
        self.assertAlmostEqual(float(e1_base.max_setup_adx), 22.5)

        def _make_trend_df(start_str: str, freq: str, n: int, direction: str, strong: bool = True) -> pd.DataFrame:
            dts = pd.date_range(start_str, periods=n, freq=freq, tz="UTC")
            rows_local = []
            px = 1.1000
            for idx in range(n):
                if direction == "flat":
                    shift = 0.0002 if idx % 2 == 0 else -0.0002
                    o = px + shift
                    c = px + shift
                    hi = px + shift + 0.0006
                    lo = px + shift - 0.0006
                else:
                    sgn = 1.0 if direction == "buy" else -1.0
                    wave = idx % 5
                    if strong:
                        step = sgn * (0.0018 if wave in (0, 1, 2) else -0.0009)
                        span = 0.0003
                    else:
                        step = sgn * (0.0006 if wave in (0, 1, 2) else -0.0005)
                        span = 0.0012
                    o = px
                    c = px + step
                    hi = max(o, c) + span + (0.0004 if (sgn > 0 and wave == 2) or (sgn < 0 and wave == 4) else 0.0)
                    lo = min(o, c) - span - (0.0004 if (sgn > 0 and wave == 4) or (sgn < 0 and wave == 2) else 0.0)
                    px = c
                rows_local.append({"datetime": dts[idx], "open": o, "high": hi, "low": lo, "close": c})
            return pd.DataFrame(rows_local)

        d1_buy = _make_trend_df("2026-06-01 00:00", "1d", 45, "buy", strong=True)
        d1_sell = _make_trend_df("2026-06-01 00:00", "1d", 45, "sell", strong=True)
        d1_flat = _make_trend_df("2026-06-01 00:00", "1d", 45, "flat", strong=False)

        setup_calm_buy = _make_trend_df("2026-07-13 00:00", "1h", 50, "flat", strong=False)
        setup_calm_buy.loc[30, ["low", "close"]] = [1.0994, 1.0998]
        setup_hot_buy = _make_trend_df("2026-07-13 00:00", "1h", 50, "buy", strong=True)
        setup_calm_sell = _make_trend_df("2026-07-13 00:00", "1h", 50, "flat", strong=False)
        setup_calm_sell.loc[30, ["high", "close"]] = [1.1006, 1.1002]
        setup_hot_sell = _make_trend_df("2026-07-13 00:00", "1h", 50, "sell", strong=True)

        self.assertLessEqual(float(adx(setup_calm_buy, 14).iloc[-1]), 22.5)
        self.assertGreater(float(adx(setup_hot_buy, 14).iloc[-1]), 22.5)
        self.assertLessEqual(float(adx(setup_calm_sell, 14).iloc[-1]), 22.5)
        self.assertGreater(float(adx(setup_hot_sell, 14).iloc[-1]), 22.5)

        macro_buy = _make_trend_df("2026-07-06 00:00", "4h", 50, "buy", strong=True)
        macro_sell = _make_trend_df("2026-07-06 00:00", "4h", 50, "sell", strong=True)

        trig_dts = pd.date_range("2026-07-15 00:00", periods=36, freq="30min", tz="UTC")
        trig_buy = _make_trend_df("2026-07-15 00:00", "30min", 36, "flat", strong=False)
        trig_buy.loc[35, ["open", "high", "low", "close"]] = [1.1001, 1.1008, 1.0989, 1.1005]
        trig_sell = _make_trend_df("2026-07-15 00:00", "30min", 36, "flat", strong=False)
        trig_sell.loc[35, ["open", "high", "low", "close"]] = [1.0999, 1.1011, 1.0992, 1.0995]
        last_ts = pd.Timestamp(trig_dts[-1])
        confirm_close = last_ts + pd.Timedelta(minutes=30)
        q_ms = int(confirm_close.timestamp() * 1000)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            market_data = MagicMock()
            market_data.get_latest_quote.return_value = None
            settings = Settings(_env_file=None)
            seq = {"n": 0}

            r_req = ExperimentalFlowRunner(replace(e1_base, db_path=str(tmp_path / "req1.sqlite3")), market_data, settings)
            self.assertIn("1d", r_req.required_timeframes())
            r_noreq = ExperimentalFlowRunner(
                replace(e1_base, db_path=str(tmp_path / "req2.sqlite3"), htf_bias_tf=None), market_data, settings
            )
            self.assertNotIn("1d", r_noreq.required_timeframes())

            def _fake_sfp(side: str) -> SFPSweepResult:
                sw_px = 1.0994 if side == "buy" else 1.1006
                ext_px = 1.0989 if side == "buy" else 1.1011
                kind = "low" if side == "buy" else "high"
                return SFPSweepResult(
                    is_sweep=True,
                    side=side,
                    swept_swing=SMCSwing(index=10, price=sw_px, kind=kind),
                    sweep_price=ext_px,
                    rejection_wick=0.0012,
                    body=0.0004,
                    atr_val=0.0012,
                    target_swing=None,
                    liquidity_pool=LiquidityPool(
                        kind="pdl" if side == "buy" else "pdh",
                        price=sw_px,
                        side=side,
                        tier="major",
                        name="PDL (1.10)" if side == "buy" else "PDH (1.10)",
                        score=3.5,
                    ),
                )

            def _run_live_runner(
                side: str,
                setup_df: pd.DataFrame,
                macro_df: pd.DataFrame,
                d1_frame: pd.DataFrame | None,
                *,
                max_s_adx: float | None = 22.5,
                max_m_adx: float | None = None,
                htf_tf: str | None = "1d",
            ) -> ExperimentalFlowRunner:
                seq["n"] += 1
                cfg = replace(
                    e1_base,
                    db_path=str(tmp_path / f"e1_{seq['n']}.sqlite3"),
                    london_ny_only=False,
                    max_setup_adx=max_s_adx,
                    max_macro_adx=max_m_adx,
                    htf_bias_tf=htf_tf,
                )
                r = ExperimentalFlowRunner(cfg, market_data, settings)
                r.service.open_position_with_risk = MagicMock(
                    return_value=PaperPosition(
                        position_id=f"p-e1-{seq['n']}",
                        symbol="EURUSDc",
                        side=side,
                        volume=Decimal("0.50"),
                        entry_price=Decimal("1.1005"),
                        stop_loss=Decimal("1.0990") if side == "buy" else Decimal("1.1020"),
                        take_profit=Decimal("1.1029") if side == "buy" else Decimal("1.0981"),
                        opened_at_msc=q_ms,
                        margin_used=Decimal("11"),
                    )
                )
                t_df = trig_buy if side == "buy" else trig_sell
                closed_map = {"30min": t_df, "1h": setup_df, "4h": macro_df}
                if d1_frame is not None:
                    closed_map["1d"] = d1_frame
                r._latest_closed_frames = closed_map
                q = Quote("EURUSDc", q_ms, Decimal("1.1004"), Decimal("1.1005"), "q-e1")
                with patch("app.experimental_flows.find_standalone_sfp_sweep", return_value=_fake_sfp(side)), patch(
                    "app.experimental_flows.evaluate_flow_context_gate"
                ) as mock_ctx:
                    mock_ctx.return_value.allowed = True
                    r._evaluate_closed_bar(q, t_df, setup_df, macro_df, last_ts, allow_open=True)
                return r

            r_buy_ok = _run_live_runner("buy", setup_calm_buy, macro_buy, d1_buy)
            self.assertEqual(r_buy_ok.service.open_position_with_risk.call_count, 1, r_buy_ok._latest_status)

            r_sell_ok = _run_live_runner("sell", setup_calm_sell, macro_sell, d1_sell)
            r_sell_ok.service.open_position_with_risk.assert_called_once()

            r_buy_flat_d1 = _run_live_runner("buy", setup_calm_buy, macro_buy, d1_flat)
            r_buy_flat_d1.service.open_position_with_risk.assert_called_once()

            r_sell_flat_d1 = _run_live_runner("sell", setup_calm_sell, macro_sell, d1_flat)
            r_sell_flat_d1.service.open_position_with_risk.assert_called_once()

            r_buy_cnt_d1 = _run_live_runner("buy", setup_calm_buy, macro_buy, d1_sell)
            r_buy_cnt_d1.service.open_position_with_risk.assert_not_called()
            self.assertIn("Khiên HTF 1d", r_buy_cnt_d1._latest_status)

            r_sell_cnt_d1 = _run_live_runner("sell", setup_calm_sell, macro_sell, d1_buy)
            r_sell_cnt_d1.service.open_position_with_risk.assert_not_called()
            self.assertIn("Khiên HTF 1d", r_sell_cnt_d1._latest_status)

            r_buy_hot_adx = _run_live_runner("buy", setup_hot_buy, macro_buy, d1_buy)
            r_buy_hot_adx.service.open_position_with_risk.assert_not_called()
            self.assertIn("Khiên ADX 1h", r_buy_hot_adx._latest_status)

            r_sell_hot_adx = _run_live_runner("sell", setup_hot_sell, macro_sell, d1_sell)
            r_sell_hot_adx.service.open_position_with_risk.assert_not_called()
            self.assertIn("Khiên ADX 1h", r_sell_hot_adx._latest_status)

            r_macro_hot = _run_live_runner("buy", setup_calm_buy, macro_buy, d1_buy, max_m_adx=15.0)
            r_macro_hot.service.open_position_with_risk.assert_not_called()
            self.assertIn("Khiên ADX 4h", r_macro_hot._latest_status)

            r_short_setup = _run_live_runner("buy", setup_calm_buy.tail(20).reset_index(drop=True), macro_buy, d1_buy)
            r_short_setup.service.open_position_with_risk.assert_not_called()
            self.assertIn("Chờ đủ dữ liệu 1h tính ADX", r_short_setup._latest_status)

            r_short_d1 = _run_live_runner("buy", setup_calm_buy, macro_buy, d1_buy.tail(10).reset_index(drop=True))
            r_short_d1.service.open_position_with_risk.assert_not_called()
            self.assertIn("Chờ đủ dữ liệu 1d", r_short_d1._latest_status)

            d1_future_poison = d1_buy.copy()
            fut_rows = _make_trend_df("2026-07-16 00:00", "1d", 15, "sell", strong=True)
            d1_with_unclosed_future = pd.concat([d1_future_poison, fut_rows], ignore_index=True)
            r_causal_ok = _run_live_runner("buy", setup_calm_buy, macro_buy, d1_with_unclosed_future)
            r_causal_ok.service.open_position_with_risk.assert_called_once()

            f1m_dts = pd.date_range("2026-07-14 00:00", periods=2800, freq="1min", tz="UTC")
            f1m = pd.DataFrame(
                {
                    "datetime": f1m_dts,
                    "open": [1.1005] * 2800,
                    "high": [1.1035] * 2800,
                    "low": [1.1002] * 2800,
                    "close": [1.1030] * 2800,
                }
            )
            for d1_case, s_case, expect_cnt in (
                (d1_buy, setup_calm_buy, 1),
                (d1_flat, setup_calm_buy, 1),
                (d1_sell, setup_calm_buy, 0),
                (d1_buy, setup_hot_buy, 0),
            ):
                bt_frames = {
                    "1min": f1m,
                    "15min": trig_buy,
                    "30min": trig_buy,
                    "1h": s_case,
                    "4h": macro_buy,
                    "1d": d1_case,
                }
                stream = blp.SymbolPriceStream("EURUSDc", bt_frames, last_ts - pd.Timedelta(minutes=30), tmp_path)
                with patch("scripts.backtest_live_parity.find_standalone_sfp_sweep", return_value=_fake_sfp("buy")), patch(
                    "scripts.backtest_live_parity._passes_market_context_gate", return_value=True
                ):
                    bt_trs = blp.backtest_sfp_flow(
                        "EURUSDc",
                        "E1",
                        "30min",
                        "1h",
                        "4h",
                        bt_frames,
                        stream,
                        [],
                        confirm_close,
                        swing_left=2,
                        min_pen=0.04,
                        max_pen=1.0,
                        min_wick=1.2,
                        eqh_tol=0.12,
                        buf_mult=0.8,
                        primary_rr=1.6,
                        poi_kind="key_liquidity_sfp",
                        allow_counter_setup=False,
                        min_pool_score=2.5,
                        london_ny_only=False,
                        max_setup_adx=22.5,
                        htf_bias_tf="1d",
                        use_select_target=False,
                        live_cent_mode=False,
                    )
                self.assertEqual(len(bt_trs), expect_cnt)

    def test_xau_x1_to_x10_ssot_seed_profile_and_live_backtest_parity(self) -> None:
        from dataclasses import asdict, replace
        import json
        import tempfile
        from unittest.mock import patch
        import pandas as pd
        from app.config import Settings
        from app.configs import get_symbol_profile
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, ExperimentalFlowRunner, XAU_FLOW_IDS
        from app.paper_trading import Quote
        from app.smc_strategy import EnrichedPOI, SMCZone

        expected_xau_ids = {"X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11"}
        self.assertEqual(set(XAU_FLOW_IDS), expected_xau_ids)

        by_id = {c.flow_id: c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.symbol == "XAUUSDc"}
        self.assertEqual(set(by_id.keys()), expected_xau_ids)

        seed_path = Path(__file__).resolve().parent.parent / "configs" / "flows_seed.json"
        seed_raw = json.loads(seed_path.read_text(encoding="utf-8"))
        for fid in sorted(expected_xau_ids):
            self.assertIn(fid, seed_raw)
            code_dict = asdict(by_id[fid])
            seed_dict = seed_raw[fid]
            self.assertIn( seed_dict["initial_balance"], (40.0, 4000.0), f"{fid} seed initial_balance")
            for key, val in code_dict.items():
                if key in ("live_mode", "initial_balance"):
                    continue
                if val is not None:
                    self.assertIn(key, seed_dict, f"{fid} missing non-null key {key}")
                self.assertEqual(seed_dict.get(key), val, f"{fid} seed mismatch on {key}")

        xau_prof = get_symbol_profile("XAUUSDc")
        self.assertIsNotNone(xau_prof)
        assert xau_prof is not None

        self.assertEqual((by_id["X1"].trigger_tf, by_id["X1"].setup_tf, by_id["X1"].macro_tf), ("5min", "1h", "4h"))
        self.assertEqual((xau_prof.trigger_tf, xau_prof.setup_tf, xau_prof.macro_tf), ("5min", "1h", "4h"))
        self.assertTrue(by_id["X1"].ob_only)
        self.assertTrue(by_id["X1"].align_setup_bias)
        self.assertTrue(by_id["X1"].london_ny_only)
        self.assertEqual(by_id["X1"].max_chase_atr, 2.0)

        self.assertEqual((by_id["X5"].trigger_tf, by_id["X5"].setup_tf, by_id["X5"].macro_tf), ("15min", "1h", "4h"))
        self.assertEqual(by_id["X5"].swing_left, 4)
        self.assertEqual(xau_prof.l2_default_swing_left, 4)
        self.assertEqual(by_id["X5"].buffer_atr_mult, 0.55)
        self.assertEqual(xau_prof.l2_default_buffer_atr_mult, 0.55)
        self.assertEqual(by_id["X5"].min_pool_score, 3.0)
        self.assertTrue(by_id["X5"].exclude_htf_swing)

        self.assertEqual((by_id["X6"].trigger_tf, by_id["X6"].setup_tf, by_id["X6"].macro_tf), ("3min", "9min", "45min"))
        self.assertEqual(45 % 9, 0)
        self.assertEqual(9 % 3, 0)
        self.assertEqual(by_id["X6"].buffer_atr_mult, 1.15)
        self.assertEqual(by_id["X6"].primary_rr, 1.30)

        self.assertEqual((by_id["X7"].trigger_tf, by_id["X7"].setup_tf, by_id["X7"].macro_tf), ("15min", "1h", "4h"))
        self.assertEqual(by_id["X7"].displacement_mult, 0.60)
        self.assertEqual(by_id["X7"].primary_rr, 1.40)
        self.assertTrue(by_id["X7"].align_setup_bias)
        self.assertEqual(by_id["X7"].late_session_start_utc, 15)
        self.assertEqual(by_id["X7"].late_session_max_setup_e21_stretch_atr, 1.5)

        with tempfile.TemporaryDirectory() as td:
            tmp_dir = Path(td)
            settings = Settings(_env_file=None, paper_db_path=str(tmp_dir / "main.sqlite3"))
            x6_runner = ExperimentalFlowRunner(
                replace(by_id["X6"], db_path=str(tmp_dir / "x6.sqlite3")),
                MagicMock(),
                settings,
            )
            self.assertEqual(set(x6_runner.required_timeframes()), {"3min", "9min", "45min"})

            x1_runner = ExperimentalFlowRunner(
                replace(by_id["X1"], db_path=str(tmp_dir / "x1.sqlite3")),
                MagicMock(),
                settings,
            )
            self.assertEqual(set(x1_runner.required_timeframes()), {"5min", "1h", "4h"})

            for side in ("buy", "sell"):
                lon_base = pd.Timestamp("2026-10-14 08:00:00+00:00")
                trig_rows = []
                for idx in range(40):
                    ts = lon_base + pd.Timedelta(minutes=5 * idx)
                    px = 3650.0
                    o_px = px - 2.0 if side == "buy" else px + 2.0
                    c_px = px + 2.0 if side == "buy" else px - 2.0
                    trig_rows.append(
                        {"datetime": ts, "open": o_px, "high": px + 3.0, "low": px - 3.0, "close": c_px, "volume": 100}
                    )
                trig_df = pd.DataFrame(trig_rows)
                setup_df = pd.DataFrame(
                    [
                        {
                            "datetime": lon_base - pd.Timedelta(hours=30 - k),
                            "open": 3650.0,
                            "high": 3656.0,
                            "low": 3644.0,
                            "close": 3650.0,
                            "volume": 200,
                        }
                        for k in range(30)
                    ]
                )
                macro_df = pd.DataFrame(
                    [
                        {
                            "datetime": lon_base - pd.Timedelta(hours=4 * (30 - k)),
                            "open": 3650.0,
                            "high": 3662.0,
                            "low": 3638.0,
                            "close": 3650.0,
                            "volume": 500,
                        }
                        for k in range(30)
                    ]
                )
                ob_zone = SMCZone(
                    lower=3646.0 if side == "buy" else 3650.0,
                    upper=3650.0 if side == "buy" else 3654.0,
                    side=side,
                    kind="order_block",
                    formed_at=lon_base,
                )
                ob_poi = EnrichedPOI(
                    zone=ob_zone,
                    width_atr=0.8,
                    has_imbalance_or_disp=True,
                    has_ob_fvg_overlap=True,
                    dr_pos=0.25 if side == "buy" else 0.75,
                    prior_touches=0,
                    deep_mitigated=False,
                )
                fvg_poi = replace(ob_poi, zone=replace(ob_zone, kind="fvg"))
                last_ts = pd.Timestamp(trig_df.iloc[-1]["datetime"])
                close_ts = last_ts + pd.Timedelta(minutes=5)
                q_lon = Quote(
                    symbol="XAUUSDc",
                    bid=Decimal("3651.90") if side == "buy" else Decimal("3647.90"),
                    ask=Decimal("3652.10") if side == "buy" else Decimal("3648.10"),
                    time_msc=int(close_ts.timestamp() * 1000),
                    cursor=10,
                )

                x1_fvg = ExperimentalFlowRunner(
                    replace(by_id["X1"], db_path=str(tmp_dir / f"x1_fvg_{side}.sqlite3")),
                    MagicMock(),
                    settings,
                )
                with (
                    patch("app.experimental_flows.determine_structure_bias", return_value=side),
                    patch("app.experimental_flows.find_institutional_pois", return_value=[fvg_poi]),
                    patch("app.experimental_flows.has_mss_displacement", return_value=True),
                    patch.object(x1_fvg, "_execute_entry", return_value=True) as mock_exec_fvg,
                ):
                    x1_fvg._evaluate_closed_bar(q_lon, trig_df, setup_df, macro_df, last_ts, allow_open=True)
                    self.assertEqual(mock_exec_fvg.call_count, 0)

                x1_mis = ExperimentalFlowRunner(
                    replace(by_id["X1"], db_path=str(tmp_dir / f"x1_mis_{side}.sqlite3")),
                    MagicMock(),
                    settings,
                )
                opp_side = "sell" if side == "buy" else "buy"
                with (
                    patch("app.experimental_flows.determine_structure_bias", side_effect=[side, opp_side, side]),
                    patch("app.experimental_flows.find_institutional_pois", return_value=[ob_poi]),
                    patch("app.experimental_flows.has_mss_displacement", return_value=True),
                    patch("app.experimental_flows.evaluate_flow_context_gate") as mock_ctx_blk,
                    patch.object(x1_mis, "_execute_entry", return_value=True) as mock_exec_mis,
                ):
                    mock_ctx_blk.return_value.allowed = True
                    x1_mis._evaluate_closed_bar(q_lon, trig_df, setup_df, macro_df, last_ts, allow_open=True)
                    self.assertEqual(mock_exec_mis.call_count, 0)

                x1_ok = ExperimentalFlowRunner(
                    replace(by_id["X1"], db_path=str(tmp_dir / f"x1_ok_{side}.sqlite3")),
                    MagicMock(),
                    settings,
                )
                with (
                    patch("app.experimental_flows.determine_structure_bias", return_value=side),
                    patch("app.experimental_flows.find_institutional_pois", return_value=[ob_poi]),
                    patch("app.experimental_flows.has_mss_displacement", return_value=True),
                    patch("app.experimental_flows.check_smart_antitrap_shield", return_value=(None, None)),
                    patch("app.experimental_flows.evaluate_flow_context_gate") as mock_ctx_ok,
                    patch.object(x1_ok, "_execute_entry", return_value=True) as mock_exec_ok,
                ):
                    mock_ctx_ok.return_value.allowed = True
                    x1_ok._evaluate_closed_bar(q_lon, trig_df, setup_df, macro_df, last_ts, allow_open=True)
                    self.assertEqual(mock_exec_ok.call_count, 1)


if __name__ == "__main__":
    unittest.main()

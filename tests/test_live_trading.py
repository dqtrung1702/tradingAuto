import unittest
from decimal import Decimal
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from app.config import Settings, get_settings
from app.live_trading import LiveMT5TradingService
from app.paper_store import PaperStore
from app.paper_trading import PaperTradingError, Quote, SymbolSpec


class DummyMarketData:
    def __init__(self):
        self.connected = True
        self.connection_error = None
        self.settings = SimpleNamespace(symbol="BTCUSDc")
        self._specs = {
            "btcusdc": SymbolSpec(
                symbol="BTCUSDc",
                digits=2,
                tick_size=Decimal("0.01"),
                volume_min=Decimal("0.01"),
                volume_max=Decimal("100"),
                volume_step=Decimal("0.01"),
                contract_size=Decimal("1"),
                currency_base="BTC",
                currency_profit="USD",
                currency_margin="USD",
                trade_calc_mode=0,
            ),
            "xauusdc": SymbolSpec(
                symbol="XAUUSDc",
                digits=2,
                tick_size=Decimal("0.01"),
                volume_min=Decimal("0.01"),
                volume_max=Decimal("100"),
                volume_step=Decimal("0.01"),
                contract_size=Decimal("100"),
                currency_base="XAU",
                currency_profit="USD",
                currency_margin="USD",
                trade_calc_mode=0,
            ),
        }
        self._quotes = {
            "btcusdc": Quote("BTCUSDc", 1700000000000, Decimal("90000.00"), Decimal("90001.00"), '{"time_msc": 1700000000000}'),
            "xauusdc": Quote("XAUUSDc", 1700000000000, Decimal("2600.00"), Decimal("2600.30"), '{"time_msc": 1700000000000}'),
        }

    def get_symbol_spec(self, symbol: str) -> SymbolSpec:
        return self._specs[symbol.casefold()]

    def get_symbols(self) -> list[SymbolSpec]:
        return list(self._specs.values())

    def get_latest_quote(self, symbol: str) -> Quote | None:
        return self._quotes.get(symbol.casefold())

    def get_quote_age_seconds(self, symbol: str) -> float | None:
        return 1.0

    def _currency_to_usd(self, currency: str, time_msc: int) -> Decimal:
        return Decimal("1.0")


class TestLiveTrading(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "test_paper.sqlite3"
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
        self._reports_dir_patch = patch(
            "app.paper_api.DEFAULT_REPORTS_DIR",
            Path(self.temp_dir.name) / "reports",
        )
        self._reports_dir_patch.start()
        self.addCleanup(self._reports_dir_patch.stop)
        get_settings.cache_clear()
        self.addCleanup(get_settings.cache_clear)
        self.store = PaperStore(self.db_path)
        self.store.initialize()

        self.settings = Settings(
            _env_file=None,
            trading_mode="live",
            live_magic_number=888999,
            symbol="BTCUSDc",
            paper_initial_capital=Decimal("1000"),
            ohlcv_dir=str(Path(self.temp_dir.name) / "ohlcv"),
        )
        self.market_data = DummyMarketData()

    def tearDown(self):
        self.temp_dir.cleanup()

    @patch("app.live_trading.mt5")
    def test_initialize_and_recovery(self, mock_mt5):
        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.ORDER_TYPE_SELL = 1
        mock_mt5.account_info.return_value = SimpleNamespace(
            login=12345678,
            company="Exness Technologies Ltd",
            equity=1050.50,
            balance=1000.00,
            leverage=100,
            margin=20.0,
            margin_free=1030.5,
            margin_level=5252.5,
            currency="USD",
        )
        mock_pos = SimpleNamespace(
            ticket=999111,
            symbol="BTCUSDc",
            type=0,
            volume=0.01,
            price_open=90000.0,
            sl=89500.0,
            tp=91000.0,
            time_msc=1700000000000,
        )
        mock_mt5.positions_get.return_value = (mock_pos,)

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service.initialize()

        self.assertTrue(service._initialized)
        self.assertIn(999111, service._tracked_positions)
        open_positions = self.store.get_open_positions()
        pos_in_store = next((p for p in open_positions if p.position_id == "999111"), None)
        self.assertIsNotNone(pos_in_store)
        self.assertEqual(pos_in_store.symbol, "BTCUSDc")
        self.assertEqual(pos_in_store.side, "buy")

    @patch("app.live_trading.mt5")
    def test_equity_and_account_summary(self, mock_mt5):
        mock_mt5.account_info.return_value = SimpleNamespace(
            login=12345678,
            company="Exness",
            equity=1250.75,
            balance=1200.00,
            leverage=200,
            margin=50.0,
            margin_free=1200.75,
            margin_level=2501.5,
            currency="USD",
        )

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        self.assertEqual(service.current_equity(), Decimal("1250.75"))

        summary = service.account_summary()
        self.assertEqual(summary.equity, Decimal("1250.75"))
        self.assertEqual(summary.balance, Decimal("1200.00"))
        self.assertEqual(summary.margin_available, Decimal("1200.75"))
        self.assertEqual(summary.leverage, Decimal("200"))

        status = service.status()
        self.assertEqual(status["trading_mode"], "live")
        self.assertEqual(status["account_login"], 12345678)
        self.assertEqual(status["account_equity"], 1250.75)

    @patch("app.live_trading.notify_position_opened")
    @patch("app.live_trading.mt5")
    def test_open_position_with_risk_mt5(self, mock_mt5, mock_notify):
        mock_mt5.account_info.return_value = SimpleNamespace(
            login=12345678,
            company="Exness",
            equity=1000.0,
            balance=1000.0,
            leverage=100,
            margin=0.0,
            margin_free=1000.0,
            margin_level=None,
            currency="USD",
        )
        mock_mt5.positions_get.return_value = ()
        mock_mt5.symbol_info.return_value = SimpleNamespace(filling_mode=2)
        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.ORDER_TYPE_SELL = 1
        mock_mt5.TRADE_ACTION_DEAL = 1
        mock_mt5.TRADE_RETCODE_DONE = 10009
        mock_mt5.ORDER_TIME_GTC = 0

        mock_mt5.order_send.return_value = SimpleNamespace(
            retcode=10009,
            order=888123,
            price=90001.0,
            comment="Request executed",
        )

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service.initialize()

        pos = service.open_position_with_risk(
            symbol="BTCUSDc",
            side="buy",
            stop_loss=Decimal("89001.00"),
            take_profit=Decimal("92001.00"),
            origin="auto_smc",
        )

        self.assertEqual(pos.position_id, "888123")
        self.assertEqual(pos.volume, Decimal("0.02"))
        self.assertEqual(pos.stop_loss, Decimal("89001.00"))
        self.assertEqual(pos.take_profit, Decimal("92001.00"))

        mock_mt5.order_send.assert_called_once()
        req = mock_mt5.order_send.call_args[0][0]
        self.assertEqual(req["action"], 1)
        self.assertEqual(req["symbol"], "BTCUSDc")
        self.assertEqual(req["magic"], 888999)
        self.assertEqual(req["sl"], 89001.0)
        self.assertEqual(req["tp"], 92001.0)

        self.assertTrue(any(p.position_id == "888123" for p in self.store.get_open_positions()))
        mock_notify.assert_called_once()

    @patch("app.live_trading.notify_break_even_triggered")
    @patch("app.live_trading.mt5")
    def test_process_tick_break_even_trailing_mt5(self, mock_mt5, mock_notify):
        mock_mt5.account_info.return_value = SimpleNamespace(
            login=12345678,
            company="Exness",
            equity=1000.0,
        )
        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.TRADE_ACTION_SLTP = 6
        mock_mt5.TRADE_RETCODE_DONE = 10009

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True

        live_pos = SimpleNamespace(
            ticket=555666,
            symbol="BTCUSDc",
            type=0,
            volume=0.01,
            price_open=90000.0,
            sl=89000.0,
            tp=93000.0,
            time_msc=1700000000000,
            magic=888999,
        )
        mock_mt5.positions_get.return_value = (live_pos,)
        mock_mt5.order_send.return_value = SimpleNamespace(retcode=10009, comment="Modified")

        tick_early = Quote("BTCUSDc", 1700000030000, Decimal("91050.00"), Decimal("91051.00"), '{"time_msc": 1700000030000}')
        service.process_tick(tick_early)
        mock_mt5.order_send.assert_not_called()

        tick = Quote("BTCUSDc", 1700000060000, Decimal("91250.00"), Decimal("91251.00"), '{"time_msc": 1700000060000}')
        service.process_tick(tick)

        mock_mt5.order_send.assert_called_once()
        modify_req = mock_mt5.order_send.call_args[0][0]
        self.assertEqual(modify_req["action"], 6)
        self.assertEqual(modify_req["position"], 555666)
        self.assertEqual(modify_req["sl"], 90025.0)
        mock_notify.assert_called_once()

    @patch("app.live_trading.notify_position_closed")
    @patch("app.live_trading.mt5")
    def test_process_tick_detect_closed_position(self, mock_mt5, mock_notify):
        mock_mt5.account_info.return_value = SimpleNamespace(login=12345678, equity=1000.0)
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True

        from app.paper_trading import PaperPosition
        position = PaperPosition(
            position_id="333444",
            symbol="BTCUSDc",
            side="buy",
            volume=Decimal("0.01"),
            entry_price=Decimal("90000.00"),
            stop_loss=Decimal("89000.00"),
            take_profit=Decimal("92000.00"),
            opened_at_msc=1700000000000,
            margin_used=Decimal("0"),
        )
        self.store.open_position(position, origin="auto_smc")
        service._tracked_positions[333444] = {
            "position": position,
            "be_done": False,
        }

        mock_mt5.positions_get.return_value = ()
        mock_mt5.history_deals_get.return_value = (
            SimpleNamespace(price=90000.0, profit=0.0),
            SimpleNamespace(price=92000.0, profit=20.0, time_msc=1700000100000),
        )

        tick = Quote("BTCUSDc", 1700000100000, Decimal("92000.00"), Decimal("92001.00"), '{"time_msc": 1700000100000}')
        service.process_tick(tick)

        self.assertNotIn(333444, service._tracked_positions)
        closed_trades = self.store.get_history()
        self.assertEqual(len(closed_trades), 1)
        self.assertEqual(closed_trades[0].reason, "take_profit")
        self.assertEqual(closed_trades[0].realized_pnl, Decimal("20.0"))
        mock_notify.assert_called_once()

    @patch("app.live_trading.notify_position_closed")
    @patch("app.live_trading.mt5")
    def test_close_position_manual_mt5(self, mock_mt5, mock_notify):
        mock_mt5.account_info.return_value = SimpleNamespace(login=12345678, equity=1000.0)
        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.ORDER_TYPE_SELL = 1
        mock_mt5.TRADE_ACTION_DEAL = 1
        mock_mt5.TRADE_RETCODE_DONE = 10009
        mock_mt5.ORDER_TIME_GTC = 0

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True

        live_pos = SimpleNamespace(
            ticket=777888,
            symbol="BTCUSDc",
            type=0,
            volume=0.01,
            price_open=90000.0,
            sl=89000.0,
            tp=92000.0,
            time_msc=1700000000000,
        )
        mock_mt5.positions_get.return_value = (live_pos,)
        mock_mt5.symbol_info.return_value = SimpleNamespace(filling_mode=2)
        mock_mt5.order_send.return_value = SimpleNamespace(
            retcode=10009,
            price=90500.0,
            comment="Closed manually",
        )
        mock_mt5.history_deals_get.return_value = (
            SimpleNamespace(price=90000.0, profit=0.0),
            SimpleNamespace(price=90500.0, profit=5.0, time_msc=1700000050000),
        )

        trade = service.close_position("777888")
        self.assertEqual(trade.position.position_id, "777888")
        self.assertEqual(trade.reason, "manual")
        self.assertEqual(trade.realized_pnl, Decimal("5.0"))

        req = mock_mt5.order_send.call_args[0][0]
        self.assertEqual(req["action"], 1)
        self.assertEqual(req["position"], 777888)
        self.assertEqual(req["type"], 1)

    @patch("app.live_trading.notify_position_opened")
    @patch("app.live_trading.mt5")
    def test_open_position_with_risk_cent_account(self, mock_mt5, mock_notify):
        mock_mt5.account_info.return_value = SimpleNamespace(
            login=443010499,
            company="Exness",
            equity=100000.0,
            balance=100000.0,
            leverage=100,
            currency="USC",
        )
        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.TRADE_ACTION_DEAL = 1
        mock_mt5.TRADE_RETCODE_DONE = 10009
        mock_mt5.ORDER_TIME_GTC = 0
        mock_mt5.positions_get.return_value = ()
        mock_mt5.symbol_info.return_value = SimpleNamespace(filling_mode=2)
        mock_mt5.order_send.return_value = SimpleNamespace(
            retcode=10009,
            order=8889991,
            price=90001.0,
            comment="Done",
        )

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True

        pos = service.open_position_with_risk(
            symbol="BTCUSDc",
            side="buy",
            stop_loss=Decimal("89001.00"),
            take_profit=Decimal("92001.00"),
        )
        self.assertEqual(pos.volume, Decimal("0.02"))

    @patch("app.live_trading.notify_defensive_profit_lock")
    @patch("app.live_trading.notify_tp_extended")
    @patch("app.live_trading.notify_position_closed")
    @patch("app.live_trading.notify_break_even_triggered")
    @patch("app.live_trading.notify_auto_sltp_attached")
    @patch("app.live_trading.notify_position_opened")
    @patch("app.live_trading.mt5")
    def test_process_tick_manages_manual_magic_and_notifies_lifecycle_events(
        self,
        mock_mt5,
        mock_open_notify,
        mock_sltp_notify,
        mock_be_notify,
        mock_close_notify,
        mock_tp_notify,
        mock_def_notify,
    ):
        import pandas as pd

        mock_mt5.account_info.return_value = SimpleNamespace(
            login=443010499,
            company="Exness",
            equity=8000.0,
            currency="USC",
        )
        mock_mt5.ORDER_TYPE_SELL = 1
        mock_mt5.TRADE_ACTION_DEAL = 1
        mock_mt5.TRADE_ACTION_SLTP = 6
        mock_mt5.TRADE_RETCODE_DONE = 10009
        mock_mt5.order_send.return_value = SimpleNamespace(retcode=10009, comment="Done")

        self.assertFalse(Settings(_env_file=None).protect_manual_positions)
        self.settings.protect_manual_positions = True
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True
        service._initial_sync_done = True

        manual_pos = SimpleNamespace(
            ticket=61881246,
            symbol="XAUUSDc",
            type=1,
            volume=0.5,
            price_open=2600.00,
            price_current=2600.30,
            sl=0.0,
            tp=0.0,
            time_msc=1700000000000,
            magic=0,
        )
        mock_mt5.positions_get.return_value = (manual_pos,)

        tick = Quote("XAUUSDc", 1700000060000, Decimal("2600.00"), Decimal("2600.30"), '{"time_msc": 1700000060000}')
        service.process_tick(tick)

        self.assertIn(61881246, service._tracked_positions)
        self.assertEqual(self.store.get_position_origin("61881246"), "manual")
        mock_mt5.order_send.assert_called_once()
        sltp_req = mock_mt5.order_send.call_args[0][0]
        self.assertEqual(sltp_req["action"], 6)
        self.assertGreater(sltp_req["sl"], 2606.0)
        self.assertLess(sltp_req["tp"], 2590.0)
        mock_open_notify.assert_not_called()
        mock_sltp_notify.assert_called_once()

        attached_sl = sltp_req["sl"]
        attached_tp = sltp_req["tp"]
        manual_with_sltp = SimpleNamespace(
            ticket=61881246,
            symbol="XAUUSDc",
            type=1,
            volume=0.5,
            price_open=2600.00,
            price_current=2590.00,
            sl=attached_sl,
            tp=attached_tp,
            time_msc=1700000000000,
            magic=0,
        )
        mock_mt5.positions_get.return_value = (manual_with_sltp,)
        be_ask = Decimal(str(round(2600.00 - (attached_sl - 2600.00) * 1.25, 2)))
        tick_be = Quote("XAUUSDc", 1700000075000, be_ask - Decimal("0.20"), be_ask, '{"time_msc": 1700000075000}')
        service.process_tick(tick_be)
        mock_be_notify.assert_called_once()
        self.assertEqual(mock_be_notify.call_args.kwargs.get("origin"), "manual")

        rows = []
        for i in range(16):
            o = 2600.0 - i * 0.5
            c = o - 0.7
            h, l = o + 0.1, c - 0.1
            if i == 15:
                o, h, l, c = 2590.0, 2590.2, float(attached_tp) + 0.2, float(attached_tp) + 2.0
            rows.append({"datetime": pd.Timestamp("2026-11-27 08:00:00+00:00") + pd.Timedelta(minutes=15 * i), "open": o, "high": h, "low": l, "close": c})
        service._cached_15m_frames["xauusdc"] = (9999999999.0, pd.DataFrame(rows))
        near_tp_ask = Decimal(str(round(2600.00 - (2600.00 - attached_tp) * 0.90, 2)))
        manual_at_be = SimpleNamespace(
            ticket=61881246,
            symbol="XAUUSDc",
            type=1,
            volume=0.5,
            price_open=2600.00,
            price_current=float(near_tp_ask),
            sl=2599.40,
            tp=attached_tp,
            time_msc=1700000000000,
            magic=0,
        )
        mock_mt5.positions_get.return_value = (manual_at_be,)
        tick_near_tp = Quote("XAUUSDc", 1700000090000, near_tp_ask - Decimal("0.20"), near_tp_ask, '{"time_msc": 1700000090000}')
        with patch.object(service, "_opposing_htf_levels", return_value=[]):
            service.process_tick(tick_near_tp)
        self.assertEqual(mock_tp_notify.call_count + mock_def_notify.call_count, 1)
        if mock_tp_notify.called:
            self.assertEqual(mock_tp_notify.call_args.kwargs.get("origin"), "manual")
        if mock_def_notify.called:
            self.assertEqual(mock_def_notify.call_args.kwargs.get("origin"), "manual")

        mock_mt5.positions_get.return_value = ()
        mock_mt5.history_deals_get.return_value = (
            SimpleNamespace(price=2600.00, profit=0.0),
            SimpleNamespace(price=2588.00, profit=600.0, time_msc=1700000120000, reason=5),
        )
        tick_close = Quote("XAUUSDc", 1700000120000, Decimal("2587.80"), Decimal("2588.00"), '{"time_msc": 1700000120000}')
        service.process_tick(tick_close)
        mock_close_notify.assert_called_once()

    @patch("app.live_trading.mt5")
    def test_auto_sl_for_underwater_manual_buy_stays_below_current_bid(self, mock_mt5):
        mock_mt5.ORDER_TYPE_BUY = 0
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        underwater_pos = SimpleNamespace(
            ticket=77793214,
            symbol="XAUUSDc",
            type=0,
            volume=0.5,
            price_open=3684.27,
            price_current=3672.64,
            sl=0.0,
            tp=0.0,
            magic=0,
        )
        quote = Quote("XAUUSDc", 1700000060000, Decimal("3672.64"), Decimal("3672.90"), "{}")
        new_sl, new_tp, auto_sl, auto_tp = service._compute_auto_swing_sl_tp(
            underwater_pos, "buy", Decimal("3684.27"), Decimal("0"), Decimal("0"), quote=quote
        )
        self.assertTrue(auto_sl)
        self.assertTrue(auto_tp)
        self.assertLessEqual(new_sl, Decimal("3666.64"))
        self.assertGreater(new_tp, Decimal("3684.27"))

    @patch("app.live_trading.mt5")
    def test_pending_orders_and_cancel_mt5(self, mock_mt5):
        mock_mt5.TRADE_ACTION_REMOVE = 8
        mock_mt5.TRADE_RETCODE_DONE = 10009
        mock_mt5.orders_get.return_value = (
            SimpleNamespace(
                ticket=912345,
                symbol="XAUUSDc",
                type=2,
                volume_current=0.10,
                price_open=3650.00,
                sl=3640.00,
                tp=3675.00,
                magic=0,
                time_setup_msc=1700000000000,
            ),
        )
        mock_mt5.order_send.return_value = SimpleNamespace(retcode=10009, comment="Removed")

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        orders = service.pending_orders()
        self.assertEqual(len(orders), 1)
        self.assertEqual(orders[0]["order_id"], "912345")
        self.assertEqual(orders[0]["order_type"], "BUY LIMIT")
        self.assertEqual(orders[0]["origin"], "manual")

        res = service.cancel_pending_order("912345")
        self.assertTrue(res["ok"])
        req = mock_mt5.order_send.call_args[0][0]
        self.assertEqual(req["action"], 8)
        self.assertEqual(req["order"], 912345)

    def test_manual_position_blocks_same_symbol_auto_but_excludes_circuit_breaker(self):
        from app.paper_trading import PaperPosition, PaperTrade
        from app.smc_auto import SMCAutoEngine

        for idx, pid in enumerate(("m1", "m2"), start=1):
            p = PaperPosition(
                position_id=pid,
                symbol="BTCUSDc",
                side="buy",
                volume=Decimal("0.1"),
                entry_price=Decimal("60000"),
                stop_loss=Decimal("59500"),
                take_profit=Decimal("61000"),
                opened_at_msc=1700000000000 + idx * 1000,
                margin_used=Decimal("0"),
            )
            self.store.upsert_live_position(p, origin="manual")
            self.store.close_position(
                pid,
                PaperTrade(
                    position=p,
                    exit_price=Decimal("59500"),
                    closed_at_msc=1700000010000 + idx * 1000,
                    reason="stop_loss",
                    realized_pnl=Decimal("-5.0"),
                ),
            )

        xau_manual = PaperPosition(
            position_id="m_xau_open",
            symbol="XAUUSDc",
            side="buy",
            volume=Decimal("0.5"),
            entry_price=Decimal("3680.0"),
            stop_loss=Decimal("3670.0"),
            take_profit=Decimal("3700.0"),
            opened_at_msc=1700000050000,
            margin_used=Decimal("0"),
        )
        self.store.upsert_live_position(xau_manual, origin="manual")

        exec_mock = MagicMock()
        exec_mock.recovery_complete = True
        exec_mock.current_equity.return_value = Decimal("1000")

        btc_engine = SMCAutoEngine(self.store, self.market_data, self.settings, exec_mock, symbol="BTCUSDc")
        btc_engine._initialized = True
        btc_engine._history_ready = True
        btc_engine._enabled = True
        btc_engine._baseline_equity = Decimal("1000")
        btc_quote = self.market_data.get_latest_quote("BTCUSDc")
        btc_engine._last_quote = btc_quote
        self.assertIsNone(btc_engine._entry_gate_reason(btc_quote))

        xau_engine = SMCAutoEngine(self.store, self.market_data, self.settings, exec_mock, symbol="XAUUSDc")
        xau_engine._initialized = True
        xau_engine._history_ready = True
        xau_engine._enabled = True
        xau_engine._baseline_equity = Decimal("1000")
        xau_quote = self.market_data.get_latest_quote("XAUUSDc")
        xau_engine._last_quote = xau_quote
        self.assertIsNone(xau_engine._entry_gate_reason(xau_quote))

    @patch("app.live_trading.notify_tp_extended")
    @patch("app.live_trading.mt5")
    def test_process_tick_extends_tp_and_locks_sl_when_momentum_strong(
        self, mock_mt5, mock_tp_notify
    ):
        import pandas as pd

        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.TRADE_ACTION_SLTP = 6
        mock_mt5.TRADE_RETCODE_DONE = 10009
        mock_mt5.order_send.return_value = SimpleNamespace(retcode=10009, comment="Extended")

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True
        service._initial_sync_done = True

        rows = []
        for i in range(16):
            o = 2600.0 + i * 0.5
            c = o + 0.7
            h = c + 0.1
            l = o - 0.1
            if i == 15:
                o, c, h, l = 2608.0, 2616.0, 2616.1, 2607.9
            rows.append({"datetime": pd.Timestamp("2026-11-27 08:00:00+00:00") + pd.Timedelta(minutes=15 * i), "open": o, "high": h, "low": l, "close": c})
        service._cached_15m_frames["xauusdc"] = (9999999999.0, pd.DataFrame(rows))

        auto_pos = SimpleNamespace(
            ticket=881122,
            symbol="XAUUSDc",
            type=0,
            volume=0.05,
            price_open=2600.00,
            sl=2600.60,
            tp=2618.00,
            time_msc=1700000000000,
            magic=888999,
        )
        from app.paper_trading import PaperPosition

        stored = PaperPosition(
            position_id="881122",
            symbol="XAUUSDc",
            side="buy",
            volume=Decimal("0.05"),
            entry_price=Decimal("2600.00"),
            stop_loss=Decimal("2600.60"),
            take_profit=Decimal("2618.00"),
            opened_at_msc=1700000000000,
            margin_used=Decimal("0"),
        )
        self.store.upsert_live_position(stored, origin="auto_smc")
        service._tracked_positions[881122] = {
            "position": stored,
            "be_done": True,
            "origin": "auto_smc",
            "initial_risk": Decimal("10.00"),
            "tp_extensions": 0,
        }
        mock_mt5.positions_get.return_value = (auto_pos,)

        tick = Quote("XAUUSDc", 1700000090000, Decimal("2616.00"), Decimal("2616.25"), '{"time_msc": 1700000090000}')
        with patch.object(service, "_opposing_htf_levels", return_value=[]):
            service.process_tick(tick)

        self.assertEqual(mock_mt5.order_send.call_count, 2)
        part_req = mock_mt5.order_send.call_args_list[0][0][0]
        self.assertEqual(part_req["action"], 1)
        self.assertEqual(part_req["position"], 881122)
        self.assertAlmostEqual(part_req["volume"], 0.02, places=4)

        req = mock_mt5.order_send.call_args_list[1][0][0]
        self.assertEqual(req["action"], 6)
        self.assertEqual(req["position"], 881122)
        self.assertGreaterEqual(req["tp"], 2627.0)
        self.assertGreaterEqual(req["sl"], 2608.0)
        self.assertLess(req["sl"], 2612.0)
        self.assertEqual(service._tracked_positions[881122]["tp_extensions"], 1)
        self.assertTrue(service._tracked_positions[881122]["partial_tp_done"])
        self.assertEqual(self.store.get_open_positions()[0].volume, Decimal("0.03"))
        mock_tp_notify.assert_called_once()

    @patch("app.live_trading.notify_defensive_profit_lock")
    @patch("app.live_trading.notify_position_closed")
    @patch("app.live_trading.mt5")
    def test_defensive_lock_and_multi_deal_partial_pnl_summation(
        self, mock_mt5, mock_close_notify, mock_def_notify
    ):
        import pandas as pd
        from app.paper_trading import PaperPosition

        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.TRADE_ACTION_SLTP = 6
        mock_mt5.TRADE_RETCODE_DONE = 10009
        mock_mt5.account_info.return_value = SimpleNamespace(login=443010499, currency="USC", equity=1600.0)
        mock_mt5.order_send.return_value = SimpleNamespace(retcode=10009, comment="Locked")

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True
        service._initial_sync_done = True

        rows = []
        for i in range(16):
            o = 2600.0 + i * 0.5
            c = o + 0.7
            h, l = c + 0.1, o - 0.1
            if i == 15:
                o, h, l, c = 2614.0, 2617.9, 2613.8, 2615.4
            rows.append({"datetime": pd.Timestamp("2026-11-27 08:00:00+00:00") + pd.Timedelta(minutes=15 * i), "open": o, "high": h, "low": l, "close": c})
        service._cached_15m_frames["xauusdc"] = (9999999999.0, pd.DataFrame(rows))

        auto_pos = SimpleNamespace(
            ticket=992233, symbol="XAUUSDc", type=0, volume=0.04,
            price_open=2600.00, sl=2600.60, tp=2618.00, time_msc=1700000000000, magic=888999,
        )
        stored = PaperPosition(
            position_id="992233", symbol="XAUUSDc", side="buy", volume=Decimal("0.04"),
            entry_price=Decimal("2600.00"), stop_loss=Decimal("2600.60"), take_profit=Decimal("2618.00"),
            opened_at_msc=1700000000000, margin_used=Decimal("0"),
        )
        self.store.upsert_live_position(stored, origin="auto_smc")
        service._tracked_positions[992233] = {
            "position": stored, "be_done": True, "origin": "auto_smc",
            "initial_risk": Decimal("10.00"), "tp_extensions": 0,
        }
        mock_mt5.positions_get.return_value = (auto_pos,)

        tick = Quote("XAUUSDc", 1700000090000, Decimal("2615.40"), Decimal("2615.65"), "{}")
        service.process_tick(tick)

        mock_mt5.order_send.assert_called_once()
        def_req = mock_mt5.order_send.call_args[0][0]
        self.assertAlmostEqual(def_req["sl"], 2606.84, places=2)
        self.assertAlmostEqual(def_req["tp"], 2618.00, places=2)
        mock_def_notify.assert_called_once()

        mock_mt5.positions_get.return_value = ()
        mock_mt5.history_deals_get.return_value = (
            SimpleNamespace(entry=0, volume=1.0, price=2600.00, profit=0.0, time_msc=1700000000000),
            SimpleNamespace(entry=1, volume=0.5, price=2616.00, profit=156.0, time_msc=1700000090000, reason=0),
            SimpleNamespace(entry=1, volume=0.5, price=2627.00, profit=290.0, time_msc=1700000180000, reason=5),
        )
        service.process_tick(tick)
        closed = self.store.get_history()[0]
        self.assertEqual(closed.realized_pnl, Decimal("4.46"))
        self.assertEqual(closed.reason, "take_profit")

    @patch("app.live_trading.notify_position_closed")
    @patch("app.live_trading.mt5")
    def test_mt5_ipc_none_does_not_falsely_close_and_upsert_heals_stale_closed_row(
        self, mock_mt5, mock_close_notify
    ):
        from app.paper_trading import PaperPosition, PaperTrade

        mock_mt5.ORDER_TYPE_BUY = 0
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True
        service._initial_sync_done = True

        pos = PaperPosition(
            position_id="78097762",
            symbol="BTCUSDc",
            side="buy",
            volume=Decimal("0.10"),
            entry_price=Decimal("61582.79"),
            stop_loss=Decimal("61286.91"),
            take_profit=Decimal("62310.60"),
            opened_at_msc=1700000000000,
            margin_used=Decimal("0"),
        )
        self.store.upsert_live_position(pos, origin="manual")
        self.store.close_position(
            "78097762",
            PaperTrade(
                position=pos,
                exit_price=Decimal("61582.79"),
                closed_at_msc=1700000005000,
                reason="manual",
                realized_pnl=Decimal("0"),
            ),
        )
        self.assertEqual(len(self.store.get_open_positions()), 0)

        mt5_pos = SimpleNamespace(
            ticket=78097762,
            symbol="BTCUSDc",
            type=0,
            volume=0.10,
            price_open=61582.79,
            sl=61286.91,
            tp=62310.60,
            time_msc=1700000000000,
            magic=0,
            profit=12.5,
        )
        mock_mt5.positions_get.return_value = (mt5_pos,)
        service.sync_positions_with_mt5()
        self.assertEqual(len(self.store.get_open_positions()), 1)
        self.assertEqual(self.store.get_open_positions()[0].position_id, "78097762")

        mock_mt5.positions_get.return_value = None
        tick = Quote("BTCUSDc", 1700000060000, Decimal("61600.00"), Decimal("61601.00"), "{}")
        service.process_tick(tick)
        service.sync_positions_with_mt5()
        self.assertEqual(len(self.store.get_open_positions()), 1)
        mock_close_notify.assert_not_called()


    @patch("app.live_trading.mt5")
    def test_deal_profit_conversion_usc_to_usd(self, mock_mt5):
        mock_mt5.account_info.return_value = SimpleNamespace(
            login=443010499,
            currency="USC",
            equity=10700.0,
        )
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        pnl_usd = service._convert_deal_profit_to_usd(Decimal("-227.10"))
        self.assertEqual(pnl_usd, Decimal("-2.2710"))

        pnl_profit = service._convert_deal_profit_to_usd(Decimal("1546.02"))
        self.assertEqual(pnl_profit, Decimal("15.4602"))

        mock_mt5.account_info.return_value = SimpleNamespace(
            login=12345678,
            currency="USD",
            equity=1000.0,
        )
        pnl_standard = service._convert_deal_profit_to_usd(Decimal("-10.51"))
        self.assertEqual(pnl_standard, Decimal("-10.51"))

    @patch("app.live_trading.mt5")
    def test_sync_positions_detects_externally_closed_position(self, mock_mt5):
        from app.paper_trading import PaperPosition
        pos = PaperPosition(
            position_id="71489428",
            symbol="BTCUSDc",
            side="sell",
            volume=Decimal("0.15"),
            entry_price=Decimal("58617.25"),
            stop_loss=Decimal("58617.24"),
            take_profit=Decimal("58086.03"),
            opened_at_msc=1795605842961,
            margin_used=Decimal("0"),
        )
        self.store.open_position(pos, origin="auto_smc")
        self.assertEqual(len(self.store.get_open_positions()), 1)

        mock_mt5.positions_get.return_value = ()
        mock_mt5.history_deals_get.return_value = (
            SimpleNamespace(ticket=62985744, price=58617.25, profit=0.0, time_msc=1795605842961, reason=0),
            SimpleNamespace(ticket=63577860, price=58182.92, profit=65.15, time_msc=1795609842961, reason=0),
        )
        mock_mt5.account_info.return_value = SimpleNamespace(currency="USD", equity=2000.0)

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        open_rows = service.open_positions()

        self.assertEqual(len(open_rows), 0)
        self.assertEqual(len(self.store.get_open_positions()), 0)
        self.assertEqual(len(self.store.get_history()), 1)

    @patch("app.live_trading.mt5")
    def test_close_position_already_closed_on_mt5(self, mock_mt5):
        from app.paper_trading import PaperPosition
        pos = PaperPosition(
            position_id="71489428",
            symbol="BTCUSDc",
            side="sell",
            volume=Decimal("0.15"),
            entry_price=Decimal("58617.25"),
            stop_loss=Decimal("58617.24"),
            take_profit=Decimal("58086.03"),
            opened_at_msc=1795605842961,
            margin_used=Decimal("0"),
        )
        self.store.open_position(pos, origin="auto_smc")

        mock_mt5.positions_get.return_value = ()
        mock_mt5.history_deals_get.return_value = (
            SimpleNamespace(ticket=62985744, price=58617.25, profit=0.0, time_msc=1795605842961, reason=0),
            SimpleNamespace(ticket=63577860, price=58182.92, profit=65.15, time_msc=1795609842961, reason=0),
        )
        mock_mt5.account_info.return_value = SimpleNamespace(currency="USD", equity=2000.0)

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        trade = service.close_position("71489428")

        self.assertIsNotNone(trade)
        self.assertEqual(trade.position.position_id, "71489428")
        self.assertEqual(trade.exit_price, Decimal("58182.92"))
        self.assertEqual(len(self.store.get_open_positions()), 0)

    @patch("app.live_trading.notify_position_opened")
    @patch("app.live_trading.mt5")
    def test_xau_portfolio_guard_dedup_max_same_side_and_daily_stop(self, mock_mt5, mock_notify):
        from app.paper_trading import PaperTrade

        mock_mt5.account_info.return_value = SimpleNamespace(
            login=12345678, company="Exness", equity=1000.0, balance=1000.0, leverage=100, currency="USD"
        )
        mock_mt5.symbol_info.return_value = SimpleNamespace(filling_mode=2)
        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.ORDER_TYPE_SELL = 1
        mock_mt5.TRADE_ACTION_DEAL = 1
        mock_mt5.TRADE_RETCODE_DONE = 10009
        mock_mt5.ORDER_TIME_GTC = 0

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service.initialize()

        t0 = 1_700_006_400_000
        self.market_data._quotes["xauusdc"] = Quote("XAUUSDc", t0, Decimal("2600.00"), Decimal("2600.30"), "{}")
        mock_mt5.positions_get.return_value = ()
        mock_mt5.order_send.return_value = SimpleNamespace(retcode=10009, order=1001, price=2600.30, comment="OK")

        p1 = service.open_position_with_risk("XAUUSDc", "buy", Decimal("2590.30"), Decimal("2618.30"), origin="auto_l3")
        self.assertEqual(self.store.get_position_origin(p1.position_id), "auto_l3")
        mt5_p1 = SimpleNamespace(
            ticket=1001, symbol="XAUUSDc", type=0, volume=0.02, price_open=2600.30,
            sl=2590.30, tp=2618.30, time_msc=t0, magic=888999, comment="SMC_auto_l3",
        )
        mt5_open = [mt5_p1]
        mock_mt5.positions_get.side_effect = lambda *a, **k: tuple(mt5_open)

        t1 = t0 + 5 * 60_000
        self.market_data._quotes["xauusdc"] = Quote("XAUUSDc", t1, Decimal("2600.00"), Decimal("2600.30"), "{}")
        tickets = {"auto_smc": 1002, "auto_l9": 1003, "auto_l10": 1004}
        for orig, tk in tickets.items():
            mock_mt5.order_send.return_value = SimpleNamespace(retcode=10009, order=tk, price=2600.30, comment="OK")
            pn = service.open_position_with_risk("XAUUSDc", "buy", Decimal("2590.30"), Decimal("2618.30"), origin=orig)
            self.assertEqual(self.store.get_position_origin(pn.position_id), orig)
            mt5_open.append(SimpleNamespace(
                ticket=tk, symbol="XAUUSDc", type=0, volume=0.02, price_open=2600.30,
                sl=2590.30, tp=2618.30, time_msc=t1, magic=888999, comment=f"SMC_{orig}",
            ))

        with self.assertRaisesRegex(PaperTradingError, "auto_l3 đã có vị thế"):
            service.open_position_with_risk("XAUUSDc", "buy", Decimal("2590.30"), Decimal("2618.30"), origin="auto_l3")

        self.store.close_position("1001", PaperTrade(p1, Decimal("2590.30"), t1 + 60_000, "stop_loss", Decimal("-60.0")))
        mt5_open.remove(mt5_p1)
        t4 = t0 + 120 * 60_000
        self.market_data._quotes["xauusdc"] = Quote("XAUUSDc", t4, Decimal("2590.00"), Decimal("2590.30"), "{}")
        with self.assertRaisesRegex(PaperTradingError, "Ngắt mạch ngày luồng auto_l3"):
            service.open_position_with_risk("XAUUSDc", "sell", Decimal("2600.00"), Decimal("2570.00"), origin="auto_l3")
        mock_mt5.order_send.return_value = SimpleNamespace(retcode=10009, order=1005, price=2590.00, comment="OK")
        p_l2 = service.open_position_with_risk("XAUUSDc", "sell", Decimal("2600.00"), Decimal("2570.00"), origin="auto_l2")
        self.assertEqual(self.store.get_position_origin(p_l2.position_id), "auto_l2")

    @patch("app.live_trading.mt5")
    def test_portfolio_guard_fail_closed_when_positions_get_none(self, mock_mt5):
        mock_mt5.account_info.return_value = SimpleNamespace(
            login=12345678, company="Exness", equity=1000.0, balance=1000.0, leverage=100, currency="USD"
        )
        mock_mt5.symbol_info.return_value = SimpleNamespace(filling_mode=2)
        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.ORDER_TYPE_SELL = 1
        mock_mt5.TRADE_ACTION_DEAL = 1
        mock_mt5.TRADE_RETCODE_DONE = 10009
        mock_mt5.ORDER_TIME_GTC = 0
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service.initialize()
        t0 = 1_700_006_400_000
        self.market_data._quotes["xauusdc"] = Quote("XAUUSDc", t0, Decimal("2600.00"), Decimal("2600.30"), "{}")
        mock_mt5.order_send.reset_mock()

        mock_mt5.positions_get.return_value = None
        with self.assertRaisesRegex(PaperTradingError, "truy vấn"):
            service.open_position_with_risk("XAUUSDc", "buy", Decimal("2590.30"), Decimal("2618.30"), origin="auto_l4")
        mock_mt5.order_send.assert_not_called()

        mock_mt5.positions_get.return_value = ()
        mock_mt5.order_send.return_value = SimpleNamespace(retcode=10009, order=2001, price=2600.30, comment="OK")
        p = service.open_position_with_risk("XAUUSDc", "buy", Decimal("2590.30"), Decimal("2618.30"), origin="auto_l4")
        self.assertEqual(p.position_id, "2001")

    @patch("app.live_trading.mt5")
    def test_close_position_does_not_fake_close_when_mt5_query_fails(self, mock_mt5):
        from app.paper_trading import PaperPosition
        pos = PaperPosition(
            position_id="71489429", symbol="BTCUSDc", side="buy", volume=Decimal("0.15"),
            entry_price=Decimal("58617.25"), stop_loss=Decimal("58000"), take_profit=Decimal("59500"),
            opened_at_msc=1795605842961, margin_used=Decimal("0"),
        )
        self.store.open_position(pos, origin="auto_b1")
        mock_mt5.positions_get.return_value = None
        mock_mt5.history_deals_get.return_value = None
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        with self.assertRaises(PaperTradingError):
            service.close_position("71489429")
        self.assertEqual(len(self.store.get_open_positions()), 1)
        self.assertEqual(len(self.store.get_history()), 0)

    @patch("app.live_trading.notify_tp_extended")
    @patch("app.live_trading.mt5")
    def test_partial_close_recorded_even_if_sltp_update_fails(self, mock_mt5, mock_tp_notify):
        import pandas as pd
        from app.paper_trading import PaperPosition

        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.TRADE_ACTION_SLTP = 6
        mock_mt5.TRADE_RETCODE_DONE = 10009
        mock_mt5.order_send.side_effect = [
            SimpleNamespace(retcode=10009, comment="Partial OK"),
            SimpleNamespace(retcode=10016, comment="Invalid stops"),
        ]
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True
        service._initial_sync_done = True
        rows = []
        for i in range(16):
            o = 2600.0 + i * 0.5
            c, h, l = o + 0.7, o + 0.8, o - 0.1
            if i == 15:
                o, c, h, l = 2608.0, 2616.0, 2616.1, 2607.9
            rows.append({"datetime": pd.Timestamp("2026-11-27 08:00:00+00:00") + pd.Timedelta(minutes=15 * i), "open": o, "high": h, "low": l, "close": c})
        service._cached_15m_frames["xauusdc"] = (9999999999.0, pd.DataFrame(rows))
        auto_pos = SimpleNamespace(
            ticket=881199, symbol="XAUUSDc", type=0, volume=0.05, price_open=2600.00,
            sl=2600.60, tp=2618.00, time_msc=1700000000000, magic=888999,
        )
        stored = PaperPosition(
            position_id="881199", symbol="XAUUSDc", side="buy", volume=Decimal("0.05"),
            entry_price=Decimal("2600.00"), stop_loss=Decimal("2600.60"), take_profit=Decimal("2618.00"),
            opened_at_msc=1700000000000, margin_used=Decimal("0"),
        )
        self.store.upsert_live_position(stored, origin="auto_smc")
        service._tracked_positions[881199] = {
            "position": stored, "be_done": True, "origin": "auto_smc",
            "initial_risk": Decimal("10.00"), "tp_extensions": 0,
        }
        mock_mt5.positions_get.return_value = (auto_pos,)
        tick = Quote("XAUUSDc", 1700000090000, Decimal("2616.00"), Decimal("2616.25"), "{}")
        with patch.object(service, "_opposing_htf_levels", return_value=[]):
            service.process_tick(tick)

        self.assertEqual(mock_mt5.order_send.call_count, 2)
        self.assertTrue(service._tracked_positions[881199].get("partial_tp_done"))
        self.assertEqual(self.store.get_open_positions()[0].volume, Decimal("0.03"))

    @patch("app.live_trading.mt5")
    def test_close_position_requires_reconcile_when_mt5_empty_and_no_deals(self, mock_mt5):
        from app.paper_trading import PaperPosition
        pos = PaperPosition(
            position_id="71489430", symbol="BTCUSDc", side="buy", volume=Decimal("0.15"),
            entry_price=Decimal("58617.25"), stop_loss=Decimal("58000"), take_profit=Decimal("59500"),
            opened_at_msc=1795605842961, margin_used=Decimal("0"),
        )
        self.store.open_position(pos, origin="auto_b1")
        mock_mt5.positions_get.return_value = ()
        mock_mt5.history_deals_get.return_value = None
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        with self.assertRaisesRegex(PaperTradingError, "reconcile_required"):
            service.close_position("71489430")
        self.assertEqual(len(self.store.get_open_positions()), 1)
        self.assertEqual(len(self.store.get_history()), 0)

    @patch("app.live_trading.mt5")
    def test_protect_manual_positions_flag_off_leaves_manual_trade_untouched(self, mock_mt5):
        manual_pos = SimpleNamespace(
            ticket=61881299, symbol="XAUUSDc", type=1, volume=0.5, price_open=2600.00,
            price_current=2600.30, sl=0.0, tp=0.0, time_msc=1700000000000, magic=0,
        )
        mock_mt5.ORDER_TYPE_SELL = 1
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        self.settings.protect_manual_positions = False
        out = service._ensure_position_sl_tp_on_mt5(manual_pos, "sell")
        self.assertEqual(out, (Decimal("0.0"), Decimal("0.0"), False, False))
        mock_mt5.order_send.assert_not_called()

    def test_data_errors_are_counted_and_warning_is_rate_limited(self) -> None:
        from app import live_trading as lt

        lt._DATA_ERROR_COUNTS.clear()
        lt._DATA_ERROR_LAST_WARN.clear()
        with self.assertLogs("app.live_trading", level="WARNING") as cm:
            lt._note_data_error("atr_15m", "boom 1")
            lt._note_data_error("atr_15m", "boom 2")
            lt._note_data_error("atr_15m", "boom 3")
        self.assertEqual(len(cm.records), 1)
        self.assertEqual(lt.get_data_error_counts()["atr_15m"], 3)

    @patch("app.live_trading.liquidity_context.get_external_liquidity_pools", side_effect=RuntimeError("pools down"))
    def test_opposing_htf_levels_failure_is_visible_not_silent(self, _mock_pools) -> None:
        from app import live_trading as lt

        lt._DATA_ERROR_COUNTS.clear()
        lt._DATA_ERROR_LAST_WARN.clear()
        self.assertEqual(LiveMT5TradingService._opposing_htf_levels("XAUUSDc", "buy"), [])
        self.assertEqual(lt.get_data_error_counts().get("htf_opposing_levels"), 1)

    @patch("app.live_trading.mt5")
    def test_live_account_snapshot_separates_balance_equity_and_never_fakes_on_failure(self, mock_mt5):
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        mock_mt5.account_info.return_value = SimpleNamespace(
            login=123, balance=1000.0, equity=1250.5, currency="usd", margin=1.0, margin_free=1.0, leverage=100,
        )
        snap = service.live_account_snapshot()
        self.assertTrue(snap["ok"])
        self.assertEqual((snap["balance"], snap["equity"], snap["currency"]), (1000.0, 1250.5, "USD"))

        mock_mt5.account_info.return_value = None
        snap_none = service.live_account_snapshot()
        self.assertFalse(snap_none["ok"])
        self.assertIsNone(snap_none["balance"])
        self.assertIsNone(snap_none["equity"])

        mock_mt5.account_info.side_effect = RuntimeError("ipc down")
        snap_err = service.live_account_snapshot()
        self.assertFalse(snap_err["ok"])
        self.assertIn("ipc down", snap_err["error"])

    @patch("app.live_trading.mt5")
    def test_ensure_ready_and_recover_do_not_simulate_paper_replay(self, mock_mt5):
        import asyncio

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        mock_mt5.account_info.return_value = None
        mock_mt5.last_error.return_value = (-1, "no terminal")
        ok_off, err_off = service.ensure_ready()
        self.assertFalse(ok_off)
        self.assertIn("MT5", err_off or "")
        self.assertFalse(service._initialized)

        mock_mt5.account_info.return_value = SimpleNamespace(
            login=999, company="Exness", equity=2000.0, balance=2000.0, leverage=200,
            margin=0.0, margin_free=2000.0, margin_level=0.0, currency="USC",
        )
        mock_mt5.positions_get.return_value = ()
        ok_on, err_on = service.ensure_ready()
        self.assertTrue(ok_on)
        self.assertIsNone(err_on)
        self.assertTrue(service._initialized)

        self.market_data.replay_ticks = MagicMock(side_effect=AssertionError("recover must not replay paper ticks"))
        asyncio.run(service.recover())
        self.assertTrue(service.recovery_complete)
        self.assertIsNone(service.recovery_error)
        self.market_data.replay_ticks.assert_not_called()

    @patch("app.live_trading.notify_position_closed")
    @patch("app.live_trading.mt5")
    def test_missing_or_entry_only_deal_history_keeps_pending_reconcile_without_zero_pnl_close(
        self, mock_mt5, mock_close_notify
    ):
        from app.paper_trading import PaperPosition

        pos = PaperPosition(
            position_id="551100",
            symbol="XAUUSDc",
            side="buy",
            volume=Decimal("0.02"),
            entry_price=Decimal("2650.00"),
            stop_loss=Decimal("2640.00"),
            take_profit=Decimal("2666.00"),
            opened_at_msc=1700000000000,
            margin_used=Decimal("0"),
        )
        self.store.upsert_live_position(pos, origin="auto_l1")
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True
        service._initial_sync_done = True
        service._tracked_positions[551100] = {"position": pos, "be_done": False, "origin": "auto_l1"}
        mock_mt5.account_info.return_value = SimpleNamespace(
            login=123, company="Exness", currency="USC", equity=1000.0, balance=1000.0, leverage=100
        )
        mock_mt5.positions_get.return_value = ()

        for incomplete_deals in (
            None,
            (),
            (SimpleNamespace(entry=0, volume=0.02, price=2650.0, profit=0.0, time_msc=1700000000000),),
        ):
            mock_mt5.history_deals_get.return_value = incomplete_deals
            service.sync_positions_with_mt5()
            service.process_tick(Quote("XAUUSDc", 1700000050000, Decimal("2660.00"), Decimal("2660.20"), "{}"))
            self.assertEqual(len(self.store.get_open_positions()), 1)
            self.assertEqual(len(self.store.get_history()), 0)
            self.assertIn(551100, service.status()["pending_reconcile_tickets"])
            mock_close_notify.assert_not_called()

        mock_mt5.history_deals_get.return_value = (
            SimpleNamespace(entry=0, volume=0.02, price=2650.0, profit=0.0, time_msc=1700000000000),
            SimpleNamespace(entry=1, volume=0.02, price=2666.0, profit=320.0, time_msc=1700000100000, reason=5),
        )
        service.sync_positions_with_mt5()
        self.assertEqual(len(self.store.get_open_positions()), 0)
        hist = self.store.get_history()
        self.assertEqual(len(hist), 1)
        self.assertEqual(hist[0].realized_pnl, Decimal("3.20"))
        self.assertEqual(hist[0].reason, "take_profit")
        self.assertEqual(service.status()["pending_reconcile_tickets"], [])
        mock_close_notify.assert_called_once()

    @patch("app.live_trading.mt5")
    def test_manual_open_position_roundtrip_origin_and_blocks_auto_overlap(self, mock_mt5):
        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.ORDER_TYPE_SELL = 1
        mock_mt5.TRADE_ACTION_DEAL = 1
        mock_mt5.TRADE_RETCODE_DONE = 10009
        mock_mt5.account_info.return_value = SimpleNamespace(
            login=12345678, company="Exness", equity=1000.0, balance=1000.0, currency="USD"
        )
        mock_mt5.symbol_info.return_value = SimpleNamespace(filling_mode=2, visible=True)
        mock_mt5.order_send.return_value = SimpleNamespace(retcode=10009, order=777101, price=2600.30, comment="SMC_manual")

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True
        pos = service.open_position("XAUUSDc", "buy", Decimal("0.01"))
        req = mock_mt5.order_send.call_args[0][0]
        self.assertEqual(req["magic"], 0)
        self.assertEqual(req["comment"], "SMC_manual")
        self.assertEqual(self.store.get_position_origin(pos.position_id), "manual")

        lp_manual = SimpleNamespace(
            ticket=777101, symbol="XAUUSDc", type=0, volume=0.01,
            price_open=2600.30, price_current=2601.00, sl=2590.30, tp=2616.30,
            time_msc=1700000000000, magic=888999, comment="SMC_manual",
        )
        self.assertEqual(service._position_origin(lp_manual), "manual")
        mock_mt5.positions_get.return_value = (lp_manual,)
        service._enforce_live_portfolio_guard(
            symbol="XAUUSDc", side="buy", origin="auto_l4",
            now_ref_msc=1700000050000, risk_equity=Decimal("1000"),
        )
        lp_auto_l4 = SimpleNamespace(
            ticket=777105, symbol="XAUUSDc", type=0, volume=0.01,
            price_open=2600.30, price_current=2601.00, sl=2590.30, tp=2616.30,
            time_msc=1700000000000, magic=888999, comment="SMC_auto_l4",
        )
        mock_mt5.positions_get.return_value = (lp_manual, lp_auto_l4)
        with self.assertRaisesRegex(PaperTradingError, "auto_l4"):
            service._enforce_live_portfolio_guard(
                symbol="XAUUSDc", side="buy", origin="auto_l4",
                now_ref_msc=1700000050000, risk_equity=Decimal("1000"),
            )
        service._enforce_live_portfolio_guard(
            symbol="XAUUSDc", side="buy", origin="auto_l8",
            now_ref_msc=1700000050000, risk_equity=Decimal("1000"),
        )

        from app.paper_trading import PaperPosition
        self.store.upsert_live_position(
            PaperPosition("777202", "XAUUSDc", "buy", Decimal("0.01"), Decimal("2600"), Decimal("2590"), Decimal("2620"), 1700000000000, Decimal("0")),
            origin="auto_l4",
        )
        lp_partial = SimpleNamespace(
            ticket=777202, symbol="XAUUSDc", type=0, volume=0.01,
            price_open=2600.00, price_current=2612.00, sl=2605.00, tp=2620.00,
            time_msc=1700000000000, magic=888999, comment="from #777200",
        )
        self.assertEqual(service._position_origin(lp_partial), "auto_l4")

    @patch("app.live_trading.mt5")
    def test_protect_manual_positions_flag_off_blocks_all_lifecycle_actions(self, mock_mt5):
        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.ORDER_TYPE_SELL = 1
        mock_mt5.account_info.return_value = SimpleNamespace(
            login=12345678, company="Exness", equity=1000.0, balance=1000.0, currency="USD"
        )
        manual_tp_near = SimpleNamespace(
            ticket=777303, symbol="XAUUSDc", type=0, volume=0.04,
            price_open=2600.00, price_current=2614.50, sl=2590.00, tp=2616.00,
            time_msc=1700000000000, magic=0, comment="SMC_manual",
        )
        mock_mt5.positions_get.return_value = (manual_tp_near,)
        mock_mt5.history_deals_get.return_value = ()

        self.settings.protect_manual_positions = False
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True
        service._initial_sync_done = True

        q = Quote("XAUUSDc", 1700000050000, Decimal("2614.50"), Decimal("2614.70"), "c")
        service.process_tick(q)
        mock_mt5.order_send.assert_not_called()

    @patch("app.live_trading.mt5")
    def test_daily_flow_stop_counts_losses_beyond_200_recent_trades(self, mock_mt5):
        from app.paper_trading import PaperPosition, PaperTrade

        mock_mt5.positions_get.return_value = ()
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True
        day_start = (1700000000000 // 86_400_000) * 86_400_000

        for idx in range(3):
            pid = f"loss-l4-{idx}"
            pos = PaperPosition(pid, "XAUUSDc", "buy", Decimal("0.01"), Decimal("2600"), Decimal("2590"), Decimal("2616"), day_start + 1000 + idx, Decimal("0"))
            self.store.upsert_live_position(pos, origin="auto_l4")
            self.store.close_position(pid, PaperTrade(pos, Decimal("2590"), day_start + 5000 + idx, "stop_loss", Decimal("-20.0")))

        for j in range(205):
            pid = f"noise-eur-{j}"
            pos = PaperPosition(pid, "EURUSDc", "buy", Decimal("0.01"), Decimal("1.1000"), Decimal("1.0900"), Decimal("1.1160"), day_start + 10_000 + j, Decimal("0"))
            self.store.upsert_live_position(pos, origin="auto_l2")
            self.store.close_position(pid, PaperTrade(pos, Decimal("1.1050"), day_start + 20_000 + j, "manual", Decimal("1.0")))

        with self.assertRaisesRegex(PaperTradingError, "Ngắt mạch ngày"):
            service._enforce_live_portfolio_guard(
                symbol="XAUUSDc", side="buy", origin="auto_l4",
                now_ref_msc=day_start + 500_000, risk_equity=Decimal("1000"),
            )

    @patch("app.live_trading.mt5")
    def test_usdjpy_j1_origin_equivalence_and_inference(self, mock_mt5):
        mock_mt5.positions_get.return_value = ()
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        self.assertEqual(service._equivalent_origins("auto_j1", "USDJPYc"), {"auto_j1", "auto_smc"})
        self.assertEqual(service._equivalent_origins("auto_smc", "USDJPYc"), {"auto_j1", "auto_smc"})
        self.assertEqual(service._equivalent_origins("auto_x1", "XAUUSDc"), {"auto_x1", "auto_l1", "auto_smc"})
        self.assertEqual(service._equivalent_origins("auto_smc", "XAUUSDc"), {"auto_x1", "auto_l1", "auto_smc"})
        self.assertEqual(service._equivalent_origins("auto_x5", "XAUUSDc"), {"auto_x5", "auto_l2"})
        self.assertEqual(service._equivalent_origins("auto_g1", "GBPUSDc"), {"auto_g1", "auto_l1", "auto_smc"})
        self.assertEqual(service._equivalent_origins("auto_e1", "EURUSDc"), {"auto_e1", "auto_l2"})
        raw_jpy = SimpleNamespace(ticket=991100, symbol="USDJPYc", comment="", magic=service.magic)
        self.assertEqual(service._position_origin(raw_jpy), "auto_l2")
        raw_xau = SimpleNamespace(ticket=991101, symbol="XAUUSDc", comment="", magic=service.magic)
        self.assertEqual(service._position_origin(raw_xau), "auto_x1")
        raw_gbp = SimpleNamespace(ticket=991102, symbol="GBPUSDc", comment="", magic=service.magic)
        self.assertEqual(service._position_origin(raw_gbp), "auto_g1")

    @patch("app.live_trading.mt5")
    def test_equity_at_reconstructs_post_boundary_closed_losses_and_open_positions(self, mock_mt5):
        from datetime import datetime
        from zoneinfo import ZoneInfo
        from app.parquet_store import ParquetTickStore

        hcm = ZoneInfo("Asia/Ho_Chi_Minh")
        boundary_dt = datetime(2026, 12, 8, 7, 0, tzinfo=hcm)
        boundary_msc = int(boundary_dt.timestamp() * 1000)

        parquet_dir = Path(self.temp_dir.name) / "parquet"
        self.settings.parquet_dir = str(parquet_dir)
        self.market_data.settings.parquet_dir = str(parquet_dir)
        tick_store = ParquetTickStore(str(parquet_dir))

        tick_store.append_ticks_sync(
            [
                {
                    "symbol": "BTCUSDc",
                    "time_msc": boundary_msc - 1_500,
                    "bid": 50_100.0,
                    "ask": 50_102.0,
                    "last": 50_100.0,
                    "volume": 1.0,
                    "volume_real": 1.0,
                    "flags": 0,
                },
                {
                    "symbol": "XAUUSDc",
                    "time_msc": boundary_msc - 800,
                    "bid": 2_596.0,
                    "ask": 2_596.2,
                    "last": 2_596.0,
                    "volume": 1.0,
                    "volume_real": 1.0,
                    "flags": 0,
                },
            ]
        )

        self.market_data._specs["btcusdc"] = SymbolSpec(
            symbol="BTCUSDc",
            digits=2,
            tick_size=Decimal("0.01"),
            volume_min=Decimal("0.01"),
            volume_max=Decimal("100"),
            volume_step=Decimal("0.01"),
            contract_size=Decimal("0.01"),
            currency_base="BTC",
            currency_profit="USD",
            currency_margin="USD",
            trade_calc_mode=0,
        )
        self.market_data._specs["xauusdc"] = SymbolSpec(
            symbol="XAUUSDc",
            digits=2,
            tick_size=Decimal("0.01"),
            volume_min=Decimal("0.01"),
            volume_max=Decimal("100"),
            volume_step=Decimal("0.01"),
            contract_size=Decimal("1.0"),
            currency_base="XAU",
            currency_profit="USD",
            currency_margin="USD",
            trade_calc_mode=0,
        )

        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.DEAL_TYPE_BUY = 0
        mock_mt5.DEAL_TYPE_SELL = 1
        mock_mt5.DEAL_TYPE_CREDIT = 3
        mock_mt5.DEAL_ENTRY_IN = 0
        mock_mt5.DEAL_ENTRY_OUT = 1
        mock_mt5.DEAL_ENTRY_INOUT = 2
        mock_mt5.DEAL_ENTRY_OUT_BY = 3

        mock_mt5.account_info.return_value = SimpleNamespace(
            login=778899,
            currency="USC",
            balance=3965.00,
            equity=3950.00,
        )

        mock_mt5.positions_get.return_value = (
            SimpleNamespace(
                ticket=101,
                symbol="BTCUSDc",
                type=0,
                volume=0.05,
                price_open=50_000.0,
                sl=49_500.0,
                tp=51_000.0,
                time_msc=boundary_msc - 1_800_000,
            ),
            SimpleNamespace(
                ticket=104,
                symbol="BTCUSDc",
                type=0,
                volume=0.10,
                price_open=49_800.0,
                sl=49_200.0,
                tp=50_800.0,
                time_msc=boundary_msc + 5_400_000,
            ),
        )

        deal_101_part = SimpleNamespace(
            position_id=101,
            symbol="BTCUSDc",
            type=1,
            entry=1,
            volume=0.05,
            price=50_300.0,
            profit=15.00,
            swap=0.0,
            commission=0.0,
            fee=0.0,
            time_msc=boundary_msc + 2_700_000,
        )
        deal_102_in = SimpleNamespace(
            position_id=102,
            symbol="XAUUSDc",
            type=0,
            entry=0,
            volume=1.00,
            price=2_600.0,
            profit=0.0,
            swap=0.0,
            commission=0.0,
            fee=0.0,
            time_msc=boundary_msc - 2_400_000,
        )
        deal_102_out = SimpleNamespace(
            position_id=102,
            symbol="XAUUSDc",
            type=1,
            entry=1,
            volume=1.00,
            price=2_594.0,
            profit=-600.00,
            swap=0.0,
            commission=0.0,
            fee=0.0,
            time_msc=boundary_msc + 1_800_000,
        )
        deal_103_in = SimpleNamespace(
            position_id=103,
            symbol="XAUUSDc",
            type=0,
            entry=0,
            volume=1.00,
            price=2_590.0,
            profit=0.0,
            swap=0.0,
            commission=0.0,
            fee=0.0,
            time_msc=boundary_msc + 3_600_000,
        )
        deal_103_out = SimpleNamespace(
            position_id=103,
            symbol="XAUUSDc",
            type=1,
            entry=1,
            volume=1.00,
            price=2_585.5,
            profit=-450.00,
            swap=0.0,
            commission=0.0,
            fee=0.0,
            time_msc=boundary_msc + 4_800_000,
        )

        def _fake_history_deals_get(*args, **kwargs):
            pos_filter = kwargs.get("position")
            if pos_filter == 102:
                return (deal_102_in, deal_102_out)
            if pos_filter == 103:
                return (deal_103_in, deal_103_out)
            return (deal_101_part, deal_102_out, deal_103_in, deal_103_out)

        mock_mt5.history_deals_get.side_effect = _fake_history_deals_get

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        reconstructed = service.equity_at(boundary_msc)
        self.assertEqual(reconstructed, Decimal("4610.00"))
        self.assertNotEqual(reconstructed, service.current_equity())

        saved_cp = self.store.get_live_session_checkpoint(boundary_msc, account_login=778899)
        self.assertIsNotNone(saved_cp)
        assert saved_cp is not None
        self.assertEqual(saved_cp["equity"], Decimal("4610.00"))
        self.assertEqual(saved_cp["balance"], Decimal("5000.00"))

    @patch("app.live_trading.mt5")
    def test_equity_at_realtime_boundary_capture_and_fail_closed_when_data_missing(self, mock_mt5):
        from datetime import datetime
        from zoneinfo import ZoneInfo
        from app.paper_api import TradingUnavailableError

        hcm = ZoneInfo("Asia/Ho_Chi_Minh")
        boundary_dt = datetime(2026, 12, 8, 14, 0, tzinfo=hcm)
        boundary_msc = int(boundary_dt.timestamp() * 1000)

        parquet_dir = Path(self.temp_dir.name) / "parquet_empty"
        self.settings.parquet_dir = str(parquet_dir)
        self.market_data.settings.parquet_dir = str(parquet_dir)

        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.account_info.return_value = SimpleNamespace(
            login=990011,
            currency="USC",
            balance=5200.00,
            equity=5200.00,
        )
        mock_mt5.positions_get.return_value = ()
        mock_mt5.history_deals_get.return_value = ()

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True
        service._initial_sync_done = True

        q_before = Quote("BTCUSDc", boundary_msc - 500, Decimal("50000"), Decimal("50001"), "c0")
        q_after = Quote("BTCUSDc", boundary_msc + 400, Decimal("50002"), Decimal("50003"), "c1")
        service.process_tick(q_before)
        service.process_tick(q_after)

        saved = self.store.get_live_session_checkpoint(boundary_msc, account_login=990011)
        self.assertIsNotNone(saved)
        assert saved is not None
        self.assertEqual(saved["equity"], Decimal("5200.00"))

        mock_mt5.account_info.return_value = SimpleNamespace(
            login=990011,
            currency="USC",
            balance=4700.00,
            equity=4700.00,
        )
        self.assertEqual(service.equity_at(boundary_msc), Decimal("5200.00"))

        next_boundary_msc = int(datetime(2026, 12, 8, 19, 0, tzinfo=hcm).timestamp() * 1000)
        mock_mt5.history_deals_get.return_value = None
        with self.assertRaises(TradingUnavailableError):
            service.equity_at(next_boundary_msc)

        mock_mt5.history_deals_get.return_value = ()
        mock_mt5.copy_ticks_range.return_value = ()
        mock_mt5.positions_get.return_value = (
            SimpleNamespace(
                ticket=505,
                symbol="BTCUSDc",
                type=0,
                volume=0.10,
                price_open=50_000.0,
                sl=49_500.0,
                tp=51_000.0,
                time_msc=next_boundary_msc - 60_000,
            ),
        )
        with self.assertRaises(TradingUnavailableError):
            service.equity_at(next_boundary_msc)

    def test_get_cached_15m_frame_closed_bars_only_and_no_pd_name_error(self):
        import pandas as pd
        from app.ohlcv_store import ParquetOHLCVStore

        ohlcv_dir = Path(self.temp_dir.name) / "ohlcv"
        ohlcv_store = ParquetOHLCVStore(str(ohlcv_dir))
        rows = []
        base_ts = pd.Timestamp("2026-12-17T10:00:00Z")
        for idx in range(20):
            bar_dt = base_ts + pd.Timedelta(minutes=15 * idx)
            rows.append(
                {
                    "datetime": bar_dt,
                    "open": 3680.0 + idx * 0.1,
                    "high": 3682.0 + idx * 0.1,
                    "low": 3678.0 + idx * 0.1,
                    "close": 3681.0 + idx * 0.1,
                    "volume": 100.0,
                }
            )
        ohlcv_store.merge_frame("15min", "XAUUSDc", pd.DataFrame(rows))

        local_settings = Settings(
            _env_file=None,
            trading_mode="live",
            live_magic_number=888999,
            symbol="XAUUSDc",
            ohlcv_dir=str(ohlcv_dir),
            paper_initial_capital=Decimal("1000"),
        )
        service = LiveMT5TradingService(self.market_data, local_settings, self.store)

        last_bar_open = base_ts + pd.Timedelta(minutes=15 * 19)
        mid_bar_msc = int((last_bar_open + pd.Timedelta(minutes=10)).timestamp() * 1000)
        frame_mid = service._get_cached_15m_frame("XAUUSDc", origin="auto_x5", ref_time_msc=mid_bar_msc)
        self.assertIsNotNone(frame_mid)
        self.assertEqual(
            pd.Timestamp(frame_mid["datetime"].iloc[-1]).tz_convert("UTC"),
            last_bar_open - pd.Timedelta(minutes=15),
        )

        service._cached_15m_frames.clear()
        after_close_msc = int((last_bar_open + pd.Timedelta(minutes=16)).timestamp() * 1000)
        frame_after = service._get_cached_15m_frame("XAUUSDc", origin="auto_x5", ref_time_msc=after_close_msc)
        self.assertIsNotNone(frame_after)
        self.assertEqual(
            pd.Timestamp(frame_after["datetime"].iloc[-1]).tz_convert("UTC"),
            last_bar_open,
        )

    def test_paper_service_resolve_settings_fallback_when_market_data_settings_missing(self):
        from app.paper_api import PaperTradingService

        md_no_settings = DummyMarketData()
        md_no_settings.settings = None
        paper_svc = PaperTradingService(self.store, md_no_settings, isolated_paper_label="TEST_ISO")
        resolved = paper_svc._resolve_settings()
        self.assertIsInstance(resolved, Settings)

    def test_codebase_has_zero_undefined_global_symbols_in_symtable(self):
        import builtins
        import symtable

        repo_root = Path(__file__).resolve().parents[1]
        builtin_names = set(dir(builtins)) | {
            "__file__",
            "__name__",
            "__package__",
            "__doc__",
            "__all__",
            "__annotations__",
        }

        def walk_table(st, mod_globals, missing, prefix=""):
            for sym in st.get_symbols():
                if (
                    sym.is_global()
                    and not sym.is_imported()
                    and not sym.is_assigned()
                    and sym.get_name() not in mod_globals
                    and sym.get_name() not in builtin_names
                ):
                    missing.append((prefix or st.get_name(), sym.get_name()))
            for child in st.get_children():
                next_prefix = f"{prefix}.{child.get_name()}" if prefix else child.get_name()
                walk_table(child, mod_globals, missing, next_prefix)

        scan_files = (
            sorted((repo_root / "app").glob("*.py"))
            + sorted((repo_root / "app" / "configs").glob("*.py"))
            + sorted((repo_root / "scripts").glob("*.py"))
            + sorted((repo_root / "tools").glob("*.py"))
        )
        violations = {}
        for py_file in scan_files:
            src = py_file.read_text(encoding="utf-8-sig")
            top = symtable.symtable(src, str(py_file), "exec")
            mod_globals = {
                s.get_name()
                for s in top.get_symbols()
                if s.is_imported() or s.is_assigned() or s.is_namespace()
            }
            missing = []
            walk_table(top, mod_globals, missing)
            if missing:
                violations[str(py_file.relative_to(repo_root))] = missing
        self.assertEqual(violations, {})

    @patch("app.live_trading.time.sleep")
    @patch("app.live_trading.mt5")
    def test_send_mt5_market_order_reanchors_sl_tp_on_requote_retry(self, mock_mt5, _mock_sleep):
        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.ORDER_TYPE_SELL = 1
        mock_mt5.TRADE_ACTION_DEAL = 1
        mock_mt5.TRADE_RETCODE_DONE = 10009
        mock_mt5.ORDER_TIME_GTC = 0
        mock_mt5.symbol_info.return_value = SimpleNamespace(filling_mode=2)

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        sent_requests = []

        def _fake_send(req):
            sent_requests.append(dict(req))
            if len(sent_requests) % 2 == 1:
                return SimpleNamespace(retcode=10004, comment="Requote")
            return SimpleNamespace(retcode=10009, order=100 + len(sent_requests), price=req["price"], comment="OK")

        mock_mt5.order_send.side_effect = _fake_send
        mock_mt5.symbol_info_tick.return_value = SimpleNamespace(ask=45825.29, bid=45818.89)
        pos_buy = service._send_mt5_market_order(
            symbol="BTCUSDc",
            side="buy",
            volume=Decimal("0.23"),
            entry=Decimal("45836.27"),
            snapped_sl=Decimal("45472.26"),
            snapped_tp=Decimal("46442.96"),
            origin="auto_b5",
        )
        self.assertEqual(len(sent_requests), 2)
        self.assertAlmostEqual(sent_requests[1]["price"], 45825.29, places=2)
        self.assertAlmostEqual(sent_requests[1]["sl"], 45461.28, places=2)
        self.assertAlmostEqual(sent_requests[1]["tp"], 46431.98, places=2)
        self.assertEqual(pos_buy.stop_loss, Decimal("45461.28"))
        self.assertEqual(pos_buy.take_profit, Decimal("46431.98"))
        self.assertEqual(
            service._tracked_positions[int(pos_buy.position_id)]["initial_risk"],
            Decimal("364.01"),
        )

        mock_mt5.symbol_info_tick.return_value = SimpleNamespace(ask=45835.00, bid=45830.00)
        service._send_mt5_market_order(
            symbol="BTCUSDc",
            side="sell",
            volume=Decimal("0.20"),
            entry=Decimal("45820.00"),
            snapped_sl=Decimal("46184.00"),
            snapped_tp=Decimal("45213.30"),
            origin="auto_b5",
        )
        self.assertEqual(len(sent_requests), 4)
        self.assertAlmostEqual(sent_requests[3]["price"], 45830.00, places=2)
        self.assertAlmostEqual(sent_requests[3]["sl"], 46194.00, places=2)
        self.assertAlmostEqual(sent_requests[3]["tp"], 45223.30, places=2)

    @patch("app.live_trading.mt5")
    def test_process_tick_logs_order_send_failures_for_be_partial_extend_and_defensive_lock(self, mock_mt5):
        from app.lifecycle_contract import ACTION_DEFENSIVE_LOCK, ACTION_EXTEND, NearTpDecision

        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.ORDER_TYPE_SELL = 1
        mock_mt5.TRADE_ACTION_DEAL = 1
        mock_mt5.TRADE_ACTION_SLTP = 6
        mock_mt5.TRADE_RETCODE_DONE = 10009
        mock_mt5.ORDER_TIME_GTC = 0
        mock_mt5.symbol_info.return_value = SimpleNamespace(filling_mode=2)
        mock_mt5.last_error.return_value = (1, "AutoTrading disabled")

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True
        pos = SimpleNamespace(
            ticket=168736745,
            symbol="XAUUSDc",
            type=1,
            volume=0.07,
            price_open=3639.724,
            sl=3650.750,
            tp=3624.839,
            time_msc=1797854702304,
            magic=888999,
            comment="SMC_auto_x2",
        )
        mock_mt5.positions_get.return_value = [pos]
        mock_mt5.order_send.side_effect = [
            SimpleNamespace(retcode=10027, comment="AutoTrading disabled by client"),
            SimpleNamespace(retcode=10030, comment="Unsupported filling mode"),
            SimpleNamespace(retcode=10016, comment="Invalid stops"),
        ]

        extend_decision = NearTpDecision(
            action=ACTION_EXTEND,
            new_sl=Decimal("3629.60"),
            new_tp=Decimal("3614.92"),
            note="Nấc 1/3",
            partial_volume=Decimal("0.03"),
            remaining_volume=Decimal("0.04"),
        )
        q1 = Quote("XAUUSDc", 1797860743000, Decimal("3625.671"), Decimal("3625.871"), "{}")
        with (
            patch.object(service, "_get_cached_15m_frame", return_value=SimpleNamespace(empty=False)),
            patch.object(service, "_opposing_htf_levels", return_value=()),
            patch("app.live_trading.decide_near_tp_action", return_value=extend_decision),
            self.assertLogs("app.live_trading", level="WARNING") as logs_ext,
        ):
            service.process_tick(q1)

        joined_ext = "\n".join(logs_ext.output)
        self.assertIn("Dời SL về hòa vốn thất bại cho Ticket #168736745", joined_ext)
        self.assertIn("retcode=10027", joined_ext)
        self.assertIn("Chốt lời từng phần 50% thất bại cho Ticket #168736745", joined_ext)
        self.assertIn("retcode=10030", joined_ext)
        self.assertIn("Nới TP & khóa lãi SL thất bại cho Ticket #168736745", joined_ext)
        self.assertIn("retcode=10016", joined_ext)

        mock_mt5.order_send.side_effect = [None, None]
        defensive_decision = NearTpDecision(
            action=ACTION_DEFENSIVE_LOCK,
            new_sl=Decimal("3634.00"),
            new_tp=None,
            note="Khóa lãi phòng thủ 38%",
        )
        q2 = Quote("XAUUSDc", 1797860754000, Decimal("3625.671"), Decimal("3625.871"), "{}")
        with (
            patch.object(service, "_get_cached_15m_frame", return_value=SimpleNamespace(empty=False)),
            patch.object(service, "_opposing_htf_levels", return_value=()),
            patch("app.live_trading.decide_near_tp_action", return_value=defensive_decision),
            self.assertLogs("app.live_trading", level="WARNING") as logs_def,
        ):
            service.process_tick(q2)

        joined_def = "\n".join(logs_def.output)
        self.assertIn("Khóa lãi phòng thủ thất bại cho Ticket #168736745", joined_def)
        self.assertIn("retcode=-1", joined_def)


if __name__ == "__main__":
    unittest.main()

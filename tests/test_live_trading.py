import unittest
from decimal import Decimal
from pathlib import Path
import tempfile
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from app.config import Settings
from app.live_trading import LiveMT5TradingService
from app.market_data import MT5MarketDataService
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
        self.store = PaperStore(self.db_path)
        self.store.initialize()

        self.settings = Settings(
            trading_mode="live",
            live_magic_number=888999,
            symbol="BTCUSDc",
            paper_initial_capital=Decimal("1000"),
        )
        self.market_data = DummyMarketData()

    def tearDown(self):
        self.temp_dir.cleanup()

    @patch("app.live_trading.mt5")
    def test_initialize_and_recovery(self, mock_mt5):
        mock_mt5.ORDER_TYPE_BUY = 0
        mock_mt5.ORDER_TYPE_SELL = 1
        # Giả lập tài khoản Exness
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
        # Giả lập 1 vị thế live đang mở sẵn trên MT5
        mock_pos = SimpleNamespace(
            ticket=999111,
            symbol="BTCUSDc",
            type=0,  # ORDER_TYPE_BUY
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
        # Kiểm tra đồng bộ vào SQLite store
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

        # Giả lập mt5.order_send thành công
        mock_mt5.order_send.return_value = SimpleNamespace(
            retcode=10009,
            order=888123,
            price=90001.0,
            comment="Request executed",
        )

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service.initialize()

        # Mở lệnh BUY BTCUSDc với Entry ~90001, SL 89001 (khoảng cách 1000 USD)
        # Rủi ro cố định $10 => Lot = 10 / 1000 = 0.01 lot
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

        # Xác minh tham số gửi vào mt5.order_send
        mock_mt5.order_send.assert_called_once()
        req = mock_mt5.order_send.call_args[0][0]
        self.assertEqual(req["action"], 1)  # TRADE_ACTION_DEAL
        self.assertEqual(req["symbol"], "BTCUSDc")
        self.assertEqual(req["magic"], 888999)
        self.assertEqual(req["sl"], 89001.0)
        self.assertEqual(req["tp"], 92001.0)

        # Xác minh vị thế đã lưu vào SQLite & gửi notify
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

        # Vị thế BUY BTC: Entry 90000, SL 89000 (khoảng cách 1000)
        # Khi giá lên >= 91200 (1.2R), Break-Even dời SL lên 90025.00
        live_pos = SimpleNamespace(
            ticket=555666,
            symbol="BTCUSDc",
            type=0,
            volume=0.01,
            price_open=90000.0,
            sl=89000.0,
            tp=93000.0,
            time_msc=1700000000000,
        )
        mock_mt5.positions_get.return_value = (live_pos,)
        mock_mt5.order_send.return_value = SimpleNamespace(retcode=10009, comment="Modified")

        # Tick ở 91050 (1.05R < 1.2R) chưa kích hoạt Break-Even sớm
        tick_early = Quote("BTCUSDc", 1700000030000, Decimal("91050.00"), Decimal("91051.00"), '{"time_msc": 1700000030000}')
        service.process_tick(tick_early)
        mock_mt5.order_send.assert_not_called()

        # Tick đưa giá lên 91250 (vượt 1.2R = 91200) -> kích hoạt dời SL về hòa vốn
        tick = Quote("BTCUSDc", 1700000060000, Decimal("91250.00"), Decimal("91251.00"), '{"time_msc": 1700000060000}')
        service.process_tick(tick)

        # Kiểm tra lệnh dời SL trên MT5 server
        mock_mt5.order_send.assert_called_once()
        modify_req = mock_mt5.order_send.call_args[0][0]
        self.assertEqual(modify_req["action"], 6)  # TRADE_ACTION_SLTP
        self.assertEqual(modify_req["position"], 555666)
        self.assertEqual(modify_req["sl"], 90025.0)  # Entry + BE buffer 25 USD (chống giãn spread)
        mock_notify.assert_called_once()

    @patch("app.live_trading.notify_position_closed")
    @patch("app.live_trading.mt5")
    def test_process_tick_detect_closed_position(self, mock_mt5, mock_notify):
        mock_mt5.account_info.return_value = SimpleNamespace(login=12345678, equity=1000.0)
        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True

        # Đăng ký 1 vị thế đang track
        pos_obj = DummyMarketData()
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

        # Sàn MT5 thông báo: vị thế 333444 không còn trong positions_get (đã đóng do chạm TP)
        mock_mt5.positions_get.return_value = ()
        # Giả lập lịch sử deal đóng
        mock_mt5.history_deals_get.return_value = (
            SimpleNamespace(price=90000.0, profit=0.0),
            SimpleNamespace(price=92000.0, profit=20.0, time_msc=1700000100000),
        )

        tick = Quote("BTCUSDc", 1700000100000, Decimal("92000.00"), Decimal("92001.00"), '{"time_msc": 1700000100000}')
        service.process_tick(tick)

        # Xác minh vị thế được gỡ khỏi _tracked_positions
        self.assertNotIn(333444, service._tracked_positions)
        # Xác minh lưu vào store và gửi telegram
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
            type=0,  # BUY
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

        # Xác minh gửi lệnh đóng đối ứng (SELL)
        req = mock_mt5.order_send.call_args[0][0]
        self.assertEqual(req["action"], 1)
        self.assertEqual(req["position"], 777888)
        self.assertEqual(req["type"], 1)  # ORDER_TYPE_SELL

    @patch("app.live_trading.notify_position_opened")
    @patch("app.live_trading.mt5")
    def test_open_position_with_risk_cent_account(self, mock_mt5, mock_notify):
        # Tài khoản Cent (USC): 100,000 USC = 1,000 USD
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

        # Entry 90001.0, SL 89001.0 -> Risk per lot = 1000 USD * 1 contract = 1000 USD
        # Với equity 100,000 USC = 1,000 USD, risk 2% = 20 USD -> Volume đúng là 0.02 lot (không phải 2.00 lot)
        pos = service.open_position_with_risk(
            symbol="BTCUSDc",
            side="buy",
            stop_loss=Decimal("89001.00"),
            take_profit=Decimal("92001.00"),
        )
        self.assertEqual(pos.volume, Decimal("0.02"))

    @patch("app.live_trading.mt5")
    def test_process_tick_ignores_zero_sl_and_different_magic(self, mock_mt5):
        mock_mt5.account_info.return_value = SimpleNamespace(
            login=443010499,
            company="Exness",
            equity=8000.0,
            currency="USC",
        )
        mock_mt5.ORDER_TYPE_SELL = 1

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        service._initialized = True

        # 1 vị thế thủ công có magic = 0 và SL = 0.0
        manual_pos = SimpleNamespace(
            ticket=61881246,
            symbol="XAUUSDc",
            type=1,
            volume=0.5,
            price_open=3535.126,
            sl=0.0,
            tp=3528.33,
            time_msc=1700000000000,
            magic=0,
        )
        mock_mt5.positions_get.return_value = (manual_pos,)

        tick = Quote("XAUUSDc", 1700000060000, Decimal("3530.00"), Decimal("3530.30"), '{"time_msc": 1700000060000}')
        # Hàm process_tick không được raise exception PaperTradingError("Stop Loss must be positive.")
        service.process_tick(tick)
        self.assertEqual(len(service._tracked_positions), 0)


    @patch("app.live_trading.mt5")
    def test_deal_profit_conversion_usc_to_usd(self, mock_mt5):
        # Khi tài khoản là Cent (USC), profit từ MT5 phải được chia cho 100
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

        # Khi tài khoản là USD, giữ nguyên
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

        # MT5 không còn vị thế mở nào
        mock_mt5.positions_get.return_value = ()
        mock_mt5.history_deals_get.return_value = (
            SimpleNamespace(ticket=62985744, price=58617.25, profit=0.0, time_msc=1795605842961, reason=0),
            SimpleNamespace(ticket=63577860, price=58182.92, profit=65.15, time_msc=1795609842961, reason=0),
        )
        mock_mt5.account_info.return_value = SimpleNamespace(currency="USD", equity=2000.0)

        service = LiveMT5TradingService(self.market_data, self.settings, self.store)
        open_rows = service.open_positions()

        # Phải tự động đồng bộ và xóa khỏi danh sách mở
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


if __name__ == "__main__":
    unittest.main()

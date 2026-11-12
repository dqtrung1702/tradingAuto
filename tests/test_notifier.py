from __future__ import annotations

import asyncio
from decimal import Decimal
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from app import notifier
from app.config import Settings


class PeriodicNotifierTests(unittest.TestCase):
    def test_snapshot_failure_is_logged_and_next_notification_cycle_runs(self) -> None:
        settings = Settings(
            _env_file=None,
            telegram_bot_token="test-token",
            telegram_chat_id="test-chat",
            notify_seconds=5,
        )
        with (
            patch.object(
                notifier,
                "snapshot_from_store",
                side_effect=[RuntimeError("temporary analyzer failure"), None],
            ) as snapshot,
            patch.object(
                notifier.asyncio,
                "sleep",
                new_callable=AsyncMock,
                side_effect=[None, asyncio.CancelledError],
            ),
            patch.object(notifier.logger, "exception") as log_failure,
        ):
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(notifier.periodic_notify(settings))

        self.assertEqual(snapshot.call_count, 2)
        log_failure.assert_called_once()

    def test_format_position_opened_message(self) -> None:
        pos = SimpleNamespace(
            symbol="XAUUSDm",
            side="buy",
            volume=Decimal("0.10"),
            entry_price=Decimal("2600.00"),
            stop_loss=Decimal("2595.00"),
            take_profit=Decimal("2610.00"),
            opened_at_msc=1731456000000,
        )
        msg = notifier.format_position_opened_message(pos, origin="auto_smc")
        self.assertIn("MỞ VỊ THẾ MỚI", msg)
        self.assertIn("SMC Auto Trading", msg)
        self.assertIn("XAUUSDm", msg)
        self.assertIn("BUY", msg)
        self.assertIn("0.10 lot", msg)
        self.assertIn("2600.00", msg)
        self.assertIn("1 : 2.00", msg)

    def test_format_position_closed_message(self) -> None:
        pos = SimpleNamespace(
            symbol="XAUUSDm",
            side="buy",
            volume=Decimal("0.10"),
            entry_price=Decimal("2600.00"),
        )
        trade = SimpleNamespace(
            position=pos,
            exit_price=Decimal("2610.00"),
            realized_pnl=Decimal("100.00"),
            reason="take_profit",
            closed_at_msc=1731456000000,
        )
        msg = notifier.format_position_closed_message(trade)
        self.assertIn("ĐÓNG VỊ THẾ", msg)
        self.assertIn("Chốt lời (Take Profit)", msg)
        self.assertIn("+$100.00", msg)

    def test_notify_position_opened_dispatches(self) -> None:
        settings = Settings(_env_file=None, telegram_bot_token="tok", telegram_chat_id="123")
        pos = SimpleNamespace(
            symbol="XAUUSDm",
            side="buy",
            volume=Decimal("0.1"),
            entry_price=Decimal("2000"),
            stop_loss=Decimal("1995"),
            take_profit=Decimal("2010"),
            opened_at_msc=1000,
        )
        with patch.object(notifier, "dispatch_telegram_notify") as mock_dispatch:
            notifier.notify_position_opened(settings, pos, "manual")
            mock_dispatch.assert_called_once()
            args = mock_dispatch.call_args[0]
            self.assertEqual(args[0], settings)
            self.assertIn("MỞ VỊ THẾ MỚI", args[1])

    def test_notify_position_closed_dispatches(self) -> None:
        settings = Settings(_env_file=None, telegram_bot_token="tok", telegram_chat_id="123")
        trade = SimpleNamespace(
            position=SimpleNamespace(symbol="XAUUSDm", side="sell", volume=Decimal("0.1"), entry_price=Decimal("2000")),
            exit_price=Decimal("1990"),
            realized_pnl=Decimal("100"),
            reason="take_profit",
            closed_at_msc=1000,
        )
        with patch.object(notifier, "dispatch_telegram_notify") as mock_dispatch:
            notifier.notify_position_closed(settings, trade)
            mock_dispatch.assert_called_once()
            args = mock_dispatch.call_args[0]
            self.assertEqual(args[0], settings)
            self.assertIn("ĐÓNG VỊ THẾ", args[1])

    def test_paper_trading_service_calls_notification_hooks(self) -> None:
        from unittest.mock import MagicMock
        from app.paper_api import PaperTradingService

        mock_store = MagicMock()
        mock_market_data = MagicMock()
        mock_market_data.settings = Settings(
            _env_file=None,
            telegram_bot_token="tok",
            telegram_chat_id="123",
        )
        service = PaperTradingService(mock_store, mock_market_data)

        with patch("app.notifier.notify_position_opened") as mock_open_notify, \
             patch("app.notifier.notify_position_closed") as mock_close_notify:
            pos = SimpleNamespace(position_id="p1")
            trade = SimpleNamespace(position=pos)

            service._notify_position_opened(pos, "auto_smc")
            mock_open_notify.assert_called_once_with(mock_market_data.settings, pos, "auto_smc")

            service._notify_position_closed(trade)
            mock_close_notify.assert_called_once_with(mock_market_data.settings, trade)


if __name__ == "__main__":
    unittest.main()

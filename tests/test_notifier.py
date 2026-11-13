from __future__ import annotations

import asyncio
from decimal import Decimal
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from app import notifier
from app.config import Settings


class PeriodicNotifierTests(unittest.TestCase):
    def test_snapshot_failure_is_logged_in_notify_cycle_step(self) -> None:
        settings = Settings(
            _env_file=None,
            telegram_bot_token="test-token",
            telegram_chat_id="test-chat",
            notify_seconds=5,
        )
        with (
            patch.object(
                notifier.asyncio,
                "to_thread",
                new_callable=AsyncMock,
                side_effect=RuntimeError("temporary analyzer failure"),
            ),
            patch.object(notifier.logger, "exception") as log_failure,
        ):
            coro = notifier.notify_cycle_step(settings)
            result = None
            try:
                coro.send(None)
            except StopIteration as exc:
                result = exc.value
            self.assertIsNone(result)
            log_failure.assert_called_once()

    def test_periodic_notify_loop_runs_and_cancels(self) -> None:
        settings = Settings(
            _env_file=None,
            telegram_bot_token="test-token",
            telegram_chat_id="test-chat",
            notify_seconds=5,
        )
        with (
            patch.object(
                notifier,
                "notify_cycle_step",
                new_callable=AsyncMock,
                side_effect=[None, None],
            ) as mock_step,
            patch.object(
                notifier.asyncio,
                "sleep",
                new_callable=AsyncMock,
                side_effect=[None, asyncio.CancelledError],
            ),
        ):
            coro = notifier.periodic_notify(settings)
            with self.assertRaises(asyncio.CancelledError):
                try:
                    coro.send(None)
                except StopIteration:
                    pass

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

    def test_find_matching_plan_items_inside_zone(self) -> None:
        # 4010 is inside BASE_BUY_ZONES (4000 - 4020)
        matches = notifier._find_matching_plan_items(price=4010.0)
        self.assertTrue(len(matches) > 0)
        self.assertEqual(matches[0]["type"], "zone")
        self.assertEqual(matches[0]["zone_type"], "buy")

    def test_find_matching_plan_items_touching_key(self) -> None:
        # 4220 is a key level in PLAN_KEYS['sell']
        matches = notifier._find_matching_plan_items(price=4220.2, buffer=1.0)
        self.assertTrue(any(m["type"] == "key" and m["level"] == 4220 for m in matches))

    def test_find_matching_plan_items_no_match(self) -> None:
        # 3500 is far from any zone or key
        matches = notifier._find_matching_plan_items(price=3500.0)
        self.assertEqual(len(matches), 0)

    def test_format_smc_plan_alert_message(self) -> None:
        setup = {
            "symbol": "XAUUSDc",
            "zone": {
                "lower": 3896.0,
                "upper": 3897.0,
                "side": "sell",
                "kind": "fvg",
                "formed_at": "2026-11-13T10:39:00+00:00",
            },
            "stage": "retest",
            "retest_at": "2026-11-13T12:12:00+00:00",
            "trigger_tf": "3min",
            "setup_tf": "9min",
            "macro_tf": "4h",
            "displacement_mult": 0.8,
        }
        snap = SimpleNamespace(symbol="XAUUSDc", last_price=3896.5)
        matched_plans = [
            {
                "type": "zone",
                "zone_type": "buy",
                "range": (3886.0, 3910.0),
                "label": "Hỗ trợ lớn 3910-3886",
            }
        ]
        msg = notifier.format_smc_plan_alert_message(setup, snap, matched_plans)  # type: ignore[arg-type]
        self.assertIn("KẾ HOẠCH GIÁ", msg)
        self.assertIn("Pass Layer 3 (Retest)", msg)
        self.assertIn("Layer 4", msg)
        self.assertIn("XAUUSDc", msg)
        self.assertIn("3896.50", msg)
        self.assertIn("3886.00 – 3910.00", msg)
        self.assertIn("Trigger 3min", msg)
        self.assertIn("0.8x ATR", msg)

    def test_check_and_format_smc_plan_alert_lifecycle(self) -> None:
        notifier._last_sent_smc_plan_key = None
        settings = Settings(_env_file=None)
        snap = SimpleNamespace(symbol="XAUUSDc", last_price=4010.0)

        # 1. When setup stage is candidate (not pass L3 yet)
        candidate_setup = {
            "symbol": "XAUUSDc",
            "zone": {"lower": 4005.0, "upper": 4015.0, "side": "buy", "kind": "ob"},
            "stage": "candidate",
            "retest_at": None,
        }
        with patch.object(notifier, "_get_active_retest_setup", return_value=None):
            msg = notifier._check_and_format_smc_plan_alert(settings, snap)  # type: ignore[arg-type]
            self.assertIsNone(msg)

        # 2. When setup stage is retest (passed L3 -> L4) and price matches plan
        retest_setup = {
            "symbol": "XAUUSDc",
            "zone": {"lower": 4005.0, "upper": 4015.0, "side": "buy", "kind": "ob"},
            "stage": "retest",
            "retest_at": "2026-11-13T12:00:00+00:00",
            "trigger_tf": "3min",
            "setup_tf": "9min",
            "macro_tf": "4h",
            "displacement_mult": 0.5,
        }
        with patch.object(notifier, "_get_active_retest_setup", return_value=retest_setup):
            # First call -> sends notification
            msg1 = notifier._check_and_format_smc_plan_alert(settings, snap)  # type: ignore[arg-type]
            self.assertIsNotNone(msg1)
            self.assertIn("KẾ HOẠCH GIÁ", msg1)

            # Second call with same setup -> dedup returns None (no spam)
            msg2 = notifier._check_and_format_smc_plan_alert(settings, snap)  # type: ignore[arg-type]
            self.assertIsNone(msg2)

    def test_event_driven_dispatch_l4_plan_alert(self) -> None:
        notifier._last_sent_smc_plan_key = None
        settings = Settings()
        retest_setup = {
            "symbol": "XAUUSDc",
            "stage": "retest",
            "zone": {"side": "buy", "lower": 4005.0, "upper": 4015.0, "kind": "ob"},
            "retest_at": "2026-11-13T10:00:00Z",
            "trigger_tf": "4min",
            "setup_tf": "6min",
            "macro_tf": "20min",
            "displacement_mult": 0.75,
        }
        with patch.object(notifier, "dispatch_telegram_notify") as mock_dispatch:
            msg = notifier.check_and_dispatch_l4_plan_alert(settings, setup=retest_setup, last_price=4010.0)
            self.assertIsNotNone(msg)
            self.assertIn("Chờ nến 4min đóng cửa", msg)
            self.assertIn("Trigger 4min | Setup 6min | Macro 20min", msg)
            self.assertIn("≥ 0.75x ATR", msg)
            mock_dispatch.assert_called_once_with(settings, msg, parse_mode="HTML")

            # Second call with same setup -> does not dispatch again
            mock_dispatch.reset_mock()
            msg2 = notifier.check_and_dispatch_l4_plan_alert(settings, setup=retest_setup, last_price=4010.0)
            self.assertIsNone(msg2)
            mock_dispatch.assert_not_called()


if __name__ == "__main__":
    unittest.main()

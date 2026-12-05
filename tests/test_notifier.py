from __future__ import annotations

import asyncio
from decimal import Decimal
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from app import notifier
from app.config import Settings


MOCK_LIQUIDITY_MAP = {
    "symbols": {
        "XAUUSDc": {
            "avoid_zones": [
                {"lower": 3470.0, "upper": 3484.0, "zone_type": "buy", "label": "Vùng cầu XAU 3470-3484"},
            ],
            "key_levels": [
                {"price": 3636.7, "side": "sell", "kind": "pdh", "label": "PDH 3636.7"},
                {"price": 3600.0, "side": "sell", "kind": "weekly_sr_anchor", "label": "Điểm Tựa Tuần 3600"},
                {"price": 3508.0, "side": "buy", "kind": "pdl", "label": "PDL 3508"},
            ],
        },
        "BTCUSDc": {
            "avoid_zones": [],
            "key_levels": [
                {"price": 60000.0, "side": "sell", "kind": "weekly_sr_anchor", "label": "Điểm Tựa Tuần BTC 60k"},
            ],
        },
    }
}


class PeriodicNotifierTests(unittest.TestCase):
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

            # Isolated Paper flows (L2 Paper, L3..L10 Paper) MUST ALSO notify on entry, BE, and close
            mock_open_notify.reset_mock()
            mock_close_notify.reset_mock()
            iso_l8 = PaperTradingService(mock_store, mock_market_data, isolated_paper_label="L8")
            pos_iso = SimpleNamespace(position_id="p_iso_1", symbol="XAUUSDc", side="buy", volume=Decimal("0.01"), entry_price=Decimal("3600"), stop_loss=Decimal("3590"), take_profit=Decimal("3618"), opened_at_msc=1000)
            trade_iso = SimpleNamespace(position=pos_iso, exit_price=Decimal("3618"), realized_pnl=Decimal("18.0"), reason="take_profit", closed_at_msc=2000)
            iso_l8._notify_position_opened(pos_iso, "auto_smc")
            mock_open_notify.assert_called_once_with(mock_market_data.settings, pos_iso, "paper_L8")
            iso_l8._notify_position_closed(trade_iso)
            mock_close_notify.assert_called_once_with(mock_market_data.settings, trade_iso, origin="paper_L8")

            with patch("app.notifier.notify_break_even_triggered") as mock_be_notify:
                iso_l8._notify_break_even(pos_iso, Decimal("3600.5"))
                mock_be_notify.assert_called_once_with(
                    mock_market_data.settings, pos_iso, Decimal("3600.5"), origin="paper_L8"
                )

            msg_l8 = notifier.format_position_opened_message(pos_iso, origin="paper_L8")
            self.assertIn("Paper Trade • L8", msg_l8)
            msg_live_xau = notifier.format_position_opened_message(pos_iso, origin="auto_l8")
            self.assertIn("LIVE MT5 • XAU L8", msg_live_xau)
            msg_live_btc = notifier.format_position_opened_message(pos_iso, origin="auto_b3")
            self.assertIn("LIVE MT5 • BTC B3", msg_live_btc)
            msg_l8_close = notifier.format_position_closed_message(trade_iso, origin="paper_L8")
            self.assertIn("Paper Trade • L8", msg_l8_close)
            msg_l8_be = notifier.format_break_even_message(pos_iso, Decimal("3600.5"), origin="paper_L8")
            self.assertIn("Paper Trade • L8", msg_l8_be)
            msg_l2_paper = notifier.format_position_opened_message(pos_iso, origin="paper_L2_XAUUSDC")
            self.assertIn("Paper Trade • L2", msg_l2_paper)
            msg_l2_live = notifier.format_position_opened_message(pos_iso, origin="auto_l2")
            self.assertIn("LIVE MT5 • L2", msg_l2_live)
            pos_btc = SimpleNamespace(position_id="p_btc_1", symbol="BTCUSDc", side="buy", volume=Decimal("0.01"), entry_price=Decimal("70000"), stop_loss=Decimal("69500"), take_profit=Decimal("70800"), opened_at_msc=1000)
            self.assertIn("LIVE MT5 • BTC B1", notifier.format_position_opened_message(pos_btc, origin="auto_b1"))
            self.assertIn("LIVE MT5 • BTC B2", notifier.format_position_opened_message(pos_btc, origin="auto_b2"))
            self.assertIn("LIVE MT5 • BTC B1", notifier.format_position_opened_message(pos_btc, origin="auto_smc"))
            self.assertIn("LIVE MT5 • BTC B2", notifier.format_position_opened_message(pos_btc, origin="auto_l2"))
            self.assertIn("Paper Trade • BTC B2", notifier.format_position_opened_message(pos_btc, origin="paper_B2_BTCUSDC"))

    def test_find_matching_plan_items_inside_zone(self) -> None:
        with patch("app.liquidity_context.load_liquidity_map", return_value=MOCK_LIQUIDITY_MAP):
            matches = notifier._find_matching_plan_items(price=3478.0, symbol="XAUUSDc")
            self.assertTrue(len(matches) > 0)
            self.assertEqual(matches[0]["type"], "zone")
            self.assertEqual(matches[0]["zone_type"], "buy")

    def test_find_matching_plan_items_touching_key(self) -> None:
        with patch("app.liquidity_context.load_liquidity_map", return_value=MOCK_LIQUIDITY_MAP):
            matches = notifier._find_matching_plan_items(price=3636.9, buffer=1.0, symbol="XAUUSDc")
            self.assertTrue(any(m["type"] == "key" and round(m["level"], 1) == 3636.7 for m in matches))

    def test_find_matching_plan_items_no_match(self) -> None:
        with patch("app.liquidity_context.load_liquidity_map", return_value=MOCK_LIQUIDITY_MAP):
            matches = notifier._find_matching_plan_items(price=3750.0, symbol="XAUUSDc")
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
        long_note = "A" * 250 + " <test & verify>"
        matched_plans = [
            {
                "type": "zone",
                "zone_type": "buy",
                "range": (3886.0, 3910.0),
                "label": "Hỗ trợ lớn 3910-3886: " + long_note,
            },
            {
                "type": "key",
                "key_type": "sell",
                "level": 3942.1,
                "note": "Key note dài: " + long_note,
            },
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
        # Verify no truncation at 150 chars and HTML is escaped
        self.assertIn("A" * 250, msg)
        self.assertIn("&lt;test &amp; verify&gt;", msg)

    def test_check_and_format_smc_plan_alert_lifecycle(self) -> None:
        notifier.reset_smc_plan_alert_cache()
        settings = Settings(_env_file=None)
        snap = SimpleNamespace(symbol="XAUUSDc", last_price=3600.0)

        # 1. When setup stage is candidate (not pass L3 yet)
        candidate_setup = {
            "symbol": "XAUUSDc",
            "zone": {"lower": 3595.0, "upper": 3612.0, "side": "sell", "kind": "ob"},
            "stage": "candidate",
            "retest_at": None,
        }
        with patch.object(notifier, "_get_active_retest_setup", return_value=None):
            msg = notifier._check_and_format_smc_plan_alert(settings, snap)  # type: ignore[arg-type]
            self.assertIsNone(msg)

        # 2. When setup stage is retest (passed L3 -> L4) and price matches plan
        retest_setup = {
            "symbol": "XAUUSDc",
            "zone": {"lower": 3595.0, "upper": 3612.0, "side": "sell", "kind": "ob"},
            "stage": "retest",
            "retest_at": "2026-11-20T12:00:00+00:00",
            "trigger_tf": "3min",
            "setup_tf": "9min",
            "macro_tf": "4h",
            "displacement_mult": 0.5,
        }
        with (
            patch("app.liquidity_context.load_liquidity_map", return_value=MOCK_LIQUIDITY_MAP),
            patch.object(notifier, "_get_active_retest_setup", return_value=retest_setup),
        ):
            # First call -> sends notification
            msg1 = notifier._check_and_format_smc_plan_alert(settings, snap)  # type: ignore[arg-type]
            self.assertIsNotNone(msg1)
            self.assertIn("KẾ HOẠCH GIÁ", msg1)

            # Second call with same setup -> dedup returns None (no spam)
            msg2 = notifier._check_and_format_smc_plan_alert(settings, snap)  # type: ignore[arg-type]
            self.assertIsNone(msg2)

    def test_event_driven_dispatch_l4_plan_alert(self) -> None:
        notifier.reset_smc_plan_alert_cache()
        settings = Settings()
        retest_setup = {
            "symbol": "XAUUSDc",
            "stage": "retest",
            "zone": {"side": "sell", "lower": 3595.0, "upper": 3612.0, "kind": "ob"},
            "retest_at": "2026-11-20T10:00:00Z",
            "trigger_tf": "4min",
            "setup_tf": "6min",
            "macro_tf": "20min",
            "displacement_mult": 0.75,
        }
        with (
            patch("app.liquidity_context.load_liquidity_map", return_value=MOCK_LIQUIDITY_MAP),
            patch.object(notifier, "dispatch_telegram_notify") as mock_dispatch,
        ):
            msg = notifier.check_and_dispatch_l4_plan_alert(settings, setup=retest_setup, last_price=3600.0)
            self.assertIsNotNone(msg)
            self.assertIn("Chờ nến 4min đóng cửa", msg)
            self.assertIn("Trigger 4min | Setup 6min | Macro 20min", msg)
            self.assertIn("≥ 0.75x ATR", msg)
            self.assertEqual(mock_dispatch.call_count, 1)
            call_args = mock_dispatch.call_args
            self.assertEqual(call_args[0][0], settings)
            self.assertEqual(call_args[0][1], msg)
            self.assertEqual(call_args[1].get("parse_mode"), "HTML")

            # Second call with same setup -> does not dispatch again
            mock_dispatch.reset_mock()
            msg2 = notifier.check_and_dispatch_l4_plan_alert(settings, setup=retest_setup, last_price=3600.0)
            self.assertIsNone(msg2)
            mock_dispatch.assert_not_called()

    def test_dual_symbol_anti_spam_isolation(self) -> None:
        notifier.reset_smc_plan_alert_cache()
        settings = Settings()
        xau_setup = {
            "symbol": "XAUUSDc",
            "stage": "retest",
            "zone": {"side": "buy", "lower": 4005.0, "upper": 4015.0, "kind": "ob"},
            "retest_at": "2026-11-13T10:00:00Z",
        }
        with patch.object(notifier, "_find_matching_plan_items", return_value=[{"type": "key", "key_type": "support", "level": 4010.0, "note": "Plan key"}]):
            with patch.object(notifier, "dispatch_telegram_notify") as mock_dispatch:
                # 1. First alert for XAU -> dispatched
                msg1 = notifier.check_and_dispatch_l4_plan_alert(settings, setup=xau_setup, last_price=4010.0)
                self.assertIsNotNone(msg1)
                self.assertEqual(mock_dispatch.call_count, 1)

                # 2. Immediate second alert for XAU -> blocked by dedup
                msg2 = notifier.check_and_dispatch_l4_plan_alert(settings, setup=xau_setup, last_price=4010.0)
                self.assertIsNone(msg2)
                self.assertEqual(mock_dispatch.call_count, 1)

    def test_find_matching_plan_items_btc_vs_xau_isolation(self) -> None:
        with patch("app.liquidity_context.load_liquidity_map", return_value=MOCK_LIQUIDITY_MAP):
            # BTC price (60000) matches BTC plan, but not XAU plan
            btc_matches = notifier._find_matching_plan_items(price=60000.0, symbol="BTCUSDc")
            self.assertTrue(len(btc_matches) > 0)
            self.assertTrue(any(m.get("level") == 60000 or (m.get("type") == "zone" and m["range"][0] <= 60000 <= m["range"][1]) for m in btc_matches))

            xau_matches_for_btc_price = notifier._find_matching_plan_items(price=60000.0, symbol="XAUUSDc")
            self.assertEqual(len(xau_matches_for_btc_price), 0)

            # XAU price (3508) matches XAU plan, but not BTC plan
            xau_matches = notifier._find_matching_plan_items(price=3508.0, buffer=1.0, symbol="XAUUSDc")
            self.assertTrue(len(xau_matches) > 0)

            btc_matches_for_xau_price = notifier._find_matching_plan_items(price=3508.0, buffer=1.0, symbol="BTCUSDc")
            self.assertEqual(len(btc_matches_for_xau_price), 0)

    def test_dispatch_l4_routes_to_correct_bot_token_and_chat_id(self) -> None:
        notifier.reset_smc_plan_alert_cache()
        settings = Settings(
            _env_file=None,
            telegram_bot_token="DEFAULT_TOKEN",
            telegram_chat_id=999,
            telegram_bot_token_btc="BTC_BOT_TOKEN_123",
            telegram_chat_id_btc=111111,
            telegram_bot_token_xau="XAU_BOT_TOKEN_456",
            telegram_chat_id_xau=222222,
        )

        btc_setup = {
            "symbol": "BTCUSDc",
            "stage": "retest",
            "zone": {"side": "sell", "lower": 59500.0, "upper": 60150.0, "kind": "ob"},
            "retest_at": "2026-11-21T00:00:00Z",
            "trigger_tf": "3min",
            "setup_tf": "9min",
            "macro_tf": "4h",
            "displacement_mult": 0.5,
        }

        xau_setup = {
            "symbol": "XAUUSDc",
            "stage": "retest",
            "zone": {"side": "buy", "lower": 3500.0, "upper": 3515.0, "kind": "ob"},
            "retest_at": "2026-11-21T00:00:00Z",
            "trigger_tf": "3min",
            "setup_tf": "9min",
            "macro_tf": "4h",
            "displacement_mult": 0.5,
        }

        with (
            patch("app.liquidity_context.load_liquidity_map", return_value=MOCK_LIQUIDITY_MAP),
            patch.object(notifier, "dispatch_telegram_notify") as mock_dispatch,
        ):
            # 1. Dispatch BTC alert
            msg_btc = notifier.check_and_dispatch_l4_plan_alert(settings, setup=btc_setup, last_price=60000.0)
            self.assertIsNotNone(msg_btc)
            self.assertEqual(mock_dispatch.call_count, 1)
            btc_call = mock_dispatch.call_args
            self.assertEqual(btc_call[1].get("token"), "BTC_BOT_TOKEN_123")
            self.assertEqual(btc_call[1].get("chat_id"), 111111)

            # 2. Dispatch XAU alert
            mock_dispatch.reset_mock()
            msg_xau = notifier.check_and_dispatch_l4_plan_alert(settings, setup=xau_setup, last_price=3508.0)
            self.assertIsNotNone(msg_xau)
            self.assertEqual(mock_dispatch.call_count, 1)
            xau_call = mock_dispatch.call_args
            self.assertEqual(xau_call[1].get("token"), "XAU_BOT_TOKEN_456")
            self.assertEqual(xau_call[1].get("chat_id"), 222222)

    def test_break_even_message_and_dispatch(self) -> None:
        pos = SimpleNamespace(
            symbol="BTCUSDc",
            side="buy",
            entry_price=Decimal("62280.0"),
        )
        msg = notifier.format_break_even_message(pos, Decimal("62281.0"))
        self.assertIn("BREAK-EVEN", msg)
        self.assertIn("BTCUSDc", msg)
        self.assertIn("62280.0", msg)
        self.assertIn("62281.0", msg)

        settings = Settings(
            _env_file=None,
            telegram_bot_token="test-token",
            telegram_chat_id="test-chat",
            notify_seconds=5,
        )
        with patch.object(notifier, "dispatch_telegram_notify") as mock_dispatch:
            notifier.notify_break_even_triggered(settings, pos, Decimal("62281.0"))
            self.assertEqual(mock_dispatch.call_count, 1)

    def test_circuit_breaker_blocked_message_and_dedup_routing(self) -> None:
        notifier.reset_smc_plan_alert_cache()
        settings = Settings(
            _env_file=None,
            telegram_bot_token="DEFAULT_TOKEN",
            telegram_chat_id=999,
            telegram_bot_token_xau="XAU_TOKEN_CB",
            telegram_chat_id_xau=777888,
        )
        ctx = {
            "flow": "L1",
            "zone_kind": "order_block",
            "zone_lower": 3562.62,
            "zone_upper": 3575.55,
            "params": {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h"},
        }
        with patch.object(notifier, "dispatch_telegram_notify") as mock_dispatch:
            msg1 = notifier.notify_circuit_breaker_blocked(
                settings,
                symbol="XAUUSDc",
                side="buy",
                entry_price=Decimal("3606.72"),
                stop_loss=Decimal("3588.72"),
                take_profit=Decimal("3637.32"),
                reason="Circuit breaker active: 3 consecutive stop losses for XAUUSDc. Cooldown for 42m.",
                flow="L1",
                bar_time="2026-11-27T02:06:00+00:00",
                context=ctx,
            )
            self.assertIsNotNone(msg1)
            assert msg1 is not None
            self.assertIn("PHÁT HIỆN ENTRY NHƯNG BỊ CIRCUIT BREAKER CHẶN", msg1)
            self.assertIn("XAUUSDc", msg1)
            self.assertIn("BUY", msg1)
            self.assertIn("Luồng 1 - POI Retest", msg1)
            self.assertIn("1 : 1.70", msg1)
            self.assertIn("15min / 1h / 4h", msg1)
            self.assertIn("Cooldown for 42m", msg1)
            self.assertEqual(mock_dispatch.call_count, 1)
            call_kwargs = mock_dispatch.call_args[1]
            self.assertEqual(call_kwargs.get("token"), "XAU_TOKEN_CB")
            self.assertEqual(call_kwargs.get("chat_id"), 777888)

            # Duplicate on same bar_time is suppressed
            msg_dup = notifier.notify_circuit_breaker_blocked(
                settings,
                symbol="XAUUSDc",
                side="buy",
                entry_price=Decimal("3606.72"),
                stop_loss=Decimal("3588.72"),
                take_profit=Decimal("3637.32"),
                reason="Circuit breaker active: 3 consecutive stop losses for XAUUSDc. Cooldown for 42m.",
                flow="L1",
                bar_time="2026-11-27T02:06:00+00:00",
                context=ctx,
            )
            self.assertIsNone(msg_dup)
            self.assertEqual(mock_dispatch.call_count, 1)

            # New bar_time dispatches normally
            msg_next = notifier.notify_circuit_breaker_blocked(
                settings,
                symbol="XAUUSDc",
                side="buy",
                entry_price=Decimal("3610.00"),
                stop_loss=Decimal("3592.00"),
                take_profit=Decimal("3642.40"),
                reason="Circuit breaker active: 3 consecutive stop losses for XAUUSDc. Cooldown for 27m.",
                flow="L2",
                bar_time="2026-11-27T02:21:00+00:00",
                context={"pool_kind": "eql", "pool_score": 3.8},
            )
            self.assertIsNotNone(msg_next)
            assert msg_next is not None
            self.assertIn("Luồng 2 - Liquidity Sweep (EQL 3.8đ)", msg_next)
            self.assertEqual(mock_dispatch.call_count, 2)

    def test_smc_auto_engine_notifies_only_on_circuit_breaker_gate(self) -> None:
        from unittest.mock import MagicMock
        from app.paper_trading import Quote
        from app.smc_auto import SMCAutoEngine

        notifier.reset_smc_plan_alert_cache()
        settings = Settings(_env_file=None, telegram_bot_token="tok", telegram_chat_id="123")
        engine = SMCAutoEngine(
            MagicMock(), MagicMock(), settings, MagicMock(), symbol="XAUUSDc"
        )
        quote = Quote(
            symbol="XAUUSDc",
            time_msc=1795745160000,
            bid=Decimal("3606.50"),
            ask=Decimal("3606.72"),
            cursor="c1",
        )

        with (
            patch("app.smc_auto.tuning_journal.append_event"),
            patch.object(notifier, "notify_circuit_breaker_blocked") as mock_cb_notify,
        ):
            # 1. Blocked by circuit_breaker -> sends Telegram notification
            engine._ready_to_open = ("buy", Decimal("3588.72"), Decimal("3637.12"))
            engine._ready_ctx = {
                "symbol": "XAUUSDc",
                "flow": "L1",
                "side": "buy",
                "entry": Decimal("3606.72"),
                "bar_time": "2026-11-27T02:06:00+00:00",
            }
            with patch.object(
                engine,
                "_entry_gate_reason",
                return_value="Circuit breaker active: 3 consecutive stop losses for XAUUSDc. Cooldown for 42m.",
            ):
                engine._try_entry(quote)
            mock_cb_notify.assert_called_once()

            # 2. Blocked by daily_loss -> does NOT call circuit breaker notification
            mock_cb_notify.reset_mock()
            engine._ready_to_open = ("buy", Decimal("3588.72"), Decimal("3637.12"))
            engine._ready_ctx = {"symbol": "XAUUSDc", "flow": "L1", "side": "buy"}
            with patch.object(engine, "_entry_gate_reason", return_value="Daily loss limit reached."):
                engine._try_entry(quote)
            mock_cb_notify.assert_not_called()

    def test_tp_extended_message_and_dispatch(self) -> None:
        pos = SimpleNamespace(
            symbol="XAUUSDc",
            side="buy",
            entry_price=Decimal("3600.00"),
        )
        msg = notifier.format_tp_extended_message(
            pos,
            old_tp=Decimal("3618.00"),
            new_tp=Decimal("3627.00"),
            new_sl=Decimal("3612.24"),
            step_note="Nấc 1/3 | Impulse=1.15x ATR | RSI=68.4",
        )
        self.assertIn("NỚI TP", msg)
        self.assertIn("3618.00", msg)
        self.assertIn("3627.00", msg)
        self.assertIn("3612.24", msg)
        self.assertIn("Nấc 1/3", msg)

        settings = Settings(_env_file=None, telegram_bot_token="tok", telegram_chat_id="123")
        with patch.object(notifier, "dispatch_telegram_notify") as mock_dispatch:
            notifier.notify_tp_extended(
                settings,
                pos,
                old_tp=Decimal("3618.00"),
                new_tp=Decimal("3627.00"),
                new_sl=Decimal("3612.24"),
                step_note="Nấc 1/3",
            )
            mock_dispatch.assert_called_once()

    def test_position_closed_message_distinguishes_trailing_profit_and_break_even(self) -> None:
        # 1. Trailing profit lock (stop_loss reason on MT5, but SL moved deep into profit & PnL > 0)
        pos_trail = SimpleNamespace(
            position_id="78362989",
            symbol="BTCUSDc",
            side="sell",
            volume=Decimal("1.0"),
            entry_price=Decimal("61350.21"),
            stop_loss=Decimal("61133.04"),
        )
        trade_trail = SimpleNamespace(
            position=pos_trail,
            exit_price=Decimal("61133.04"),
            realized_pnl=Decimal("2.1717"),
            reason="stop_loss",
            closed_at_msc=1795789840000,
        )
        msg_trail = notifier.format_position_closed_message(trade_trail)
        self.assertIn("Khóa lãi (Trailing SL)", msg_trail)
        self.assertNotIn("Cắt lỗ (Stop Loss)", msg_trail)
        self.assertIn("+$2.17", msg_trail)

        # 2. Break-Even (+0.60 offset on XAU, tiny positive PnL)
        pos_be = SimpleNamespace(
            position_id="78900001",
            symbol="XAUUSDc",
            side="buy",
            volume=Decimal("0.03"),
            entry_price=Decimal("3600.00"),
            stop_loss=Decimal("3600.60"),
        )
        trade_be = SimpleNamespace(
            position=pos_be,
            exit_price=Decimal("3600.60"),
            realized_pnl=Decimal("0.018"),
            reason="stop_loss",
            closed_at_msc=1795789840000,
        )
        msg_be = notifier.format_position_closed_message(trade_be)
        self.assertIn("Hòa vốn (Break-Even)", msg_be)
        self.assertNotIn("Cắt lỗ (Stop Loss)", msg_be)

        # 3. Genuine Stop Loss (PnL < 0)
        pos_sl = SimpleNamespace(
            position_id="78728570",
            symbol="XAUUSDc",
            side="buy",
            volume=Decimal("0.03"),
            entry_price=Decimal("3632.235"),
            stop_loss=Decimal("3622.487"),
        )
        trade_sl = SimpleNamespace(
            position=pos_sl,
            exit_price=Decimal("3622.487"),
            realized_pnl=Decimal("-0.292"),
            reason="stop_loss",
            closed_at_msc=1795789840000,
        )
        msg_sl = notifier.format_position_closed_message(trade_sl)
        self.assertIn("Cắt lỗ (Stop Loss)", msg_sl)


if __name__ == "__main__":
    unittest.main()

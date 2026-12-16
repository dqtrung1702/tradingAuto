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

            mock_open_notify.reset_mock()
            mock_close_notify.reset_mock()
            iso_x6 = PaperTradingService(mock_store, mock_market_data, isolated_paper_label="X6")
            pos_iso = SimpleNamespace(position_id="p_iso_1", symbol="XAUUSDc", side="buy", volume=Decimal("0.01"), entry_price=Decimal("3600"), stop_loss=Decimal("3590"), take_profit=Decimal("3618"), opened_at_msc=1000)
            trade_iso = SimpleNamespace(position=pos_iso, exit_price=Decimal("3618"), realized_pnl=Decimal("18.0"), reason="take_profit", closed_at_msc=2000)
            iso_x6._notify_position_opened(pos_iso, "auto_smc")
            mock_open_notify.assert_called_once_with(mock_market_data.settings, pos_iso, "paper_X6")
            iso_x6._notify_position_closed(trade_iso)
            mock_close_notify.assert_called_once_with(mock_market_data.settings, trade_iso, origin="paper_X6")

            with patch("app.notifier.notify_break_even_triggered") as mock_be_notify:
                iso_x6._notify_break_even(pos_iso, Decimal("3600.5"))
                mock_be_notify.assert_called_once_with(
                    mock_market_data.settings, pos_iso, Decimal("3600.5"), origin="paper_X6"
                )

            msg_x6 = notifier.format_position_opened_message(pos_iso, origin="paper_X6")
            self.assertIn("Paper Trade • XAU X6", msg_x6)
            msg_live_xau = notifier.format_position_opened_message(pos_iso, origin="auto_x6")
            self.assertIn("LIVE MT5 • XAU X6", msg_live_xau)
            msg_live_btc = notifier.format_position_opened_message(pos_iso, origin="auto_b2")
            self.assertIn("LIVE MT5 • BTC B2", msg_live_btc)
            msg_x6_close = notifier.format_position_closed_message(trade_iso, origin="paper_X6")
            self.assertIn("Paper Trade • XAU X6", msg_x6_close)
            msg_x6_be = notifier.format_break_even_message(pos_iso, Decimal("3600.5"), origin="paper_X6")
            self.assertIn("Paper Trade • XAU X6", msg_x6_be)
            msg_x5_paper = notifier.format_position_opened_message(pos_iso, origin="paper_L2_XAUUSDC")
            self.assertIn("Paper Trade • XAU X5", msg_x5_paper)
            msg_x5_live = notifier.format_position_opened_message(pos_iso, origin="auto_l2")
            self.assertIn("LIVE MT5 • XAU X5", msg_x5_live)
            pos_btc = SimpleNamespace(position_id="p_btc_1", symbol="BTCUSDc", side="buy", volume=Decimal("0.01"), entry_price=Decimal("70000"), stop_loss=Decimal("69500"), take_profit=Decimal("70800"), opened_at_msc=1000)
            self.assertIn("LIVE MT5 • BTC B1", notifier.format_position_opened_message(pos_btc, origin="auto_b1"))
            self.assertIn("LIVE MT5 • BTC B2", notifier.format_position_opened_message(pos_btc, origin="auto_b2"))
            self.assertIn("LIVE MT5 • BTC B1", notifier.format_position_opened_message(pos_btc, origin="auto_smc"))
            self.assertIn("Paper Trade • BTC B2", notifier.format_position_opened_message(pos_btc, origin="paper_B2_BTCUSDC"))
            self.assertIn("Paper Trade • BTC B1", notifier.format_position_opened_message(pos_btc, origin="paper_B1_BTCUSDC"))
            pos_gbp = SimpleNamespace(position_id="p_gbp_1", symbol="GBPUSDc", side="buy", volume=Decimal("0.10"), entry_price=Decimal("1.27000"), stop_loss=Decimal("1.26800"), take_profit=Decimal("1.27320"), opened_at_msc=1000)
            self.assertIn("Paper Trade • GBP G1", notifier.format_position_opened_message(pos_gbp, origin="paper_L1_GBPUSDC"))
            self.assertIn("Paper Trade • GBP G1", notifier.format_position_opened_message(pos_gbp, origin="paper_G1_GBPUSDC"))
            pos_eur = SimpleNamespace(position_id="p_eur_1", symbol="EURUSDc", side="buy", volume=Decimal("0.10"), entry_price=Decimal("1.08000"), stop_loss=Decimal("1.07800"), take_profit=Decimal("1.08320"), opened_at_msc=1000)
            self.assertIn("LIVE MT5 • EUR E1", notifier.format_position_opened_message(pos_eur, origin="auto_l2"))
            self.assertIn("Paper Trade • EUR E1", notifier.format_position_opened_message(pos_eur, origin="paper_E1_EURUSDC"))
            pos_oil = SimpleNamespace(position_id="p_oil_1", symbol="USOILc", side="buy", volume=Decimal("0.10"), entry_price=Decimal("72.00"), stop_loss=Decimal("71.20"), take_profit=Decimal("73.50"), opened_at_msc=1000)
            self.assertIn("LIVE MT5 • USOIL O1", notifier.format_position_opened_message(pos_oil, origin="auto_o1"))
            self.assertIn("Paper Trade • XAU X1", notifier.format_position_opened_message(pos_iso, origin="paper_L1_XAUUSDC"))
            self.assertIn("Paper Trade • XAU X1", notifier.format_position_opened_message(pos_iso, origin="paper_X1_XAUUSDC"))
            self.assertIn("LIVE MT5 • XAU X1", notifier.format_position_opened_message(pos_iso, origin="auto_x1"))
            self.assertIn("LIVE MT5 • XAU X1", notifier.format_position_opened_message(pos_iso, origin="auto_smc"))
            pos_jpy = SimpleNamespace(position_id="p_jpy_1", symbol="USDJPYc", side="buy", volume=Decimal("0.50"), entry_price=Decimal("160.100"), stop_loss=Decimal("159.900"), take_profit=Decimal("160.400"), opened_at_msc=1000)
            self.assertIn("LIVE MT5 • JPY J1", notifier.format_position_opened_message(pos_jpy, origin="auto_j1"))
            self.assertIn("LIVE MT5 • JPY J1", notifier.format_position_opened_message(pos_jpy, origin="auto_smc"))
            self.assertIn("Paper Trade • JPY J1", notifier.format_position_opened_message(pos_jpy, origin="paper_J1_USDJPYC"))

            msg_j1 = notifier.format_position_opened_message(pos_jpy, origin="auto_j1")
            self.assertIn("Strong Order Block Retest", msg_j1)
            self.assertIn("30min/1h/4h", msg_j1)
            self.assertIn("Chuẩn sát Backtest 1:1", msg_j1)

            msg_x1 = notifier.format_position_opened_message(pos_iso, origin="auto_x1")
            self.assertIn("Strong Order Block Retest", msg_x1)
            self.assertIn("5min/1h/4h", msg_x1)
            self.assertIn("Nhạy trượt Entry đầu nến", msg_x1)

            msg_b3 = notifier.format_position_opened_message(pos_btc, origin="auto_b3")
            self.assertIn("OB Breaker Retest", msg_b3)
            self.assertIn("9min/20min/4h", msg_b3)
            self.assertIn("Độ nhạy Trung bình", msg_b3)

            msg_manual = notifier.format_position_opened_message(pos_iso, origin="manual")
            self.assertNotIn("Nhóm khớp lệnh:", msg_manual)

    def test_legacy_price_plan_alert_removed_and_map_plan_update_notifies(self) -> None:
        # Đảm bảo nhánh thông báo Kế hoạch giá cũ (L3 -> L4) đã bị loại bỏ hoàn toàn
        self.assertFalse(hasattr(notifier, "check_and_dispatch_l4_plan_alert"))
        self.assertFalse(hasattr(notifier, "format_smc_plan_alert_message"))
        self.assertFalse(hasattr(notifier, "_find_matching_plan_items"))

        notifier.reset_smc_plan_alert_cache()
        sample_map = {
            "macro_summary": "Tâm điểm tối nay: FOMC Rate Decision <High & Volatility>.",
            "news_blackout_windows": [
                {
                    "title": "USD FOMC Rate Decision",
                    "currencies": ["USD"],
                    "start_utc": "2099-12-09T18:40:00+00:00",
                    "end_utc": "2099-12-09T19:45:00+00:00",
                }
            ],
            "thin_liquidity_windows": [],
            "symbols": {
                "XAUUSDc": {
                    "last_price": 3580.0,
                    "base_min_pool_score": 2.5,
                    "dealing_range_4h": {"macro_tf": "3h", "setup_tf": "45min", "bias_4h": "buy", "bias_1h": "buy"},
                    "avoid_zones": [
                        {"lower": 3470.0, "upper": 3484.0, "min_pool_score": 3.5, "reason": "Vùng cầu XAU 3470-3484"},
                    ],
                    "key_levels": [
                        {"price": 3636.7, "side": "sell", "kind": "pdh", "base_score": 3.0, "label": "PDH (3636.7)"},
                        {"price": 3600.0, "side": "sell", "kind": "weekly_sr_anchor", "base_score": 3.85, "manual": True, "label": "📌 Điểm Tựa Tuần (3600)"},
                        {"price": 3508.0, "side": "buy", "kind": "pdl", "base_score": 3.0, "label": "PDL (3508)"},
                    ],
                },
                "BTCUSDc": {
                    "last_price": 58500.0,
                    "base_min_pool_score": 2.5,
                    "dealing_range_4h": {"macro_tf": "4h", "setup_tf": "1h", "bias_4h": "sell", "bias_1h": "sell"},
                    "avoid_zones": [],
                    "key_levels": [
                        {"price": 60000.0, "side": "sell", "kind": "weekly_sr_anchor", "base_score": 3.9, "label": "Điểm Tựa Tuần BTC (60000)"},
                        {"price": 56200.0, "side": "buy", "kind": "pwl", "base_score": 3.2, "label": "PWL (56200)"},
                    ],
                },
            },
        }
        txt = notifier.format_liquidity_map_updated_message(sample_map, source="Cập nhật đầu phiên")
        self.assertIn("CẬP NHẬT BẢN ĐỒ PLAN", txt)
        self.assertNotIn("KẾ HOẠCH GIÁ", txt)
        self.assertNotIn("<pre>", txt)
        self.assertIn("FOMC Rate Decision", txt)
        self.assertIn("XAUUSDc", txt)
        self.assertIn("BTCUSDc", txt)
        self.assertIn("Đồng thuận BUY", txt)
        self.assertIn("Đồng thuận SELL", txt)
        self.assertIn("🔼 Trên:", txt)
        self.assertIn("🔽 Dưới:", txt)
        self.assertIn("📌OB Tuần", txt)
        self.assertIn("3600", txt)

    def test_map_plan_update_dedup_and_channel_routing(self) -> None:
        import copy
        import tempfile
        from pathlib import Path

        notifier.reset_smc_plan_alert_cache()
        sample_map = copy.deepcopy(MOCK_LIQUIDITY_MAP)
        sample_map["macro_summary"] = "Bản đồ thanh khoản ca Âu"

        # 1. Tất cả symbol dùng chung 1 (token, chat_id) -> chỉ gửi đúng 1 bản tổng hợp (không spam lặp 2-7 lần)
        same_settings = Settings(
            _env_file=None,
            telegram_bot_token="SAME_TOK",
            telegram_chat_id=999,
            telegram_bot_token_btc="SAME_TOK",
            telegram_chat_id_btc=999,
            telegram_bot_token_xau="SAME_TOK",
            telegram_chat_id_xau=999,
        )
        with tempfile.TemporaryDirectory() as tmp:
            st_file = Path(tmp) / ".last_notified_map_plan.json"
            with patch.object(notifier, "dispatch_telegram_notify") as mock_dispatch:
                sent1 = notifier.notify_liquidity_map_updated(
                    same_settings, sample_map, source="Automation", digest_state_path=st_file
                )
                self.assertEqual(len(sent1), 1)
                self.assertEqual(mock_dispatch.call_count, 1)

                # Gọi lại với nội dung y hệt (chỉ đổi generated_at) -> chống trùng chặn hoàn toàn
                sample_map["generated_at"] = "2026-12-09T12:00:00+00:00"
                notifier.reset_smc_plan_alert_cache()  # Xóa RAM nhưng file digest vẫn còn
                sent_dup = notifier.notify_liquidity_map_updated(
                    same_settings, sample_map, source="Automation", digest_state_path=st_file
                )
                self.assertEqual(len(sent_dup), 0)
                self.assertEqual(mock_dispatch.call_count, 1)

                sample_map["symbols"]["XAUUSDc"]["key_levels"].append(
                    {"price": 3590.0, "side": "sell", "kind": "pmh", "label": "PMH 3590"}
                )
                sent_new = notifier.notify_liquidity_map_updated(
                    same_settings, sample_map, source="Automation", digest_state_path=st_file
                )
                self.assertEqual(len(sent_new), 1)
                self.assertIn("3590", sent_new[0])
                self.assertEqual(mock_dispatch.call_count, 2)

        # 2. Khi các mã cấu hình kênh Telegram riêng biệt -> kênh mặc định nhận full map, kênh riêng nhận đúng mã đó
        notifier.reset_smc_plan_alert_cache()
        split_settings = Settings(
            _env_file=None,
            telegram_bot_token="DEF_TOK",
            telegram_chat_id=999,
            telegram_bot_token_btc="BTC_TOK",
            telegram_chat_id_btc=111,
            telegram_bot_token_xau="XAU_TOK",
            telegram_chat_id_xau=222,
        )
        with patch.object(notifier, "dispatch_telegram_notify") as mock_dispatch:
            notifier.notify_liquidity_map_updated(split_settings, sample_map, source="Automation")
            self.assertEqual(mock_dispatch.call_count, 3)
            routes = [(c.kwargs["token"], c.kwargs["chat_id"]) for c in mock_dispatch.call_args_list]
            self.assertEqual(routes, [("DEF_TOK", 999), ("XAU_TOK", 222), ("BTC_TOK", 111)])

            # Sửa thủ công riêng 1 mã XAUUSDc trên Web UI -> chỉ bắn vào kênh XAU
            mock_dispatch.reset_mock()
            notifier.notify_liquidity_map_updated(
                split_settings, sample_map, source="Chỉnh sửa Key Level (Web UI)", changed_symbol="XAUUSDc"
            )
            self.assertEqual(mock_dispatch.call_count, 1)
            self.assertEqual(mock_dispatch.call_args.kwargs["chat_id"], 222)
            self.assertIn("XAUUSDc", mock_dispatch.call_args.args[1])
            self.assertNotIn("BTCUSDc", mock_dispatch.call_args.args[1])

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
            self.assertIn("XAU X1 - POI Retest", msg1)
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
            self.assertIn("XAU X5 - Liquidity Sweep (EQL 3.8đ)", msg_next)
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

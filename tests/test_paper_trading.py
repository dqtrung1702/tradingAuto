from dataclasses import replace
from decimal import Decimal
import unittest

try:
    from app import paper_trading
except ImportError:
    paper_trading = None


D = Decimal


def make_spec():
    assert paper_trading is not None
    return paper_trading.SymbolSpec(
        symbol="XAUUSDm",
        digits=2,
        tick_size=D("0.01"),
        volume_min=D("0.01"),
        volume_max=D("10"),
        volume_step=D("0.01"),
        contract_size=D("100"),
        currency_base="XAU",
        currency_profit="USD",
        currency_margin="USD",
        trade_calc_mode=2,
    )


def make_quote(bid="2000.00", ask="2000.50", time_msc=1, cursor="tick-1"):
    assert paper_trading is not None
    return paper_trading.Quote("XAUUSDm", time_msc, D(bid), D(ask), cursor)


class PaperTradingRuleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.assertIsNotNone(paper_trading, "paper trading domain module must exist")
        self.spec = make_spec()
        self.quote = make_quote()

    def test_buy_and_sell_use_executable_entry_quotes(self) -> None:
        self.assertEqual(paper_trading.entry_price("buy", self.quote), D("2000.50"))
        self.assertEqual(paper_trading.entry_price("sell", self.quote), D("2000.00"))

    def test_pnl_uses_executable_close_side(self) -> None:
        buy = paper_trading.PaperPosition(
            "buy-1", "XAUUSDm", "buy", D("0.10"), D("2000.50"), D("1999.00"),
            D("2002.00"), 1, D("100.025"),
        )
        sell = paper_trading.PaperPosition(
            "sell-1", "XAUUSDm", "sell", D("0.10"), D("2000.00"), D("2001.00"),
            D("1998.00"), 1, D("100"),
        )
        quote = make_quote(bid="2001.00", ask="2001.50", time_msc=2, cursor="tick-2")
        self.assertEqual(paper_trading.unrealized_pnl(buy, quote, self.spec, D("1")), D("5.000"))

        quote = make_quote(bid="1999.00", ask="1999.50", time_msc=3, cursor="tick-3")
        self.assertEqual(paper_trading.unrealized_pnl(sell, quote, self.spec, D("1")), D("5.000"))

    def test_valid_order_is_accepted(self) -> None:
        paper_trading.validate_open_order(
            "buy", D("0.10"), D("1999.00"), D("2002.00"), self.quote,
            self.spec, D("100.025"), D("1"),
        )

    def test_sl_tp_must_straddle_entry(self) -> None:
        invalid_orders = (
            ("buy", D("0.10"), D("2001.00"), D("2002.00")),
            ("sell", D("0.10"), D("1999.00"), D("1998.00")),
        )
        for side, volume, stop_loss, take_profit in invalid_orders:
            with self.subTest(side=side):
                with self.assertRaises(paper_trading.PaperTradingError):
                    paper_trading.validate_open_order(
                        side, volume, stop_loss, take_profit, self.quote, self.spec,
                        D("10000"), D("1"),
                    )

    def test_volume_must_match_symbol_step(self) -> None:
        with self.assertRaises(paper_trading.PaperTradingError):
            paper_trading.validate_open_order(
                "buy", D("0.015"), D("1999.00"), D("2002.00"), self.quote,
                self.spec, D("10000"), D("1"),
            )

    def test_prices_must_match_tick_size_and_digits(self) -> None:
        with self.assertRaises(paper_trading.PaperTradingError):
            paper_trading.validate_open_order(
                "buy", D("0.10"), D("1999.005"), D("2002.00"), self.quote,
                self.spec, D("10000"), D("1"),
            )

    def test_insufficient_margin_is_rejected(self) -> None:
        required = paper_trading.required_margin(
            self.spec, D("2000"), D("1"), D("200"), D("1"),
        )
        self.assertEqual(required, D("1000"))
        with self.assertRaises(paper_trading.PaperTradingError):
            paper_trading.validate_open_order(
                "buy", D("1"), D("1999.00"), D("2002.00"), self.quote,
                self.spec, D("999.99"), D("1"),
            )

    def test_unsupported_currency_conversion_is_rejected(self) -> None:
        with self.assertRaises(paper_trading.PaperTradingError):
            paper_trading.required_margin(
                self.spec, D("2000"), D("1"), D("200"), D("0"),
            )

    def test_unsupported_trade_calc_mode_is_rejected(self) -> None:
        unsupported = replace(self.spec, trade_calc_mode=99)
        with self.assertRaises(paper_trading.PaperTradingError):
            paper_trading.required_margin(
                unsupported, D("2000"), D("1"), D("200"), D("1"),
            )

    def test_invalid_or_crossed_quote_is_rejected(self) -> None:
        invalid_quotes = (
            make_quote(bid="0", ask="1"),
            make_quote(bid="-1", ask="1"),
            make_quote(bid="NaN", ask="1"),
            make_quote(bid="Infinity", ask="Infinity"),
            make_quote(bid="2", ask="1"),
        )
        for quote in invalid_quotes:
            with self.subTest(quote=quote):
                with self.assertRaises(paper_trading.PaperTradingError):
                    paper_trading.entry_price("buy", quote)

    def test_gap_exit_uses_first_observed_quote(self) -> None:
        position = paper_trading.PaperPosition(
            "buy-1", "XAUUSDm", "buy", D("0.10"), D("2000.50"), D("1999.00"),
            D("2002.00"), 1, D("100.025"),
        )
        gap_quote = make_quote(bid="1998.00", ask="1998.20", time_msc=2, cursor="tick-2")
        self.assertEqual(
            paper_trading.protective_exit(position, gap_quote),
            (D("1998.00"), "stop_loss"),
        )

    def test_sell_gap_exit_uses_first_observed_quote(self) -> None:
        position = paper_trading.PaperPosition(
            "sell-1", "XAUUSDm", "sell", D("0.10"), D("2000.00"), D("2001.00"),
            D("1998.00"), 1, D("100"),
        )
        gap_quote = make_quote(bid="2001.50", ask="2002.00", time_msc=2, cursor="tick-2")
        self.assertEqual(
            paper_trading.protective_exit(position, gap_quote),
            (D("2002.00"), "stop_loss"),
        )

    def test_paper_service_uses_risk_profile_be_offset_and_blocks_extension_at_macro_wall(self) -> None:
        import tempfile
        from pathlib import Path
        from types import SimpleNamespace
        from unittest.mock import MagicMock, patch
        import pandas as pd
        from app.paper_api import PaperTradingService
        from app.paper_store import PaperStore

        btc_spec = paper_trading.SymbolSpec(
            symbol="BTCUSDc",
            digits=2,
            tick_size=D("0.01"),
            volume_min=D("0.01"),
            volume_max=D("100"),
            volume_step=D("0.01"),
            contract_size=D("0.01"),
            currency_base="BTC",
            currency_profit="USC",
            currency_margin="USC",
            trade_calc_mode=0,
        )
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "btc_b7_paper_trading.sqlite3")
            store.initialize(initial_balance=D("4000"), leverage=500)
            md = MagicMock()
            md.settings = SimpleNamespace(symbol="BTCUSDc", ohlcv_dir=str(Path(tmp) / "ohlcv"), protect_manual_positions=False)
            svc = PaperTradingService(store, md, isolated_paper_label="B7")
            svc._specs["btcusdc"] = btc_spec
            svc.recovery_complete = True

            pos = paper_trading.PaperPosition(
                position_id="b7-pos-1",
                symbol="BTCUSDc",
                side="buy",
                volume=D("19.42"),
                entry_price=D("47577.15"),
                stop_loss=D("47167.91"),
                take_profit=D("48287.91"),
                opened_at_msc=1_797_180_301_000,
                margin_used=D("18.48"),
            )
            store.open_position(pos, cursor='{"time_msc":1797180301000}', origin="auto_smc")

            q_be = paper_trading.Quote(
                "BTCUSDc", 1_797_185_000_000, D("48080.00"), D("48086.40"), '{"time_msc":1797185000000}'
            )
            with patch.object(svc, "_notify_break_even"):
                svc.process_tick(q_be)
            updated_be = store.get_open_positions()[0]
            self.assertEqual(updated_be.stop_loss, D("47602.15"))

            rows = []
            for i in range(16):
                o = 47600.0 + i * 25.0
                c, h, l = o + 30.0, o + 35.0, o - 5.0
                if i == 15:
                    o, c, h, l = 47980.0, 48210.0, 48215.0, 47975.0
                rows.append({
                    "datetime": pd.Timestamp("2026-12-13 17:00:00+00:00") + pd.Timedelta(minutes=15 * i),
                    "open": o, "high": h, "low": l, "close": c,
                })
            svc._cached_15m_frames["btcusdc:15min"] = (9999999999.0, pd.DataFrame(rows))
            pmh_pool = SimpleNamespace(price=48295.0, side="sell", kind="pmh")
            q_near_tp = paper_trading.Quote(
                "BTCUSDc", 1_797_190_000_000, D("48210.00"), D("48216.40"), '{"time_msc":1797190000000}'
            )
            with (
                patch("app.liquidity_context.get_external_liquidity_pools", return_value=[pmh_pool]),
                patch("app.notifier.notify_defensive_profit_lock") as mock_def_notify,
            ):
                svc.process_tick(q_near_tp)
                after_wall = store.get_open_positions()[0]
                self.assertEqual(after_wall.take_profit, D("48287.91"))
                self.assertGreater(after_wall.stop_loss, D("47602.15"))
                self.assertEqual(mock_def_notify.call_count, 1)

                q_near_tp_2 = paper_trading.Quote(
                    "BTCUSDc", 1_797_190_020_000, D("48215.00"), D("48221.40"), '{"time_msc":1797190020000}'
                )
                svc.process_tick(q_near_tp_2)
                self.assertEqual(mock_def_notify.call_count, 1)


if __name__ == "__main__":
    unittest.main()

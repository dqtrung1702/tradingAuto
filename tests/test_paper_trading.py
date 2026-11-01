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


if __name__ == "__main__":
    unittest.main()

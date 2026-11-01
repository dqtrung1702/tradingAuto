from __future__ import annotations

from decimal import Decimal
import unittest

from app.paper_trading import PaperTradingError, SymbolSpec
from app.smc_risk import daily_loss_reached, size_volume_for_risk


D = Decimal


def make_spec() -> SymbolSpec:
    return SymbolSpec(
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


class RiskSizingTests(unittest.TestCase):
    def test_risk_volume_is_two_percent_at_stop(self) -> None:
        volume = size_volume_for_risk(
            "buy", D("2000.00"), D("1990.00"), D("10000"),
            D("0.02"), make_spec(), D("1"),
        )

        projected_loss = (D("2000.00") - D("1990.00")) * D("100") * volume
        self.assertEqual(volume, D("0.20"))
        self.assertLessEqual(projected_loss, D("10000") * D("0.02"))

    def test_risk_volume_floors_to_symbol_step(self) -> None:
        volume = size_volume_for_risk(
            "buy", D("2000.00"), D("1990.00"), D("10000"),
            D("0.01239"), make_spec(), D("1"),
        )

        self.assertEqual(volume, D("0.12"))
        self.assertLessEqual(D("10") * D("100") * volume, D("123.9"))

    def test_risk_volume_below_minimum_is_rejected(self) -> None:
        with self.assertRaises(PaperTradingError):
            size_volume_for_risk(
                "buy", D("2000.00"), D("1000.00"), D("100"),
                D("0.01"), make_spec(), D("1"),
            )

    def test_risk_volume_rejects_non_finite_or_invalid_inputs(self) -> None:
        invalid_cases = (
            ("buy", D("2000"), D("1990"), D("NaN"), D("0.02"), make_spec(), D("1")),
            ("buy", D("2000"), D("1990"), D("10000"), D("0"), make_spec(), D("1")),
            ("buy", D("2000"), D("1990"), D("10000"), D("0.02"), make_spec(), D("Infinity")),
            ("buy", D("2000"), D("2000"), D("10000"), D("0.02"), make_spec(), D("1")),
            ("hold", D("2000"), D("1990"), D("10000"), D("0.02"), make_spec(), D("1")),
        )
        for args in invalid_cases:
            with self.subTest(args=args):
                with self.assertRaises(PaperTradingError):
                    size_volume_for_risk(*args)


class DailyLossTests(unittest.TestCase):
    def test_daily_loss_limit_trips_at_two_percent(self) -> None:
        self.assertTrue(daily_loss_reached(D("10000"), D("9800")))

    def test_daily_loss_limit_does_not_trip_below_boundary(self) -> None:
        self.assertFalse(daily_loss_reached(D("10000"), D("9800.01")))

    def test_daily_loss_limit_does_not_treat_profit_as_loss(self) -> None:
        self.assertFalse(daily_loss_reached(D("10000"), D("10200")))


if __name__ == "__main__":
    unittest.main()

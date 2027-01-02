from __future__ import annotations

from decimal import Decimal
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from app.paper_store import PaperPosition, PaperStore, PaperTrade

D = Decimal


def make_position(position_id: str = "p1", side: str = "buy") -> PaperPosition:
    return PaperPosition(
        position_id=position_id,
        symbol="XAUUSDm",
        side=side,
        volume=D("0.10"),
        entry_price=D("2000"),
        stop_loss=D("1990") if side == "buy" else D("2010"),
        take_profit=D("2020") if side == "buy" else D("1980"),
        opened_at_msc=1_000,
        margin_used=D("100"),
    )


class PartialCloseAccountingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db_path = Path(self.tmp.name) / "paper.sqlite3"
        self.store = PaperStore(self.db_path)
        self.store.initialize()

    def _open_and_partial(self, side: str = "buy") -> None:
        self.store.open_position(make_position(side=side))
        self.store.realize_partial_close(
            "p1",
            D("0.05"),
            D("10"),
            D("2000"),
            D("2030"),
            partial_exit_price=D("2010"),
            partial_closed_at_msc=2_000,
        )

    def _runner_trade(self, pnl: str = "20", exit_price: str = "2020") -> PaperTrade:
        runner = self.store.get_open_positions()[0]
        return PaperTrade(
            position=runner,
            exit_price=D(exit_price),
            closed_at_msc=5_000,
            reason="take_profit",
            realized_pnl=D(pnl),
        )

    def test_balance_credits_partial_once_and_runner_once(self) -> None:
        self._open_and_partial()
        self.assertEqual(self.store.get_account().balance, D("510"))
        self.store.close_position("p1", self._runner_trade("20"))
        self.assertEqual(self.store.get_account().balance, D("530"))

    def test_closed_trade_records_total_pnl_total_volume_and_weighted_exit(self) -> None:
        self._open_and_partial()
        self.store.close_position("p1", self._runner_trade("20", "2020"))
        closed = self.store.get_history()[0]
        self.assertEqual(closed.realized_pnl, D("30"))
        self.assertEqual(closed.position.volume, D("0.10"))
        self.assertEqual(closed.exit_price, D("2015"))

    def test_sell_side_symmetry(self) -> None:
        self._open_and_partial(side="sell")
        runner = self.store.get_open_positions()[0]
        trade = PaperTrade(
            position=runner,
            exit_price=D("1980"),
            closed_at_msc=5_000,
            reason="take_profit",
            realized_pnl=D("20"),
        )
        self.store.close_position("p1", trade)
        closed = self.store.get_history()[0]
        self.assertEqual(closed.realized_pnl, D("30"))
        self.assertEqual(closed.position.volume, D("0.10"))

    def test_trade_without_partial_is_recorded_unchanged(self) -> None:
        self.store.open_position(make_position())
        trade = PaperTrade(
            position=make_position(),
            exit_price=D("2020"),
            closed_at_msc=5_000,
            reason="take_profit",
            realized_pnl=D("20"),
        )
        self.store.close_position("p1", trade)
        self.assertEqual(self.store.get_history()[0], trade)

    def test_sum_of_closed_pnl_matches_balance_change(self) -> None:
        self._open_and_partial()
        self.store.close_position("p1", self._runner_trade("20"))
        total = sum((t.realized_pnl for t in self.store.get_history()), D("0"))
        self.assertEqual(self.store.get_account().balance - D("500"), total)

    def test_two_partials_accumulate(self) -> None:
        self.store.open_position(make_position())
        self.store.realize_partial_close("p1", D("0.06"), D("4"), D("2000"), D("2030"), partial_exit_price=D("2010"), partial_closed_at_msc=2_000)
        self.store.realize_partial_close("p1", D("0.03"), D("3"), D("2000"), D("2030"), partial_exit_price=D("2020"), partial_closed_at_msc=3_000)
        runner = self.store.get_open_positions()[0]
        trade = PaperTrade(position=runner, exit_price=D("2030"), closed_at_msc=5_000, reason="take_profit", realized_pnl=D("9"))
        self.store.close_position("p1", trade)
        closed = self.store.get_history()[0]
        self.assertEqual(closed.realized_pnl, D("16"))
        self.assertEqual(closed.position.volume, D("0.10"))


class PartialEquityAdjustmentTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = PaperStore(Path(self.tmp.name) / "paper.sqlite3")
        self.store.initialize()
        self.store.open_position(make_position())
        self.store.realize_partial_close("p1", D("0.05"), D("10"), D("2000"), D("2030"), partial_exit_price=D("2010"), partial_closed_at_msc=2_000)

    def _historical_balance(self, ts: int) -> Decimal:
        balance = self.store.get_account().balance
        balance -= sum((t.realized_pnl for t in self.store.get_history_closed_since(ts + 1)), D("0"))
        return balance - self.store.partial_pnl_adjustment_after(ts)

    def test_open_position_partial_after_checkpoint_is_excluded(self) -> None:
        self.assertEqual(self._historical_balance(1_500), D("500"))

    def test_open_position_partial_before_checkpoint_is_included(self) -> None:
        self.assertEqual(self._historical_balance(2_500), D("510"))

    def test_closed_position_checkpoints_between_partial_and_close(self) -> None:
        runner = self.store.get_open_positions()[0]
        self.store.close_position(
            "p1",
            PaperTrade(position=runner, exit_price=D("2020"), closed_at_msc=5_000, reason="take_profit", realized_pnl=D("20")),
        )
        self.assertEqual(self._historical_balance(1_500), D("500"))
        self.assertEqual(self._historical_balance(3_000), D("510"))
        self.assertEqual(self._historical_balance(6_000), D("530"))

    def test_adjustment_zero_without_lifecycle_table(self) -> None:
        other = PaperStore(Path(self.tmp.name) / "plain.sqlite3")
        other.initialize()
        self.assertEqual(other.partial_pnl_adjustment_after(0), D("0"))


class LifecyclePersistenceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db_path = Path(self.tmp.name) / "paper.sqlite3"
        self.store = PaperStore(self.db_path)
        self.store.initialize()
        self.store.open_position(make_position())

    def test_unknown_position_returns_none(self) -> None:
        self.assertIsNone(self.store.get_position_lifecycle("missing"))

    def test_uninitialized_store_has_no_lifecycle_state(self) -> None:
        store = PaperStore(Path(self.tmp.name) / "uninitialized.sqlite3")
        self.assertIsNone(store.get_position_lifecycle("p1"))

    def test_lifecycle_database_errors_are_not_reported_as_missing_state(self) -> None:
        with patch.object(
            self.store,
            "_connection",
            side_effect=sqlite3.OperationalError("database is locked"),
        ):
            with self.assertRaisesRegex(sqlite3.OperationalError, "database is locked"):
                self.store.get_position_lifecycle("p1")

    def test_flags_survive_new_store_instance(self) -> None:
        self.store.save_position_lifecycle("p1", tp_extensions=2, defensive_locked=True, initial_risk=D("10"))
        self.store.realize_partial_close("p1", D("0.05"), D("10"), D("2000"), D("2030"), partial_exit_price=D("2010"), partial_closed_at_msc=2_000)
        reopened = PaperStore(self.db_path)
        reopened.initialize()
        row = reopened.get_position_lifecycle("p1")
        self.assertTrue(row["partial_tp_done"])
        self.assertEqual(row["tp_extensions"], 2)
        self.assertTrue(row["defensive_locked"])
        self.assertEqual(row["initial_risk"], D("10"))

    def test_partial_save_does_not_reset_other_fields(self) -> None:
        self.store.save_position_lifecycle("p1", tp_extensions=1)
        self.store.save_position_lifecycle("p1", defensive_locked=True)
        row = self.store.get_position_lifecycle("p1")
        self.assertEqual(row["tp_extensions"], 1)
        self.assertTrue(row["defensive_locked"])
        self.assertFalse(row["partial_tp_done"])

    def test_existing_databases_gain_table_without_altering_old_tables(self) -> None:
        with sqlite3.connect(self.db_path) as conn:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(closed_trades)").fetchall()}
        conn.close()
        self.assertNotIn("initial_volume", cols)


class ServiceHydrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = PaperStore(Path(self.tmp.name) / "paper.sqlite3")
        self.store.initialize()
        self.store.open_position(make_position())

    def _bare_service(self):
        from app.paper_api import PaperTradingService

        service = PaperTradingService.__new__(PaperTradingService)
        service.store = self.store
        service._paper_tp_extensions = {}
        service._paper_tp_ext_attempts = {}
        service._paper_partial_done = set()
        service._paper_defensive_locked = set()
        service._paper_initial_risks = {}
        service._lifecycle_hydrated = set()
        return service

    def test_flags_restored_after_restart(self) -> None:
        self.store.save_position_lifecycle("p1", tp_extensions=2, defensive_locked=True, initial_risk=D("10"))
        self.store.realize_partial_close("p1", D("0.05"), D("10"), D("2000"), D("2030"), partial_exit_price=D("2010"), partial_closed_at_msc=2_000)
        service = self._bare_service()
        position = self.store.get_open_positions()[0]
        risk = service._capture_initial_risk(position)
        self.assertEqual(risk, D("10"))
        self.assertIn("p1", service._paper_partial_done)
        self.assertIn("p1", service._paper_defensive_locked)
        self.assertEqual(service._paper_tp_extensions["p1"], 2)

    def test_initial_risk_is_persisted_on_first_capture(self) -> None:
        service = self._bare_service()
        service._capture_initial_risk(self.store.get_open_positions()[0])
        self.assertEqual(self.store.get_position_lifecycle("p1")["initial_risk"], D("10"))

    def test_breakeven_sl_does_not_overwrite_persisted_initial_risk(self) -> None:
        service = self._bare_service()
        service._capture_initial_risk(self.store.get_open_positions()[0])
        self.store.update_position_stop_loss("p1", D("2000.5"))
        restarted = self._bare_service()
        self.assertEqual(restarted._capture_initial_risk(self.store.get_open_positions()[0]), D("10"))

    def test_clear_tracking_allows_rehydration_state_reset(self) -> None:
        service = self._bare_service()
        service._capture_initial_risk(self.store.get_open_positions()[0])
        service._clear_paper_position_tracking("p1")
        self.assertNotIn("p1", service._lifecycle_hydrated)

    def test_partial_done_not_mutated_when_realize_partial_close_fails(self) -> None:
        from types import SimpleNamespace
        from unittest.mock import patch
        import pandas as pd
        from app.paper_trading import Quote, SymbolSpec

        spec = SymbolSpec(
            symbol="XAUUSDc",
            digits=2,
            tick_size=D("0.01"),
            contract_size=D("100"),
            volume_min=D("0.01"),
            volume_step=D("0.01"),
            volume_max=D("100"),
            currency_base="XAU",
            currency_profit="USD",
            currency_margin="USD",
            trade_calc_mode=0,
        )
        pos = PaperPosition(
            position_id="p_err",
            symbol="XAUUSDc",
            side="buy",
            volume=D("0.10"),
            entry_price=D("2000.00"),
            stop_loss=D("1990.00"),
            take_profit=D("2020.00"),
            opened_at_msc=1_000,
            margin_used=D("100"),
        )
        self.store.open_position(pos, origin="auto_smc")
        service = self._bare_service()
        service._lock = __import__("threading").RLock()
        service._quotes = {}
        service.isolated_paper_label = None
        service._resolve_settings = lambda: SimpleNamespace(protect_manual_positions=True)
        service._get_supported_spec = lambda _sym: spec
        service._currency_to_usd = lambda _ccy, _ts, live=False: D("1")
        service._get_paper_momentum_frame = lambda _sym, origin="manual", ref_time_msc=None: pd.DataFrame()
        service._paper_opposing_htf_levels = lambda _sym, _side, htf_frame=None: []
        service._update_watchlist = lambda: None

        quote = Quote(
            symbol="XAUUSDc",
            bid=D("2018.00"),
            ask=D("2018.20"),
            time_msc=20_000,
            cursor="20000",
        )
        with (
            patch("app.paper_api.check_momentum_tp_extension", return_value=(True, D("2008.00"), D("2030.00"), "ext")),
            patch.object(self.store, "realize_partial_close", side_effect=RuntimeError("db locked")),
        ):
            service.process_tick(quote)

        self.assertNotIn("p_err", service._paper_partial_done)


if __name__ == "__main__":
    unittest.main()

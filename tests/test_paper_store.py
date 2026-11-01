from __future__ import annotations

from contextlib import closing
import os
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
import sqlite3
import threading
import tempfile
import unittest
from unittest.mock import patch

try:
    from app import paper_store
except ImportError:
    paper_store = None

from app.config import Settings


D = Decimal


def settings_without_environment() -> Settings:
    with patch.dict(os.environ, {}, clear=True):
        if hasattr(Settings, "model_config"):
            return Settings(_env_file=None)
        return Settings()


def make_position(position_id: str = "position-1") -> paper_store.PaperPosition:
    return paper_store.PaperPosition(
        position_id=position_id,
        symbol="XAUUSDm",
        side="buy",
        volume=D("0.10"),
        entry_price=D("2000.50"),
        stop_loss=D("1999.00"),
        take_profit=D("2002.00"),
        opened_at_msc=1,
        margin_used=D("100.025"),
    )


def make_trade(position: paper_store.PaperPosition, pnl: str = "15") -> paper_store.PaperTrade:
    return paper_store.PaperTrade(
        position=position,
        exit_price=D("2002.00"),
        closed_at_msc=2,
        reason="take_profit",
        realized_pnl=D(pnl),
    )


class PaperStoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.assertIsNotNone(paper_store, "paper store module must exist")
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.db_path = Path(self.temp_dir.name) / "paper.sqlite3"
        self.store = paper_store.PaperStore(self.db_path)
        self.store.initialize()

    def test_db_path_setting_is_available(self) -> None:
        self.assertEqual(settings_without_environment().paper_db_path, "data/paper_trading.sqlite3")

    def test_initialize_seeds_500_usd_and_1_to_200_once(self) -> None:
        self.store.open_position(make_position())
        self.store.close_position("position-1", make_trade(make_position(), "12.50"))

        self.store.initialize(initial_balance=D("999"), leverage=50)

        account = self.store.get_account()
        self.assertEqual(account.balance, D("512.50"))
        self.assertEqual(account.leverage, D("200"))

    def test_positions_and_history_survive_reopen(self) -> None:
        self.store.open_position(make_position())
        self.store.close_position("position-1", make_trade(make_position()))

        reopened = paper_store.PaperStore(self.db_path)
        reopened.initialize()

        self.assertEqual(reopened.get_account().balance, D("515"))
        self.assertEqual(reopened.get_open_positions(), [])
        self.assertEqual(reopened.get_history()[0], make_trade(make_position()))

    def test_close_position_is_atomic(self) -> None:
        position = make_position()
        self.store.open_position(position)
        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.execute(
                """
                CREATE TRIGGER reject_closed_trade
                BEFORE INSERT ON closed_trades
                BEGIN
                    SELECT RAISE(ABORT, 'forced write failure');
                END
                """
            )

        with self.assertRaises(sqlite3.IntegrityError):
            self.store.close_position(position.position_id, make_trade(position))

        self.assertEqual(self.store.get_account().balance, D("500"))
        self.assertEqual(self.store.get_open_positions(), [position])
        self.assertEqual(self.store.get_history(), [])

    def test_open_position_and_tick_cursor_are_atomic(self) -> None:
        cursor = '{"time_msc":10,"bid":"2000.00","ask":"2000.50","flags":4}'
        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.execute(
                """
                CREATE TRIGGER reject_tick_cursor
                BEFORE INSERT ON tick_cursors
                BEGIN
                    SELECT RAISE(ABORT, 'forced write failure');
                END
                """
            )

        with self.assertRaises(sqlite3.IntegrityError):
            self.store.open_position(make_position(), cursor=cursor)

        self.assertEqual(self.store.get_open_positions(), [])
        self.assertIsNone(self.store.get_tick_cursor("XAUUSDm"))

    def test_close_already_closed_position_fails(self) -> None:
        position = make_position()
        trade = make_trade(position)
        self.store.open_position(position)
        self.store.close_position(position.position_id, trade)

        with self.assertRaises(paper_store.PaperTradingError):
            self.store.close_position(position.position_id, trade)

        self.assertEqual(self.store.get_account().balance, D("515"))
        self.assertEqual(len(self.store.get_history()), 1)

    def test_close_rejects_non_finite_realized_pnl(self) -> None:
        position = make_position()
        self.store.open_position(position)
        invalid_trade = replace(make_trade(position), realized_pnl=D("NaN"))

        with self.assertRaises(paper_store.PaperTradingError):
            self.store.close_position(position.position_id, invalid_trade)

        self.assertEqual(self.store.get_account().balance, D("500"))
        self.assertEqual(self.store.get_open_positions(), [position])
        self.assertEqual(self.store.get_history(), [])

    def test_tick_cursor_persists(self) -> None:
        cursor = '{"time_msc":10,"bid":"2000.00","ask":"2000.50","flags":4}'
        self.store.set_tick_cursor("XAUUSDm", cursor)

        reopened = paper_store.PaperStore(self.db_path)
        reopened.initialize()

        self.assertEqual(reopened.get_tick_cursor("XAUUSDm"), cursor)

    def test_auto_state_defaults_off(self) -> None:
        state = self.store.get_auto_state()

        self.assertEqual(
            state,
            paper_store.PaperAutoState(
                enabled=False,
                setup_json=None,
                baseline_date=None,
                baseline_equity=None,
            ),
        )

    def test_auto_state_and_daily_baseline_survive_reopen(self) -> None:
        first_position = make_position("closed-position")
        self.store.open_position(first_position)
        self.store.close_position(first_position.position_id, make_trade(first_position, "12.50"))
        open_position = make_position("open-position")
        self.store.open_position(open_position)
        cursor = '{"time_msc":10,"bid":"2000.00","ask":"2000.50","flags":4}'
        self.store.set_tick_cursor("XAUUSDm", cursor)
        state = paper_store.PaperAutoState(
            enabled=True,
            setup_json='{"side":"buy","status":"waiting"}',
            baseline_date="2026-10-28",
            baseline_equity=D("512.50"),
        )
        self.store.save_auto_state(state)

        reopened = paper_store.PaperStore(self.db_path)
        reopened.initialize()

        self.assertEqual(reopened.get_auto_state(), state)
        self.assertEqual(reopened.get_account(), self.store.get_account())
        self.assertEqual(reopened.get_open_positions(), [open_position])
        self.assertEqual(reopened.get_history(), [make_trade(first_position, "12.50")])
        self.assertEqual(reopened.get_tick_cursor("XAUUSDm"), cursor)

    def test_auto_state_enabled_requires_daily_baseline(self) -> None:
        incomplete_states = (
            paper_store.PaperAutoState(True, '{"side":"buy"}', None, None),
            paper_store.PaperAutoState(True, '{"side":"buy"}', "2026-10-28", None),
            paper_store.PaperAutoState(True, '{"side":"buy"}', None, D("500")),
            paper_store.PaperAutoState(True, '{"side":"buy"}', "", D("500")),
        )

        for state in incomplete_states:
            with self.subTest(state=state):
                with self.assertRaisesRegex(
                    paper_store.PaperTradingError,
                    "Enabled auto trading requires a daily baseline",
                ):
                    self.store.save_auto_state(state)

                reopened = paper_store.PaperStore(self.db_path)
                reopened.initialize()
                self.assertFalse(reopened.get_auto_state().enabled)

    def test_auto_state_enabled_rejects_whitespace_baseline_date(self) -> None:
        state = paper_store.PaperAutoState(
            True,
            '{"side":"buy"}',
            " \t\n ",
            D("500"),
        )

        with self.assertRaisesRegex(
            paper_store.PaperTradingError,
            "Enabled auto trading requires a daily baseline",
        ):
            self.store.save_auto_state(state)

        self.assertFalse(self.store.get_auto_state().enabled)

    def test_closed_history_since_timestamp_is_ordered_and_bounded(self) -> None:
        for position_id, closed_at in (
            ("trade-1", 10),
            ("trade-2", 30),
            ("trade-3", 20),
        ):
            position = replace(make_position(position_id), opened_at_msc=closed_at - 1)
            self.store.open_position(position)
            self.store.close_position(
                position_id,
                replace(make_trade(position), closed_at_msc=closed_at),
            )

        trades = self.store.get_history_closed_since(20)

        self.assertEqual(
            [trade.position.position_id for trade in trades],
            ["trade-3", "trade-2"],
        )

    def test_positions_active_at_timestamp_includes_open_and_closed_positions(self) -> None:
        closed_position = replace(make_position("closed-position"), opened_at_msc=10)
        self.store.open_position(closed_position)
        self.store.close_position(
            closed_position.position_id,
            replace(make_trade(closed_position), closed_at_msc=30),
        )
        current_position = replace(make_position("open-position"), opened_at_msc=15)
        self.store.open_position(current_position)

        positions = self.store.get_positions_active_at(20)

        self.assertEqual(positions, [closed_position, current_position])

    def test_concurrent_open_position_attempts_allow_only_one(self) -> None:
        barrier = threading.Barrier(2)
        outcomes: list[str] = []

        def open_position(position_id: str) -> None:
            barrier.wait()
            try:
                self.store.open_position(make_position(position_id))
            except paper_store.PaperTradingError:
                outcomes.append("rejected")
            else:
                outcomes.append("opened")

        threads = [
            threading.Thread(target=open_position, args=(f"position-{index}",))
            for index in range(2)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertCountEqual(outcomes, ["opened", "rejected"])
        self.assertEqual(len(self.store.get_open_positions()), 1)


if __name__ == "__main__":
    unittest.main()

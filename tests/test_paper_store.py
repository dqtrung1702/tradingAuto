from __future__ import annotations

from contextlib import closing
import os
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
import sqlite3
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
        symbol="XAUUSD",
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
        self.assertIsNone(self.store.get_tick_cursor("XAUUSD"))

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
        self.store.set_tick_cursor("XAUUSD", cursor)

        reopened = paper_store.PaperStore(self.db_path)
        reopened.initialize()

        self.assertEqual(reopened.get_tick_cursor("XAUUSD"), cursor)


if __name__ == "__main__":
    unittest.main()

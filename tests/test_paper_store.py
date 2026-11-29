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


def make_cycle(cycle_id: str = "cycle-1") -> paper_store.PaperScalpCycle:
    return paper_store.PaperScalpCycle(
        cycle_id=cycle_id,
        symbol="XAUUSDm",
        side="buy",
        stop_loss=D("1999.00"),
        frozen_atr=D("1.00"),
        initial_equity=D("500"),
        risk_budget=D("10"),
        take_profit=D("2002.00"),
        fill_count=1,
        opened_at_msc=1,
        status="active",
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

    def test_selected_symbol_defaults_to_none(self) -> None:
        self.assertIsNone(self.store.get_selected_symbol())

    def test_selected_symbol_survives_reopen(self) -> None:
        self.store.save_selected_symbol("EURUSD")

        reopened = paper_store.PaperStore(self.db_path)
        reopened.initialize()

        self.assertEqual(reopened.get_selected_symbol(), "EURUSD")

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


    def test_scalp_cycle_schema_is_created_for_fresh_and_existing_databases(self) -> None:
        fresh_path = Path(self.temp_dir.name) / "fresh.sqlite3"
        fresh = paper_store.PaperStore(fresh_path)
        fresh.initialize()
        with closing(sqlite3.connect(fresh_path)) as connection:
            fresh_tables = {
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )
            }
        self.assertIn("paper_auto_cycles", fresh_tables)
        self.assertIn("paper_position_owners", fresh_tables)

        legacy = make_position("legacy-before-migration")
        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.execute("DROP TABLE paper_position_owners")
            connection.execute("DROP INDEX idx_paper_one_active_scalp_cycle")
            connection.execute("DROP TABLE paper_auto_cycles")
            connection.commit()
            connection.execute(
                f"INSERT INTO open_positions ({paper_store._POSITION_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                paper_store._position_values(legacy),
            )
            connection.commit()
        self.store.initialize()
        self.assertEqual(self.store.get_open_positions(), [legacy])
        with closing(sqlite3.connect(self.db_path)) as connection:
            existing_tables = {
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )
            }
        self.assertIn("paper_auto_cycles", existing_tables)
        self.assertIn("paper_position_owners", existing_tables)

    def test_active_scalp_cycle_and_membership_survive_reopen(self) -> None:
        cycle = make_cycle()
        first = make_position("scalp-1")
        self.store.open_scalp_cycle(cycle, first, cursor="cursor-1")
        second = replace(make_position("scalp-2"), opened_at_msc=2)
        self.store.add_scalp_cycle_position(cycle.cycle_id, second, cursor="cursor-2")

        reopened = paper_store.PaperStore(self.db_path)
        reopened.initialize()

        self.assertEqual(
            reopened.get_active_scalp_cycle(),
            replace(cycle, fill_count=2),
        )
        self.assertEqual(
            reopened.get_scalp_cycle_positions(cycle.cycle_id), [first, second]
        )
        self.assertEqual(reopened.get_tick_cursor("XAUUSDm"), "cursor-2")
        self.assertEqual(reopened.get_position_origin(first.position_id), "auto_scalp")
        self.assertEqual(reopened.get_position_origin(second.position_id), "auto_scalp")

    def test_no_active_scalp_cycle_returns_none(self) -> None:
        self.assertIsNone(self.store.get_active_scalp_cycle())

    def test_cycle_id_and_position_membership_are_unique(self) -> None:
        cycle = make_cycle()
        first = make_position("scalp-1")
        self.store.open_scalp_cycle(cycle, first, cursor="cursor-1")

        with self.assertRaises(paper_store.PaperTradingError):
            self.store.open_scalp_cycle(cycle, make_position("scalp-2"), cursor="cursor-2")
        with self.assertRaises(paper_store.PaperTradingError):
            self.store.add_scalp_cycle_position(
                cycle.cycle_id, first, cursor="cursor-3"
            )
        with closing(sqlite3.connect(self.db_path)) as connection:
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute(
                    """
                    INSERT INTO paper_position_owners (
                        position_id, origin, cycle_id, fill_index
                    ) VALUES ('other-position', 'auto_scalp', ?, 1)
                    """,
                    (cycle.cycle_id,),
                )

        self.assertEqual(self.store.get_scalp_cycle_positions(cycle.cycle_id), [first])
        self.assertEqual(self.store.get_tick_cursor("XAUUSDm"), "cursor-1")

    def test_open_scalp_cycle_rejects_invalid_metadata(self) -> None:
        position = make_position()
        invalid_cycles = (
            replace(make_cycle(), cycle_id=""),
            replace(make_cycle(), symbol=""),
            replace(make_cycle(), side="hold"),
            replace(make_cycle(), frozen_atr=D("0")),
            replace(make_cycle(), initial_equity=D("NaN")),
            replace(make_cycle(), risk_budget=D("10.01")),
            replace(make_cycle(), fill_count=0),
            replace(make_cycle(), opened_at_msc=-1),
            replace(make_cycle(), status="closed"),
            replace(make_cycle(), stop_loss=D("0")),
        )
        for invalid_cycle in invalid_cycles:
            with self.subTest(cycle=invalid_cycle):
                with self.assertRaises(paper_store.PaperTradingError):
                    self.store.open_scalp_cycle(
                        invalid_cycle, position, cursor="cursor"
                    )
        self.assertEqual(self.store.get_open_positions(), [])
        self.assertIsNone(self.store.get_active_scalp_cycle())

    def test_open_scalp_cycle_is_atomic_with_position_membership_and_cursor(self) -> None:
        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.execute(
                """
                CREATE TRIGGER reject_scalp_owner
                BEFORE INSERT ON paper_position_owners
                BEGIN
                    SELECT RAISE(ABORT, 'forced write failure');
                END
                """
            )
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.open_scalp_cycle(
                make_cycle(), make_position(), cursor="cursor"
            )
        self.assertIsNone(self.store.get_active_scalp_cycle())
        self.assertEqual(self.store.get_open_positions(), [])
        self.assertIsNone(self.store.get_tick_cursor("XAUUSDm"))

    def test_add_scalp_position_and_fill_count_are_atomic(self) -> None:
        cycle = make_cycle()
        first = make_position("scalp-1")
        self.store.open_scalp_cycle(cycle, first, cursor="cursor-1")
        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.execute(
                """
                CREATE TRIGGER reject_second_scalp_owner
                BEFORE INSERT ON paper_position_owners
                WHEN NEW.position_id = 'scalp-2'
                BEGIN
                    SELECT RAISE(ABORT, 'forced write failure');
                END
                """
            )

        with self.assertRaises(sqlite3.IntegrityError):
            self.store.add_scalp_cycle_position(
                cycle.cycle_id, make_position("scalp-2"), cursor="cursor-2"
            )
        self.assertEqual(self.store.get_active_scalp_cycle(), cycle)
        self.assertEqual(self.store.get_scalp_cycle_positions(cycle.cycle_id), [first])
        self.assertEqual(self.store.get_tick_cursor("XAUUSDm"), "cursor-1")

    def test_cycle_protection_updates_all_open_legs_atomically(self) -> None:
        cycle = make_cycle()
        first = make_position("scalp-1")
        second = make_position("scalp-2")
        self.store.open_scalp_cycle(cycle, first, cursor="cursor-1")
        self.store.add_scalp_cycle_position(cycle.cycle_id, second, cursor="cursor-2")
        with self.assertRaises(paper_store.PaperTradingError):
            self.store.update_scalp_cycle_protection(
                cycle.cycle_id, D("2001.00"), D("2003.00")
            )

        self.store.update_scalp_cycle_protection(
            cycle.cycle_id, D("1998.50"), D("2003.00")
        )
        protected = [
            replace(first, stop_loss=D("1998.50"), take_profit=D("2003.00")),
            replace(second, stop_loss=D("1998.50"), take_profit=D("2003.00")),
        ]
        self.assertEqual(self.store.get_scalp_cycle_positions(cycle.cycle_id), protected)

        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.execute(
                """
                CREATE TRIGGER reject_cycle_protection
                BEFORE UPDATE OF stop_loss ON open_positions
                BEGIN
                    SELECT RAISE(ABORT, 'forced write failure');
                END
                """
            )
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.update_scalp_cycle_protection(
                cycle.cycle_id, D("1998.00"), D("2004.00")
            )
        self.assertEqual(self.store.get_scalp_cycle_positions(cycle.cycle_id), protected)
        self.assertEqual(
            self.store.get_active_scalp_cycle(),
            replace(cycle, fill_count=2, stop_loss=D("1998.50"), take_profit=D("2003.00")),
        )

    def test_close_scalp_cycle_requires_exact_open_membership(self) -> None:
        cycle = make_cycle()
        first = make_position("scalp-1")
        second = make_position("scalp-2")
        self.store.open_scalp_cycle(cycle, first, cursor="cursor-1")
        self.store.add_scalp_cycle_position(cycle.cycle_id, second, cursor="cursor-2")

        with self.assertRaises(paper_store.PaperTradingError):
            self.store.close_position(first.position_id, make_trade(first))
        with self.assertRaises(paper_store.PaperTradingError):
            self.store.close_scalp_cycle(
                cycle.cycle_id, [make_trade(first)], closed_at_msc=3
            )
        mismatched = replace(make_trade(second), position=make_position("unrelated"))
        with self.assertRaises(paper_store.PaperTradingError):
            self.store.close_scalp_cycle(
                cycle.cycle_id, [make_trade(first), mismatched], closed_at_msc=3
            )
        self.assertEqual(self.store.get_account().balance, D("500"))
        self.assertEqual(self.store.get_active_scalp_cycle(), replace(cycle, fill_count=2))
        self.assertEqual(len(self.store.get_open_positions()), 2)

    def test_close_scalp_cycle_is_atomic_and_updates_balance_once(self) -> None:
        cycle = make_cycle()
        first = make_position("scalp-1")
        second = make_position("scalp-2")
        self.store.open_scalp_cycle(cycle, first, cursor="cursor-1")
        self.store.add_scalp_cycle_position(cycle.cycle_id, second, cursor="cursor-2")
        trades = [
            replace(make_trade(first, "7.25"), closed_at_msc=3),
            replace(make_trade(second, "-2.00"), closed_at_msc=3),
        ]
        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.execute(
                """
                CREATE TRIGGER reject_scalp_close
                BEFORE INSERT ON closed_trades
                BEGIN
                    SELECT RAISE(ABORT, 'forced write failure');
                END
                """
            )
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.close_scalp_cycle(cycle.cycle_id, trades, closed_at_msc=3)
        self.assertEqual(self.store.get_account().balance, D("500"))
        self.assertEqual(self.store.get_open_positions(), [first, second])
        self.assertEqual(self.store.get_history(), [])
        self.assertEqual(self.store.get_active_scalp_cycle(), replace(cycle, fill_count=2))

        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.execute("DROP TRIGGER reject_scalp_close")
        self.store.close_scalp_cycle(cycle.cycle_id, trades, closed_at_msc=3)
        self.assertIsNone(self.store.get_active_scalp_cycle())
        with closing(sqlite3.connect(self.db_path)) as connection:
            closed = connection.execute(
                """
                SELECT fill_count, status, closed_at_msc, close_reason, realized_pnl
                FROM paper_auto_cycles WHERE cycle_id = ?
                """,
                (cycle.cycle_id,),
            ).fetchone()
        self.assertEqual(tuple(closed), (2, "closed", 3, "take_profit", "5.25"))
        self.assertEqual(self.store.get_open_positions(), [])
        self.assertEqual(self.store.get_account().balance, D("505.25"))
        self.assertEqual(len(self.store.get_history()), 2)
        self.assertEqual(self.store.get_position_origin(first.position_id), "auto_scalp")

    def test_manual_positions_coexist_only_with_explicit_scalp_members(self) -> None:
        cycle = make_cycle()
        manual_position = make_position("manual-1")
        self.store.open_position(manual_position, origin="manual")
        scalp_position = make_position("scalp-1")
        self.store.open_scalp_cycle(cycle, scalp_position, cursor="cursor-1")
        self.assertEqual(self.store.get_position_origin(manual_position.position_id), "manual")
        with self.assertRaises(paper_store.PaperTradingError):
            self.store.open_position(make_position("manual-2"), origin="manual")
        with self.assertRaises(paper_store.PaperTradingError):
            self.store.open_position(make_position("smc-1"), origin="auto_smc")
        with self.assertRaises(paper_store.PaperTradingError):
            self.store.open_position(make_position("scalp-generic"), origin="auto_scalp")

    def test_legacy_positions_are_unknown_and_block_scalp_start(self) -> None:
        legacy = make_position("legacy-position")
        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.execute(
                f"INSERT INTO open_positions ({paper_store._POSITION_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                paper_store._position_values(legacy),
            )
            connection.commit()
        self.assertEqual(self.store.get_position_origin(legacy.position_id), "legacy")
        with self.assertRaises(paper_store.PaperTradingError):
            self.store.open_scalp_cycle(make_cycle(), make_position("scalp-1"), "cursor")
        with self.assertRaises(paper_store.PaperTradingError):
            self.store.open_position(make_position("manual-1"), origin="manual")


    def test_add_scalp_fill_and_protection_update_are_atomic(self) -> None:
        cycle = make_cycle()
        first = make_position("atomic-first")
        second = replace(
            make_position("atomic-second"),
            entry_price=D("2000.25"),
            take_profit=D("2003.00"),
        )
        self.store.open_scalp_cycle(cycle, first, cursor="cursor-1")
        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.execute(
                """
                CREATE TRIGGER reject_cycle_tp_update
                BEFORE UPDATE OF take_profit ON open_positions
                BEGIN
                    SELECT RAISE(ABORT, 'forced protection update failure');
                END
                """
            )

        with self.assertRaises(sqlite3.IntegrityError):
            self.store.add_scalp_cycle_position(
                cycle.cycle_id,
                second,
                cursor="cursor-2",
                take_profit=D("2003.00"),
            )

        self.assertEqual(self.store.get_open_positions(), [first])
        self.assertEqual(self.store.get_active_scalp_cycle(), cycle)
        self.assertEqual(self.store.get_tick_cursor("XAUUSDm"), "cursor-1")

        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.execute("DROP TRIGGER reject_cycle_tp_update")
        self.store.add_scalp_cycle_position(
            cycle.cycle_id,
            second,
            cursor="cursor-2",
            take_profit=D("2003.00"),
        )

        self.assertEqual(
            self.store.get_scalp_cycle_positions(cycle.cycle_id),
            [replace(first, take_profit=D("2003.00")), second],
        )
        self.assertEqual(
            self.store.get_active_scalp_cycle(),
            replace(cycle, take_profit=D("2003.00"), fill_count=2),
        )
        self.assertEqual(self.store.get_tick_cursor("XAUUSDm"), "cursor-2")

    def test_per_symbol_auto_state_isolation(self) -> None:
        btc_state = paper_store.PaperAutoState(
            enabled=True,
            setup_json='{"symbol": "BTCUSDc"}',
            baseline_date="2026-11-16",
            baseline_equity=D("500"),
            trigger_tf="1min",
            setup_tf="3min",
            macro_tf="9min",
            displacement_mult=0.4,
            buffer_atr_mult=0.65,
            swing_left=3,
        )
        xau_state = paper_store.PaperAutoState(
            enabled=True,
            setup_json='{"symbol": "XAUUSDc"}',
            baseline_date="2026-11-16",
            baseline_equity=D("500"),
            trigger_tf="3min",
            setup_tf="9min",
            macro_tf="45min",
            displacement_mult=0.8,
            buffer_atr_mult=1.2,
            swing_left=4,
        )
        self.store.save_auto_state(btc_state, symbol="BTCUSDc")
        self.store.save_auto_state(xau_state, symbol="XAUUSDc")

        saved_btc = self.store.get_auto_state(symbol="BTCUSDc")
        saved_xau = self.store.get_auto_state(symbol="XAUUSDc")

        self.assertEqual(saved_btc.trigger_tf, "1min")
        self.assertEqual(saved_btc.setup_tf, "3min")
        self.assertEqual(saved_btc.macro_tf, "9min")
        self.assertEqual(saved_btc.displacement_mult, 0.4)
        self.assertEqual(saved_btc.buffer_atr_mult, 0.65)
        self.assertEqual(saved_btc.swing_left, 3)

        self.assertEqual(saved_xau.trigger_tf, "3min")
        self.assertEqual(saved_xau.setup_tf, "9min")
        self.assertEqual(saved_xau.macro_tf, "45min")
        self.assertEqual(saved_xau.displacement_mult, 0.8)
        self.assertEqual(saved_xau.buffer_atr_mult, 1.2)
        self.assertEqual(saved_xau.swing_left, 4)

    def test_realize_partial_close_reduces_volume_and_credits_balance(self) -> None:
        from app.paper_trading import PaperPosition

        pos = PaperPosition(
            position_id="p_part_1",
            symbol="XAUUSDm",
            side="buy",
            volume=D("0.10"),
            entry_price=D("2600.00"),
            stop_loss=D("2590.00"),
            take_profit=D("2618.00"),
            opened_at_msc=1_700_000_000_000,
            margin_used=D("130.00"),
        )
        self.store.open_position(pos, cursor="c1", origin="auto_smc")
        bal_before = self.store.get_account().balance

        self.store.realize_partial_close(
            "p_part_1",
            remaining_volume=D("0.05"),
            realized_partial_pnl=D("8.00"),
            stop_loss=D("2608.10"),
            take_profit=D("2627.00"),
        )
        open_after = self.store.get_open_positions()[0]
        self.assertEqual(open_after.volume, D("0.05"))
        self.assertEqual(open_after.margin_used, D("65.00"))
        self.assertEqual(open_after.stop_loss, D("2608.10"))
        self.assertEqual(open_after.take_profit, D("2627.00"))
        self.assertEqual(self.store.get_account().balance, bal_before + D("8.00"))


if __name__ == "__main__":
    unittest.main()

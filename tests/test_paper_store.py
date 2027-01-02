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
                self.store.open_position(make_position(position_id), origin="auto_smc")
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

    def test_position_owners_schema_is_created_for_fresh_and_existing_databases(self) -> None:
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
        self.assertIn("paper_position_owners", fresh_tables)

        legacy = make_position("legacy-before-migration")
        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.execute("DROP TABLE paper_position_owners")
            connection.commit()
            connection.execute(
                f"INSERT INTO open_positions ({paper_store._POSITION_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                paper_store._position_values(legacy),
            )
            connection.commit()
        self.store.initialize()
        self.assertEqual(self.store.get_open_positions(), [legacy])

    def test_manual_and_auto_smc_coexistence_rules(self) -> None:
        manual_position = make_position("manual-1")
        self.store.open_position(manual_position, origin="manual")
        self.assertEqual(self.store.get_position_origin(manual_position.position_id), "manual")
        self.store.open_position(make_position("manual-2"), origin="manual")
        self.store.open_position(make_position("smc-1"), origin="auto_smc")
        self.store.open_position(make_position("l8-1"), origin="auto_l8")
        with self.assertRaises(paper_store.PaperTradingError):
            self.store.open_position(make_position("smc-dup"), origin="auto_smc")
        with self.assertRaises(paper_store.PaperTradingError):
            self.store.open_position(make_position("scalp-generic"), origin="auto_scalp")

    def test_legacy_positions_are_unknown_and_do_not_block_manual_or_named_flows(self) -> None:
        legacy = make_position("legacy-position")
        with closing(sqlite3.connect(self.db_path)) as connection:
            connection.execute(
                f"INSERT INTO open_positions ({paper_store._POSITION_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                paper_store._position_values(legacy),
            )
            connection.commit()
        self.assertEqual(self.store.get_position_origin(legacy.position_id), "legacy")
        self.store.open_position(make_position("manual-1"), origin="manual")
        self.store.open_position(make_position("l8-1"), origin="auto_l8")

    def test_l2_live_mode_persists_per_symbol(self) -> None:
        self.assertIsNone(self.store.get_auto_state("XAUUSDc").l1_live_mode)
        self.assertIsNone(self.store.get_auto_state("XAUUSDc").l2_live_mode)
        xau_state = paper_store.PaperAutoState(
            enabled=True,
            setup_json=None,
            baseline_date="2026-12-05",
            baseline_equity=D("5000"),
            l2_live_mode=True,
            l1_live_mode=False,
        )
        fx_state = paper_store.PaperAutoState(
            enabled=False,
            setup_json=None,
            baseline_date=None,
            baseline_equity=None,
            l2_live_mode=False,
            l1_live_mode=True,
        )
        self.store.save_auto_state(xau_state, symbol="XAUUSDc")
        self.store.save_auto_state(fx_state, symbol="EURUSDc")

        reopened = paper_store.PaperStore(self.db_path)
        reopened.initialize()
        self.assertIs(reopened.get_auto_state("XAUUSDc").l1_live_mode, False)
        self.assertIs(reopened.get_auto_state("XAUUSDc").l2_live_mode, True)
        self.assertIs(reopened.get_auto_state("EURUSDc").l1_live_mode, True)
        self.assertIs(reopened.get_auto_state("EURUSDc").l2_live_mode, False)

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

    def test_bulk_origins_and_btc_live_origin_fast_upsert(self) -> None:
        p1 = make_position("btc-b3-1")
        p2 = make_position("xau-l8-1")
        self.assertTrue(self.store.upsert_live_position(p1, origin="auto_b3"))
        self.assertFalse(self.store.upsert_live_position(p1, origin="auto_b3"))  # Fast read-only path
        self.assertTrue(self.store.upsert_live_position(p2, origin="auto_l8"))

        bulk = self.store.get_position_origins_bulk(["btc-b3-1", "xau-l8-1", "missing-id"])
        self.assertEqual(bulk, {"btc-b3-1": "auto_b3", "xau-l8-1": "auto_l8"})

    def test_l1_l2_strategy_overrides_and_experimental_flow_configs_crud(self) -> None:
        # 1. Mặc định nullable overrides là None
        base_st = self.store.get_auto_state("USDJPYc")
        self.assertIsNone(base_st.primary_rr)
        self.assertIsNone(base_st.l1_sl_min_dist)
        self.assertIsNone(base_st.l2_sl_max_dist)
        self.assertIsNone(base_st.l2_exclude_htf_swing)

        # 2. Lưu & đọc lại đầy đủ 19 cột override L1/L2 cô lập theo từng mã
        jpy_st = paper_store.PaperAutoState(
            enabled=True,
            setup_json=None,
            baseline_date="2026-12-08",
            baseline_equity=D("4000"),
            trigger_tf="5min",
            setup_tf="15min",
            macro_tf="1h",
            primary_rr=1.55,
            max_chase_atr=3.2,
            max_mss_body_atr=1.5,
            l1_sl_min_dist=0.14,
            l1_sl_max_dist=0.28,
            l1_tp_floor=0.20,
            l1_tp_ceiling=0.45,
            l1_max_sl_atr=3.8,
            l1_max_sl_chase_atr=5.3,
            l1_ob_only=True,
            l1_align_setup=True,
            l1_london_ny_only=False,
            l2_sl_min_dist=0.12,
            l2_sl_max_dist=0.25,
            l2_tp_floor=0.18,
            l2_tp_ceiling=0.40,
            l2_max_sl_atr=2.0,
            l2_max_sl_chase_atr=3.0,
            l2_exclude_htf_swing=True,
        )
        self.store.save_auto_state(jpy_st, symbol="USDJPYc")

        reopened = paper_store.PaperStore(self.db_path)
        reopened.initialize()
        loaded = reopened.get_auto_state("USDJPYc")
        self.assertEqual(loaded.primary_rr, 1.55)
        self.assertEqual(loaded.max_chase_atr, 3.2)
        self.assertEqual(loaded.max_mss_body_atr, 1.5)
        self.assertEqual(loaded.l1_sl_min_dist, 0.14)
        self.assertEqual(loaded.l1_sl_max_dist, 0.28)
        self.assertEqual(loaded.l1_tp_floor, 0.20)
        self.assertEqual(loaded.l1_tp_ceiling, 0.45)
        self.assertEqual(loaded.l1_max_sl_atr, 3.8)
        self.assertEqual(loaded.l1_max_sl_chase_atr, 5.3)
        self.assertIs(loaded.l1_ob_only, True)
        self.assertIs(loaded.l1_align_setup, True)
        self.assertIs(loaded.l1_london_ny_only, False)
        self.assertEqual(loaded.l2_sl_min_dist, 0.12)
        self.assertEqual(loaded.l2_sl_max_dist, 0.25)
        self.assertEqual(loaded.l2_tp_floor, 0.18)
        self.assertEqual(loaded.l2_tp_ceiling, 0.40)
        self.assertEqual(loaded.l2_max_sl_atr, 2.0)
        self.assertEqual(loaded.l2_max_sl_chase_atr, 3.0)
        self.assertIs(loaded.l2_exclude_htf_swing, True)

        # 3. Kiểm tra CRUD experimental_flow_configs + version tăng đơn điệu
        self.assertEqual(reopened.get_experimental_flow_configs(), {})
        self.assertEqual(reopened.get_experimental_flow_configs_version(), (0, 0))
        ts1 = reopened.save_all_experimental_flow_configs({"L4": {"primary_rr": 1.7}, "B7": {"min_rsi_mid_cool": 6.5}})
        v1 = reopened.get_experimental_flow_configs_version()
        self.assertEqual(v1, (ts1, 2))
        ts2 = reopened.save_experimental_flow_config("B7", {"min_rsi_mid_cool": 7.0})
        v2 = reopened.get_experimental_flow_configs_version()
        self.assertGreater(ts2, ts1)
        self.assertEqual(v2, (ts2, 2))
        cfgs = reopened.get_experimental_flow_configs()
        self.assertEqual(cfgs["L4"]["primary_rr"], 1.7)
        self.assertEqual(cfgs["B7"]["min_rsi_mid_cool"], 7.0)

        # 4. auto_j1, auto_t1, auto_u1 hợp lệ khi lưu position_owners cho USDJPYc J1, USTECc T1, USOILc U1
        pos_jpy = make_position("jpy-j1-1")
        self.assertTrue(reopened.upsert_live_position(pos_jpy, origin="auto_j1"))
        self.assertEqual(reopened.get_position_origin("jpy-j1-1"), "auto_j1")

        pos_t1 = replace(make_position("ustec-t1-1"), symbol="USTECc")
        pos_u1 = replace(make_position("usoil-u1-1"), symbol="USOILc")
        self.assertTrue(reopened.upsert_live_position(pos_t1, origin="auto_t1"))
        self.assertTrue(reopened.upsert_live_position(pos_u1, origin="auto_u1"))
        self.assertEqual(reopened.get_position_origin("ustec-t1-1"), "auto_t1")
        self.assertEqual(reopened.get_position_origin("usoil-u1-1"), "auto_u1")

        # 5. Cô lập paper_symbol_auto_state: lưu XAUUSDc enabled=True không rò rỉ sang USTECc chưa có bản ghi
        xau_live = paper_store.PaperAutoState(
            enabled=True,
            setup_json=None,
            baseline_date="2026-12-08",
            baseline_equity=D("4000"),
            l1_live_mode=True,
            l2_live_mode=True,
        )
        reopened.save_auto_state(xau_live, symbol="XAUUSDc")
        self.assertTrue(reopened.has_symbol_auto_state("XAUUSDc"))
        self.assertFalse(reopened.has_symbol_auto_state("USTECc"))
        ustec_st = reopened.get_auto_state("USTECc")
        self.assertFalse(ustec_st.enabled)
        self.assertIsNone(ustec_st.l1_live_mode)
        self.assertIsNone(ustec_st.l2_live_mode)

    def test_live_session_checkpoint_persistence_and_account_isolation(self) -> None:
        b_msc = 1_765_152_000_000  # 2026-12-08T07:00 VN
        self.assertIsNone(self.store.get_live_session_checkpoint(b_msc, account_login=111))

        self.store.save_live_session_checkpoint(
            boundary_msc=b_msc,
            checkpoint_key="2026-12-08T07:00",
            balance=D("5000.00"),
            equity=D("4920.50"),
            recorded_at_msc=b_msc + 250,
            account_login=111,
            account_currency="USC",
            source="realtime_reconstructed",
        )
        # Không ghi đè bản ghi đầu phiên khi overwrite=False
        self.store.save_live_session_checkpoint(
            boundary_msc=b_msc,
            checkpoint_key="2026-12-08T07:00",
            balance=D("4500.00"),
            equity=D("4500.00"),
            recorded_at_msc=b_msc + 3_600_000,
            account_login=111,
            account_currency="USC",
            source="reconstructed",
            overwrite=False,
        )
        saved_111 = self.store.get_live_session_checkpoint(b_msc, account_login=111)
        self.assertIsNotNone(saved_111)
        assert saved_111 is not None
        self.assertEqual(saved_111["equity"], D("4920.50"))
        self.assertEqual(saved_111["balance"], D("5000.00"))
        self.assertEqual(saved_111["account_currency"], "USC")
        self.assertEqual(saved_111["source"], "realtime_reconstructed")

        # Cô lập theo account_login: tài khoản MT5 khác không đọc nhầm baseline
        self.assertIsNone(self.store.get_live_session_checkpoint(b_msc, account_login=222))


if __name__ == "__main__":
    unittest.main()

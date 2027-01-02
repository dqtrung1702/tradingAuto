import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import sys

from app import routine_state, tuning_journal
from app.paper_store import PaperStore
from app.paper_trading import PaperPosition, PaperTrade

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import monthly_strategy_audit as msa  # noqa: E402


class TuningJournalTests(unittest.TestCase):
    def test_append_and_read_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sub" / "journal.jsonl"
            self.assertTrue(
                tuning_journal.append_event(
                    "signal", {"symbol": "BTCUSDc", "entry": Decimal("1.5")}, path
                )
            )
            self.assertTrue(
                tuning_journal.append_event("blocked", {"symbol": "BTCUSDc", "gate": "daily_loss"}, path)
            )
            events = tuning_journal.read_events(path)

        self.assertEqual([e["event"] for e in events], ["signal", "blocked"])
        self.assertEqual(events[0]["entry"], "1.5")
        self.assertIn("logged_at", events[0])

    def test_read_skips_corrupt_lines_and_missing_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "journal.jsonl"
            self.assertEqual(tuning_journal.read_events(path), [])
            path.write_text('{"event": "signal"}\nNOT JSON\n\n{"event": "filled"}\n', encoding="utf-8")
            events = tuning_journal.read_events(path)

        self.assertEqual([e["event"] for e in events], ["signal", "filled"])

    def test_append_never_raises(self) -> None:
        # Đường dẫn không hợp lệ (thư mục cha là 1 file) -> trả False, không ném lỗi.
        with tempfile.TemporaryDirectory() as tmp:
            blocker = Path(tmp) / "blocker"
            blocker.write_text("x", encoding="utf-8")
            self.assertFalse(
                tuning_journal.append_event("signal", {"a": 1}, blocker / "journal.jsonl")
            )

    def test_evaluate_promotion_gate_matrix(self) -> None:
        self.assertEqual(
            routine_state.evaluate_promotion_gate("OFF", {}, {})["verdict"],
            "OFF",
        )
        self.assertEqual(
            routine_state.evaluate_promotion_gate("PAPER", {}, {"n": 10})["verdict"],
            "ACCUMULATING_PAPER",
        )
        self.assertEqual(
            routine_state.evaluate_promotion_gate(
                "PAPER",
                {},
                {"n": 16, "pf": 1.45, "net_usc": 250.0, "max_dd_usd": 1.8, "sl_cnt": 6},
                initial_balance_usc=4000.0,
            )["verdict"],
            "PROMOTE_TO_LIVE",
        )
        self.assertEqual(
            routine_state.evaluate_promotion_gate(
                "PAPER",
                {},
                {"n": 18, "pf": 0.95, "net_usc": -40.0, "max_dd_usd": 2.0, "sl_cnt": 10},
                initial_balance_usc=4000.0,
            )["verdict"],
            "KEEP_IN_PAPER",
        )
        self.assertEqual(
            routine_state.evaluate_promotion_gate("LIVE", {"n": 5}, {})["verdict"],
            "LIVE_WARMING_UP",
        )
        self.assertEqual(
            routine_state.evaluate_promotion_gate(
                "LIVE",
                {"n": 12, "pf": 0.72, "net_usc": -180.0, "sl_cnt": 8},
                {},
            )["verdict"],
            "DEMOTE_TO_PAPER",
        )
        self.assertEqual(
            routine_state.evaluate_promotion_gate(
                "LIVE",
                {"n": 12, "pf": 1.55, "net_usc": 320.0, "sl_cnt": 4},
                {},
            )["verdict"],
            "KEEP_LIVE",
        )

    def test_update_routine_context_state_and_readonly_audit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            now = datetime(2026, 12, 6, 3, 0, tzinfo=timezone.utc)
            now_msc = int(now.timestamp() * 1000)

            live_db = root / "data" / "paper_trading.sqlite3"
            live_store = PaperStore(live_db)
            live_store.initialize(initial_balance=Decimal("4000"), leverage=500)
            for idx in range(2):
                pid = f"live-loss-{idx}"
                pos = PaperPosition(
                    position_id=pid,
                    symbol="XAUUSDc",
                    side="buy",
                    volume=Decimal("0.01"),
                    entry_price=Decimal("2650"),
                    stop_loss=Decimal("2640"),
                    take_profit=Decimal("2666"),
                    opened_at_msc=now_msc - (4 - idx) * 3600_000,
                    margin_used=Decimal("5"),
                )
                live_store.open_position(pos, origin="auto_l1")
                live_store.close_position(
                    pid,
                    PaperTrade(
                        position=pos,
                        exit_price=Decimal("2640"),
                        closed_at_msc=now_msc - (3 - idx) * 3600_000,
                        reason="stop_loss",
                        realized_pnl=Decimal("-1.0"),
                    ),
                )

            x6_db = root / "data" / "xau_x6_paper_trading.sqlite3"
            x6_store = PaperStore(x6_db)
            x6_store.initialize(initial_balance=Decimal("4000"), leverage=500)
            p_x6 = PaperPosition(
                position_id="p-x6-1",
                symbol="XAUUSDc",
                side="sell",
                volume=Decimal("0.01"),
                entry_price=Decimal("2660"),
                stop_loss=Decimal("2670"),
                take_profit=Decimal("2644"),
                opened_at_msc=now_msc - 7200_000,
                margin_used=Decimal("5"),
            )
            x6_store.open_position(p_x6, origin="auto_smc")
            x6_store.close_position(
                "p-x6-1",
                PaperTrade(
                    position=p_x6,
                    exit_price=Decimal("2644"),
                    closed_at_msc=now_msc - 1800_000,
                    reason="take_profit",
                    realized_pnl=Decimal("1.6"),
                ),
            )

            j_path = root / "data" / "tuning" / "live_journal.jsonl"
            j_path.parent.mkdir(parents=True, exist_ok=True)
            j_path.write_text(
                json.dumps(
                    {
                        "logged_at": (now - timedelta(hours=1)).isoformat(),
                        "event": "blocked",
                        "symbol": "XAUUSDc",
                        "flow": "X6",
                        "gate": "dead_rollover",
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            pc_path = root / "data" / "tuning" / "param_changes.jsonl"
            pc_path.write_text(
                json.dumps(
                    {
                        "logged_at": (now - timedelta(days=1)).isoformat(),
                        "symbol": "BTCUSDc",
                        "param": "displacement_mult",
                        "old": 0.7,
                        "new": 0.8,
                    }
                )
                + "\n",
                encoding="utf-8",
            )

            completed_ev = {
                "title": "US NFP",
                "currencies": ["USD"],
                "start_utc": (now - timedelta(hours=3)).isoformat(),
                "end_utc": (now - timedelta(hours=2)).isoformat(),
            }
            upcoming_ev = {
                "title": "US CPI",
                "currencies": ["USD"],
                "start_utc": (now + timedelta(hours=4)).isoformat(),
                "end_utc": (now + timedelta(hours=5)).isoformat(),
            }
            routine_state.update_routine_context_state(
                updated_by="daily_liquidity_map",
                root_dir=root,
                live_db_path=live_db,
                now_utc=now,
                extra_liquidity={
                    "macro_summary": "NFP xong, chờ CPI.",
                    "previous_blackouts": [completed_ev],
                    "upcoming_blackouts": [upcoming_ev],
                    "upcoming_thin_liquidity": [],
                    "symbols_overview": {"XAUUSDc": {"price": 2655.0}},
                },
            )
            state = routine_state.update_routine_context_state(
                updated_by="smc_param_tuning",
                root_dir=root,
                live_db_path=live_db,
                now_utc=now,
                extra_tuning={"window_days": 14},
            )

            self.assertEqual(state["updated_by"], "smc_param_tuning")
            self.assertEqual(len(state["flow_modes"]), 34)
            self.assertEqual(state["rolling_7d_health"]["live_7d"]["n"], 2)
            self.assertEqual(state["rolling_7d_health"]["paper_isolated_7d"]["n"], 1)
            self.assertEqual(
                state["rolling_7d_health"]["losing_streak_flows"][0]["flow"],
                "X1",
            )
            self.assertEqual(
                state["rolling_7d_health"]["top_blocked_gates_24h"][0]["flow"],
                "X6",
            )
            self.assertEqual(len(state["recent_param_changes_7d"]), 1)
            self.assertEqual(
                state["liquidity_and_macro_memory"]["recent_completed_blackouts_24h"][0]["title"],
                "US NFP",
            )
            self.assertEqual(
                state["liquidity_and_macro_memory"]["upcoming_blackouts"][0]["title"],
                "US CPI",
            )

            missing_db = root / "missing_ro.sqlite3"
            md_text, summary = msa.generate_audit_report(
                days=30, root_dir=root, live_db_path=missing_db
            )
            self.assertFalse(missing_db.exists())
            self.assertIn("## 2B. Kiểm Định Tách Biệt Paper Cô Lập", md_text)
            self.assertEqual(len(summary["flow_promotion_scorecard"]), 34)

    def test_journal_failure_telemetry_and_rate_limited_warning(self) -> None:
        from app import tuning_journal

        tuning_journal.reset_journal_health()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                blocker = Path(tmp) / "not_a_dir"
                blocker.write_text("file-blocker", encoding="utf-8")
                bad_path = blocker / "live_journal.jsonl"

                with self.assertLogs("app.tuning_journal", level="WARNING") as cm:
                    ok1 = tuning_journal.append_event("signal", {"symbol": "XAUUSDc"}, path=bad_path)
                    ok2 = tuning_journal.append_event("signal", {"symbol": "XAUUSDc"}, path=bad_path)

                self.assertFalse(ok1)
                self.assertFalse(ok2)
                self.assertEqual(len(cm.output), 1)
                self.assertIn("[JOURNAL ERROR]", cm.output[0])

                health = tuning_journal.get_journal_health()
                self.assertFalse(health["healthy"])
                self.assertEqual(health["fail_count"], 2)
                self.assertEqual(health["ok_count"], 0)
                self.assertIsNotNone(health["last_error"])
                self.assertIsNotNone(health["last_error_at"])
        finally:
            tuning_journal.reset_journal_health()

    def test_unowned_trade_defaults_to_legacy_and_routine_state_logs_error(self) -> None:
        from app import routine_state
        from app.paper_store import PaperPosition, PaperStore
        from app.paper_trading import PaperTrade
        from scripts import monthly_strategy_audit as msa

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            now = datetime(2026, 12, 6, 3, 0, tzinfo=timezone.utc)
            now_msc = int(now.timestamp() * 1000)

            live_db = root / "data" / "paper_trading.sqlite3"
            store = PaperStore(live_db)
            store.initialize(initial_balance=Decimal("4000"), leverage=500)
            pos = PaperPosition(
                position_id="legacy-no-owner-1",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.01"),
                entry_price=Decimal("2650"),
                stop_loss=Decimal("2640"),
                take_profit=Decimal("2666"),
                opened_at_msc=now_msc - 3600_000,
                margin_used=Decimal("5"),
            )
            store.open_position(pos, origin="auto_l1")
            store.close_position(
                "legacy-no-owner-1",
                PaperTrade(
                    position=pos,
                    exit_price=Decimal("2640"),
                    closed_at_msc=now_msc - 1800_000,
                    reason="stop_loss",
                    realized_pnl=Decimal("-1.5"),
                ),
            )
            # Delete owner row to simulate unowned trade in DB
            with store._connection() as conn:
                conn.execute("DELETE FROM paper_position_owners WHERE position_id = ?", ("legacy-no-owner-1",))

            rows = routine_state.load_closed_trades_readonly(live_db, 0)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["origin"], "legacy")

            md_text, summary = msa.generate_audit_report(days=30, root_dir=root, live_db_path=live_db)
            self.assertEqual(summary["overall_auto"]["n"], 0)
            self.assertEqual(summary["overall_legacy"]["n"], 1)
            self.assertIn("Legacy/Thiếu owner", md_text)

            blocker = root / "blocker_file"
            blocker.write_text("x", encoding="utf-8")
            with self.assertLogs("app.routine_state", level="WARNING") as cm_rs:
                bad_res = routine_state.update_routine_context_state(
                    updated_by="test",
                    state_path=blocker / "routine_context_state.json",
                    root_dir=root,
                    live_db_path=live_db,
                    now_utc=now,
                )
            self.assertFalse(bad_res["ok"])
            self.assertIn("error", bad_res)
            self.assertIn("[ROUTINE STATE ERROR]", cm_rs.output[0])

    def test_evaluate_all_flows_promotion_and_daily_report(self) -> None:
        from app.paper_store import PaperPosition, PaperStore
        from app.paper_trading import PaperTrade
        from scripts import daily_flow_promotion_audit as dfp

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            now = datetime(2026, 12, 22, 3, 0, tzinfo=timezone.utc)
            now_msc = int(now.timestamp() * 1000)

            live_db = root / "data" / "paper_trading.sqlite3"
            live_store = PaperStore(live_db)
            live_store.initialize(initial_balance=Decimal("4000"), leverage=500)
            from dataclasses import asdict
            from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS
            x1_base = next(c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id == "X1")
            x1_live = asdict(x1_base)
            x1_live["live_mode"] = True
            live_store.save_all_experimental_flow_configs({"X1": x1_live})

            peer_flows = routine_state.discover_peer_flows_readonly(root_dir=root, live_db_path=live_db)
            paper_flow = next(pf for pf in peer_flows if pf["configured_mode"] == "PAPER")
            live_flow = next(pf for pf in peer_flows if pf["flow_key"] == "XAUUSDc:X1")

            for idx in range(10):
                pos = PaperPosition(
                    position_id=f"live-x1-loss-{idx}",
                    symbol=live_flow["symbol"],
                    side="buy",
                    volume=Decimal("0.01"),
                    entry_price=Decimal("2650"),
                    stop_loss=Decimal("2640"),
                    take_profit=Decimal("2666"),
                    opened_at_msc=now_msc - (idx + 2) * 3600_000,
                    margin_used=Decimal("5"),
                )
                live_store.open_position(pos, origin="auto_l1")
                live_store.close_position(
                    pos.position_id,
                    PaperTrade(
                        position=pos,
                        exit_price=Decimal("2640"),
                        closed_at_msc=now_msc - (idx + 1) * 3600_000,
                        reason="stop_loss",
                        realized_pnl=Decimal("-1.5"),
                    ),
                )

            paper_store = PaperStore(paper_flow["paper_db_path"])
            paper_store.initialize(initial_balance=Decimal("4000"), leverage=500)
            paper_origin = next(iter(sorted(paper_flow["live_origins"])), "auto_smc")
            for idx in range(15):
                is_win = idx % 3 != 0
                pos = PaperPosition(
                    position_id=f"paper-promote-trade-{idx}",
                    symbol=paper_flow["symbol"],
                    side="sell",
                    volume=Decimal("0.01"),
                    entry_price=Decimal("2660"),
                    stop_loss=Decimal("2670"),
                    take_profit=Decimal("2644"),
                    opened_at_msc=now_msc - (idx + 2) * 3600_000,
                    margin_used=Decimal("5"),
                )
                paper_store.open_position(pos, origin=paper_origin)
                paper_store.close_position(
                    pos.position_id,
                    PaperTrade(
                        position=pos,
                        exit_price=Decimal("2644") if is_win else Decimal("2670"),
                        closed_at_msc=now_msc - (idx + 1) * 3600_000,
                        reason="take_profit" if is_win else "stop_loss",
                        realized_pnl=Decimal("2.4") if is_win else Decimal("-1.5"),
                    ),
                )

            report = routine_state.evaluate_all_flows_promotion(
                days=30,
                root_dir=root,
                live_db_path=live_db,
                now_utc=now,
            )
            self.assertEqual(report["window_days"], 30)
            promote_keys = {c["flow_key"] for c in report["promote_candidates"]}
            demote_keys = {c["flow_key"] for c in report["demote_alerts"]}
            self.assertIn(paper_flow["flow_key"], promote_keys)
            self.assertIn("XAUUSDc:X1", demote_keys)

            md_text = dfp.render_markdown(report)
            self.assertIn("DAILY FLOW PROMOTION & DEMOTION AUDIT (30D)", md_text)
            self.assertIn(f"{paper_flow['symbol']} {paper_flow['flow_id']}", md_text)
            self.assertIn("XAUUSDc X1", md_text)
            self.assertIn("PROMOTE_TO_LIVE", md_text)
            self.assertIn("DEMOTE_TO_PAPER", md_text)

            pc_file = root / "data" / "tuning" / "param_changes.jsonl"
            pc_file.parent.mkdir(parents=True, exist_ok=True)
            epoch_dt = now - timedelta(minutes=20)
            pc_file.write_text(
                json.dumps(
                    {
                        "logged_at": epoch_dt.isoformat(),
                        "symbol": "XAUUSDc",
                        "flow": "X1",
                        "param": "live_mode",
                        "old": False,
                        "new": True,
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            rep_toggle = routine_state.evaluate_all_flows_promotion(
                days=30,
                root_dir=root,
                live_db_path=live_db,
                now_utc=now,
            )
            self.assertIn("XAUUSDc:X1", {c["flow_key"] for c in rep_toggle["demote_alerts"]})

            pc_file.write_text(
                json.dumps(
                    {
                        "logged_at": epoch_dt.isoformat(),
                        "symbol": "XAUUSDc",
                        "flow": "X1",
                        "param": "trigger_tf",
                        "old": "20min",
                        "new": "5min",
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            rep_fixed = routine_state.evaluate_all_flows_promotion(
                days=30,
                root_dir=root,
                live_db_path=live_db,
                now_utc=now,
            )
            self.assertNotIn("XAUUSDc:X1", {c["flow_key"] for c in rep_fixed["demote_alerts"]})
            x1_card = next(c for c in rep_fixed["scorecard"] if c["flow_id"] == "X1")
            self.assertEqual(x1_card["verdict"], "LIVE_WARMING_UP")
            self.assertEqual(x1_card["live_stats"]["n"], 0)
            self.assertEqual(x1_card["prior_epoch_live_n"], 10)
            self.assertIn("bỏ qua 10 lệnh cấu hình cũ", x1_card["note"])

            later = now + timedelta(hours=12)
            later_msc = int(later.timestamp() * 1000)
            for idx in range(10):
                pos2 = PaperPosition(
                    position_id=f"live-x1-post-fix-loss-{idx}",
                    symbol="XAUUSDc",
                    side="buy",
                    volume=Decimal("0.01"),
                    entry_price=Decimal("2650"),
                    stop_loss=Decimal("2640"),
                    take_profit=Decimal("2666"),
                    opened_at_msc=int(epoch_dt.timestamp() * 1000) + (idx + 1) * 600_000,
                    margin_used=Decimal("5"),
                )
                live_store.open_position(pos2, origin="auto_x1")
                live_store.close_position(
                    pos2.position_id,
                    PaperTrade(
                        position=pos2,
                        exit_price=Decimal("2640"),
                        closed_at_msc=int(epoch_dt.timestamp() * 1000) + (idx + 1) * 600_000 + 120_000,
                        reason="stop_loss",
                        realized_pnl=Decimal("-1.5"),
                    ),
                )
            rep_post_losses = routine_state.evaluate_all_flows_promotion(
                days=30,
                root_dir=root,
                live_db_path=live_db,
                now_utc=later,
            )
            self.assertLessEqual(int(epoch_dt.timestamp() * 1000), later_msc)
            self.assertIn("XAUUSDc:X1", {c["flow_key"] for c in rep_post_losses["demote_alerts"]})


if __name__ == "__main__":
    unittest.main()

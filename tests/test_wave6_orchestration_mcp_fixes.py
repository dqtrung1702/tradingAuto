from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from tools import agent_bus as ab
from tools import agent_hooks as ah
from tools import boss_review_harness as brh
from tools import check_parquet as cpq
from tools import parity_drift_audit as pda
from tools import quant_tournament_harness as qth
from tools import radartrading_mcp as mcp
from tools.radartrading_ops import boss_ops, diagnostics, roster_ssot, safe_patch

NOW = datetime(2026, 12, 24, 5, 0, 0, tzinfo=timezone.utc)


def _write_json(path: Path, data: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def _minimal_seed(root: Path) -> None:
    _write_json(
        root / "configs" / "flows_seed.json",
        {
            "X5": {
                "flow_id": "X5",
                "symbol": "XAUUSDc",
                "enabled": True,
                "live_mode": False,
                "poi_kind": "sfp_sweep",
                "trigger_tf": "5min",
                "setup_tf": "15min",
                "macro_tf": "1h",
                "primary_rr": 1.6,
            },
            "B7": {
                "flow_id": "B7",
                "symbol": "BTCUSDc",
                "enabled": True,
                "live_mode": True,
                "poi_kind": "sfp_sweep",
                "trigger_tf": "5min",
                "setup_tf": "15min",
                "macro_tf": "1h",
                "primary_rr": 1.6,
            },
        },
    )


class TestAgentBusWave6Fixes(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        _minimal_seed(self.root)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_task_complete_and_dismiss_block_unidentified_caller_on_claimed_task(self) -> None:
        created = ab.task_add(
            self.root,
            kind="parity_investigation",
            flows=["X5"],
            title="Check X5",
            source="test",
            now=NOW,
        )
        tid = created[0]["id"]
        ab.task_claim(self.root, task_id=tid, agent="parity-auditor", now=NOW)
        j_path = self.root / "data" / "research" / "research_journal.jsonl"
        j_path.parent.mkdir(parents=True, exist_ok=True)
        j_entry = {
            "id": "rj_1",
            "logged_at_utc": "2026-12-24T06:00:00+00:00",
            "kind": "parity_investigation",
            "flows": ["X5"],
            "verdict": "ADOPTED",
        }
        j_path.write_text(json.dumps(j_entry) + "\n", encoding="utf-8")

        with self.assertRaises(ab.BusError):
            ab.task_complete(self.root, task_id=tid, journal_id="rj_1", now=NOW)
        with self.assertRaises(ab.BusError):
            ab.task_complete(self.root, task_id=tid, journal_id="rj_1", agent="", now=NOW)
        with self.assertRaises(ab.BusError):
            ab.task_dismiss(self.root, task_id=tid, reason="nope", now=NOW)

        done = ab.task_complete(self.root, task_id=tid, journal_id="rj_1", agent="parity-auditor", now=NOW)
        self.assertEqual(done["status"], "DONE")
        self.assertEqual(done["completed_by"], "parity-auditor")

    def test_task_add_rejects_non_positive_ttl_days(self) -> None:
        with self.assertRaises(ab.BusError):
            ab.task_add(self.root, kind="autopsy", flows=["X5"], title="t", source="test", ttl_days=0, now=NOW)
        with self.assertRaises(ab.BusError):
            ab.task_add(self.root, kind="autopsy", flows=["X5"], title="t", source="test", ttl_days=-2, now=NOW)

    def test_load_cards_rejects_empty_or_whitespace_flows(self) -> None:
        ab.build(self.root, now=NOW, route=False)
        with self.assertRaises(ab.BusError):
            ab.load_cards(self.root, [])
        with self.assertRaises(ab.BusError):
            ab.load_cards(self.root, [" ", ""])

    def test_check_staleness_handles_null_source_entry(self) -> None:
        paths = ab.BusPaths(self.root)
        digest = {"sources": {"flows_seed": None}}
        stale = ab.check_staleness(paths, digest)
        self.assertIn("flows_seed", stale)

    def test_update_locks_tracks_last_alert_utc_and_blocks_stale_journal_release(self) -> None:
        roster = {"X5": {"symbol": "XAUUSDc"}}
        t1 = datetime(2026, 12, 24, 4, 0, 0, tzinfo=timezone.utc)
        t2 = datetime(2026, 12, 24, 5, 0, 0, tzinfo=timezone.utc)
        t3 = datetime(2026, 12, 24, 6, 0, 0, tzinfo=timezone.utc)
        t4 = datetime(2026, 12, 24, 7, 0, 0, tzinfo=timezone.utc)

        p1 = {
            "run_id": "run_1",
            "generated_at_utc": t1.isoformat(),
            "per_flow": {"X5": {"symbol": "XAUUSDc", "LOGIC_PARITY_ALERT": 1}},
        }
        locks1, created1, released1 = ab.update_locks({"locks": [], "released": []}, p1, [], roster, t1)
        self.assertEqual(len(created1), 1)
        self.assertEqual(len(released1), 0)
        self.assertEqual(locks1["locks"][0]["alerts"], 1)

        p2 = {
            "run_id": "run_2",
            "generated_at_utc": t3.isoformat(),
            "per_flow": {"X5": {"symbol": "XAUUSDc", "LOGIC_PARITY_ALERT": 3}},
        }
        old_journal = [
            {
                "id": "rj_old",
                "logged_at_utc": t2.isoformat(),
                "kind": "parity_investigation",
                "verdict": "ADOPTED",
                "flows": ["X5"],
            }
        ]
        locks2, _, released2 = ab.update_locks(locks1, p2, old_journal, roster, t3)
        self.assertEqual(len(released2), 0)
        self.assertEqual(len(locks2["locks"]), 1)
        self.assertEqual(locks2["locks"][0]["alerts"], 3)
        self.assertEqual(locks2["locks"][0]["last_alert_run_id"], "run_2")

        new_journal = old_journal + [
            {
                "id": "rj_new",
                "logged_at_utc": t4.isoformat(),
                "kind": "parity_investigation",
                "verdict": "ADOPTED",
                "flows": ["X5"],
            }
        ]
        locks3, _, released3 = ab.update_locks(locks2, p2, new_journal, roster, t4)
        self.assertEqual(len(locks3["locks"]), 0)
        self.assertEqual(len(released3), 1)
        self.assertEqual(released3[0]["released_by"], "journal:rj_new")

    def test_find_cached_manifest_rejects_non_finite_max_age_and_missing_ts(self) -> None:
        with self.assertRaises(ab.BusError):
            ab.find_cached_manifest(self.root, max_age_hours=float("nan"))

        mf_file = self.root / "data" / "backtest_runs" / "run_1.json"
        _write_json(mf_file, {"run_id": "run_1", "trades": []})
        fake_idx = {
            "manifests": [
                {
                    "run_id": "run_1",
                    "path": "data/backtest_runs/run_1.json",
                    "generated_at_utc": None,
                    "mtime_utc": None,
                    "flows": ["X5"],
                }
            ]
        }
        with patch.object(ab, "index_manifests", return_value=fake_idx):
            hit = ab.find_cached_manifest(self.root, flows=["X5"], max_age_hours=12.0, now=NOW)
        self.assertIsNone(hit)

    def test_boss_scorecard_strips_all_flow_wrappers(self) -> None:
        reviews_file = self.root / "data" / "boss_reviews.jsonl"
        reviews_file.parent.mkdir(parents=True, exist_ok=True)
        rows = [
            {
                "reviewed_at": NOW.isoformat(),
                "status": "ok",
                "origin_flow_id": "REPLAY:X5",
                "signal_id": "REPLAY:1",
                "review": {"decision": "ENTER_NOW", "total_score": 82},
            },
            {
                "reviewed_at": NOW.isoformat(),
                "status": "ok",
                "origin_flow_id": "WATCH(PIT:X5)",
                "signal_id": "WATCH:2",
                "review": {"decision": "NO_SETUP", "total_score": 55},
            },
        ]
        reviews_file.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
        sc = ab._load_boss_scorecard(ab.BusPaths(self.root), NOW)
        self.assertIn("X5", sc["by_flow"])
        self.assertEqual(sc["by_flow"]["X5"]["reviews"], 2)
        self.assertEqual(sc["by_flow"]["X5"]["enter"], 1)

    def test_cli_validates_events_rollup_manifests_args(self) -> None:
        self.assertEqual(ab.main(["--root-dir", str(self.root), "events", "--since-hours", "0"]), 2)
        self.assertEqual(ab.main(["--root-dir", str(self.root), "rollup", "--days", "0"]), 2)
        self.assertEqual(ab.main(["--root-dir", str(self.root), "manifests", "--max-age-hours", "-1"]), 2)


class TestSafePatchAndOpsWave6Fixes(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_core_auto_state_supports_clear_keys_slot1_and_slot2(self) -> None:
        from decimal import Decimal
        from app.paper_store import PaperAutoState

        base_state = PaperAutoState(
            enabled=True,
            setup_json=None,
            baseline_date="2026-12-24",
            baseline_equity=Decimal("100.0"),
            l1_sl_min_dist=0.5,
            l1_sl_max_dist=5.0,
            l2_min_pool_score=3.5,
            l2_sl_max_dist=6.0,
        )
        next_s1 = safe_patch._validate_and_draft_core_auto_state(
            "X1",
            1,
            "XAUUSDc",
            base_state,
            {"clear_sl_min_dist": True, "clear_l1_sl_max_dist": True},
            Decimal("100.0"),
        )
        self.assertIsNone(next_s1.l1_sl_min_dist)
        self.assertIsNone(next_s1.l1_sl_max_dist)

        next_s2 = safe_patch._validate_and_draft_core_auto_state(
            "X2",
            2,
            "XAUUSDc",
            base_state,
            {"clear_min_pool_score": True, "clear_l2_sl_max_dist": True},
            Decimal("100.0"),
        )
        self.assertIsNone(next_s2.l2_min_pool_score)
        self.assertIsNone(next_s2.l2_sl_max_dist)

        with self.assertRaises(ValueError):
            safe_patch._validate_and_draft_core_auto_state(
                "X1",
                1,
                "XAUUSDc",
                base_state,
                {"clear_nonexistent": True},
                Decimal("100.0"),
            )

    def test_strict_bool_parsing_rejects_string_false_as_true(self) -> None:
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS

        base_cfg = next(c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id.upper() == "X5")
        draft = safe_patch._validate_and_draft_experimental_config(base_cfg, {"enabled": "false"})
        self.assertFalse(draft.enabled)
        with self.assertRaises(ValueError):
            safe_patch._validate_and_draft_experimental_config(base_cfg, {"enabled": "maybe"})

    def test_apply_verified_flow_update_rolls_back_sqlite_when_json_write_fails(self) -> None:
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, read_db_flow_overrides_readonly
        from dataclasses import asdict

        base_cfg = next(c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id.upper() == "X5")
        _write_json(self.root / "configs" / "flows_seed.json", {"X5": asdict(base_cfg)})
        orig_enabled = bool(base_cfg.enabled)

        with patch.object(safe_patch, "_write_json_atomic", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                safe_patch.apply_verified_flow_update(
                    "X5",
                    {"enabled": not orig_enabled},
                    require_ab_pass=False,
                    root_dir=self.root,
                    hot_reload=False,
                )

        db_ov = read_db_flow_overrides_readonly(self.root / "data" / "paper_trading.sqlite3")
        self.assertEqual(bool(db_ov["X5"]["enabled"]), orig_enabled)

    def test_compare_manifests_rejects_non_finite_r_mult(self) -> None:
        base_m = self.root / "base.json"
        cand_m = self.root / "cand.json"
        _write_json(
            base_m,
            {
                "start_utc": "2026-12-01T00:00:00+00:00",
                "trades": [
                    {
                        "flow_id": "X5",
                        "symbol": "XAUUSDc",
                        "side": "buy",
                        "entry_utc": "2026-12-02T00:00:00+00:00",
                        "outcome": "TP",
                        "r_mult": None,
                    }
                ],
            },
        )
        _write_json(cand_m, {"start_utc": "2026-12-01T00:00:00+00:00", "trades": []})
        with self.assertRaises(ValueError):
            safe_patch.compare_manifests_programmatic(base_m, cand_m)

    def test_roster_cast_bool_handles_nan_and_inf(self) -> None:
        self.assertFalse(roster_ssot._cast_bool(float("nan")))
        self.assertFalse(roster_ssot._cast_bool(float("inf")))
        self.assertTrue(roster_ssot._cast_bool(1.0))

    def test_diagnostics_rejects_invalid_criteria_and_nan(self) -> None:
        mf = self.root / "m.json"
        _write_json(
            mf,
            {
                "start_utc": "2026-12-01T00:00:00+00:00",
                "trades": [
                    {
                        "flow_id": "X5",
                        "symbol": "XAUUSDc",
                        "side": "buy",
                        "entry_utc": "2026-12-02T00:00:00+00:00",
                        "outcome": "SL",
                        "r_mult": None,
                    }
                ],
            },
        )
        with self.assertRaises(ValueError):
            diagnostics.evaluate_graduation_gates(mf, root_dir=self.root, min_trades=0)
        with self.assertRaises(ValueError):
            diagnostics.evaluate_graduation_gates(mf, root_dir=self.root, min_pf=float("nan"))
        with self.assertRaises(ValueError):
            diagnostics.evaluate_graduation_gates(mf, root_dir=self.root)
        with self.assertRaises(ValueError):
            diagnostics.inspect_trade_xray(mf, limit=True, root_dir=self.root)

    def test_boss_ops_readonly_uri_and_nan_bool_sanitization(self) -> None:
        hash_dir = self.root / "dir#with spaces"
        hash_dir.mkdir(parents=True, exist_ok=True)
        db_p = hash_dir / "boss_paper.db"
        conn = sqlite3.connect(str(db_p))
        conn.execute("CREATE TABLE paper_account (id INTEGER PRIMARY KEY, balance REAL)")
        conn.execute("CREATE TABLE open_positions (position_id TEXT)")
        conn.execute("CREATE TABLE closed_trades (closed_at_msc INTEGER, realized_pnl REAL)")
        conn.execute("INSERT INTO paper_account VALUES (1, 150.5)")
        conn.execute("INSERT INTO closed_trades VALUES (1766550000000, 12.5)")
        conn.commit()
        conn.close()
        res = boss_ops._read_boss_paper_summary_readonly(db_p, 0)
        self.assertIsNotNone(res)
        assert res is not None
        self.assertEqual(res["balance"], 150.5)
        self.assertEqual(res["closed_count"], 1)

        rev_file = self.root / "data" / "boss_reviews.jsonl"
        rev_file.parent.mkdir(parents=True, exist_ok=True)
        rev_row = {
            "reviewed_at": datetime.now(timezone.utc).isoformat(),
            "status": "ok",
            "origin_flow_id": "X5",
            "signal_id": "X5:p1",
            "review": {
                "decision": "ENTER_NOW",
                "total_score": True,
                "scores": {"structure": {"subtotal": True}},
            },
        }
        rev_file.write_text(json.dumps(rev_row) + "\n", encoding="utf-8")
        audit_res = boss_ops.audit_boss_operations(root_dir=self.root, days=30)
        self.assertIsNone(audit_res["review_telemetry"]["score_stats"]["avg"])
        self.assertEqual(audit_res["review_telemetry"]["subscore_averages"]["structure"], 0.0)

        sim_bad = boss_ops._simulate_setup_forward_ohlc(
            None,
            symbol="XAUUSDc",
            as_of_ts=pd.Timestamp("2026-12-24T05:00:00Z"),
            setup={"side": "buy", "entry": 2600.0, "stop_loss": 2590.0, "take_profit": 2620.0},
            horizon_hours=float("nan"),
        )
        self.assertFalse(sim_bad["simulated"])
        self.assertEqual(sim_bad["reason"], "invalid_horizon_hours")


class TestMcpServerWave6Fixes(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        _minimal_seed(self.root)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_mcp_run_backtest_rejects_non_string_flows_and_bad_days(self) -> None:
        with self.assertRaises(ValueError):
            mcp.execute_mcp_tool("radartrading_run_backtest", {"flows": ["X5"]}, root_dir=self.root)
        with self.assertRaises(ValueError):
            mcp.execute_mcp_tool(
                "radartrading_run_backtest",
                {"reuse_cached_manifest": True, "full": True, "days": -1},
                root_dir=self.root,
            )

    def test_mcp_bus_flow_cards_rejects_comma_only_flows(self) -> None:
        ab.build(self.root, now=NOW, route=False)
        with self.assertRaises(ValueError):
            mcp.execute_mcp_tool("radartrading_bus_flow_cards", {"flows": " , , "}, root_dir=self.root)

    def test_mcp_jsonrpc_notification_vs_request_with_id(self) -> None:
        self.assertIsNone(mcp.handle_jsonrpc_message({"jsonrpc": "2.0", "method": "notifications/initialized"}))
        resp = mcp.handle_jsonrpc_message({"jsonrpc": "2.0", "id": 7, "method": "notifications/unknown"})
        self.assertIsNotNone(resp)
        assert resp is not None
        self.assertEqual(resp["error"]["code"], -32601)


class TestParityAndTournamentWave6Fixes(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_parity_parse_utc_timestamp_handles_nat_and_invalid_string(self) -> None:
        self.assertIsNone(pda._parse_utc_timestamp(pd.NaT))
        self.assertIsNone(pda._parse_utc_timestamp("not-a-timestamp"))
        self.assertIsNotNone(pda._parse_utc_timestamp("2026-12-24T05:00:00Z"))

    def test_parity_normalize_trades_rejects_nan_and_handles_none_r_mult(self) -> None:
        bt_none_r = pda._normalize_bt_trade(
            {
                "flow_id": "X5",
                "symbol": "XAUUSDc",
                "side": "buy",
                "entry_utc": "2026-12-24T05:00:00Z",
                "outcome": "OPEN",
                "entry": 2600.0,
                "sl": 2590.0,
                "r_mult": None,
            }
        )
        self.assertIsNotNone(bt_none_r)
        assert bt_none_r is not None
        self.assertEqual(bt_none_r["r_mult"], 0.0)

        bt_nan_r = pda._normalize_bt_trade(
            {
                "flow_id": "X5",
                "symbol": "XAUUSDc",
                "side": "buy",
                "entry_utc": "2026-12-24T05:00:00Z",
                "outcome": "TP",
                "entry": 2600.0,
                "sl": 2590.0,
                "r_mult": float("nan"),
            }
        )
        self.assertIsNone(bt_nan_r)

        db_nan_entry = pda._normalize_loose_db_item(
            {
                "flow_id": "X5",
                "symbol": "XAUUSDc",
                "side": "buy",
                "entry_utc": "2026-12-24T05:00:00Z",
                "entry": float("nan"),
            }
        )
        self.assertIsNone(db_nan_entry)
        self.assertFalse(pda._cast_bool_flag(float("nan")))

    def test_tournament_memory_limit_and_grid_validation(self) -> None:
        self.assertEqual(qth.compute_memory_aware_worker_limit(float("nan"), 1.0), qth.MIN_PARALLEL_WORKERS)
        self.assertEqual(qth.compute_memory_aware_worker_limit(8.0, float("inf")), qth.MIN_PARALLEL_WORKERS)
        with self.assertRaises(ValueError):
            qth._resolve_locked_window_args({"days": 0})
        with self.assertRaises(ValueError):
            qth._resolve_locked_window_args({"days": float("nan")})
        with self.assertRaises(ValueError):
            qth._normalize_grid_points({"flow_id": "X5", "param_name": "primary_rr", "points": [float("nan")]}, {})

    def test_tournament_referee_fails_closed_when_only_one_start_utc_is_none(self) -> None:
        base_m = self.root / "base.json"
        grid_dir = self.root / "grid"
        grid_dir.mkdir(parents=True, exist_ok=True)
        base_trades = [
            {
                "flow_id": "X5",
                "symbol": "XAUUSDc",
                "side": "buy",
                "entry_utc": f"2026-12-0{i}T00:00:00+00:00",
                "outcome": "TP" if i % 2 == 0 else "SL",
                "r_mult": 1.5 if i % 2 == 0 else -1.0,
                "tick_exact": True,
            }
            for i in range(1, 5)
        ]
        _write_json(base_m, {"start_utc": "2026-12-01T00:00:00+00:00", "trades": base_trades})
        for idx, pval in enumerate((1.4, 1.5, 1.6), start=1):
            _write_json(
                grid_dir / f"run_{idx}.json",
                {
                    "start_utc": None,
                    "grid_point": {"point_id": f"p{idx}", "param_name": "primary_rr", "param_value": pval},
                    "trades": [dict(t, r_mult=2.0 if t["outcome"] == "TP" else -1.0) for t in base_trades],
                },
            )
        rep = qth.run_referee(base_m, grid_dir, flows={"X5"}, root_dir=self.root)
        self.assertEqual(rep["approved_count"], 0)
        for item in rep["leaderboard"]:
            self.assertIn("start_utc_window_mismatch", item["failed_gates"])


class TestHooksAndStandaloneToolsWave6Fixes(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_agent_hooks_splits_and_or_command_chains(self) -> None:
        self.assertTrue(ah._is_research_execution_cmd("git status && python scripts/backtest_live_parity.py --days 1"))
        self.assertTrue(ah._is_research_execution_cmd("echo ok || python scratch/exp.py"))
        self.assertTrue(ah._is_research_journal_add_cmd("echo ok && python scripts/research_journal.py add --kind rnd"))

    def test_check_parquet_accurate_count_and_exit_code(self) -> None:
        missing_rc = cpq.main(["--dir", str(self.root / "missing")])
        self.assertEqual(missing_rc, 1)

        nested = self.root / "ticks" / "XAUUSDc" / "sub"
        nested.mkdir(parents=True, exist_ok=True)
        good_f = nested / "ok.parquet"
        pq.write_table(pa.table({"a": [1, 2]}), good_f)
        res_ok = cpq.check_parquet_dir(self.root / "ticks")
        self.assertTrue(res_ok["ok"])
        self.assertEqual(res_ok["scanned"], 1)
        self.assertEqual(cpq.main(["--dir", str(self.root / "ticks")]), 0)

        bad_f = nested / "corrupt.parquet"
        bad_f.write_bytes(b"not a parquet file")
        res_bad = cpq.check_parquet_dir(self.root / "ticks")
        self.assertFalse(res_bad["ok"])
        self.assertEqual(res_bad["scanned"], 2)
        self.assertEqual(len(res_bad["bad"]), 1)
        self.assertEqual(cpq.main(["--dir", str(self.root / "ticks")]), 1)

    def test_boss_review_harness_cli_validation_and_exit_code(self) -> None:
        with self.assertRaises(ValueError):
            brh.main(["--root-dir", str(self.root), "audit", "--days", "0"])
        with self.assertRaises(ValueError):
            brh.main(["--root-dir", str(self.root), "replay", "--horizon-hours", "0"])
        with patch.object(brh, "refresh_boss_external_feeds", return_value={"ok": False}):
            self.assertEqual(brh.main(["--root-dir", str(self.root), "refresh-external"]), 1)


if __name__ == "__main__":
    unittest.main()

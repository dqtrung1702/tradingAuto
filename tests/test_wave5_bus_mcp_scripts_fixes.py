from __future__ import annotations

from datetime import datetime, timedelta, timezone
import io
import json
import math
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

from scripts import backfill_map_plan_history as bmp
from scripts import tuning_build_dataset as tbd
from scripts import tuning_report as tr
from tools import agent_bus as ab
from tools import agent_hooks as ah
from tools import parity_drift_audit as pda
from tools import radartrading_mcp as mcp
from tools.radartrading_ops import file_io, roster_ssot


class TestWave5BusMcpScriptsFixes(unittest.TestCase):
    def test_sqlite_readonly_uri_handles_hash_and_percent_paths(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "ws#1 %test"
            data_dir = root / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            db_path = data_dir / "paper#1%20.sqlite3"
            conn = sqlite3.connect(str(db_path))
            try:
                conn.execute(
                    "CREATE TABLE open_positions (position_id TEXT, symbol TEXT, side TEXT, volume REAL, entry_price REAL, stop_loss REAL, take_profit REAL, origin TEXT)"
                )
                conn.execute(
                    "INSERT INTO open_positions VALUES ('p1', 'XAUUSDc', 'buy', 0.1, 2500.0, 2490.0, 2520.0, 'auto_x1')"
                )
                conn.commit()
            finally:
                conn.close()

            uri = file_io.sqlite_readonly_uri(db_path)
            self.assertIn("%23", uri)
            self.assertIn("%25", uri)

            c_ro = roster_ssot._connect_readonly(db_path)
            self.assertIsNotNone(c_ro)
            assert c_ro is not None
            try:
                cnt = c_ro.execute("SELECT COUNT(*) FROM open_positions").fetchone()[0]
                self.assertEqual(cnt, 1)
            finally:
                c_ro.close()

            c_pda = pda._connect_readonly(db_path)
            self.assertIsNotNone(c_pda)
            assert c_pda is not None
            c_pda.close()

            self.assertEqual(ah.count_open_positions_in_data_dir(root), 1)

    def test_agent_bus_locks_corrupt_schema_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "configs").mkdir(parents=True, exist_ok=True)
            (root / "configs" / "flows_seed.json").write_text(
                json.dumps({"X1": {"symbol": "XAUUSDc", "enabled": True, "live_mode": False}}),
                encoding="utf-8",
            )
            bus_dir = root / "data" / "agent_bus"
            bus_dir.mkdir(parents=True, exist_ok=True)
            for bad_payload in ("[]", '{"locks": "bad"}', '{"locks": [], "released": "bad"}'):
                (bus_dir / "locks.json").write_text(bad_payload, encoding="utf-8")
                with self.assertRaises(ab.BusError):
                    ab.build(root, write=False)

    def test_agent_bus_corrupt_event_timestamps_excluded(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paths = ab.BusPaths(root)
            now = datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc)
            valid_ev = {
                "schema": ab.EVENT_SCHEMA,
                "id": "ev_ok",
                "at_utc": ab._iso(now - timedelta(minutes=10)),
                "type": "CREEPING_SL",
                "flow": "X1",
                "severity": "high",
                "dedupe_key": "k_ok",
            }
            corrupt_ev_missing = {
                "schema": ab.EVENT_SCHEMA,
                "id": "ev_missing_ts",
                "type": "CREEPING_SL",
                "flow": "X1",
                "severity": "high",
                "dedupe_key": "k_missing",
            }
            corrupt_ev_bad = {
                "schema": ab.EVENT_SCHEMA,
                "id": "ev_bad_ts",
                "at_utc": "not-a-timestamp",
                "type": "CREEPING_SL",
                "flow": "X1",
                "severity": "high",
                "dedupe_key": "k_bad",
            }
            ab._write_events(paths, [valid_ev, corrupt_ev_missing, corrupt_ev_bad])

            ru = ab.rollup(root, days=30, now=now)
            self.assertEqual(ru["event_counts"].get("CREEPING_SL"), 1)

            ab._emit_events(paths, {}, {}, [], now)
            kept_ids = [e.get("id") for e in ab._read_events(paths)]
            self.assertEqual(kept_ids, ["ev_ok"])

            ab._write_events(paths, [valid_ev, corrupt_ev_missing, corrupt_ev_bad])
            buf = io.StringIO()
            with patch.object(ab, "_utc_now", return_value=now), patch("sys.stdout", buf):
                rc = ab.main(["--root-dir", str(root), "events", "--since-hours", "1"])
            self.assertEqual(rc, 0)
            cli_rows = json.loads(buf.getvalue())
            self.assertEqual([r["id"] for r in cli_rows], ["ev_ok"])

    def test_agent_bus_index_manifests_skips_vanished_file(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            runs_dir = root / "data" / "backtest_runs"
            runs_dir.mkdir(parents=True, exist_ok=True)
            good = runs_dir / "run_good.json"
            vanished = runs_dir / "run_vanished.json"
            good.write_text(json.dumps({"run_id": "r_good", "trades": []}), encoding="utf-8")
            vanished.write_text(json.dumps({"run_id": "r_van", "trades": []}), encoding="utf-8")

            orig_stat = Path.stat

            def flaky_stat(self_p: Path, *a, **kw):
                if self_p.name == "run_vanished.json":
                    raise FileNotFoundError("vanished")
                return orig_stat(self_p, *a, **kw)

            with patch.object(Path, "stat", flaky_stat):
                idx = ab.index_manifests(root, write=False)
            self.assertEqual([m["run_id"] for m in idx["manifests"]], ["r_good"])

    def test_mcp_run_backtest_cache_fail_closed_when_config_hash_unavailable(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            with (
                patch.object(mcp, "get_flows_roster_ssot", side_effect=RuntimeError("db broken")),
                patch.object(ab, "find_cached_manifest") as mock_find,
            ):
                with self.assertRaises(FileNotFoundError):
                    mcp.execute_mcp_tool(
                        "radartrading_run_backtest",
                        {"reuse_cached_manifest": True},
                        root_dir=root,
                    )
                mock_find.assert_not_called()

            with (
                patch.object(
                    mcp,
                    "get_flows_roster_ssot",
                    return_value={"effective_config": {"config_hash": ""}, "flows": {"X1": {}}},
                ),
                patch.object(ab, "find_cached_manifest") as mock_find2,
            ):
                with self.assertRaises(FileNotFoundError):
                    mcp.execute_mcp_tool(
                        "radartrading_run_backtest",
                        {"reuse_cached_manifest": True, "flows": "X1"},
                        root_dir=root,
                    )
                mock_find2.assert_not_called()

    def test_agent_hooks_scratch_path_rejects_traversal(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.assertTrue(ah._is_workspace_scratch_path("scratch/exp.py", root))
            self.assertFalse(ah._is_workspace_scratch_path("scratch/../app/smc_auto.py", root))
            self.assertFalse(ah._is_workspace_scratch_path("app/smc_auto.py", root))

    def test_roster_ssot_today_stats_ignores_non_finite_r_mult(self) -> None:
        now_msc = int(datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        day_start_msc = int(datetime(2026, 6, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        hist_tables = [
            [
                {
                    "position_id": "p_nan",
                    "symbol": "XAUUSDc",
                    "closed_at_msc": now_msc - 1000,
                    "r_mult": float("nan"),
                    "outcome": "SL",
                },
                {
                    "position_id": "p_ok",
                    "symbol": "XAUUSDc",
                    "closed_at_msc": now_msc,
                    "r_mult": 1.5,
                    "outcome": "TP",
                },
            ]
        ]
        total_r, cnt, _ = roster_ssot._compute_today_stats_from_hist_tables(
            hist_tables,
            origins_map={},
            ref_balance=100.0,
            is_shared_db=False,
            flow_symbol="XAUUSDc",
            matching_origins={"auto_x1"},
            day_start_msc=day_start_msc,
            drift_cutoff_msc=day_start_msc,
        )
        self.assertEqual(cnt, 2)
        self.assertTrue(math.isfinite(total_r))
        self.assertAlmostEqual(total_r, 1.5, places=3)

    def test_parity_drift_audit_rejects_bad_manifest_and_days(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            bad_mp = root / "bad_manifest.json"
            bad_mp.write_text("[]", encoding="utf-8")
            with self.assertRaises(ValueError):
                pda.run_parity_drift_audit(manifest_path=bad_mp, root_dir=root)
            with self.assertRaises(ValueError):
                pda.main(["--run-backtest", "--days", "0"])

    def test_backfill_map_plan_history_slice_and_cli(self) -> None:
        ts = pd.date_range("2026-06-01 00:00:00+00:00", periods=5, freq="1h")
        df = pd.DataFrame({"datetime": ts, "close": [1.0, 2.0, 3.0, 4.0, 5.0]})
        for cut in (
            pd.Timestamp("2026-05-31 23:00:00+00:00"),
            pd.Timestamp("2026-06-01 02:00:00+00:00"),
            pd.Timestamp("2026-06-01 02:30:00+00:00"),
            pd.Timestamp("2026-06-02 00:00:00+00:00"),
        ):
            expected = df[df["datetime"] <= cut].reset_index(drop=True)
            actual = bmp._slice_frame_up_to(df, cut)
            pd.testing.assert_frame_equal(actual, expected)
        self.assertTrue(bmp._slice_frame_up_to(pd.DataFrame(), ts[0]).empty)
        self.assertEqual(bmp.main(["--days", "0"]), 1)
        with patch.object(bmp, "ParquetOHLCVStore") as store_constructor:
            self.assertEqual(bmp.main(["--days", "1", "--symbols", " , "]), 1)
        store_constructor.assert_not_called()

    def test_tuning_report_metrics_filters_non_finite_r(self) -> None:
        ts = pd.date_range("2026-06-01 00:00:00+00:00", periods=3, freq="1h")
        df = pd.DataFrame(
            {
                "entry_time": ts,
                "flow": ["L1", "L1", "L1"],
                "side": ["buy", "buy", "sell"],
                f"out_{tr.TAG}": ["WIN", "LOSS", "WIN"],
                f"r_{tr.TAG}": [1.5, float("nan"), -1.0],
            }
        )
        m = tr.metrics(df, mid=ts[1])
        self.assertEqual(m["n"], 2)
        self.assertTrue(math.isfinite(m["exp"]))
        self.assertTrue(math.isfinite(m["sum_r"]))
        self.assertAlmostEqual(m["sum_r"], 0.5, places=6)

    def test_tuning_build_dataset_cli_and_resample_helper(self) -> None:
        self.assertEqual(tbd.main(["--symbol", "XAUUSDc", "--days", "0"]), 1)
        self.assertEqual(tbd.main(["--symbol", "XAUUSDc", "--swing-lefts", " , "]), 1)
        ts = pd.date_range("2026-06-01 00:00:00+00:00", periods=10, freq="15min")
        df15 = pd.DataFrame(
            {
                "datetime": ts,
                "open": [100.0 + i for i in range(10)],
                "high": [101.0 + i for i in range(10)],
                "low": [99.0 + i for i in range(10)],
                "close": [100.5 + i for i in range(10)],
                "volume": [10.0] * 10,
            }
        )
        h1 = tbd._resample_htf_from_frames("1h", ["15min"], [df15])
        self.assertEqual(len(h1), 2)
        self.assertEqual(pd.Timestamp(h1["datetime"].iloc[0]), pd.Timestamp("2026-06-01 00:00:00+00:00"))
        self.assertEqual(pd.Timestamp(h1["datetime"].iloc[1]), pd.Timestamp("2026-06-01 01:00:00+00:00"))


if __name__ == "__main__":
    unittest.main()

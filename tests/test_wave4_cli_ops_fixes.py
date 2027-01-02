from __future__ import annotations

from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))


class TestWave4CliOpsFixes(unittest.TestCase):
    def test_file_io_is_pid_alive_windows_access_denied(self) -> None:
        from tools.radartrading_ops import file_io

        if os.name != "nt":
            self.skipTest("Windows-specific kernel32 test")

        fake_k32 = MagicMock()
        fake_k32.OpenProcess.return_value = 0
        with (
            patch("ctypes.WinDLL", return_value=fake_k32),
            patch("ctypes.get_last_error", return_value=5),
        ):
            self.assertTrue(file_io._is_pid_alive(999999))

        with (
            patch("ctypes.WinDLL", return_value=fake_k32),
            patch("ctypes.get_last_error", return_value=87),
        ):
            self.assertFalse(file_io._is_pid_alive(999999))

    def test_file_io_atomic_write_and_append_jsonl_missing_newline(self) -> None:
        from tools.radartrading_ops.file_io import (
            _AtomicFileLock,
            append_jsonl_lines_locked,
            atomic_write_text,
        )

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            target = root / "out.txt"
            atomic_write_text(target, "hello-utf8-✓")
            self.assertEqual(target.read_text(encoding="utf-8"), "hello-utf8-✓")
            self.assertEqual([p.name for p in root.iterdir()], ["out.txt"])

            jsonl_p = root / "events.jsonl"
            jsonl_p.write_text('{"a": 1}', encoding="utf-8")
            append_jsonl_lines_locked(jsonl_p, ['{"b": 2}', '{"c": 3}'])
            lines = jsonl_p.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 3)
            self.assertEqual([json.loads(x) for x in lines], [{"a": 1}, {"b": 2}, {"c": 3}])

            lock_p = root / "fail.lock"
            with patch("os.write", side_effect=OSError("disk full")):
                with self.assertRaises(OSError):
                    with _AtomicFileLock(lock_p):
                        pass
            self.assertFalse(lock_p.exists())

    def test_purge_old_data_does_not_count_failed_deletions(self) -> None:
        from scripts import purge_old_data as pod

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            pq_sym = root / "data" / "parquet_ticks" / "XAUUSDC"
            pq_sym.mkdir(parents=True)
            old_tick = pq_sym / "20200101.parquet"
            old_tick.write_bytes(b"1234567890")

            rep_dir = root / "reports"
            rep_dir.mkdir(parents=True)
            old_rep = rep_dir / "daily_report_2020-01-01.md"
            old_rep.write_text("old report", encoding="utf-8")

            mmap_dir = root / "scratch" / "vector_mmap" / "stale_bundle"
            mmap_dir.mkdir(parents=True)
            (mmap_dir / "arr.bin").write_bytes(b"abcdef")
            old_ts = 1_000_000_000
            os.utime(mmap_dir, (old_ts, old_ts))

            with patch("os.remove", side_effect=PermissionError("locked")):
                cnt_t, mb_t = pod.purge_parquet_ticks(
                    str(root / "data" / "parquet_ticks"),
                    days=30,
                    dry_run=False,
                    protected_artifacts=set(),
                    root_dir=root,
                )
                cnt_r, mb_r = pod.purge_old_reports(
                    str(rep_dir),
                    days=30,
                    dry_run=False,
                    protected_artifacts=set(),
                    root_dir=root,
                )
            self.assertEqual(cnt_t, 0)
            self.assertEqual(mb_t, 0.0)
            self.assertEqual(cnt_r, 0)
            self.assertEqual(mb_r, 0.0)

            with patch("shutil.rmtree", return_value=None):
                cnt_m, mb_m = pod.purge_stale_vector_mmap(
                    str(root / "scratch" / "vector_mmap"),
                    max_age_hours=1.0,
                    dry_run=False,
                    protected_artifacts=set(),
                    root_dir=root,
                )
            self.assertEqual(cnt_m, 0)
            self.assertEqual(mb_m, 0.0)

    def test_tuning_run_skips_purge_when_report_fails_and_validates_args(self) -> None:
        from scripts import tuning_run

        with patch.object(sys, "argv", ["tuning_run.py", "--days", "0"]):
            self.assertEqual(tuning_run.main(), 1)
        with patch.object(sys, "argv", ["tuning_run.py", "--symbols", " , "]):
            self.assertEqual(tuning_run.main(), 1)

        fake_proc = MagicMock()
        fake_proc.wait.return_value = 0
        with (
            patch.object(sys, "argv", ["tuning_run.py", "--symbols", "XAUUSDc", "--skip-backfill"]),
            patch.object(tuning_run.subprocess, "Popen", return_value=fake_proc),
            patch.object(tuning_run, "run", return_value=2),
            patch("build_daily_liquidity_map.refresh_regime_volatility_in_map"),
            patch("scripts.purge_old_data.purge_parquet_ticks") as mock_purge_pq,
            patch("scripts.purge_old_data.purge_old_reports") as mock_purge_rep,
        ):
            rc = tuning_run.main()
        self.assertEqual(rc, 2)
        mock_purge_pq.assert_not_called()
        mock_purge_rep.assert_not_called()

    def test_cli_runners_reject_non_positive_days(self) -> None:
        from scripts import run_daily_ops_cli, run_monthly_audit_cli, tuning_backfill, tuning_report

        self.assertEqual(run_daily_ops_cli.main(["--days", "0"]), 1)
        self.assertEqual(run_daily_ops_cli.main(["--promo-days", "-5"]), 1)
        self.assertEqual(run_monthly_audit_cli.main(["--days", "0"]), 1)

        with patch.object(sys, "argv", ["tuning_backfill.py", "--days", "0"]):
            self.assertEqual(tuning_backfill.main(), 1)
        with patch.object(sys, "argv", ["tuning_backfill.py", "--symbols", ""]):
            self.assertEqual(tuning_backfill.main(), 1)
        with patch.object(sys, "argv", ["tuning_report.py", "--days", "0"]):
            self.assertEqual(tuning_report.main(), 1)
        with patch.object(sys, "argv", ["tuning_report.py", "--symbols", ""]):
            self.assertEqual(tuning_report.main(), 1)

    def test_daily_flow_promotion_audit_json_default_str_and_days_guard(self) -> None:
        from scripts import daily_flow_promotion_audit as dfpa

        self.assertEqual(dfpa.main(["--days", "0", "--no-write"]), 1)

        fake_report = {
            "window_days": 30,
            "generated_at_vn": "2026-04-01 04:00",
            "total_flows": 1,
            "summary_counts": {},
            "promote_candidates": [],
            "demote_alerts": [],
            "creeping_sl_alerts": [],
            "scorecard": [],
            "extra_path": Path("reports/example.md"),
            "extra_dt": datetime(2026, 4, 1, 0, 0, tzinfo=timezone.utc),
        }
        buf = io.StringIO()
        with (
            patch.object(dfpa, "evaluate_all_flows_promotion", return_value=fake_report),
            patch("sys.stdout", buf),
        ):
            rc = dfpa.main(["--days", "30", "--no-write", "--json"])
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertEqual(parsed["window_days"], 30)
        self.assertIn("example.md", parsed["extra_path"])

    def test_research_journal_append_repairs_missing_trailing_newline(self) -> None:
        from scripts import research_journal as rj

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            jp = root / "research_journal.jsonl"
            mp = root / "research_journal.md"
            first = {
                "id": "rj_1",
                "logged_at_utc": "2026-04-01T00:00:00+00:00",
                "kind": "rnd",
                "flows": ["X1"],
                "title": "t1",
                "hypothesis": "h1",
                "verdict": "REJECTED",
                "applied": False,
                "summary": "s1",
                "review_after_utc": "2026-04-15T00:00:00+00:00",
            }
            jp.write_text(json.dumps(first), encoding="utf-8")

            second = dict(first, id="rj_2", title="t2")
            rj.append_entry(second, journal_path=jp, md_path=mp)
            entries, bad = rj.load_entries(jp)
            self.assertEqual(bad, 0)
            self.assertEqual(len(entries), 2)
            self.assertEqual({e["id"] for e in entries}, {"rj_1", "rj_2"})

    def test_tuning_common_read_json_and_jsonl_type_safety(self) -> None:
        import tuning_common as tc

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            arr_json = root / "arr.json"
            arr_json.write_text("[1, 2, 3]", encoding="utf-8")
            self.assertEqual(tc.read_json(arr_json), {})

            mixed_jsonl = root / "mixed.jsonl"
            mixed_jsonl.write_text('{"k": 1}\n[1, 2]\n"str"\n{"k": 2}\n', encoding="utf-8")
            self.assertEqual(tc.read_jsonl(mixed_jsonl), [{"k": 1}, {"k": 2}])

    def test_boss_ops_simulate_rejects_inverted_geometry(self) -> None:
        from tools.radartrading_ops.boss_ops import _simulate_setup_forward_ohlc

        store = MagicMock()
        as_of = pd.Timestamp("2026-04-01T00:00:00Z")

        res_buy_bad = _simulate_setup_forward_ohlc(
            store,
            symbol="XAUUSDc",
            as_of_ts=as_of,
            setup={"side": "buy", "entry": 3000.0, "stop_loss": 2990.0, "take_profit": 2980.0},
        )
        self.assertFalse(res_buy_bad["simulated"])
        self.assertEqual(res_buy_bad["reason"], "invalid_setup_geometry")

        res_sell_bad = _simulate_setup_forward_ohlc(
            store,
            symbol="XAUUSDc",
            as_of_ts=as_of,
            setup={"side": "sell", "entry": 3000.0, "stop_loss": 3010.0, "take_profit": 3020.0},
        )
        self.assertFalse(res_sell_bad["simulated"])
        self.assertEqual(res_sell_bad["reason"], "invalid_setup_geometry")

    def test_diagnostics_serialize_bars_handles_tz_naive_datetime(self) -> None:
        from tools.radartrading_ops.diagnostics import _serialize_bars

        df = pd.DataFrame(
            [
                {
                    "datetime": pd.Timestamp("2026-04-01 01:00:00"),
                    "open": 100.0,
                    "high": 102.0,
                    "low": 99.0,
                    "close": 101.0,
                    "volume": 10.0,
                }
            ]
        )
        bars = _serialize_bars(df, "5min", 5)
        self.assertEqual(len(bars), 1)
        self.assertTrue(bars[0]["open_utc"].endswith("+00:00"))
        self.assertEqual(bars[0]["close_utc"], "2026-04-01T01:05:00+00:00")

    def test_quant_tournament_referee_main_formats_string_param_winner(self) -> None:
        from tools import quant_tournament_harness as qth

        fake_report = {
            "total_candidates": 1,
            "approved_count": 1,
            "rejected_spike_count": 0,
            "recommended_winner": {
                "param_name": "trigger_tf",
                "param_value": "15min",
                "delta_net_r": 2.5,
            },
            "out_md_path": "scratch/fake.md",
        }
        buf = io.StringIO()
        with (
            patch.object(qth, "run_referee", return_value=fake_report),
            patch("sys.stdout", buf),
        ):
            rc = qth.main(["referee", "--baseline", "b.json", "--grid-dir", "g"])
        self.assertEqual(rc, 0)
        self.assertIn("trigger_tf=15min (+2.50R)", buf.getvalue())

    def test_skill_scripts_handle_missing_optional_columns_and_naive_start_utc(self) -> None:
        ab_script = ROOT / ".agents" / "skills" / "quant-entry-optimizer" / "scripts" / "ab_compare_manifests.py"
        autopsy_script = ROOT / ".agents" / "skills" / "quant-entry-optimizer" / "scripts" / "entry_autopsy.py"

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            base_m = root / "base.json"
            cand_m = root / "cand.json"
            out_j = root / "autopsy_out.json"
            trade_a = {
                "symbol": "XAUUSDc",
                "flow_id": "X1",
                "side": "buy",
                "entry": 3000.0,
                "sl": 2995.0,
                "tp": 3010.0,
                "risk": 5.0,
                "entry_utc": "2026-04-01T01:00:00+00:00",
                "exit_utc": "2026-04-01T02:00:00+00:00",
                "outcome": "SL",
                "r_mult": -1.0,
            }
            trade_b = dict(trade_a, entry_utc="2026-04-02T01:00:00+00:00", exit_utc="2026-04-02T02:00:00+00:00", outcome="TP", r_mult=2.0)
            payload_base = {"start_utc": "2026-04-01T00:00:00", "trades": [trade_a, trade_b]}
            payload_cand = {"start_utc": "2026-04-01T00:00:00", "trades": [trade_b]}
            base_m.write_text(json.dumps(payload_base), encoding="utf-8")
            cand_m.write_text(json.dumps(payload_cand), encoding="utf-8")

            proc_ab = subprocess.run(
                [sys.executable, str(ab_script), "--baseline", str(base_m), "--candidate", str(cand_m)],
                cwd=str(ROOT),
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            self.assertEqual(proc_ab.returncode, 0, proc_ab.stderr)
            self.assertIn("Tick-Exact Only", proc_ab.stdout)

            proc_au = subprocess.run(
                [sys.executable, str(autopsy_script), "--manifest", str(base_m), "--out-json", str(out_j)],
                cwd=str(ROOT),
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            self.assertEqual(proc_au.returncode, 0, proc_au.stderr)
            self.assertTrue(out_j.exists())
            parsed = json.loads(out_j.read_text(encoding="utf-8"))
            self.assertEqual(parsed["overall"]["n"], 2)


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

import io
import json
import math
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app import tuning_journal
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperStore
from app.paper_trading import PaperPosition, PaperTrade
from scripts import (
    daily_flow_promotion_audit as dfpa,
    monthly_strategy_audit as msa,
    research_journal as rj,
    run_daily_ops_cli,
    run_monthly_audit_cli,
    shift_left_check as slc,
    tuning_backfill as tb,
    tuning_build_dataset as tbd,
    tuning_common as tc,
    tuning_report as tr,
    tuning_run,
    update_smc_params as usp,
)


class TestWave6TuningCommonFixes(unittest.TestCase):
    def test_timeframe_minutes_rejects_zero_and_negative(self) -> None:
        self.assertEqual(tc.timeframe_minutes("15min"), 15)
        self.assertEqual(tc.timeframe_minutes("1h"), 60)
        self.assertEqual(tc.timeframe_minutes("1d"), 1440)
        self.assertEqual(tc.timeframe_minutes("1w"), 10080)
        self.assertEqual(tc.timeframe_minutes("1M"), 43200)
        for bad in ("0min", "-5min", "0h", "-1h", "0d", "0m", "0w", "0M", "abcmin", ""):
            with self.subTest(tf=bad):
                with self.assertRaises(ValueError):
                    tc.timeframe_minutes(bad)

    def test_sl_distance_handles_nan_and_negative_atr_safely(self) -> None:
        dist_nan, bnd_nan = tc.sl_distance("XAUUSDc", "buy", 3500.0, 3495.0, float("nan"), 0.5, hour_utc=8)
        self.assertTrue(math.isfinite(dist_nan))
        self.assertGreater(dist_nan, 0.0)
        self.assertEqual(bnd_nan, "floor")

        dist_neg, bnd_neg = tc.sl_distance("XAUUSDc", "sell", 3500.0, 3505.0, -5.0, 0.5, hour_utc=8)
        self.assertTrue(math.isfinite(dist_neg))
        self.assertGreater(dist_neg, 0.0)
        self.assertEqual(bnd_neg, "floor")

        dist_nan_entry, bnd_nan_entry = tc.sl_distance("XAUUSDc", "buy", float("nan"), 3495.0, 5.0, 0.5, hour_utc=8)
        self.assertTrue(math.isfinite(dist_nan_entry))
        self.assertEqual(bnd_nan_entry, "floor")

    def test_simulate_trade_fail_closed_on_invalid_sl_entry_rr(self) -> None:
        h = np.array([3501.0, 3510.0])
        l = np.array([3499.0, 3498.0])
        c = np.array([3500.0, 3508.0])
        for entry, sl_dist, rr in (
            (3500.0, 0.0, 1.6),
            (3500.0, -2.0, 1.6),
            (3500.0, float("nan"), 1.6),
            (float("nan"), 5.0, 1.6),
            (3500.0, 5.0, 0.0),
            (3500.0, 5.0, float("inf")),
        ):
            with self.subTest(entry=entry, sl_dist=sl_dist, rr=rr):
                with self.assertRaises(ValueError):
                    tc.simulate_trade(h, l, c, 0, "buy", entry, sl_dist, rr, "XAUUSDc")

    def test_simulate_trade_clamps_inverted_tp_overrides(self) -> None:
        h = np.array([3501.0, 3530.0])
        l = np.array([3499.0, 3499.5])
        c = np.array([3500.0, 3525.0])
        res = tc.simulate_trade(
            h, l, c, 0, "buy", 3500.0, 10.0, 1.6, "XAUUSDc",
            tp_floor_override=20.0, tp_ceiling_override=12.0,
        )
        self.assertEqual(res["outcome"], "WIN")
        self.assertAlmostEqual(res["r"], 2.0, places=3)


class TestWave6TuningBackfillAndBuildFixes(unittest.TestCase):
    def test_backfill_fail_closed_when_feed_errors_and_all_fallbacks_empty(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            store = ParquetOHLCVStore(str(td / "tune"))
            live_store = ParquetOHLCVStore(str(td / "live"))
            feed = MagicMock()
            feed.fetch_rates.side_effect = RuntimeError("MT5 IPC down")
            with (
                patch.object(tb, "load_live_params", return_value={"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"}),
                patch.object(tb, "load_specialized_flow_configs", return_value=[]),
            ):
                with self.assertRaises(RuntimeError):
                    tb.backfill_symbol(feed, store, "XAUUSDc", 14, live_store=live_store)

    def test_backfill_does_not_save_only_unclosed_bar(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            store = ParquetOHLCVStore(str(td / "tune"))
            future_bar = pd.DataFrame({
                "datetime": [pd.Timestamp.now(tz="UTC") + pd.Timedelta(minutes=1)],
                "open": [3500.0],
                "high": [3505.0],
                "low": [3495.0],
                "close": [3502.0],
                "volume": [10.0],
            })
            feed = MagicMock()
            feed.fetch_rates.return_value = future_bar
            with (
                patch.object(tb, "load_live_params", return_value={"trigger_tf": "15min", "setup_tf": "15min", "macro_tf": "15min"}),
                patch.object(tb, "load_specialized_flow_configs", return_value=[]),
            ):
                cov = tb.backfill_symbol(feed, store, "XAUUSDc", 14, live_store=None)
            self.assertEqual(cov["15min"]["bars"], 0)
            saved = store.load_frame("15min", "XAUUSDC")
            self.assertTrue(saved is None or saved.empty)

    def test_build_dataset_cli_rejects_invalid_swing_lefts_and_eqh_tols(self) -> None:
        for argv in (
            ["--symbol", "XAUUSDc", "--swing-lefts", "0,2"],
            ["--symbol", "XAUUSDc", "--swing-lefts", "-1"],
            ["--symbol", "XAUUSDc", "--swing-lefts", "abc"],
            ["--symbol", "XAUUSDc", "--eqh-tols", "0.0,0.12"],
            ["--symbol", "XAUUSDc", "--eqh-tols", "nan"],
            ["--symbol", "XAUUSDc", "--eqh-tols", "-0.1"],
        ):
            with self.subTest(argv=argv):
                err = io.StringIO()
                with redirect_stderr(err):
                    rc = tbd.main(argv)
                self.assertEqual(rc, 1)


class TestWave6TuningReportAndRunFixes(unittest.TestCase):
    def test_metrics_max_dd_starts_from_zero_peak_for_initial_losses(self) -> None:
        t0 = pd.Timestamp("2026-12-01 10:00:00+00:00")
        df_one_loss = pd.DataFrame([
            {"entry_time": t0, "flow": "L1", "side": "buy", f"out_{tr.TAG}": "LOSS", f"r_{tr.TAG}": -1.0},
        ])
        m1 = tr.metrics(df_one_loss, mid=None)
        self.assertAlmostEqual(m1["max_dd"], 1.0, places=6)

        df_two_losses = pd.DataFrame([
            {"entry_time": t0, "flow": "L1", "side": "buy", f"out_{tr.TAG}": "LOSS", f"r_{tr.TAG}": -1.0},
            {"entry_time": t0 + pd.Timedelta(hours=1), "flow": "L1", "side": "sell", f"out_{tr.TAG}": "LOSS", f"r_{tr.TAG}": -1.0},
        ])
        m2 = tr.metrics(df_two_losses, mid=None)
        self.assertAlmostEqual(m2["max_dd"], 2.0, places=6)

        df_win_then_loss = pd.DataFrame([
            {"entry_time": t0, "flow": "L1", "side": "buy", f"out_{tr.TAG}": "WIN", f"r_{tr.TAG}": 2.0},
            {"entry_time": t0 + pd.Timedelta(hours=1), "flow": "L1", "side": "sell", f"out_{tr.TAG}": "LOSS", f"r_{tr.TAG}": -1.0},
        ])
        m3 = tr.metrics(df_win_then_loss, mid=None)
        self.assertAlmostEqual(m3["max_dd"], 1.0, places=6)

    def test_decide_and_decide_specialized_handle_empty_table(self) -> None:
        res = tr.decide("BTCUSDc", "displacement_mult", 0.8, {}, coverage_ok=True, cooldown_since=None)
        self.assertEqual(res["decision"], "keep")
        self.assertIn("không có bảng dữ liệu", res["reason"])

        cfg = MagicMock()
        cfg.flow_id = "X6"
        res_sp = tr.decide_specialized_flow(cfg, "max_penetration_atr", 0.85, {}, coverage_ok=True, min_cov_days=9.0, cooldown_since=None)
        self.assertEqual(res_sp["decision"], "keep")
        self.assertIn("không có bảng dữ liệu", res_sp["reason"])

    def test_parse_ts_or_handles_empty_and_invalid_strings(self) -> None:
        fb = pd.Timestamp("2026-12-01 00:00:00+00:00")
        self.assertEqual(tr._parse_ts_or(None, fb), fb)
        self.assertEqual(tr._parse_ts_or("", fb), fb)
        self.assertEqual(tr._parse_ts_or("not-a-timestamp", fb), fb)
        self.assertEqual(
            tr._parse_ts_or("2026-12-05T12:00:00Z", fb),
            pd.Timestamp("2026-12-05 12:00:00+00:00"),
        )

    def test_live_sections_md_handles_missing_columns_and_non_utc_offsets(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            j_path = td / "live_journal.jsonl"
            pc_path = td / "param_changes.jsonl"
            now_plus7 = (datetime.now(timezone.utc) + timedelta(hours=7)).replace(tzinfo=timezone(timedelta(hours=7)))
            j_path.write_text(
                json.dumps({"logged_at": now_plus7.isoformat(), "event": "heartbeat"}) + "\n",
                encoding="utf-8",
            )
            pc_path.write_text(
                json.dumps({"logged_at": now_plus7.isoformat(), "symbol": "XAUUSDc", "param": "swing_left", "old": 2, "new": 3}) + "\n",
                encoding="utf-8",
            )
            with patch.object(tr, "JOURNAL_PATH", j_path), patch.object(tr, "PARAM_CHANGES_PATH", pc_path):
                md = tr.live_sections_md(14)
            self.assertIn("1 sự kiện", md)
            self.assertIn("swing_left", md)

    def test_tuning_run_terminates_orphans_on_popen_error(self) -> None:
        proc1 = MagicMock()
        proc1.poll.return_value = None
        proc1.wait.return_value = 0
        calls = {"n": 0}

        def fake_popen(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                return proc1
            raise OSError("spawn failed")

        with (
            patch.object(sys, "argv", ["tuning_run.py", "--skip-backfill", "--symbols", "XAUUSDc,BTCUSDc,XAUUSDc"]),
            patch.object(subprocess, "Popen", side_effect=fake_popen),
            patch("build_daily_liquidity_map.refresh_regime_volatility_in_map"),
        ):
            with self.assertRaises(OSError):
                tuning_run.main()
        proc1.terminate.assert_called_once()


class TestWave6TuningJournalFixes(unittest.TestCase):
    def test_append_inserts_newline_when_existing_file_lacks_trailing_newline(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "journal.jsonl"
            p.write_text('{"event":"first"}', encoding="utf-8")
            self.assertTrue(tuning_journal.append_event("second", {"symbol": "XAUUSDc"}, path=p))
            events = tuning_journal.read_events(p)
            self.assertEqual([e["event"] for e in events], ["first", "second"])

    def test_read_events_returns_empty_on_directory_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(tuning_journal.read_events(Path(tmp)), [])


class TestWave6UpdateSmcParamsFixes(unittest.TestCase):
    def test_update_params_rejects_invalid_numeric_values(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            db = td / "data" / "paper_trading.sqlite3"
            for kwargs in (
                {"swing_left": 0},
                {"swing_left": -2},
                {"displacement_mult": 0.0},
                {"displacement_mult": float("nan")},
                {"buffer_atr_mult": -0.1},
                {"max_penetration_atr": float("inf")},
                {"l2_swing_left": 0},
                {"l2_primary_rr": -1.0},
            ):
                with self.subTest(kwargs=kwargs):
                    with self.assertRaises(ValueError):
                        usp.update_params(
                            symbol="XAUUSDc",
                            db_path=db,
                            root_dir=td,
                            api_url="http://127.0.0.1:9",
                            log_cooldown=False,
                            **kwargs,
                        )

    def test_update_specialized_flow_rejects_zero_swing_left_and_nan(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            db = td / "data" / "paper_trading.sqlite3"
            for kwargs in ({"swing_left": 0}, {"displacement_mult": float("nan")}, {"eqh_tolerance_atr": 0.0}):
                with self.subTest(kwargs=kwargs):
                    with self.assertRaises(ValueError):
                        usp.update_specialized_flow_params(
                            flow_id="X6",
                            symbol="XAUUSDc",
                            db_path=db,
                            root_dir=td,
                            api_url="http://127.0.0.1:9",
                            log_cooldown=False,
                            **kwargs,
                        )

    def test_cli_returns_exit_code_2_on_value_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            db = td / "data" / "paper_trading.sqlite3"
            err = io.StringIO()
            with (
                patch.object(sys, "argv", ["update_smc_params.py", "--flow", "UNKNOWN_FLOW", "--db-path", str(db)]),
                redirect_stderr(err),
            ):
                rc = usp.main()
            self.assertEqual(rc, 2)
            self.assertIn("[✗]", err.getvalue())


class TestWave6AuditAndResearchJournalFixes(unittest.TestCase):
    def test_daily_flow_promotion_fmt_handles_numpy_and_non_finite(self) -> None:
        self.assertEqual(dfpa._fmt(np.float32(1.25), 2), "1.25")
        self.assertEqual(dfpa._fmt(np.float32("nan"), 2), "-")
        self.assertEqual(dfpa._fmt(float("inf"), 2), "-")
        self.assertEqual(dfpa._fmt(None, 2), "-")

    def test_monthly_audit_parses_flow_prefix_origins(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            now = datetime.now(timezone.utc)
            now_msc = int(now.timestamp() * 1000)
            live_db = root / "data" / "paper_trading.sqlite3"
            store = PaperStore(live_db)
            store.initialize(initial_balance=Decimal("4000"), leverage=500)
            pos = PaperPosition(
                position_id="flow-x6-1",
                symbol="XAUUSDc",
                side="buy",
                volume=Decimal("0.01"),
                entry_price=Decimal("2650"),
                stop_loss=Decimal("2640"),
                take_profit=Decimal("2666"),
                opened_at_msc=now_msc - 3600_000,
                margin_used=Decimal("5"),
            )
            store.open_position(pos, origin="auto_x6")
            store.close_position(
                "flow-x6-1",
                PaperTrade(
                    position=pos,
                    exit_price=Decimal("2666"),
                    closed_at_msc=now_msc - 1800_000,
                    reason="take_profit",
                    realized_pnl=Decimal("1.6"),
                ),
            )
            with store._connection() as conn:
                conn.execute(
                    "UPDATE paper_position_owners SET origin = ? WHERE position_id = ?",
                    ("flow_X6", "flow-x6-1"),
                )
            md_text, summary = msa.generate_audit_report(days=30, root_dir=root, live_db_path=live_db)
            self.assertEqual(summary["overall_auto"]["n"], 1)
            self.assertIn("X6", md_text)
            x6_card = next(c for c in summary["flow_promotion_scorecard"] if c["flow_id"] == "X6")
            self.assertEqual(x6_card["live_stats"]["n"], 1)

    def test_research_journal_rejects_nan_metrics_and_handles_all_no_snapshot_and_missing_sentinel(self) -> None:
        for bad in ('{"pf": NaN}', '{"pf": Infinity}', '{"pf": -Infinity}'):
            with self.subTest(bad=bad):
                with self.assertRaises(rj.JournalError):
                    rj.parse_metrics(bad)

        self.assertEqual(
            rj.diff_strategy_keys({"k": "<missing>"}, {}),
            ["k"],
        )

        entries = [
            {
                "id": "rj_1",
                "logged_at_utc": "2026-12-24T00:00:00+00:00",
                "flows": ["ALL"],
                "verdict": "MONITOR",
                "config_snapshot": {},
            }
        ]
        rows = rj.compute_drift(entries, {"X5": {"swing_left": 2}}, ["X5"])
        self.assertEqual(rows[0]["status"], rj.DRIFT_NO_SNAPSHOT)


class TestWave6WrapperClisAndShiftLeftFixes(unittest.TestCase):
    def test_wrapper_clis_return_1_on_oserror(self) -> None:
        with patch.object(subprocess, "call", side_effect=OSError("missing exe")):
            err1, err2 = io.StringIO(), io.StringIO()
            with redirect_stdout(io.StringIO()), redirect_stderr(err1):
                rc1 = run_daily_ops_cli.main(["--days", "14"])
            with redirect_stdout(io.StringIO()), redirect_stderr(err2):
                rc2 = run_monthly_audit_cli.main(["--days", "30"])
        self.assertEqual(rc1, 1)
        self.assertEqual(rc2, 1)
        self.assertIn("Failed to launch", err1.getvalue())
        self.assertIn("Failed to launch", err2.getvalue())

    def test_shift_left_no_comments_fails_closed_on_missing_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "does_not_exist.py"
            err = io.StringIO()
            with redirect_stderr(err):
                rc = slc.main(["--no-comments", str(missing)])
        self.assertEqual(rc, 1)
        self.assertIn("not found", err.getvalue())

    def test_shift_left_staged_fails_closed_when_git_fails(self) -> None:
        failed_proc = subprocess.CompletedProcess(args=[], returncode=128, stdout="", stderr="not a git repo")
        with patch.object(subprocess, "run", return_value=failed_proc):
            self.assertIsNone(slc._staged_python_files())
            err = io.StringIO()
            with redirect_stderr(err):
                rc = slc.main(["--staged"])
        self.assertEqual(rc, 1)
        self.assertIn("Failed to read staged files", err.getvalue())


if __name__ == "__main__":
    unittest.main()

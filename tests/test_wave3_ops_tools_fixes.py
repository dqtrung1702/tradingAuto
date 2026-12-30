from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

from app.configs import LIVE_SYMBOLS
from scripts import build_daily_liquidity_map as bdlm
from scripts import purge_old_data as pod
from scripts import research_journal as rj
from tools import agent_bus as ab
from tools import boss_review_harness as brh
from tools import parity_drift_audit as pda
from tools.radartrading_ops import boss_ops
from tools.radartrading_ops.file_io import _AtomicFileLock


class TestWave3OpsToolsFixes(unittest.TestCase):
    def test_opt01_forex_not_excused_by_daily_stop(self) -> None:
        base_dt = datetime(2026, 4, 10, 12, 0, tzinfo=timezone.utc)
        entry_msc = int(base_dt.timestamp() * 1000)
        prior_close_msc = entry_msc - 600_000
        db_hist = [
            {
                "position_id": "p1",
                "opened_at_msc": prior_close_msc - 1_200_000,
                "closed_at_msc": prior_close_msc,
                "r_mult": -3.5,
            }
        ]
        prior_bt = [
            {
                "entry_msc": prior_close_msc - 1_200_000,
                "exit_msc": prior_close_msc,
                "r_mult": -3.5,
            }
        ]
        ledger = pda.DailyCumulativeRLedger.from_events([prior_close_msc], [-3.5])

        for fx_sym, fid in (("EURUSDc", "E1"), ("GBPUSDc", "G1"), ("USDJPYc", "J1")):
            bt_trade = {
                "flow_id": fid,
                "symbol": fx_sym,
                "side": "buy",
                "entry_msc": entry_msc,
            }
            reasons_hist = pda._detect_bt_only_gate_reasons(
                bt_trade,
                flow_db_history=db_hist,
                flow_prior_bt_trades=prior_bt,
                carry_busy_map={},
                news_windows=[],
                tick_gaps_by_sym={},
                enforces_news_blackout=False,
            )
            self.assertFalse(any(r.startswith("flow_daily_stop_") for r in reasons_hist), fx_sym)

            reasons_ledger = pda._detect_bt_only_gate_reasons(
                bt_trade,
                flow_db_history=db_hist,
                flow_prior_bt_trades=prior_bt,
                carry_busy_map={},
                news_windows=[],
                tick_gaps_by_sym={},
                db_cum_r_ledger=ledger,
                enforces_news_blackout=False,
            )
            self.assertFalse(any(r.startswith("flow_daily_stop_") for r in reasons_ledger), fx_sym)

        xau_bt = {
            "flow_id": "X1",
            "symbol": "XAUUSDc",
            "side": "buy",
            "entry_msc": entry_msc,
        }
        xau_db_reasons = pda._detect_bt_only_gate_reasons(
            xau_bt,
            flow_db_history=db_hist,
            flow_prior_bt_trades=[],
            carry_busy_map={},
            news_windows=[],
            tick_gaps_by_sym={},
            enforces_news_blackout=False,
        )
        self.assertTrue(any("flow_daily_stop_-3.0R (db_day_r=" in r for r in xau_db_reasons))

        xau_bt_reasons = pda._detect_bt_only_gate_reasons(
            xau_bt,
            flow_db_history=[],
            flow_prior_bt_trades=prior_bt,
            carry_busy_map={},
            news_windows=[],
            tick_gaps_by_sym={},
            enforces_news_blackout=False,
        )
        self.assertTrue(any("flow_daily_stop_-3.0R (bt_day_r=" in r for r in xau_bt_reasons))

    def test_opt02_boss_flow_id_normalization(self) -> None:
        self.assertEqual(boss_ops._normalize_boss_flow_id({"origin_flow_id": "x5", "flow_id": "B1"}), "X5")
        self.assertEqual(boss_ops._normalize_boss_flow_id({"flow_id": "WATCH(b2)"}), "B2")
        self.assertEqual(boss_ops._normalize_boss_flow_id({"flow_id": "MANUAL(g1)"}), "G1")
        self.assertEqual(boss_ops._normalize_boss_flow_id({"flow_id": "REPLAY:e1"}), "E1")
        self.assertEqual(boss_ops._normalize_boss_flow_id({"flow_id": "PIT:o2"}), "O2")
        self.assertEqual(boss_ops._normalize_boss_flow_id({"flow_id": "WATCH:j1"}), "J1")
        self.assertEqual(boss_ops._normalize_boss_flow_id({"flow_id": "MANUAL:t1"}), "T1")
        self.assertEqual(boss_ops._normalize_boss_flow_id({"origin_flow_id": "REPLAY:WATCH(x7)"}), "X7")
        self.assertEqual(boss_ops._normalize_boss_flow_id({}, default="UNKNOWN"), "UNKNOWN")

    def test_opt02_audit_boss_operations_readonly_and_cutoff(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            boss_db = data_dir / "boss_paper.db"

            now = datetime.now(timezone.utc)
            recent_msc = int((now - timedelta(days=2)).timestamp() * 1000)
            old_msc = int((now - timedelta(days=45)).timestamp() * 1000)

            conn = sqlite3.connect(str(boss_db))
            try:
                conn.execute(
                    "CREATE TABLE paper_account (id INTEGER PRIMARY KEY, balance TEXT, leverage TEXT, currency TEXT)"
                )
                conn.execute("INSERT INTO paper_account VALUES (1, '1250.5', '200', 'USD')")
                conn.execute(
                    "CREATE TABLE open_positions (position_id TEXT PRIMARY KEY, symbol TEXT, side TEXT, volume TEXT, entry_price TEXT, stop_loss TEXT, take_profit TEXT, opened_at_msc INTEGER, margin_used TEXT)"
                )
                conn.execute(
                    "INSERT INTO open_positions VALUES ('op1', 'XAUUSDc', 'buy', '0.1', '3000', '2990', '3020', ?, '10')",
                    (recent_msc,),
                )
                conn.execute(
                    "CREATE TABLE closed_trades (position_id TEXT PRIMARY KEY, symbol TEXT, side TEXT, volume TEXT, entry_price TEXT, stop_loss TEXT, take_profit TEXT, opened_at_msc INTEGER, margin_used TEXT, exit_price TEXT, closed_at_msc INTEGER, reason TEXT, realized_pnl TEXT, pnl_currency TEXT)"
                )
                conn.execute(
                    "INSERT INTO closed_trades VALUES ('c_recent_win', 'XAUUSDc', 'buy', '0.1', '3000', '2990', '3020', ?, '10', '3020', ?, 'take_profit', '120.0', 'USD')",
                    (recent_msc - 60_000, recent_msc),
                )
                conn.execute(
                    "INSERT INTO closed_trades VALUES ('c_recent_loss', 'XAUUSDc', 'sell', '0.1', '3000', '3010', '2980', ?, '10', '3010', ?, 'stop_loss', '-40.0', 'USD')",
                    (recent_msc - 30_000, recent_msc + 10_000),
                )
                conn.execute(
                    "INSERT INTO closed_trades VALUES ('c_old_loss', 'XAUUSDc', 'sell', '0.1', '3000', '3010', '2980', ?, '10', '3010', ?, 'stop_loss', '-999.0', 'USD')",
                    (old_msc - 30_000, old_msc),
                )
                conn.commit()
            finally:
                conn.close()

            reviews_path = data_dir / "boss_reviews.jsonl"
            rev_rec = {
                "status": "ok",
                "reviewed_at": (now - timedelta(hours=3)).isoformat(),
                "origin_flow_id": "REPLAY:X5",
                "flow_id": "WATCH(B1)",
                "symbol": "XAUUSDc",
                "signal_id": "REPLAY:123",
                "review": {
                    "decision": "ENTER_NOW",
                    "archetype": "SWEEP",
                    "total_score": 82,
                    "scores": {},
                    "missing_data": [],
                },
            }
            reviews_path.write_text(json.dumps(rev_rec) + "\n", encoding="utf-8")

            connect_calls: list[tuple[tuple, dict]] = []
            orig_connect = sqlite3.connect

            def _spy_connect(*args, **kwargs):
                connect_calls.append((args, kwargs))
                return orig_connect(*args, **kwargs)

            with patch.object(boss_ops.sqlite3, "connect", side_effect=_spy_connect):
                rep = boss_ops.audit_boss_operations(root_dir=root, days=10)

            self.assertTrue(any("mode=ro" in str(a[0]) and kw.get("uri") is True for a, kw in connect_calls))
            p_acc = rep["paper_account"]
            self.assertTrue(p_acc["db_exists"])
            self.assertEqual(p_acc["balance"], 1250.5)
            self.assertEqual(p_acc["open_count"], 1)
            self.assertEqual(p_acc["closed_count"], 2)
            self.assertEqual(p_acc["wins"], 1)
            self.assertEqual(p_acc["losses"], 1)
            self.assertEqual(p_acc["net_pnl"], 80.0)
            self.assertEqual(p_acc["profit_factor"], 3.0)
            self.assertIn("X5", rep["veto_counterfactual"]["by_flow"])
            self.assertNotIn("B1", rep["veto_counterfactual"]["by_flow"])

    def test_opt02_replay_harness_normalizes_origin_flow_id(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            now = datetime.now(timezone.utc)
            rev_rec = {
                "status": "ok",
                "reviewed_at": (now - timedelta(hours=2)).isoformat(),
                "origin_flow_id": "PIT:E1",
                "flow_id": "MANUAL(B9)",
                "symbol": "EURUSDc",
                "signal_id": "PIT:99",
                "review": {
                    "decision": "WAIT_SETUP",
                    "total_score": 68,
                    "gate_failures": [],
                },
            }
            (data_dir / "boss_reviews.jsonl").write_text(json.dumps(rev_rec) + "\n", encoding="utf-8")

            fake_pit = {
                "ok": True,
                "flow_id": "E1",
                "symbol": "EURUSDc",
                "as_of": now.isoformat(),
                "quote_source": "test",
                "context_completeness": {
                    "completeness_score": 90.0,
                    "poi_confluence_covered": True,
                    "micro_tf_covered": True,
                    "smt_divergence_detected": False,
                },
                "payload": {},
                "review": None,
            }
            with patch.object(boss_ops, "build_pit_boss_payload", return_value=fake_pit) as m_pit:
                res = boss_ops.run_boss_replay_harness(
                    root_dir=root,
                    source="boss_reviews",
                    flows=["E1"],
                    days=7,
                    limit=5,
                )
            self.assertEqual(res["evaluated_count"], 1)
            self.assertEqual(res["items"][0]["flow_id"], "E1")
            m_pit.assert_called_once()

    def test_opt03_atomic_file_lock_fail_closed_on_read_error(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            lock_p = Path(td) / "test.lock"
            lock = _AtomicFileLock(lock_p, timeout_sec=1.0)
            lock_p.write_text("{corrupt-json", encoding="utf-8")
            self.assertFalse(lock._owns_current_lock_file())
            lock.__exit__(None, None, None)
            self.assertTrue(lock_p.exists())

            with patch.object(Path, "read_text", side_effect=PermissionError("locked")):
                self.assertFalse(lock._owns_current_lock_file())

            lock_p.write_text(json.dumps({"token": lock._owner_token}), encoding="utf-8")
            self.assertTrue(lock._owns_current_lock_file())
            lock.__exit__(None, None, None)
            self.assertFalse(lock_p.exists())

    def test_opt04_journal_naive_now_and_epoch_sorting(self) -> None:
        entries = [
            {
                "id": "e_earlier_plus7",
                "logged_at_utc": "2026-04-01T09:00:00+07:00",
                "flows": ["X1"],
                "kind": "rnd",
                "verdict": "MONITOR",
                "title": "Earlier UTC",
                "params_proven": "p_old",
                "review_after_utc": "2026-04-02T00:00:00+00:00",
            },
            {
                "id": "e_later_utc",
                "logged_at_utc": "2026-04-01T05:00:00+00:00",
                "flows": ["X1"],
                "kind": "ab_test",
                "verdict": "ADOPTED",
                "title": "Later UTC",
                "params_proven": "p_new",
                "review_after_utc": "2026-04-20T00:00:00+00:00",
            },
        ]
        naive_now = datetime(2026, 4, 10, 12, 0, 0)

        queried = rj.query_entries(entries, flows=["X1"], days=30, now=naive_now)
        self.assertEqual([e["id"] for e in queried], ["e_later_utc", "e_earlier_plus7"])

        summary = rj.summarize_by_flow(entries, now=naive_now)
        self.assertEqual(summary["X1"]["last_verdict"], "ADOPTED")
        self.assertEqual(summary["X1"]["last_title"], "Later UTC")
        self.assertEqual(summary["X1"]["review_due"], 1)

        jb = ab._journal_block("X1", entries, datetime(2026, 4, 10, 12, 0, tzinfo=timezone.utc))
        self.assertEqual([r["id"] for r in jb["recent"]], ["e_later_utc", "e_earlier_plus7"])

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            j_path = root / "data" / "research" / "research_journal.jsonl"
            j_path.parent.mkdir(parents=True, exist_ok=True)
            j_path.write_text("\n".join(json.dumps(e) for e in entries) + "\n", encoding="utf-8")
            det = ab.detail(root, "X1", "journal")
            self.assertEqual([r["id"] for r in det], ["e_later_utc", "e_earlier_plus7"])

    def test_opt05_purge_parquet_ticks_auto_loads_journal_protection(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            pq_dir = root / "data" / "parquet_ticks" / "XAUUSDc"
            pq_dir.mkdir(parents=True, exist_ok=True)
            protected_file = pq_dir / "20200101.parquet"
            unprotected_file = pq_dir / "20200102.parquet"
            protected_file.write_bytes(b"protected")
            unprotected_file.write_bytes(b"delete_me")

            j_path = root / "data" / "research" / "research_journal.jsonl"
            j_path.parent.mkdir(parents=True, exist_ok=True)
            j_entry = {
                "id": "j1",
                "logged_at_utc": "2026-04-01T00:00:00+00:00",
                "flows": ["X1"],
                "artifacts": ["data/parquet_ticks/XAUUSDc/20200101.parquet"],
            }
            j_path.write_text(json.dumps(j_entry) + "\n", encoding="utf-8")

            removed, _mb = pod.purge_parquet_ticks(
                str(root / "data" / "parquet_ticks"),
                days=30,
                dry_run=False,
                protected_artifacts=None,
                root_dir=root,
            )
            self.assertEqual(removed, 1)
            self.assertTrue(protected_file.exists())
            self.assertFalse(unprotected_file.exists())

            tuning_run_src = (Path(__file__).resolve().parents[1] / "scripts" / "tuning_run.py").read_text(encoding="utf-8")
            self.assertIn("purge_parquet_ticks(str(pq_path), days=keep_days, root_dir=ROOT)", tuning_run_src)

    def test_opt06_load_dataset_analytics_resets_f_meta_per_flow(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            paths = ab.BusPaths(root)
            paths.datasets.mkdir(parents=True, exist_ok=True)

            (paths.datasets / "FLOW_A1_meta.json").write_text(
                json.dumps({"poi_kind": "smc_poi_stack", "bars_trigger_window": 100, "rows": 5, "live_params": {}}),
                encoding="utf-8",
            )
            (paths.datasets / "FLOW_B1_meta.json").write_text("{corrupt-json", encoding="utf-8")

            df_b1 = pd.DataFrame(
                [
                    {
                        "entry_time": "2026-04-01T10:00:00+00:00",
                        "side": "buy",
                        "session": "LDN",
                        "r_flow": 1.5,
                        "out_flow": "WIN",
                    }
                ]
            )
            df_b1.to_parquet(paths.datasets / "FLOW_B1_signals.parquet", index=False)

            roster = {
                "A1": {"symbol": "XAUUSDc", "role": "smc_poi_stack"},
                "B1": {"symbol": "BTCUSDc", "role": "sweep_fvg"},
            }
            seen_poi_kinds: dict[str, str] = {}
            orig_filter = ab._filter_flow_dataset_signals_bus

            def _capture_filter(df, eff_p, sym_u, pk_cur, pd_mod):
                seen_poi_kinds[sym_u] = pk_cur
                return orig_filter(df, eff_p, sym_u, pk_cur, pd_mod)

            with patch.object(ab, "_filter_flow_dataset_signals_bus", side_effect=_capture_filter):
                ab._load_dataset_analytics(paths, roster)

            self.assertEqual(seen_poi_kinds.get("BTCUSDC"), "")

    def test_opt07_symbol_defaults_precision_and_cli_description(self) -> None:
        args = brh.build_arg_parser().parse_args(["refresh-external"])
        self.assertEqual(args.symbols, ",".join(LIVE_SYMBOLS))
        self.assertEqual(len(args.symbols.split(",")), len(LIVE_SYMBOLS))

        self.assertEqual(bdlm._round_price("USTECc", 20123.4567), 20123.46)
        self.assertEqual(bdlm._round_price("NAS100", 20123.4567), 20123.46)
        self.assertEqual(bdlm._round_price("USOILc", 71.23456), 71.235)
        self.assertEqual(bdlm._round_price("WTI", 71.23456), 71.235)

        msa_src = (Path(__file__).resolve().parents[1] / "scripts" / "monthly_strategy_audit.py").read_text(encoding="utf-8")
        self.assertIn('("BTC", "XAU", "GOLD", "USTEC", "NAS100")', msa_src)
        self.assertIn('("JPY", "USOIL", "WTI")', msa_src)

        bdlm_src = (Path(__file__).resolve().parents[1] / "scripts" / "build_daily_liquidity_map.py").read_text(encoding="utf-8")
        self.assertIn("{len(LIVE_SYMBOLS)} mã", bdlm_src)
        self.assertNotIn("chuyên biệt cho 5 mã", bdlm_src)


if __name__ == "__main__":
    unittest.main()

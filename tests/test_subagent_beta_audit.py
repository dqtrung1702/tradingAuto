from __future__ import annotations

import ast
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import tokenize
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient
import numpy as np
import pandas as pd

from app.config import Settings
from app.config_ledger import (
    _LEDGER_READ_CACHE,
    append_config_ledger_entry,
    read_config_ledger,
    reconstruct_pit_config_at_msc,
    strategy_hash_for_dict,
)
from app.effective_config import resolve_effective_config_snapshot
from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, _get_live_pit_external_pools
from app.flow_storage_identity import (
    FlowStorageIdentity,
    resolve_flow_db_path,
    resolve_flow_storage_identity,
)
from app.indicators import fractals, resample_ticks, zigzag
from app.lifecycle_contract import is_sl_not_widened
from app.liquidity import _compute_swings
from app import liquidity_context
from app.live_trading import LiveMT5TradingService
import app.main as main_mod
from app.map_plan_archive import (
    KEY_LEVELS_FILE,
    MapPlanArchiveIndex,
    append_map_plan_snapshot,
    load_archived_news_windows_msc,
    load_archived_news_windows_pit_msc,
)
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_api import PaperTradingService
from app.paper_store import PaperStore
from app.parquet_store import ParquetTickStore
from app.routine_state import (
    evaluate_all_flows_promotion,
    resolve_flow_strategy_epochs_readonly,
    update_routine_context_state,
)
from app.sl_drift import compute_rolling_sl_drift
from app.smc_data_quality import filter_strategy_bars
from app.smc_risk import check_consecutive_losses, classify_close_outcome, compute_open_portfolio_risk
from app.smc_strategy import LiquidityPool, confirmed_swings, determine_structure_bias
from app.vector_core import (
    CanonicalTradeLedger,
    DailyCumulativeRLedger,
    MmapBundle,
    PriceStreamTensor,
    batch_compute_trade_excursions,
    dataframe_to_ohlcv_tensor,
    timeframe_to_ms,
)
from app import boss_flow as boss_mod
import scripts.backtest_live_parity as bt_mod
from scripts import monthly_strategy_audit as msa_mod
from scripts import research_journal as rj_mod
from scripts import update_smc_params as usp_mod
from tools import agent_bus
from tools import agent_hooks
from tools import parity_drift_audit as pda_mod
from tools import radartrading_mcp as mcp_mod
from tools.radartrading_ops import safe_patch


def _seed_dict_for_all_flows() -> dict[str, dict]:
    return {c.flow_id.upper(): asdict(c) for c in DEFAULT_EXPERIMENTAL_FLOWS}


def _bootstrap_isolated_workspace(root: Path) -> Path:
    (root / "configs").mkdir(parents=True, exist_ok=True)
    (root / "data" / "tuning").mkdir(parents=True, exist_ok=True)
    (root / "data" / "research").mkdir(parents=True, exist_ok=True)
    (root / "data" / "agent_bus" / "inputs").mkdir(parents=True, exist_ok=True)
    (root / "data" / "backtest_runs").mkdir(parents=True, exist_ok=True)
    (root / "reports").mkdir(parents=True, exist_ok=True)
    seed_path = root / "configs" / "flows_seed.json"
    seed_path.write_text(
        json.dumps(_seed_dict_for_all_flows(), indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    return seed_path


class TestConfigLedgerAudit(unittest.TestCase):
    def test_naive_vs_aware_utc_timestamp_parity(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger = Path(td) / "config_ledger.jsonl"
            old_cfg = {"flow_id": "X5", "symbol": "XAUUSDm", "displacement_mult": 0.6}
            new_cfg = {"flow_id": "X5", "symbol": "XAUUSDm", "displacement_mult": 0.75}
            naive_dt = datetime(2026, 4, 15, 9, 30, 0)
            aware_dt = datetime(2026, 4, 15, 9, 30, 0, tzinfo=timezone.utc)
            rec = append_config_ledger_entry(
                flow_id="X5",
                symbol="XAUUSDm",
                old_cfg=old_cfg,
                new_cfg=new_cfg,
                actor="unit_test",
                ledger_path=ledger,
                now_utc=naive_dt,
            )
            self.assertIsNotNone(rec)
            assert rec is not None
            self.assertEqual(rec["time_msc"], int(round(aware_dt.timestamp() * 1000.0)))
            self.assertEqual(rec["logged_at_utc"], aware_dt.isoformat())

    def test_same_millisecond_ordering_corrupt_lines_and_pit_bounds(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger = Path(td) / "config_ledger.jsonl"
            raw_lines = [
                "NOT_VALID_JSON{{{",
                json.dumps({"flow": "X5", "time_msc": 2000, "changes": {"swing_left": {"old": 2, "new": 3}}}),
                json.dumps({"flow": "X5", "time_msc": "NaN", "logged_at_utc": "1970-01-01T00:00:01Z", "seq": "a"}),
                json.dumps({"flow": "X5", "time_msc": 1000, "seq": "b"}),
                json.dumps(["unexpected", "list"]),
                json.dumps({"flow": "X5", "time_msc": 1000, "seq": "c"}),
            ]
            ledger.write_text("\n".join(raw_lines) + "\n", encoding="utf-8")

            rows = read_config_ledger(ledger_path=ledger, flow_id="X5")
            self.assertEqual(len(rows), 4)
            self.assertEqual([r.get("seq") for r in rows[:3]], ["a", "b", "c"])
            self.assertEqual(rows[3]["time_msc"], 2000)

            bounded = read_config_ledger(ledger_path=ledger, flow_id="X5", since_msc=1000, until_msc=1500)
            self.assertEqual(len(bounded), 3)
            self.assertTrue(all(r["time_msc"] == 1000 for r in bounded))

    def test_reconstruct_pit_config_handles_multi_step_and_added_removed_keys(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger = Path(td) / "config_ledger.jsonl"
            c0 = {"flow_id": "X5", "symbol": "XAUUSDm", "displacement_mult": 0.50, "swing_left": 2}
            c1 = {"flow_id": "X5", "symbol": "XAUUSDm", "displacement_mult": 0.65, "swing_left": 2, "max_setup_adx": 28.0}
            c2 = {"flow_id": "X5", "symbol": "XAUUSDm", "displacement_mult": 0.80, "swing_left": 3}

            t1 = datetime(2026, 4, 10, 10, 0, 0, tzinfo=timezone.utc)
            t2 = datetime(2026, 4, 10, 12, 0, 0, tzinfo=timezone.utc)
            append_config_ledger_entry(
                flow_id="X5", symbol="XAUUSDm", old_cfg=c0, new_cfg=c1, actor="step1",
                ledger_path=ledger, dedupe_window_sec=0.0, now_utc=t1,
            )
            append_config_ledger_entry(
                flow_id="X5", symbol="XAUUSDm", old_cfg=c1, new_cfg=c2, actor="step2",
                ledger_path=ledger, dedupe_window_sec=0.0, now_utc=t2,
            )
            rows = read_config_ledger(ledger_path=ledger, flow_id="X5")
            t1_ms = int(round(t1.timestamp() * 1000.0))
            t2_ms = int(round(t2.timestamp() * 1000.0))

            at_before_t1 = reconstruct_pit_config_at_msc(c2, rows, t1_ms - 1, flow_id="X5")
            self.assertEqual(at_before_t1["displacement_mult"], 0.50)
            self.assertEqual(at_before_t1["swing_left"], 2)
            self.assertNotIn("max_setup_adx", at_before_t1)

            at_exact_t1 = reconstruct_pit_config_at_msc(c2, rows, t1_ms, flow_id="X5")
            self.assertEqual(at_exact_t1["displacement_mult"], 0.65)
            self.assertEqual(at_exact_t1["max_setup_adx"], 28.0)

            at_exact_t2 = reconstruct_pit_config_at_msc(c2, rows, t2_ms, flow_id="X5")
            self.assertEqual(at_exact_t2["displacement_mult"], 0.80)
            self.assertEqual(at_exact_t2["swing_left"], 3)
            self.assertNotIn("max_setup_adx", at_exact_t2)

    def test_dedupe_upgrade_retries_windows_permission_error_and_cleans_tmp(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger = Path(td) / "config_ledger.jsonl"
            c0 = {"flow_id": "X5", "symbol": "XAUUSDm", "displacement_mult": 0.50}
            c1 = {"flow_id": "X5", "symbol": "XAUUSDm", "displacement_mult": 0.70}
            t0 = datetime(2026, 4, 15, 10, 0, 0, tzinfo=timezone.utc)
            append_config_ledger_entry(
                flow_id="X5", symbol="XAUUSDm", old_cfg=c0, new_cfg=c1, actor="db_save",
                api_synced=False, ledger_path=ledger, dedupe_window_sec=float("nan"), now_utc=t0,
            )
            real_replace = os.replace
            attempts = {"n": 0}

            def _flaky_replace(src: str, dst: str) -> None:
                attempts["n"] += 1
                if attempts["n"] < 3:
                    raise PermissionError("simulated Windows lock")
                real_replace(src, dst)

            with patch("app.config_ledger.os.replace", side_effect=_flaky_replace):
                upgraded = append_config_ledger_entry(
                    flow_id="X5", symbol="XAUUSDm", old_cfg=c0, new_cfg=c1, actor="api_hot_reload",
                    api_synced=True, ledger_path=ledger, dedupe_window_sec=15.0,
                    now_utc=t0 + timedelta(seconds=2),
                )
            self.assertIsNotNone(upgraded)
            self.assertGreaterEqual(attempts["n"], 3)
            rows = read_config_ledger(ledger_path=ledger, flow_id="X5")
            self.assertEqual(len(rows), 1)
            self.assertTrue(rows[0]["api_synced"])
            leftover_tmps = list(Path(td).glob("*.tmp*"))
            self.assertEqual(leftover_tmps, [])


class TestEffectiveConfigAndStorageIdentityAudit(unittest.TestCase):
    def test_effective_config_cache_invalidates_on_db_write_and_clones_configs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _bootstrap_isolated_workspace(root)
            db_path = root / "data" / "paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize()

            snap1 = resolve_effective_config_snapshot(db_path=db_path, root_dir=root)
            snap2 = resolve_effective_config_snapshot(db_path=db_path, root_dir=root)
            self.assertEqual(snap1.config_hash, snap2.config_hash)
            f1_x5 = snap1.get("X5")
            f2_x5 = snap2.get("X5")
            assert f1_x5 is not None and f2_x5 is not None
            self.assertIsNot(f1_x5.config, f2_x5.config)

            updated_x5 = asdict(f1_x5.config)
            updated_x5["displacement_mult"] = round(float(updated_x5["displacement_mult"]) + 0.17, 2)
            store.save_experimental_flow_config("X5", updated_x5)

            snap3 = resolve_effective_config_snapshot(db_path=db_path, root_dir=root)
            f3_x5 = snap3.get("X5")
            assert f3_x5 is not None
            self.assertEqual(f3_x5.config.displacement_mult, updated_x5["displacement_mult"])
            self.assertNotEqual(snap1.config_hash, snap3.config_hash)

    def test_flow_storage_identity_rejects_malformed_ids_and_invalid_modes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            data_dir = Path(td)
            self.assertIsNone(resolve_flow_db_path("XAUUSDm", "99", data_dir))
            self.assertIsNone(resolve_flow_db_path("XAUUSDm", "_1", data_dir))
            self.assertIsNone(resolve_flow_db_path("XAUUSDm", "X²", data_dir))
            self.assertIsNone(resolve_flow_db_path("", "X5", data_dir))

            valid = resolve_flow_storage_identity("XAUUSDm", "X5", data_dir, mode="PAPER")
            self.assertIsNotNone(valid)
            assert valid is not None
            self.assertEqual(valid.mode, "paper")
            self.assertEqual(valid.key, ("XAUUSDM", "X5", "paper"))

            with self.assertRaises(ValueError):
                resolve_flow_storage_identity("XAUUSDm", "X5", data_dir, mode="INVALID_MODE")
            with self.assertRaises(ValueError):
                FlowStorageIdentity(
                    symbol="XAUUSDm",
                    flow_id="X5",
                    mode="SHADOW",
                    db_path=data_dir / "x5.sqlite3",
                )


class TestResearchJournalAudit(unittest.TestCase):
    def test_resolve_effective_runtime_configs_isolates_custom_root_dir(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            seed_path = _bootstrap_isolated_workspace(root)
            db_path = root / "data" / "paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            seed_payload = json.loads(seed_path.read_text(encoding="utf-8"))
            custom_x5 = dict(seed_payload["X5"])
            custom_x5["displacement_mult"] = 1.23
            store.save_experimental_flow_config("X5", custom_x5)

            cfgs, source, degraded = rj_mod.load_current_configs(seed_path)
            self.assertEqual(cfgs["X5"]["displacement_mult"], 1.23)
            self.assertEqual(degraded, [])
            self.assertIn("runtime", source)

    def test_latest_snapshot_chronological_z_vs_offset_and_same_second_tie_break(self) -> None:
        entries = [
            {
                "id": "e1",
                "logged_at_utc": "2026-04-15T10:00:00+00:00",
                "config_snapshot": {"X5": {"displacement_mult": 0.55}},
            },
            {
                "id": "e2",
                "logged_at_utc": "2026-04-15T10:00:00Z",
                "config_snapshot": {"X5": {"displacement_mult": 0.72}},
            },
        ]
        latest = rj_mod.latest_snapshot_for_flow(entries, "X5")
        self.assertIsNotNone(latest)
        assert latest is not None
        self.assertEqual(latest["id"], "e2")
        self.assertEqual(latest["config_snapshot"]["X5"]["displacement_mult"], 0.72)

    def test_build_entry_normalizes_naive_now_and_rejects_bool_review_days(self) -> None:
        naive_now = datetime(2026, 4, 15, 8, 0, 0)
        entry = rj_mod.build_entry(
            kind="rnd",
            flows=["X5"],
            known={"X5": "XAUUSDm"},
            title="Test naive UTC",
            hypothesis="H1",
            params_tested="displacement_mult=0.7",
            verdict="REJECTED",
            summary="Rejected cleanly",
            now=naive_now,
        )
        self.assertEqual(entry["logged_at_utc"], "2026-04-15T08:00:00+00:00")
        with self.assertRaises(rj_mod.JournalError):
            rj_mod.build_entry(
                kind="rnd",
                flows=["X5"],
                known={"X5": "XAUUSDm"},
                title="Bad bool review days",
                hypothesis="H1",
                params_tested="displacement_mult=0.7",
                verdict="REJECTED",
                summary="Should fail",
                review_after_days=True,
                now=naive_now,
            )


class TestAgentBusMcpAndSafePatchAudit(unittest.TestCase):
    def test_config_ledger_supersedes_stale_promotion_and_resets_routine_epoch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _bootstrap_isolated_workspace(root)
            promo_time = datetime(2026, 4, 15, 3, 0, 0, tzinfo=timezone.utc)
            ledger_time = datetime(2026, 4, 15, 5, 0, 0, tzinfo=timezone.utc)

            promo_payload = {
                "generated_at_utc": promo_time.isoformat(),
                "window_days": 30,
                "total_flows": 1,
                "promote_candidates": [
                    {
                        "flow_key": "XAUUSDm:X5",
                        "flow_id": "X5",
                        "symbol": "XAUUSDm",
                        "configured_mode": "PAPER",
                        "verdict": "PROMOTE_TO_LIVE",
                        "note": "Old pre-change verdict",
                    }
                ],
                "demote_alerts": [],
                "creeping_sl_alerts": [],
                "scorecard": [
                    {
                        "flow_key": "XAUUSDm:X5",
                        "flow_id": "X5",
                        "symbol": "XAUUSDm",
                        "configured_mode": "PAPER",
                        "verdict": "PROMOTE_TO_LIVE",
                        "paper_stats": {"n": 18, "pf": 1.5, "net_usc": 350.0, "max_dd_usd": 1.0, "sl_cnt": 5},
                        "live_stats": {"n": 0},
                        "sl_drift": {"alert": False},
                    }
                ],
            }
            (root / "data" / "agent_bus" / "inputs" / "promotion_latest.json").write_text(
                json.dumps(promo_payload, ensure_ascii=False),
                encoding="utf-8",
            )
            agent_bus.build(root, write=True)
            append_config_ledger_entry(
                flow_id="X5",
                symbol="XAUUSDm",
                old_cfg={"flow_id": "X5", "symbol": "XAUUSDm", "displacement_mult": 0.55},
                new_cfg={"flow_id": "X5", "symbol": "XAUUSDm", "displacement_mult": 0.75},
                actor="web_ui_experimental",
                ledger_path=root / "data" / "tuning" / "config_ledger.jsonl",
                now_utc=ledger_time,
            )
            with self.assertRaises(agent_bus.BusError):
                agent_bus.load_digest(root, allow_stale=False)

            epochs = resolve_flow_strategy_epochs_readonly(root)
            self.assertIn("X5", epochs)
            self.assertEqual(epochs["X5"]["epoch_utc"], ledger_time)
            self.assertTrue(str(epochs["X5"]["source"]).startswith("config_ledger:"))

            promo_detail = agent_bus.detail(root, "X5", "promotion")
            self.assertTrue(promo_detail.get("superseded"))
            self.assertIn("config_ledger", str(promo_detail.get("superseded_by")))

    def test_boss_outcomes_uses_lifecycle_initial_risk_skips_manual_and_tolerates_nan(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            data_dir = Path(td)
            iso_db = data_dir / "x5_paper.sqlite3"
            store = PaperStore(iso_db)
            store.initialize()
            conn = sqlite3.connect(str(iso_db))
            try:
                conn.execute(
                    "INSERT INTO closed_trades (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    ("pos_trail", "XAUUSDm", "buy", "0.01", "2000.0", "2000.5", "2020.0", 1710000000000, "10.0", "2010.0", 1710003600000, "stop_loss", "10.0"),
                )
                conn.execute(
                    "INSERT INTO paper_position_lifecycle (position_id, partial_tp_done, tp_extensions, defensive_locked, initial_risk) VALUES (?, ?, ?, ?, ?)",
                    ("pos_trail", 1, 0, 1, "5.0"),
                )
                conn.execute(
                    "INSERT INTO paper_position_owners (position_id, origin) VALUES (?, ?)",
                    ("pos_trail", "auto_x5"),
                )
                conn.execute(
                    "INSERT INTO closed_trades (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    ("pos_manual", "XAUUSDm", "buy", "0.01", "2000.0", "1990.0", "2020.0", 1710000000000, "10.0", "2015.0", 1710003600000, "take_profit", "15.0"),
                )
                conn.execute(
                    "INSERT INTO paper_position_owners (position_id, origin) VALUES (?, ?)",
                    ("pos_manual", "manual"),
                )
                conn.execute(
                    "INSERT INTO closed_trades (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    ("pos_nan", "XAUUSDm", "buy", "0.01", "NaN", "1995.0", "2010.0", 1710000000000, "10.0", "2005.0", 1710003600000, "manual", "-3.0"),
                )
                conn.commit()
            finally:
                conn.close()

            outcomes = agent_bus._read_closed_trade_outcomes_readonly(data_dir)
            self.assertIn("pos_trail", outcomes)
            self.assertNotIn("pos_manual", outcomes)
            self.assertAlmostEqual(outcomes["pos_trail"]["r_mult"], 2.0, places=3)
            self.assertTrue(outcomes["pos_trail"]["win"])
            self.assertIn("pos_nan", outcomes)
            self.assertEqual(outcomes["pos_nan"]["r_mult"], -1.0)

    def test_dataset_analytics_bisect_overlap_and_gate_counterfactual_nan_safety(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _bootstrap_isolated_workspace(root)
            ds_dir = root / "data" / "tuning" / "datasets"
            ds_dir.mkdir(parents=True, exist_ok=True)
            base_ts = pd.Timestamp("2026-04-14T10:00:00Z")
            df = pd.DataFrame(
                [
                    {"flow": "X1", "entry_time": base_ts, "r_16": 1.6, "out_16": "TP"},
                    {"flow": "X5", "entry_time": base_ts + pd.Timedelta(minutes=4), "r_16": -1.0, "out_16": "SL"},
                    {"flow": "X5", "entry_time": base_ts + pd.Timedelta(minutes=40), "r_16": float("nan"), "out_16": "TP"},
                ]
            )
            df.to_parquet(ds_dir / "XAUUSDM_candidates.parquet", index=False)

            ohlcv_store = ParquetOHLCVStore(str(root / "data" / "ohlcv"))
            bars = pd.DataFrame(
                {
                    "datetime": pd.date_range("2026-04-14T09:00:00Z", periods=20, freq="5min"),
                    "open": np.linspace(2000.0, 2019.0, 20),
                    "high": np.linspace(2002.0, 2021.0, 20),
                    "low": np.linspace(1998.0, 2017.0, 20),
                    "close": np.linspace(2001.0, 2020.0, 20),
                    "volume": np.ones(20),
                }
            )
            ohlcv_store.save_frame("5min", "XAUUSDM", bars)
            now_dt = datetime(2026, 4, 15, 0, 0, 0, tzinfo=timezone.utc)
            j_lines = [
                json.dumps(
                    {
                        "event": "blocked",
                        "logged_at": "2026-04-14T09:30:00+00:00",
                        "symbol": "XAUUSDm",
                        "flow": "X5",
                        "gate": "antitrap_shield",
                        "side": "buy",
                        "entry": float("nan"),
                        "sl": 1995.0,
                    }
                ),
                json.dumps(
                    {
                        "event": "blocked",
                        "logged_at": "2026-04-14T09:35:00+00:00",
                        "symbol": "XAUUSDm",
                        "flow": "X5",
                        "gate": "antitrap_shield",
                        "side": "buy",
                        "entry": 2005.0,
                        "sl": 2002.0,
                    }
                ),
            ]
            (root / "data" / "tuning" / "live_journal.jsonl").write_text(
                "\n".join(j_lines) + "\n", encoding="utf-8"
            )

            paths = agent_bus.BusPaths(root)
            roster = {"X1": {"symbol": "XAUUSDm"}, "X5": {"symbol": "XAUUSDm"}}
            ds_res = agent_bus._load_dataset_analytics(paths, roster)
            self.assertIsInstance(ds_res, dict)
            cf_res = agent_bus._load_gate_counterfactuals(paths, now_dt)
            self.assertIsInstance(cf_res, dict)

    def test_manifest_cache_matching_blocks_partial_flow_or_mismatched_flags(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _bootstrap_isolated_workspace(root)
            snap = resolve_effective_config_snapshot(root_dir=root)
            now_dt = datetime.now(timezone.utc)
            start_5d_iso = (now_dt - timedelta(days=5)).isoformat()
            manifest_p = root / "data" / "backtest_runs" / "run_partial_x5.json"
            manifest_p.write_text(
                json.dumps(
                    {
                        "run_id": "partial_x5",
                        "generated_at_utc": now_dt.isoformat(),
                        "start_utc": start_5d_iso,
                        "end_utc": now_dt.isoformat(),
                        "cli_args": ["--flows", "X5", "--days", "5"],
                        "symbols": ["XAUUSDm"],
                        "config_sha256": snap.config_hash,
                        "flows": ["X5"],
                        "trades": [],
                    }
                ),
                encoding="utf-8",
            )

            hit_x5 = agent_bus.find_cached_manifest(
                root,
                config_sha256=snap.config_hash,
                flows=["X5"],
                symbols=["XAUUSDm"],
                start_utc=start_5d_iso,
            )
            self.assertIsNotNone(hit_x5)

            miss_unrestricted = agent_bus.find_cached_manifest(
                root,
                config_sha256=snap.config_hash,
                flows=None,
                require_unrestricted_when_no_filter=True,
            )
            self.assertIsNone(miss_unrestricted)

            miss_full = agent_bus.find_cached_manifest(
                root,
                config_sha256=snap.config_hash,
                flows=["X5"],
                full=True,
            )
            self.assertIsNone(miss_full)

            miss_seed_carry = agent_bus.find_cached_manifest(
                root,
                config_sha256=snap.config_hash,
                flows=["X5"],
                seed_carry_from_db=True,
            )
            self.assertIsNone(miss_seed_carry)

            miss_other_sym = agent_bus.find_cached_manifest(
                root,
                config_sha256=snap.config_hash,
                flows=None,
                symbols=["BTCUSDm"],
            )
            self.assertIsNone(miss_other_sym)

            mcp_hit = mcp_mod.execute_mcp_tool(
                "radartrading_run_backtest",
                {"flows": "X5", "days": 5, "reuse_cached_manifest": True},
                root_dir=root,
            )
            self.assertTrue(mcp_hit.get("cached"))
            self.assertEqual(mcp_hit.get("run_id"), "partial_x5")

            with self.assertRaises(FileNotFoundError):
                mcp_mod.execute_mcp_tool(
                    "radartrading_run_backtest",
                    {"symbols": "XAUUSDm", "days": 5, "reuse_cached_manifest": True},
                    root_dir=root,
                )

    def test_safe_patch_rejects_bool_as_number_and_enforces_parity_lock_fail_closed(self) -> None:
        with self.assertRaises(ValueError):
            safe_patch._require_pos_float("X5", "displacement_mult", True)
        with self.assertRaises(ValueError):
            safe_patch._require_int("X5", "swing_left", False)

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _bootstrap_isolated_workspace(root)
            paths = agent_bus.BusPaths(root)
            paths.parity.parent.mkdir(parents=True, exist_ok=True)
            paths.parity.write_text(
                json.dumps(
                    {
                        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
                        "run_id": "parity_lock_test",
                        "status": "ALERT",
                        "summary": {"counts": {"LOGIC_PARITY_ALERT": 1}},
                        "per_flow": {"X5": {"flow_id": "X5", "symbol": "XAUUSDm", "LOGIC_PARITY_ALERT": 1}},
                        "items": [{"category": "LOGIC_PARITY_ALERT", "flow_id": "X5", "detail": "drift"}],
                        "config_and_storage_audit": {"config_hash_match": True, "degraded": False},
                    }
                ),
                encoding="utf-8",
            )
            agent_bus.build(root, write=True)

            with self.assertRaises(RuntimeError) as ctx:
                safe_patch.apply_verified_flow_update(
                    "X5",
                    {"displacement_mult": 0.72},
                    root_dir=root,
                    require_ab_pass=False,
                    hot_reload=False,
                )
            self.assertIn("Parity Lock", str(ctx.exception))

            toggle_res = safe_patch.apply_verified_flow_update(
                "X5",
                {"enabled": False},
                root_dir=root,
                require_ab_pass=False,
                hot_reload=False,
            )
            self.assertTrue(toggle_res["ok"])
            self.assertEqual(toggle_res["applied_updates"]["enabled"], False)

            override_res = mcp_mod.execute_mcp_tool(
                "radartrading_apply_verified_update",
                {
                    "flow_id": "X5",
                    "updates": {"displacement_mult": 0.72},
                    "require_ab_pass": False,
                    "hot_reload": False,
                    "override_parity_lock_reason": "Emergency manual hotfix verified",
                },
                root_dir=root,
            )
            self.assertTrue(override_res["ok"])
            self.assertEqual(override_res["applied_updates"]["displacement_mult"], 0.72)
            events = [
                json.loads(ln)
                for ln in paths.events.read_text(encoding="utf-8").splitlines()
                if ln.strip()
            ]
            self.assertTrue(any(e.get("type") == "PARITY_LOCK_OVERRIDE" and e.get("flow") == "X5" for e in events))


class TestParityDriftAuditPitFixes(unittest.TestCase):
    def test_future_ledger_or_roundtrip_revert_does_not_excuse_drift_and_bt_only_stays_fail_closed(self) -> None:
        trade_ms = 1_750_000_000_000
        gen_ms = 1_750_010_000_000
        future_ms = 1_750_020_000_000
        man_tfs = {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"}

        tf_ev_future = {
            "config_migrations": {
                "X5": [
                    {
                        "time_msc": future_ms,
                        "old_hash": "aaaa1111bbbb2222",
                        "new_hash": "cccc3333dddd4444",
                        "changed_keys": ["displacement_mult"],
                        "logged_at": "2026-04-15T12:00:00+00:00",
                    }
                ]
            }
        }
        self.assertIsNone(
            pda_mod._check_provable_config_ledger_migration_at_msc(
                "X5", trade_ms, tf_ev_future, manifest_gen_msc=gen_ms
            )
        )

        tf_ev_revert = {
            "config_migrations": {
                "X5": [
                    {
                        "time_msc": trade_ms + 1_000,
                        "old_hash": "aaaa1111bbbb2222",
                        "new_hash": "cccc3333dddd4444",
                        "changed_keys": ["displacement_mult"],
                        "logged_at": "2026-04-15T10:01:00+00:00",
                    },
                    {
                        "time_msc": trade_ms + 2_000,
                        "old_hash": "cccc3333dddd4444",
                        "new_hash": "aaaa1111bbbb2222",
                        "changed_keys": ["displacement_mult"],
                        "logged_at": "2026-04-15T10:02:00+00:00",
                    },
                ]
            }
        }
        self.assertIsNone(
            pda_mod._check_provable_config_ledger_migration_at_msc(
                "X5", trade_ms, tf_ev_revert, manifest_gen_msc=gen_ms
            )
        )

        tf_ev_valid = {
            "config_migrations": {
                "X5": [
                    {
                        "time_msc": trade_ms + 1_000,
                        "old_hash": "aaaa1111bbbb2222",
                        "new_hash": "eeee5555ffff6666",
                        "changed_keys": ["displacement_mult"],
                        "logged_at": "2026-04-15T10:05:00+00:00",
                    }
                ]
            }
        }
        db_only_reason = pda_mod._check_provable_db_only_migration_at_msc(
            "X5", trade_ms, man_tfs, tf_ev_valid, manifest_gen_msc=gen_ms
        )
        self.assertIsNotNone(db_only_reason)
        assert db_only_reason is not None
        self.assertIn("config_migrated_after_signal", db_only_reason)

        bt_reasons = pda_mod._detect_bt_only_gate_reasons(
            {"flow_id": "X5", "symbol": "XAUUSDm", "side": "buy", "entry_msc": trade_ms},
            flow_db_history=[],
            flow_prior_bt_trades=[],
            carry_busy_map={},
            news_windows=[],
            tick_gaps_by_sym={},
            manifest_flow_tfs=man_tfs,
            tf_evidence=tf_ev_valid,
            manifest_gen_msc=gen_ms,
        )
        self.assertFalse(any("config_migrated_after_signal" in r for r in bt_reasons))


class TestStoresAndParquetHardening(unittest.TestCase):
    def test_paper_store_lifecycle_table_bulk_origins_chunking_and_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_p = Path(td) / "paper_test.sqlite3"
            store = PaperStore(db_p)
            store.initialize()

            conn = sqlite3.connect(str(db_p))
            try:
                tables = {
                    r[0]
                    for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                }
                self.assertIn("paper_position_lifecycle", tables)
            finally:
                conn.close()

            ids = [f"pos_{i}" for i in range(1350)]
            with store._connection() as c:
                c.executemany(
                    "INSERT INTO paper_position_owners (position_id, origin) VALUES (?, ?)",
                    [(pid, "auto_x5") for pid in ids],
                )
            bulk = store.get_position_origins_bulk(ids)
            self.assertEqual(len(bulk), 1350)
            self.assertEqual(bulk["pos_0"], "auto_x5")
            self.assertEqual(bulk["pos_1349"], "auto_x5")

            with self.assertRaises(RuntimeError):
                with store._connection() as c:
                    c.execute("BEGIN")
                    c.execute(
                        "INSERT INTO paper_position_owners (position_id, origin) VALUES (?, ?)",
                        ("pos_should_rollback", "auto_x5"),
                    )
                    raise RuntimeError("abort mid-transaction")
            self.assertNotIn("pos_should_rollback", store.get_position_origins_bulk(["pos_should_rollback"]))

    def test_ohlcv_store_quarantines_corrupt_parquet_and_tick_store_blocks_traversal(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ohlcv = ParquetOHLCVStore(str(Path(td) / "ohlcv"))
            corrupt_file = Path(ohlcv._file_path("5min", "XAUUSDM"))
            corrupt_file.parent.mkdir(parents=True, exist_ok=True)
            corrupt_file.write_bytes(b"CORRUPT_NOT_PARQUET_BYTES")

            fresh_df = pd.DataFrame(
                {
                    "datetime": pd.date_range("2026-04-15T00:00:00Z", periods=3, freq="5min"),
                    "open": [2000.0, 2001.0, 2002.0],
                    "high": [2002.0, 2003.0, 2004.0],
                    "low": [1999.0, 2000.0, 2001.0],
                    "close": [2001.0, 2002.0, 2003.0],
                    "volume": [10.0, 12.0, 15.0],
                }
            )
            merged_count = ohlcv.merge_frame("5min", "XAUUSDM", fresh_df)
            self.assertEqual(merged_count, 3)
            self.assertEqual(len(ohlcv.load_frame("5min", "XAUUSDM")), 3)
            quarantined = list(corrupt_file.parent.glob("*.corrupt*"))
            self.assertEqual(len(quarantined), 1)

            with patch("app.ohlcv_store.pd.read_parquet", side_effect=OSError("transient_io_lock")):
                with self.assertRaises(OSError):
                    ohlcv.merge_frame("5min", "XAUUSDM", fresh_df)
            self.assertEqual(len(ohlcv.load_frame("5min", "XAUUSDM")), 3)

            tick_store = ParquetTickStore(str(Path(td) / "ticks"))
            bad_row = {
                "symbol": "../evil",
                "time_msc": 1750000000000,
                "bid": 2000.0,
                "ask": 2000.2,
            }
            with self.assertRaises(ValueError):
                tick_store.append_ticks_sync([bad_row])
            with self.assertRaises(ValueError):
                tick_store.load_recent_sync("../../outside", hours=1)

    def test_concurrent_map_plan_snapshot_append_is_thread_safe(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            arch_dir = Path(td) / "archive"
            errors: list[Exception] = []

            def _worker(idx: int) -> None:
                try:
                    payload = {
                        "macro_summary": f"snap_{idx}",
                        "updated_at": f"2026-04-15T0{idx % 9}:00:00Z",
                        "symbols": {
                            "XAUUSDm": {
                                "base_min_pool_score": 2.5,
                                "key_levels": [
                                    {"kind": "pdh", "side": "sell", "price": 2000.0 + idx, "source_tf": "1d"}
                                ],
                            }
                        },
                    }
                    append_map_plan_snapshot(payload, archive_dir=arch_dir, source=f"t{idx}")
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=_worker, args=(i,)) for i in range(8)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            self.assertEqual(errors, [])
            df = pd.read_parquet(arch_dir / KEY_LEVELS_FILE)
            self.assertEqual(len(df), 8)
            self.assertEqual(list(arch_dir.glob("*.tmp*")), [])


class TestFastApiSecurityAndValidationAudit(unittest.TestCase):
    def test_xff_spoofing_untrusted_proxy_and_tailnet_pin_enforcement(self) -> None:
        non_loopback_client = TestClient(main_mod.app, client=("100.101.60.111", 51000))
        loopback_client = TestClient(main_mod.app, client=("127.0.0.1", 51001))

        with patch.dict(os.environ, {"RADAR_REMOTE_PIN": "246810", "API_KEY": "secret-api-key"}, clear=False):
            spoof_resp = non_loopback_client.post(
                "/api/boss/config",
                headers={"X-Forwarded-For": "127.0.0.1"},
                json={"enabled": False},
            )
            self.assertEqual(spoof_resp.status_code, 403)

            public_xff_resp = loopback_client.post(
                "/api/boss/config",
                headers={"X-Forwarded-For": "8.8.8.8"},
                json={"enabled": False},
            )
            self.assertEqual(public_xff_resp.status_code, 403)

            direct_tailnet_no_pin = non_loopback_client.get("/api/boss/status")
            self.assertEqual(direct_tailnet_no_pin.status_code, 401)

            direct_tailnet_with_key = non_loopback_client.get(
                "/api/boss/status",
                headers={"X-Radar-Key": "secret-api-key"},
            )
            self.assertEqual(direct_tailnet_with_key.status_code, 200)

            valid_cookie = main_mod._make_remote_session_token("246810")
            direct_tailnet_with_cookie = non_loopback_client.get(
                "/api/boss/status",
                cookies={main_mod._REMOTE_AUTH_COOKIE: valid_cookie},
            )
            self.assertEqual(direct_tailnet_with_cookie.status_code, 200)

            pin_spoof_resp = non_loopback_client.post(
                "/auth/remote-pin",
                headers={"X-Forwarded-For": "127.0.0.1"},
                data={"pin": "246810", "next": "/"},
            )
            self.assertEqual(pin_spoof_resp.status_code, 403)

    def test_malformed_json_and_invalid_numeric_params_return_400_instead_of_500(self) -> None:
        client = TestClient(main_mod.app, client=("127.0.0.1", 51002))
        temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        paper_store = PaperStore(Path(temp_dir.name) / "paper.sqlite3")
        paper_store.initialize()

        class _DummyBoss:
            def update_config(self, **kwargs):
                return kwargs

        old_boss = getattr(main_mod.app.state, "boss_flow", None)
        old_store = getattr(main_mod.app.state, "paper_store", None)
        main_mod.app.state.boss_flow = _DummyBoss()
        main_mod.app.state.paper_store = paper_store
        try:
            r_bad_json = client.post(
                "/api/boss/config",
                content=b"{not-valid-json",
                headers={"Content-Type": "application/json"},
            )
            self.assertEqual(r_bad_json.status_code, 400)

            r_list_json = client.post("/api/boss/config", json=["not", "a", "dict"])
            self.assertEqual(r_list_json.status_code, 400)

            r_bool_int = client.post("/api/boss/config", json={"min_score": True})
            self.assertEqual(r_bool_int.status_code, 400)

            r_approve_bad = client.post(
                "/api/monthly-audit/approve",
                content=b"[]",
                headers={"Content-Type": "application/json"},
            )
            self.assertEqual(r_approve_bad.status_code, 400)

            r_smc_neg = client.post(
                "/api/bridge/smc-params",
                json={"symbol": "XAUUSDm", "displacement_mult": -0.5},
            )
            self.assertEqual(r_smc_neg.status_code, 400)

            r_smc_rr = client.post(
                "/api/bridge/smc-params",
                json={"symbol": "XAUUSDm", "l2_min_opposing_rr": 2.5, "l2_max_opposing_rr": 1.5},
            )
            self.assertEqual(r_smc_rr.status_code, 400)
        finally:
            main_mod.app.state.boss_flow = old_boss
            main_mod.app.state.paper_store = old_store


class TestReadOnlyAuditsAndZeroCommentsGate(unittest.TestCase):
    def test_monthly_and_daily_audits_run_isolated_and_read_only_on_empty_workspace(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _bootstrap_isolated_workspace(root)
            now_z = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            (root / "data" / "tuning" / "live_journal.jsonl").write_text(
                json.dumps({"event": "signal", "logged_at": now_z, "symbol": "XAUUSDm", "flow": "X5"}) + "\n",
                encoding="utf-8",
            )

            promo = evaluate_all_flows_promotion(
                days=30,
                root_dir=root,
                now_utc=datetime(2026, 4, 15, 12, 0, 0),
            )
            self.assertGreaterEqual(promo["total_flows"], 30)
            self.assertFalse((root / "data" / "paper_trading.sqlite3").exists())

            md_text, summary = msa_mod.generate_audit_report(days=30, root_dir=root)
            self.assertIn("BÁO CÁO KIỂM TOÁN CHIẾN LƯỢC HÀNG THÁNG", md_text)
            self.assertEqual(summary["journal_signals"], 1)
            self.assertFalse((root / "data" / "paper_trading.sqlite3").exists())

            state = update_routine_context_state(
                updated_by="unit_test",
                root_dir=root,
                now_utc=datetime(2026, 4, 15, 12, 0, 0),
            )
            self.assertTrue(state["ok"])
            self.assertFalse((root / "data" / "paper_trading.sqlite3").exists())

    def test_update_smc_params_seed_sync_atomic_write_leaves_no_tmp(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            seed_p = Path(td) / "flows_seed.json"
            seed_p.write_text(json.dumps({"X1": {"flow_id": "X1", "swing_left": 2}}), encoding="utf-8")
            res = usp_mod.sync_seed_flow_configs(seed_p, {"X5": {"flow_id": "X5", "swing_left": 3}})
            self.assertTrue(res["seed_synced"])
            loaded = json.loads(seed_p.read_text(encoding="utf-8"))
            self.assertEqual(loaded["X5"]["swing_left"], 3)
            self.assertEqual(list(Path(td).glob("*.tmp*")), [])

    def test_zero_comments_and_zero_docstrings_in_new_control_plane_and_audit_test(self) -> None:
        repo_root = Path(__file__).resolve().parent.parent
        strict_files = [
            repo_root / "app" / "config_ledger.py",
            repo_root / "tools" / "agent_bus.py",
            repo_root / "tools" / "parity_drift_audit.py",
            repo_root / "tools" / "radartrading_mcp.py",
            repo_root / "tools" / "radartrading_ops" / "safe_patch.py",
            repo_root / "tools" / "agent_hooks.py",
            Path(__file__).resolve(),
        ]
        for fp in strict_files:
            with fp.open("rb") as fh:
                for tok in tokenize.tokenize(fh.readline):
                    self.assertNotEqual(
                        tok.type,
                        tokenize.COMMENT,
                        f"Forbidden Python comment found in {fp.name}:{tok.start[0]}",
                    )
            tree = ast.parse(fp.read_text(encoding="utf-8"), filename=str(fp))
            for node in ast.walk(tree):
                if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                    self.assertIsNone(
                        ast.get_docstring(node, clean=False),
                        f"Forbidden docstring found in {fp.name} on {type(node).__name__}",
                    )


def _ref_determine_structure_bias_loop(frame: pd.DataFrame, left: int = 2, right: int | None = None) -> str | None:
    r = left if right is None else right
    swings = confirmed_swings(frame, left=left, right=r)
    highs = [s for s in swings if s.kind == "high"]
    lows = [s for s in swings if s.kind == "low"]
    if len(highs) < 2 or len(lows) < 2:
        return None
    hh = highs[-1].price > highs[-2].price
    lh = highs[-1].price < highs[-2].price
    hl = lows[-1].price > lows[-2].price
    ll = lows[-1].price < lows[-2].price
    last_high = highs[-1]
    last_low = lows[-1]
    last_high_break = -1
    last_low_break = -1
    if "close" in frame.columns and not frame.empty:
        closes_arr = frame["close"].to_numpy(dtype=float)
        after_high = closes_arr[last_high.index + 1 :]
        after_low = closes_arr[last_low.index + 1 :]
        for off, val in enumerate(after_high):
            if val > last_high.price:
                last_high_break = last_high.index + 1 + off
        for off, val in enumerate(after_low):
            if val < last_low.price:
                last_low_break = last_low.index + 1 + off
    if hh and hl:
        if last_low_break >= 0 and last_low_break > last_high_break:
            return "sell"
        return "buy"
    if lh and ll:
        if last_high_break >= 0 and last_high_break > last_low_break:
            return "buy"
        return "sell"
    if lh and hl:
        if last_high_break >= 0 and last_high_break > last_low_break:
            return "buy"
        if last_low_break >= 0 and last_low_break > last_high_break:
            return "sell"
        return None
    if hh and ll:
        if last_high_break >= 0 and last_high_break > last_low_break:
            return "buy"
        if last_low_break >= 0 and last_low_break > last_high_break:
            return "sell"
        if last_high.index > last_low.index:
            return "buy"
        if last_low.index > last_high.index:
            return "sell"
    return None


class TestBetaCrossAuditsAlphaVectorAndSwings(unittest.TestCase):
    def test_determine_structure_bias_exhaustive_parity_edge_cases_and_nans(self) -> None:
        self.assertIsNone(determine_structure_bias(pd.DataFrame()))
        no_close_df = pd.DataFrame(
            {
                "high": [10, 15, 11, 10, 16, 12, 9, 17, 11],
                "low": [9, 12, 8, 9, 13, 7, 6, 14, 8],
            }
        )
        self.assertEqual(
            determine_structure_bias(no_close_df, left=1, right=1),
            _ref_determine_structure_bias_loop(no_close_df, left=1, right=1),
        )

        boundary_df = pd.DataFrame(
            {
                "high": [10.0, 15.0, 11.0, 12.0, 18.0, 13.0],
                "low": [8.0, 11.0, 7.0, 10.0, 14.0, 9.0],
                "close": [9.0, 14.0, 8.0, 11.0, 17.0, 10.0],
            }
        )
        self.assertEqual(
            determine_structure_bias(boundary_df, left=1, right=1),
            _ref_determine_structure_bias_loop(boundary_df, left=1, right=1),
        )

        rng = np.random.default_rng(20261225)
        for trial in range(120):
            length = int(rng.integers(5, 65))
            mid = 2000.0 + np.cumsum(rng.normal(0.0, 3.0, size=length))
            highs = mid + rng.uniform(0.2, 4.0, size=length)
            lows = mid - rng.uniform(0.2, 4.0, size=length)
            closes = mid + rng.normal(0.0, 1.8, size=length)
            if trial % 3 == 0 and length > 6:
                nan_pos = int(rng.integers(1, length - 1))
                closes[nan_pos] = float("nan")
            if trial % 7 == 0 and length > 8:
                highs[3] = float("nan")
            df = pd.DataFrame({"high": highs, "low": lows, "close": closes})
            lf = 1 if trial % 2 == 0 else 2
            vec_res = determine_structure_bias(df, left=lf, right=lf)
            ref_res = _ref_determine_structure_bias_loop(df, left=lf, right=lf)
            self.assertEqual(vec_res, ref_res, f"Mismatch on trial {trial}")

    def test_compute_swings_dual_fractal_and_zigzag_collision_tie_breaking(self) -> None:
        cfg = Settings()
        self.assertEqual(_compute_swings(pd.DataFrame(), cfg), [])

        flat_df = pd.DataFrame(
            {
                "high": [100.0] * 16,
                "low": [100.0] * 16,
                "close": [100.0] * 16,
            }
        )
        sw_flat = _compute_swings(flat_df, cfg)
        fr_flat = fractals(flat_df, window=cfg.fractal_window)
        ref_pts: list[tuple[int, float, str]] = []
        for idx, row in fr_flat.iterrows():
            if row["fractal_high"]:
                ref_pts.append((idx, float(flat_df.loc[idx, "high"]), "high"))
            if row["fractal_low"]:
                ref_pts.append((idx, float(flat_df.loc[idx, "low"]), "low"))
        zz_flat = zigzag(flat_df, depth=cfg.zigzag_depth, deviation=cfg.zigzag_deviation)
        ref_pts.extend(zz_flat)
        ref_pts = sorted(ref_pts, key=lambda x: (x[0], 0 if x in zz_flat else 1))
        merged = {idx: (idx, px, sd) for idx, px, sd in ref_pts}
        ref_dedup = sorted(merged.values(), key=lambda x: x[0])
        self.assertEqual(len(sw_flat), len(ref_dedup))
        for a, b in zip(sw_flat, ref_dedup):
            self.assertEqual(int(a[0]), int(b[0]))
            self.assertEqual(a[2], b[2])

    def test_vector_core_excursion_and_ledger_adversarial_boundaries(self) -> None:
        for bad_tf in ("0min", "-1min", "0h", "0d", "0w", "0M", "   "):
            with self.assertRaises(ValueError):
                timeframe_to_ms(bad_tf)

        empty_stream = PriceStreamTensor(
            symbol="XAUUSDC",
            spread_cost=0.1,
            slippage_cost=0.0,
            tick_msc=np.empty(0, dtype=np.int64),
            tick_bid=np.empty(0, dtype=np.float64),
            tick_ask=np.empty(0, dtype=np.float64),
            sub_msc=np.empty(0, dtype=np.int64),
            sub_bid=np.empty(0, dtype=np.float64),
            sub_ask=np.empty(0, dtype=np.float64),
        )
        res_inv = batch_compute_trade_excursions(
            entries_msc=[5000],
            exits_msc=[1000],
            sides_is_buy=[True],
            entries=[2000.0],
            sls=[1990.0],
            tps=[2020.0],
            risks=[0.0],
            r_mults=[-1.0],
            outcomes=["SL"],
            lifecycle_notes=["BE1.2R"],
            stream=empty_stream,
        )
        self.assertEqual(res_inv["sl_pathology"][0], "NO_LOCAL_PRICE_PATH")
        self.assertGreaterEqual(float(res_inv["mfe_r"][0]), 1.2)
        self.assertEqual(float(res_inv["mae_r"][0]), 1.0)

        df_none = pd.DataFrame(
            {
                "flow_id": [None, " x5 "],
                "symbol": [np.nan, "XAUUSDc"],
                "side": [None, "SELL"],
                "entry_utc": ["2026-12-01T00:00:00Z", "2026-12-01T01:00:00Z"],
                "exit_utc": ["2026-12-01T00:30:00Z", "2026-12-01T01:30:00Z"],
                "entry": [2000.0, 2010.0],
                "sl": [2000.0, 2020.0],
                "tp": [2010.0, 1990.0],
                "r_mult": [float("nan"), 1.5],
                "outcome": [None, "tp"],
            }
        )
        ledger = CanonicalTradeLedger.from_dataframe(df_none)
        self.assertEqual(ledger.flow_id.tolist(), ["", "X5"])
        self.assertEqual(ledger.outcome.tolist(), ["", "TP"])
        self.assertEqual(float(ledger.r_mult[0]), 0.0)
        self.assertGreater(float(ledger.risk[0]), 0.0)

        r_led = DailyCumulativeRLedger.from_events([1000, 1000], [-1.0, float("inf")])
        self.assertEqual(r_led.realized_r_at(1000), -1.0)

        with tempfile.TemporaryDirectory() as td:
            bdir = Path(td) / "mmap_bundle_check"
            bars = pd.DataFrame(
                {
                    "datetime": pd.date_range("2026-12-01T00:00:00Z", periods=6, freq="5min"),
                    "open": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
                    "high": [2.0, 3.0, 4.0, 5.0, 6.0, 7.0],
                    "low": [0.5, 1.5, 2.5, 3.5, 4.5, 5.5],
                    "close": [1.5, 2.5, 3.5, 4.5, 5.5, 6.5],
                    "volume": [10.0] * 6,
                }
            )
            MmapBundle.export(bdir, {"XAUUSDC": {"5min": dataframe_to_ohlcv_tensor("XAUUSDc", "5min", bars)}}, {})
            bundle = MmapBundle.attach(bdir)
            df_copy = bundle.get_symbol_frames("XAUUSDc", ["5min"])["5min"]
            bundle.close()
            bundle.close()
            self.assertEqual(len(df_copy), 6)
            MmapBundle.cleanup(bdir)
            self.assertFalse(bdir.exists())


class TestBetaCrossAuditsAlphaPitAndNewsContracts(unittest.TestCase):
    def test_six_engine_pit_formed_at_strict_less_than_parity(self) -> None:
        ref_ts = pd.Timestamp("2026-12-10T12:00:00Z")
        before_ts = pd.Timestamp("2026-12-10T11:59:59.999000Z")
        future_ts = pd.Timestamp("2026-12-10T12:00:01Z")

        mock_pools = [
            LiquidityPool(kind="pmh", price=2100.0, side="sell", formed_at=before_ts, score=3.8, tier="major"),
            LiquidityPool(kind="pmh", price=2150.0, side="sell", formed_at=ref_ts, score=3.8, tier="major"),
            LiquidityPool(kind="pmh", price=2200.0, side="sell", formed_at=future_ts, score=3.8, tier="major"),
        ]
        empty_htf = pd.DataFrame()

        with patch("app.liquidity_context.get_external_liquidity_pools", return_value=mock_pools):
            exp_prices = [p.price for p in _get_live_pit_external_pools("XAUUSDc", ref_ts, empty_htf)]
            bt_prices = [p.price for p in bt_mod._get_pit_external_pools("XAUUSDc", ref_ts, empty_htf)]
            boss_ctx = boss_mod._collect_liquidity_context(
                "XAUUSDc", empty_htf, empty_htf, empty_htf, 2090.0, 5.0, as_of_ts=ref_ts
            )
            boss_prices = [p["price"] for p in boss_ctx["pools"]]
            live_opp = LiveMT5TradingService._opposing_htf_levels("XAUUSDc", "buy", htf_frame=empty_htf, at_utc=ref_ts)
            paper_opp = PaperTradingService._paper_opposing_htf_levels("XAUUSDc", "buy", htf_frame=empty_htf, at_utc=ref_ts)

        self.assertEqual(exp_prices, [2100.0])
        self.assertEqual(bt_prices, [2100.0])
        self.assertEqual(boss_prices, [2100.0])
        self.assertEqual(live_opp, [2100.0])
        self.assertEqual(paper_opp, [2100.0])

        with tempfile.TemporaryDirectory() as td:
            arch_dir = Path(td) / "map_archive"
            append_map_plan_snapshot(
                {
                    "updated_at": "2026-12-10T11:00:00Z",
                    "symbols": {
                        "XAUUSDc": {
                            "key_levels": [
                                {"kind": "pmh", "side": "sell", "price": 2100.0, "formed_at": before_ts.isoformat()},
                                {"kind": "pmh", "side": "sell", "price": 2150.0, "formed_at": ref_ts.isoformat()},
                                {"kind": "pmh", "side": "sell", "price": 2200.0, "formed_at": future_ts.isoformat()},
                                {"kind": "pmh", "side": "sell", "price": float("nan"), "formed_at": before_ts.isoformat()},
                            ]
                        }
                    },
                },
                archive_dir=arch_dir,
            )
            arch_idx = MapPlanArchiveIndex("XAUUSDc", archive_dir=arch_dir)
            arch_pools = arch_idx.get_pools_at(ref_ts)
            self.assertIsNotNone(arch_pools)
            assert arch_pools is not None
            self.assertEqual([p.price for p in arch_pools], [2100.0])

    def test_four_way_news_blackout_parity_live_backtest_archive_and_parity_audit(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            data_dir = Path(td) / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            map_file = data_dir / "daily_liquidity_map.json"
            arch_dir = data_dir / "map_plan_history"
            map_payload = {
                "generated_at": "2026-12-10T00:00:00Z",
                "news_blackout_windows": [
                    {
                        "title": "BOJ Rate Decision Singular Currency",
                        "currency": "JPY",
                        "start_utc": "2026-12-10T03:00:00Z",
                        "end_utc": "2026-12-10T04:00:00Z",
                        "enabled": True,
                    },
                    {
                        "title": "Gold Custom Symbol Only",
                        "currencies": [],
                        "symbols": ["XAUUSDc"],
                        "start_utc": "2026-12-10T05:00:00Z",
                        "end_utc": "2026-12-10T06:00:00Z",
                        "enabled": True,
                    },
                    {
                        "title": "Global Circuit Halt Unscoped",
                        "start_utc": "2026-12-10T07:00:00Z",
                        "end_utc": "2026-12-10T08:00:00Z",
                        "enabled": True,
                    },
                    {
                        "title": "Disabled NFP",
                        "currencies": ["USD"],
                        "start_utc": "2026-12-10T09:00:00Z",
                        "end_utc": "2026-12-10T10:00:00Z",
                        "enabled": False,
                    },
                    {
                        "title": "Corrupt Blank Currency List",
                        "currencies": [""],
                        "start_utc": "2026-12-10T11:00:00Z",
                        "end_utc": "2026-12-10T11:30:00Z",
                        "enabled": True,
                    },
                ],
            }
            map_file.write_text(json.dumps(map_payload), encoding="utf-8")
            append_map_plan_snapshot(map_payload, archive_dir=arch_dir)
            audit_wins = pda_mod._load_news_windows_for_audit(data_dir, {})

            corrupt_ms = int(pd.Timestamp("2026-12-10T11:15:00Z").timestamp() * 1000)
            self.assertIsNone(pda_mod._check_news_blackout_at_msc("BTCUSDc", corrupt_ms, audit_wins))
            self.assertFalse(
                any(st <= corrupt_ms <= en for st, en, _ in load_archived_news_windows_msc("BTCUSDc", archive_dir=arch_dir))
            )
            self.assertFalse(
                any(st <= corrupt_ms <= en for st, en, _, _, _ in load_archived_news_windows_pit_msc("BTCUSDc", archive_dir=arch_dir))
            )

            liquidity_context.reset_liquidity_map_cache()
            with patch.object(liquidity_context, "DEFAULT_MAP_PATH", map_file):
                liquidity_context.reset_liquidity_map_cache()
                for sym, probe_iso, expected in (
                    ("USDJPYc", "2026-12-10T03:30:00Z", True),
                    ("XAUUSDc", "2026-12-10T03:30:00Z", False),
                    ("XAUUSDc", "2026-12-10T05:30:00Z", True),
                    ("EURUSDc", "2026-12-10T05:30:00Z", False),
                    ("BTCUSDc", "2026-12-10T07:30:00Z", True),
                    ("EURUSDc", "2026-12-10T07:30:00Z", True),
                    ("XAUUSDc", "2026-12-10T09:30:00Z", False),
                ):
                    ts = pd.Timestamp(probe_iso)
                    ms = int(ts.timestamp() * 1000)
                    live_hit = liquidity_context.check_news_blackout(sym, ts, map_path=map_file) is not None
                    bt_wins = bt_mod._precompute_news_windows_msc(sym)
                    bt_hit = bt_mod._check_pit_news_blackout(sym, ts, bt_wins)
                    audit_hit = pda_mod._check_news_blackout_at_msc(sym, ms, audit_wins) is not None
                    arch_wins = load_archived_news_windows_msc(sym, archive_dir=arch_dir)
                    arch_hit = any(st <= ms <= en for st, en, _ in arch_wins)
                    pit_arch_wins = load_archived_news_windows_pit_msc(sym, archive_dir=arch_dir)
                    pit_arch_hit = any(st <= ms <= en for st, en, _, _, _ in pit_arch_wins)

                    self.assertEqual(live_hit, expected, f"live mismatch {sym}@{probe_iso}")
                    self.assertEqual(bt_hit, expected, f"bt mismatch {sym}@{probe_iso}")
                    self.assertEqual(audit_hit, expected, f"audit mismatch {sym}@{probe_iso}")
                    self.assertEqual(arch_hit, expected, f"archive mismatch {sym}@{probe_iso}")
                    self.assertEqual(pit_arch_hit, expected, f"pit_archive mismatch {sym}@{probe_iso}")
            liquidity_context.reset_liquidity_map_cache()


class TestBetaCrossAuditsAlphaLifecycleRiskAndBoss(unittest.TestCase):
    def test_lifecycle_sl_drift_data_quality_and_risk_fail_closed_edges(self) -> None:
        self.assertFalse(is_sl_not_widened("buy", Decimal("NaN"), Decimal("2000")))
        self.assertFalse(is_sl_not_widened("sell", Decimal("2000"), Decimal("-Infinity")))
        self.assertFalse(is_sl_not_widened("buy", Decimal("2000"), Decimal("-1")))
        self.assertFalse(is_sl_not_widened("hedge", Decimal("2000"), Decimal("2005")))

        drift = compute_rolling_sl_drift(
            [
                {"entry_utc": "NaT", "outcome": "SL"},
                {"entry_utc": "nan", "outcome": "SL"},
                {"entry_utc": False, "outcome": "SL"},
                {"entry_utc": float("inf"), "outcome": "SL"},
                {"entry_utc": 253_402_300_800_000, "outcome": "SL"},
                {"entry_utc": "2026-12-01T10:00:00Z", "outcome": "SL"},
            ]
        )
        self.assertEqual(drift["n"], 1)
        self.assertEqual(drift["sl_cnt"], 1)

        self.assertFalse(agent_hooks._is_research_execution_cmd("git diff scripts/backtest_live_parity.py"))
        self.assertFalse(
            agent_hooks._is_research_execution_cmd(".venv\\Scripts\\ruff.exe check scripts/backtest_live_parity.py")
        )
        self.assertTrue(
            agent_hooks._is_research_execution_cmd(".venv\\Scripts\\python.exe scripts/backtest_live_parity.py --days 7")
        )

        dts = pd.to_datetime(
            [
                "2026-12-01T00:00:00Z",
                "2026-12-01T00:05:00Z",
                "2026-12-01T00:03:00Z",
                "2026-12-01T00:10:00Z",
                "2026-12-01T00:15:00Z",
                "2026-12-01T00:20:00Z",
                "2026-12-01T00:25:00Z",
                "2026-12-01T00:30:00Z",
            ],
            utc=True,
        )
        bars_back = pd.DataFrame(
            {
                "datetime": dts,
                "open": [100.0] * 8,
                "high": [101.0] * 8,
                "low": [99.0] * 8,
                "close": [100.5] * 8,
            }
        )
        qual = filter_strategy_bars(bars_back, "5min", min_clean_bars=5)
        self.assertTrue(qual.ready)
        self.assertEqual(len(qual.flagged_timestamps), 1)
        self.assertEqual(len(qual.frame), 5)

        empty_ticks = pd.DataFrame({"time_msc": [1700000000000], "bid": ["bad"], "ask": ["bad"]})
        self.assertTrue(resample_ticks(empty_ticks, "1min").empty)

        in_cd, streak, rem = check_consecutive_losses(
            [
                SimpleNamespace(realized_pnl=Decimal("Infinity"), closed_at_msc=5000),
                SimpleNamespace(realized_pnl=Decimal("-2.0"), closed_at_msc=4000),
            ],
            max_losses=1,
            cooldown_ms=3000,
            current_time_msc=5500,
        )
        self.assertTrue(in_cd)
        self.assertEqual(streak, 1)
        self.assertEqual(rem, 1500)
        self.assertEqual(classify_close_outcome("stop_loss", Decimal("-Infinity")), "break_even")

        port_risk = compute_open_portfolio_risk(
            [
                {"symbol": "USDJPYc", "side": "buy", "volume": 0.1, "entry_price": 150.0, "stop_loss": 149.0},
                {"symbol": "XAUUSDc", "side": "buy", "volume": "NaN", "entry_price": 2500.0, "stop_loss": 2490.0},
            ],
            equity_usd=0.0,
        )
        self.assertEqual(port_risk["at_risk_positions_count"], 1)
        self.assertIsNone(port_risk["at_risk_pct_equity"])
        self.assertGreater(port_risk["at_risk_usd"], 0.0)


class TestPhase3AlphaCrossAuditFixes(unittest.TestCase):
    def test_find_blocking_locks_is_case_insensitive_for_symbol_and_flow(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            locks_p = root / "data" / "agent_bus" / "locks.json"
            locks_p.parent.mkdir(parents=True, exist_ok=True)
            locks_p.write_text(
                json.dumps(
                    {
                        "locks": [
                            {
                                "flow": "x5",
                                "symbol": "XAUUSDc",
                                "reason": "LOGIC_PARITY_ALERT",
                                "since_utc": "2026-12-20T00:00:00+00:00",
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(len(agent_bus.find_blocking_locks(root, symbol="XAUUSDC")), 1)
            self.assertEqual(len(agent_bus.find_blocking_locks(root, symbol=" xauusdc ")), 1)
            self.assertEqual(len(agent_bus.find_blocking_locks(root, flow=" x5 ")), 1)
            self.assertEqual(agent_bus.find_blocking_locks(root, symbol="EURUSDc"), [])

    def test_config_ledger_deepcopy_corrupt_timestamp_filter_and_batch_dedupe_80(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger = Path(td) / "config_ledger.jsonl"
            t0 = datetime(2026, 4, 20, 10, 0, 0, tzinfo=timezone.utc)

            for i in range(35):
                fid = f"F{i}"
                append_config_ledger_entry(
                    flow_id=fid,
                    symbol="XAUUSDc",
                    old_cfg={"flow_id": fid, "displacement_mult": 0.50},
                    new_cfg={"flow_id": fid, "displacement_mult": 0.70},
                    actor="batch_db",
                    api_synced=False,
                    ledger_path=ledger,
                    dedupe_window_sec=15.0,
                    now_utc=t0,
                )

            upgraded = append_config_ledger_entry(
                flow_id="F0",
                symbol="XAUUSDc",
                old_cfg={"flow_id": "F0", "displacement_mult": 0.50},
                new_cfg={"flow_id": "F0", "displacement_mult": 0.70},
                actor="batch_api_sync",
                api_synced=True,
                ledger_path=ledger,
                dedupe_window_sec=15.0,
                now_utc=t0 + timedelta(seconds=2),
            )
            self.assertIsNotNone(upgraded)
            assert upgraded is not None
            self.assertTrue(upgraded["api_synced"])
            upgraded["changes"]["displacement_mult"]["new"] = 999.0

            rows_f0 = read_config_ledger(ledger_path=ledger, flow_id="F0")
            self.assertEqual(len(rows_f0), 1)
            self.assertTrue(rows_f0[0]["api_synced"])
            self.assertEqual(rows_f0[0]["changes"]["displacement_mult"]["new"], 0.70)

            rows_f0[0]["changes"]["displacement_mult"]["new"] = -888.0
            rows_f0[0]["changed_keys"].append("MUTATED")
            rows_f0_again = read_config_ledger(ledger_path=ledger, flow_id="F0")
            self.assertEqual(rows_f0_again[0]["changes"]["displacement_mult"]["new"], 0.70)
            self.assertNotIn("MUTATED", rows_f0_again[0]["changed_keys"])

            with ledger.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"flow": "F0", "time_msc": "bad", "logged_at_utc": "not-a-date", "corrupt_ts": True}) + "\n")

            unbounded = read_config_ledger(ledger_path=ledger, flow_id="F0")
            self.assertEqual(len(unbounded), 2)
            self.assertTrue(unbounded[-1].get("corrupt_ts"))

            bounded_until = read_config_ledger(
                ledger_path=ledger,
                flow_id="F0",
                until_msc=int(round((t0 + timedelta(hours=1)).timestamp() * 1000.0)),
            )
            self.assertEqual(len(bounded_until), 1)
            self.assertFalse(bounded_until[0].get("corrupt_ts", False))

            for k_idx in range(40):
                p_extra = Path(td) / f"extra_{k_idx}.jsonl"
                p_extra.write_text(json.dumps({"flow": "X1", "time_msc": 1000}) + "\n", encoding="utf-8")
                read_config_ledger(ledger_path=p_extra)
            self.assertLessEqual(len(_LEDGER_READ_CACHE), 32)

    def test_effective_config_sqlite_last_known_good_preserves_disabled_flow_while_marking_degraded(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            seed_path = _bootstrap_isolated_workspace(root)
            seed_data = json.loads(seed_path.read_text(encoding="utf-8"))
            seed_data["X5"]["enabled"] = True
            seed_path.write_text(json.dumps(seed_data), encoding="utf-8")

            db_path = root / "data" / "paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            x5_off = dict(seed_data["X5"], enabled=False)
            store.save_experimental_flow_config("X5", x5_off)

            snap_good = resolve_effective_config_snapshot(db_path=db_path, root_dir=root)
            self.assertFalse(snap_good.degraded)
            f_good = snap_good.get("X5")
            assert f_good is not None
            self.assertFalse(f_good.config.enabled)

            with patch("app.effective_config.sqlite3.connect", side_effect=sqlite3.OperationalError("database is locked")):
                snap_locked = resolve_effective_config_snapshot(db_path=db_path, root_dir=root)
            self.assertTrue(snap_locked.degraded)
            self.assertTrue(any("sqlite_unreadable" in r for r in snap_locked.degraded_reasons))
            f_locked = snap_locked.get("X5")
            assert f_locked is not None
            self.assertFalse(f_locked.config.enabled)

    def test_manifest_cache_seed_carry_false_and_until_vn_end_utc_filtering(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _bootstrap_isolated_workspace(root)
            snap = resolve_effective_config_snapshot(root_dir=root)
            now_dt = datetime.now(timezone.utc)
            start_iso = (now_dt - timedelta(days=5)).isoformat()
            end_iso = datetime(2026, 12, 10, 17, 0, 0, tzinfo=timezone.utc).isoformat()
            carry_manifest = root / "data" / "backtest_runs" / "run_carry_x5.json"
            carry_manifest.write_text(
                json.dumps(
                    {
                        "run_id": "carry_x5",
                        "generated_at_utc": now_dt.isoformat(),
                        "start_utc": start_iso,
                        "end_utc": end_iso,
                        "cli_args": ["--flows", "X5", "--days", "5", "--seed-carry-from-db"],
                        "symbols": ["XAUUSDm"],
                        "config_sha256": snap.config_hash,
                        "flows": ["X5"],
                        "trades": [],
                    }
                ),
                encoding="utf-8",
            )

            self.assertIsNone(
                agent_bus.find_cached_manifest(
                    root,
                    config_sha256=snap.config_hash,
                    flows=["X5"],
                    seed_carry_from_db=False,
                )
            )
            self.assertIsNotNone(
                agent_bus.find_cached_manifest(
                    root,
                    config_sha256=snap.config_hash,
                    flows=["X5"],
                    seed_carry_from_db=True,
                    end_utc=end_iso,
                )
            )
            self.assertIsNone(
                agent_bus.find_cached_manifest(
                    root,
                    config_sha256=snap.config_hash,
                    flows=["X5"],
                    seed_carry_from_db=True,
                    end_utc="2026-12-12T00:00:00+00:00",
                )
            )

            with self.assertRaises(FileNotFoundError):
                mcp_mod.execute_mcp_tool(
                    "radartrading_run_backtest",
                    {"flows": "X5", "days": 5, "reuse_cached_manifest": True},
                    root_dir=root,
                )

            mcp_carry_hit = mcp_mod.execute_mcp_tool(
                "radartrading_run_backtest",
                {
                    "flows": "X5",
                    "days": 5,
                    "until_vn": "2026-12-11 00:00",
                    "seed_carry_from_db": True,
                    "reuse_cached_manifest": True,
                },
                root_dir=root,
            )
            self.assertTrue(mcp_carry_hit.get("cached"))
            self.assertEqual(mcp_carry_hit.get("run_id"), "carry_x5")

            with self.assertRaises(FileNotFoundError):
                mcp_mod.execute_mcp_tool(
                    "radartrading_run_backtest",
                    {
                        "flows": "X5",
                        "days": 5,
                        "until_vn": "2026-12-15 00:00",
                        "seed_carry_from_db": True,
                        "reuse_cached_manifest": True,
                    },
                    root_dir=root,
                )

    def test_research_journal_flat_seed_path_never_leaks_production_root(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            flat_seed = Path(td) / "flat_seed.json"
            payload = _seed_dict_for_all_flows()
            payload["X5"]["displacement_mult"] = 1.89
            flat_seed.write_text(json.dumps(payload), encoding="utf-8")

            cfgs, source, degraded = rj_mod.load_current_configs(seed_path=flat_seed)
            self.assertEqual(cfgs["X5"]["displacement_mult"], 1.89)
            self.assertEqual(degraded, [])
            self.assertIn("runtime", source)

    def test_fastapi_strict_bool_and_int_validation_on_boss_and_monthly_endpoints(self) -> None:
        client = TestClient(main_mod.app, client=("127.0.0.1", 51099))

        class _CaptureBoss:
            def __init__(self) -> None:
                self.last: dict = {}

            def update_config(self, **kwargs):
                self.last = kwargs
                return kwargs

        cap_boss = _CaptureBoss()
        old_boss = getattr(main_mod.app.state, "boss_flow", None)
        main_mod.app.state.boss_flow = cap_boss
        try:
            ok_str_false = client.post("/api/boss/config", json={"live_mode": "false", "enabled": "TRUE"})
            self.assertEqual(ok_str_false.status_code, 200)
            self.assertIs(cap_boss.last["live_mode"], False)
            self.assertIs(cap_boss.last["enabled"], True)

            for bad_payload in (
                {"live_mode": "no"},
                {"live_mode": 0},
                {"min_score": 75.5},
                {"min_score": "1e500"},
            ):
                r_bad = client.post("/api/boss/config", json=bad_payload)
                self.assertEqual(r_bad.status_code, 400, f"Expected 400 for {bad_payload}")

            r_llm_bad = client.post("/api/monthly-audit/llm-config", json={"auto_monthly_cli": "0"})
            self.assertEqual(r_llm_bad.status_code, 400)

            with tempfile.TemporaryDirectory() as td, patch("app.llm_audit._settings_path", return_value=Path(td) / "llm.json"):
                r_llm_false = client.post("/api/monthly-audit/llm-config", json={"auto_monthly_cli": "false"})
                self.assertEqual(r_llm_false.status_code, 200)
                self.assertIs(r_llm_false.json()["auto_monthly_cli"], False)
        finally:
            main_mod.app.state.boss_flow = old_boss

    def test_boss_outcomes_break_even_fee_offset_is_zero_r_and_tight_trail_respects_abs_min_dist(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            data_dir = Path(td)
            iso_db = data_dir / "x5_be_test.sqlite3"
            store = PaperStore(iso_db)
            store.initialize()
            conn = sqlite3.connect(str(iso_db))
            try:
                conn.execute(
                    "INSERT INTO closed_trades (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    ("pos_be_fee", "XAUUSDc", "buy", "0.01", "2500.00", "2500.10", "2520.00", 1710000000000, "10.0", "2500.10", 1710003600000, "stop_loss", "0.10"),
                )
                conn.execute(
                    "INSERT INTO closed_trades (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    ("pos_micro_sl", "XAUUSDc", "buy", "0.01", "2500.00", "2499.95", "2520.00", 1710000000000, "10.0", "2510.00", 1710003600000, "take_profit", "10.00"),
                )
                conn.commit()
            finally:
                conn.close()

            outcomes = agent_bus._read_closed_trade_outcomes_readonly(data_dir)
            self.assertEqual(outcomes["pos_be_fee"]["r_mult"], 0.0)
            self.assertFalse(outcomes["pos_be_fee"]["win"])
            self.assertFalse(outcomes["pos_be_fee"]["loss"])
            self.assertEqual(outcomes["pos_micro_sl"]["r_mult"], 1.0)

    def test_parity_drift_rejects_migration_matching_manifest_snapshot_hash(self) -> None:
        trade_ms = 1_750_000_000_000
        gen_ms = 1_750_010_000_000
        flow_cfg = {"flow_id": "X5", "symbol": "XAUUSDc", "displacement_mult": 0.55, "swing_left": 3}
        snap_hash = strategy_hash_for_dict(flow_cfg)
        tf_ev = {
            "config_migrations": {
                "X5": [
                    {
                        "time_msc": trade_ms + 1_000,
                        "old_hash": snap_hash,
                        "new_hash": "ffff0000eeee1111",
                        "changed_keys": ["displacement_mult"],
                        "logged_at": "2026-04-15T10:05:00+00:00",
                    }
                ]
            }
        }
        manifest_payload = {"config_snapshot": {"experimental_flows": {"X5": flow_cfg}}}
        self.assertIsNone(
            pda_mod._check_provable_config_ledger_migration_at_msc(
                "X5",
                trade_ms,
                tf_ev,
                manifest_gen_msc=gen_ms,
                manifest_payload=manifest_payload,
            )
        )

    def test_routine_state_epochs_accepts_naive_cutoff_and_ignores_bool_time_msc(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ledger_p = root / "data" / "tuning" / "config_ledger.jsonl"
            ledger_p.parent.mkdir(parents=True, exist_ok=True)
            rows = [
                {
                    "flow": "X5",
                    "strategy_changed": True,
                    "old_hash": "1111",
                    "new_hash": "2222",
                    "changed_keys": ["displacement_mult"],
                    "time_msc": True,
                },
                {
                    "flow": "X1",
                    "strategy_changed": True,
                    "old_hash": "3333",
                    "new_hash": "4444",
                    "changed_keys": ["swing_left"],
                    "logged_at_utc": "2026-04-15T12:00:00Z",
                },
            ]
            ledger_p.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
            epochs = resolve_flow_strategy_epochs_readonly(
                root,
                cutoff_utc=datetime(2026, 4, 15, 0, 0, 0),
            )
            self.assertNotIn("X5", epochs)
            self.assertIn("X1", epochs)

    def test_parquet_tick_store_whitespace_symbol_and_bridge_smc_params_lock_tf_and_ledger(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            t_store = ParquetTickStore(str(Path(td) / "ticks"))
            now_dt = datetime.now(timezone.utc)
            now_ms = int(now_dt.timestamp() * 1000)
            t_store.append_ticks_sync(
                [{"symbol": " XAUUSDc ", "time_msc": now_ms, "bid": 2500.0, "ask": 2500.2}]
            )
            rec = t_store.load_recent_sync(" xauusdc ", hours=2)
            self.assertEqual(len(rec), 1)
            rng = t_store.load_range_sync(
                "  XAUUSDc  ",
                now_dt - timedelta(minutes=5),
                now_dt + timedelta(minutes=5),
            )
            self.assertEqual(len(rng), 1)

            root = Path(td) / "ws"
            _bootstrap_isolated_workspace(root)
            db_p = root / "data" / "paper_trading.sqlite3"
            p_store = PaperStore(db_p)
            p_store.initialize()

            client = TestClient(main_mod.app, client=("127.0.0.1", 51100))
            old_store = getattr(main_mod.app.state, "paper_store", None)
            old_root = getattr(main_mod.app.state, "root_dir", None)
            main_mod.app.state.paper_store = p_store
            main_mod.app.state.root_dir = root
            try:
                r_bad_tf = client.post(
                    "/api/bridge/smc-params",
                    json={"symbol": "XAUUSDc", "l2_trigger_tf": "99min"},
                )
                self.assertEqual(r_bad_tf.status_code, 400)

                locks_p = root / "data" / "agent_bus" / "locks.json"
                locks_p.parent.mkdir(parents=True, exist_ok=True)
                locks_p.write_text(
                    json.dumps(
                        {"locks": [{"flow": "X1", "symbol": "XAUUSDc", "reason": "LOGIC_PARITY_ALERT"}]}
                    ),
                    encoding="utf-8",
                )
                r_locked = client.post(
                    "/api/bridge/smc-params",
                    json={"symbol": "xauusdc", "displacement_mult": 0.77},
                )
                self.assertEqual(r_locked.status_code, 409)

                locks_p.write_text(json.dumps({"locks": []}), encoding="utf-8")
                r_ok = client.post(
                    "/api/bridge/smc-params",
                    json={"symbol": "XAUUSDc", "displacement_mult": 0.77, "log_cooldown": False},
                )
                self.assertEqual(r_ok.status_code, 200)
                ledger_rows = read_config_ledger(data_dir_or_db=db_p)
                self.assertGreaterEqual(len(ledger_rows), 1)
                self.assertEqual(ledger_rows[-1]["actor"], "radarquant_bridge")
            finally:
                main_mod.app.state.paper_store = old_store
                main_mod.app.state.root_dir = old_root

    def test_agent_hooks_ignores_semicolons_inside_inline_python_and_here_strings(self) -> None:
        from tools.agent_hooks import _is_research_execution_cmd

        inline_with_semicolon = (
            '.venv\\Scripts\\python.exe -c "import pathlib; '
            "[print(ln) for ln in pathlib.Path('scripts/backtest_live_parity.py').read_text().splitlines()]\""
        )
        self.assertFalse(_is_research_execution_cmd(inline_with_semicolon))
        here_str_pipe = (
            "@'\nfrom pathlib import Path\n"
            "print(Path('scripts/backtest_live_parity.py').exists())\n"
            "'@ | .venv\\Scripts\\python.exe -"
        )
        self.assertFalse(_is_research_execution_cmd(here_str_pipe))
        chained_real_research = (
            '.venv\\Scripts\\python.exe -c "print(1)" ; '
            ".venv\\Scripts\\python.exe scripts/backtest_live_parity.py --days 7"
        )
        self.assertTrue(_is_research_execution_cmd(chained_real_research))


if __name__ == "__main__":
    unittest.main()

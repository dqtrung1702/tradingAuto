from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import pandas as pd

WORKSPACE_ROOT = Path(__file__).resolve().parents[1]
if str(WORKSPACE_ROOT) not in sys.path:
    sys.path.insert(0, str(WORKSPACE_ROOT))
if str(WORKSPACE_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(WORKSPACE_ROOT / "scripts"))

from app.config_ledger import append_config_ledger_entry, strategy_hash_for_dict
from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperStore
from scripts import monthly_strategy_audit as msa
from scripts import purge_old_data as pod
from scripts import research_journal as rj
from scripts import tuning_build_dataset as tbd
from scripts import update_smc_params as usp
from tools import agent_bus as ab
from tools import agent_hooks as ah
from tools import parity_drift_audit as pda
from tools import quant_tournament_harness as qth
from tools import radartrading_mcp as mcp
from tools.radartrading_ops import (
    apply_verified_flow_update,
    compare_manifests_programmatic,
    inspect_trade_xray,
    run_boss_replay_harness,
)
from tools.radartrading_ops.boss_ops import _simulate_setup_forward_ohlc
from tools.radartrading_ops.file_io import _AtomicFileLock


def _write_json(path: Path, obj: object) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def _insert_closed_trade_row(
    db_path: Path,
    *,
    position_id: str,
    symbol: str,
    side: str,
    opened_at_msc: int,
    closed_at_msc: int,
    entry: float,
    sl: float,
    tp: float,
    exit_px: float,
    pnl: float,
    reason: str = "take_profit",
    origin: str | None = None,
) -> None:
    store = PaperStore(db_path)
    store.initialize(initial_balance=Decimal("4000"), leverage=500)
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            "INSERT INTO closed_trades (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, "
            "opened_at_msc, margin_used, exit_price, closed_at_msc, reason, realized_pnl) "
            "VALUES (?, ?, ?, '0.10', ?, ?, ?, ?, '10.0', ?, ?, ?, ?)",
            (
                position_id,
                symbol,
                side,
                str(entry),
                str(sl),
                str(tp),
                int(opened_at_msc),
                str(exit_px),
                int(closed_at_msc),
                reason,
                str(pnl),
            ),
        )
        if origin is not None:
            conn.execute(
                "INSERT OR REPLACE INTO paper_position_owners (position_id, origin, cycle_id, fill_index) VALUES (?, ?, NULL, 1)",
                (position_id, origin),
            )
        conn.commit()
    finally:
        conn.close()


def _insert_open_position_row(
    db_path: Path,
    *,
    position_id: str,
    symbol: str,
    side: str,
    entry: float,
    sl: float,
    tp: float,
    opened_at_msc: int = 1_765_000_000_000,
    origin: str | None = None,
) -> None:
    store = PaperStore(db_path)
    store.initialize(initial_balance=Decimal("4000"), leverage=500)
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            "INSERT INTO open_positions (position_id, symbol, side, volume, entry_price, stop_loss, take_profit, opened_at_msc, margin_used) "
            "VALUES (?, ?, ?, '0.10', ?, ?, ?, ?, '10.0')",
            (position_id, symbol, side, str(entry), str(sl), str(tp), int(opened_at_msc)),
        )
        if origin is not None:
            conn.execute(
                "INSERT OR REPLACE INTO paper_position_owners (position_id, origin, cycle_id, fill_index) VALUES (?, ?, NULL, 1)",
                (position_id, origin),
            )
        conn.commit()
    finally:
        conn.close()


class ParityDriftAuditWaveGammaTests(unittest.TestCase):
    def test_cross_store_position_id_collision_on_live_paper_switch_preserves_both_trades(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            main_db = root / "data" / "paper_trading.sqlite3"
            iso_db = root / "data" / "xau_x2_paper_trading.sqlite3"
            t1_ms = int(datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc).timestamp() * 1000)
            t2_ms = int(datetime(2026, 12, 20, 14, 0, tzinfo=timezone.utc).timestamp() * 1000)

            _insert_closed_trade_row(
                main_db,
                position_id="shared_local_101",
                symbol="XAUUSDc",
                side="buy",
                opened_at_msc=t1_ms,
                closed_at_msc=t1_ms + 900_000,
                entry=2650.0,
                sl=2640.0,
                tp=2665.0,
                exit_px=2665.0,
                pnl=80.0,
                reason="take_profit",
                origin="auto_x2",
            )
            _insert_closed_trade_row(
                iso_db,
                position_id="shared_local_101",
                symbol="XAUUSDc",
                side="sell",
                opened_at_msc=t2_ms,
                closed_at_msc=t2_ms + 900_000,
                entry=2660.0,
                sl=2670.0,
                tp=2645.0,
                exit_px=2645.0,
                pnl=80.0,
                reason="take_profit",
                origin="auto_x2",
            )

            loaded = pda.load_closed_and_open_db_trades(
                root_dir=root,
                start_utc="2026-12-20T00:00:00+00:00",
                end_utc="2026-12-21T00:00:00+00:00",
                flows={"X2"},
            )
            self.assertEqual(len(loaded["window_trades"]), 2)
            self.assertEqual([r["side"] for r in loaded["window_trades"]], ["buy", "sell"])

    def test_symmetric_pit_config_ledger_bt_only_revert_and_live_mode_news_gate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            x2_base = asdict(next(c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id == "X2"))
            x2_old = {**x2_base, "displacement_mult": 0.45, "live_mode": True}
            x2_new = {**x2_base, "displacement_mult": 0.65, "live_mode": False}

            mig_dt = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
            append_config_ledger_entry(
                flow_id="X2",
                symbol="XAUUSDc",
                old_cfg=x2_old,
                new_cfg=x2_new,
                actor="unit_test",
                api_synced=True,
                data_dir_or_db=data_dir,
                now_utc=mig_dt,
            )

            manifest_migrated = {
                "run_id": "run_pit_sym",
                "generated_at_utc": "2026-12-20T18:00:00+00:00",
                "start_utc": "2026-12-20T00:00:00+00:00",
                "effective_config": {"config_hash": strategy_hash_for_dict(x2_new), "flows": {"X2": x2_new}},
                "trades": [
                    {
                        "symbol": "XAUUSDc",
                        "flow_id": "X2",
                        "side": "buy",
                        "entry_utc": "2026-12-20T09:00:00+00:00",
                        "exit_utc": "2026-12-20T09:30:00+00:00",
                        "entry": 2650.0,
                        "sl": 2640.0,
                        "tp": 2665.0,
                        "exit_px": 2665.0,
                        "outcome": "TP",
                        "r_mult": 1.5,
                        "tick_exact": True,
                    }
                ],
            }
            rep = pda.classify_parity_drift(manifest_migrated, [], root_dir=root, flows={"X2"})
            self.assertEqual(rep["audited_flows"], ["X2"])
            self.assertEqual(rep["status"], "PASS")
            self.assertEqual(rep["summary"]["counts"]["BT_ONLY_DATA_OR_GATE"], 1)
            self.assertIn("config_migrated_after_signal", rep["items"][0]["detail"])

            manifest_unproven = {k: v for k, v in manifest_migrated.items() if k != "effective_config"}
            rep_unproven = pda.classify_parity_drift(manifest_unproven, [], root_dir=root, flows={"X2"})
            self.assertEqual(rep_unproven["status"], "ALERT")
            self.assertEqual(rep_unproven["summary"]["counts"]["LOGIC_PARITY_ALERT"], 1)

            append_config_ledger_entry(
                flow_id="X2",
                symbol="XAUUSDc",
                old_cfg=x2_new,
                new_cfg=x2_old,
                actor="unit_test_revert",
                api_synced=True,
                data_dir_or_db=data_dir,
                now_utc=mig_dt + timedelta(hours=2),
            )
            manifest_reverted = {
                **manifest_migrated,
                "effective_config": {"config_hash": strategy_hash_for_dict(x2_old), "flows": {"X2": x2_old}},
            }
            rep_rev = pda.classify_parity_drift(manifest_reverted, [], root_dir=root, flows={"X2"})
            self.assertEqual(rep_rev["status"], "ALERT")
            self.assertEqual(rep_rev["summary"]["counts"]["LOGIC_PARITY_ALERT"], 1)

        with tempfile.TemporaryDirectory() as tmp2:
            root2 = Path(tmp2)
            data_dir2 = root2 / "data"
            b6_base = asdict(next(c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id == "B6"))
            b6_live = {**b6_base, "live_mode": True}
            b6_paper = {**b6_base, "live_mode": False}
            append_config_ledger_entry(
                flow_id="B6",
                symbol="BTCUSDc",
                old_cfg=b6_live,
                new_cfg=b6_paper,
                actor="demote",
                api_synced=True,
                data_dir_or_db=data_dir2,
                now_utc=datetime(2026, 12, 20, 15, 0, tzinfo=timezone.utc),
            )
            _write_json(
                data_dir2 / "daily_liquidity_map.json",
                {
                    "news_blackout_windows": [
                        {
                            "start_utc": "2026-12-20T13:25:00+00:00",
                            "end_utc": "2026-12-20T13:45:00+00:00",
                            "currencies": ["USD"],
                            "title": "US CPI",
                        }
                    ]
                },
            )
            manifest_news = {
                "run_id": "run_pit_mode_news",
                "generated_at_utc": "2026-12-20T18:00:00+00:00",
                "start_utc": "2026-12-20T00:00:00+00:00",
                "effective_config": {"flows": {"B6": b6_paper}},
                "trades": [
                    {
                        "symbol": "BTCUSDc",
                        "flow_id": "B6",
                        "side": "buy",
                        "entry_utc": "2026-12-20T13:30:00+00:00",
                        "exit_utc": "2026-12-20T14:00:00+00:00",
                        "entry": 95000.0,
                        "sl": 94500.0,
                        "tp": 95800.0,
                        "exit_px": 95800.0,
                        "outcome": "TP",
                        "r_mult": 1.6,
                        "tick_exact": True,
                    }
                ],
            }
            rep_news = pda.classify_parity_drift(manifest_news, [], root_dir=root2, flows={"B6"})
            self.assertEqual(rep_news["status"], "PASS")
            self.assertIn("news_blackout", rep_news["items"][0]["detail"])


class AgentBusWaveGammaTests(unittest.TestCase):
    def _seed_minimal_bus_root(self, root: Path) -> dict[str, dict]:
        seed = {
            "B7": {"flow_id": "B7", "symbol": "BTCUSDc", "enabled": True, "live_mode": False, "trigger_tf": "5min", "swing_left": 3},
            "X5": {"flow_id": "X5", "symbol": "XAUUSDc", "enabled": True, "live_mode": True, "trigger_tf": "15min", "swing_left": 4},
            "T1": {"flow_id": "T1", "symbol": "USTECc", "enabled": True, "live_mode": False, "trigger_tf": "5min", "swing_left": 2},
            "X6": {"flow_id": "X6", "symbol": "XAUUSDc", "enabled": True, "live_mode": False, "trigger_tf": "5min", "swing_left": 3},
        }
        _write_json(root / "configs" / "flows_seed.json", seed)
        return seed

    def test_zero_trade_clean_reaudit_releases_lock_when_audited_flows_explicit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            seed = self._seed_minimal_bus_root(root)
            now0 = datetime(2026, 12, 24, 4, 0, tzinfo=timezone.utc)
            _write_json(
                root / "scratch" / "parity_audits" / "latest_drift.json",
                {
                    "run_id": "run_alert_1",
                    "generated_at_utc": "2026-12-24T03:30:00+00:00",
                    "status": "ALERT",
                    "audited_flows": ["B7", "X5"],
                    "config_and_storage_audit": {"config_hash_match": True, "degraded": False},
                    "per_flow": {"B7": {"flow_id": "B7", "symbol": "BTCUSDc", "LOGIC_PARITY_ALERT": 1}},
                    "items": [],
                },
            )
            ab.build(root, now=now0, config_resolver=lambda: (seed, rj.SOURCE_EFFECTIVE_RUNTIME, []))
            self.assertEqual(len(ab.find_blocking_locks(root, flow="B7")), 1)

            _write_json(
                root / "scratch" / "parity_audits" / "latest_drift.json",
                {
                    "run_id": "run_clean_zero_trades",
                    "generated_at_utc": "2026-12-25T03:30:00+00:00",
                    "status": "PASS",
                    "audited_flows": ["B7", "X5"],
                    "config_and_storage_audit": {"config_hash_match": True, "degraded": False},
                    "per_flow": {},
                    "items": [],
                },
            )
            res = ab.build(root, now=now0 + timedelta(days=1), config_resolver=lambda: (seed, rj.SOURCE_EFFECTIVE_RUNTIME, []))
            self.assertEqual(res["digest"]["build"]["locks_released"], ["B7"])
            self.assertEqual(ab.find_blocking_locks(root, flow="B7"), [])

    def test_task_claim_expires_stale_open_tasks_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._seed_minimal_bus_root(root)
            t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
            created = ab.task_add(root, kind="autopsy", flows=["X5"], title="stale test", source="unit", ttl_days=7, now=t0)
            tid = created[0]["id"]
            with self.assertRaises(ab.BusError):
                ab.task_claim(root, task_id=tid, agent="quant", now=t0 + timedelta(days=8))
            self.assertEqual(ab.task_list(root, status="OPEN"), [])
            self.assertEqual(ab.task_list(root, status="EXPIRED")[0]["id"], tid)

            created2 = ab.task_add(root, kind="tournament", flows=["B7"], title="stale auto", source="unit", ttl_days=3, now=t0)
            self.assertIsNone(ab.task_claim(root, kind="tournament", agent="quant", now=t0 + timedelta(days=5)))
            self.assertEqual(ab.task_list(root, status="EXPIRED", flow="B7")[0]["id"], created2[0]["id"])

    def test_manifest_index_merges_symbols_and_boss_watch_scorecard_and_legacy_gates(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            seed = self._seed_minimal_bus_root(root)
            now = datetime(2026, 12, 24, 4, 0, tzinfo=timezone.utc)
            _write_json(
                root / "data" / "backtest_runs" / "run_20261224T020000Z_syms.json",
                {
                    "run_id": "run_20261224T020000Z_syms",
                    "generated_at_utc": "2026-12-24T02:00:00+00:00",
                    "start_utc": "2026-12-10T00:00:00+00:00",
                    "effective_config": {"config_hash": "hash_syms_all", "flows": {"T1": {"symbol": "USTECc"}}},
                    "config_snapshot": {
                        "symbols": {"XAUUSDc": {}},
                        "experimental_flows": {"T1": {"symbol": "USTECc"}, "X5": {"symbol": "XAUUSDc"}},
                    },
                    "trades": [],
                },
            )
            hit = ab.find_cached_manifest(root, config_sha256="hash_syms_all", symbols=["XAUUSDc", "USTECc"], now=now)
            self.assertIsNotNone(hit)

            (root / "data" / "boss_reviews.jsonl").write_text(
                json.dumps(
                    {
                        "reviewed_at": "2026-12-23T10:00:00+00:00",
                        "status": "ok",
                        "signal_id": "WATCH:XAUUSDc:1766484000000",
                        "flow_id": "WATCH(X5)",
                        "review": {"decision": "ENTER_NOW", "total_score": 82},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            (root / "data" / "tuning" / "live_journal.jsonl").parent.mkdir(parents=True, exist_ok=True)
            (root / "data" / "tuning" / "live_journal.jsonl").write_text(
                json.dumps(
                    {
                        "logged_at": "2026-12-23T12:00:00+00:00",
                        "event": "blocked",
                        "symbol": "XAUUSDc",
                        "flow": "L8",
                        "gate": "market_context",
                        "side": "buy",
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            built = ab.build(root, now=now, config_resolver=lambda: (seed, rj.SOURCE_EFFECTIVE_RUNTIME, []))
            self.assertEqual(built["cards"]["X5"]["boss"]["reviews"], 1)
            self.assertEqual(built["cards"]["X5"]["boss"]["enter"], 1)
            self.assertEqual(built["cards"]["X6"]["ops"]["blocked_14d" if "blocked_14d" in built["cards"]["X6"]["ops"] else "gate_stats_14d"][0]["gate"], "market_context")


class McpAndSafePatchWaveGammaTests(unittest.TestCase):
    def test_mcp_rejects_nan_inf_and_invalid_jsonrpc_envelope(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "scripts").mkdir(parents=True, exist_ok=True)
            (root / "scripts" / "backtest_live_parity.py").write_text("x = 1\n", encoding="utf-8")
            dummy_mp = _write_json(root / "m.json", {"trades": []})
            for bad_num in (float("nan"), float("inf"), float("-inf")):
                with self.assertRaises(ValueError):
                    mcp.execute_mcp_tool("radartrading_run_backtest", {"days": bad_num}, root_dir=root)
                with self.assertRaises(ValueError):
                    mcp.execute_mcp_tool(
                        "radartrading_evaluate_graduation_gates",
                        {"manifest_path": str(dummy_mp), "min_pf": bad_num},
                        root_dir=root,
                    )

            bad_ver = mcp.handle_jsonrpc_message({"jsonrpc": "1.0", "id": 1, "method": "ping"}, root_dir=root)
            assert bad_ver is not None
            self.assertEqual(bad_ver["error"]["code"], -32600)

            for bad_id in (True, {"nested": 1}, [1], float("nan")):
                resp = mcp.handle_jsonrpc_message({"jsonrpc": "2.0", "id": bad_id, "method": "ping"}, root_dir=root)
                assert resp is not None
                self.assertEqual(resp["error"]["code"], -32600)

            apply_def = next(t for t in mcp.TOOL_DEFINITIONS if t["name"] == "radartrading_apply_verified_update")
            self.assertIn("5", apply_def["description"])
            self.assertIn("no_new_tail_sl_creep", apply_def["description"])

    def test_atomic_file_lock_does_not_unlink_foreign_owner_lock(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            lock_p = Path(tmp) / "shared.lock"
            lk = _AtomicFileLock(lock_p, timeout_sec=1.0)
            lk.__enter__()
            lock_p.write_text(json.dumps({"pid": os.getpid(), "token": "foreign_owner_token"}), encoding="utf-8")
            lk.__exit__(None, None, None)
            self.assertTrue(lock_p.exists())
            self.assertIn("foreign_owner_token", lock_p.read_text(encoding="utf-8"))

    def test_safe_patch_blocks_open_pos_tp_mode_preset_and_window_start_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _insert_open_position_row(
                root / "data" / "xau_x2_paper_trading.sqlite3",
                position_id="open_tp_lock",
                symbol="XAUUSDc",
                side="buy",
                entry=2650.0,
                sl=2640.0,
                tp=2665.0,
                origin="auto_x2",
            )
            with self.assertRaises(RuntimeError):
                apply_verified_flow_update("X2", {"tp_mode": "legacy_rr"}, require_ab_pass=False, root_dir=root)

            _insert_open_position_row(
                root / "data" / "xau_x1_paper_trading.sqlite3",
                position_id="open_preset_lock",
                symbol="XAUUSDc",
                side="buy",
                entry=2650.0,
                sl=2640.0,
                tp=2665.0,
                origin="auto_x1",
            )
            with self.assertRaises(RuntimeError):
                apply_verified_flow_update("X1", {"timeframe_preset": "15m_1h_4h"}, require_ab_pass=False, root_dir=root)

        with tempfile.TemporaryDirectory() as tmp2:
            root2 = Path(tmp2)
            base_dt = datetime(2026, 11, 2, 10, 0, tzinfo=timezone.utc)
            t_win_1 = {
                "symbol": "XAUUSDc",
                "flow_id": "X2",
                "side": "buy",
                "entry_utc": base_dt.isoformat(),
                "exit_utc": (base_dt + timedelta(hours=1)).isoformat(),
                "entry": 2650.0,
                "sl": 2640.0,
                "tp": 2665.0,
                "exit_px": 2665.0,
                "risk": 10.0,
                "volume": 0.1,
                "outcome": "TP",
                "r_mult": 1.5,
                "tick_exact": True,
            }
            t_loss = {
                **t_win_1,
                "side": "sell",
                "entry_utc": (base_dt + timedelta(days=2)).isoformat(),
                "exit_utc": (base_dt + timedelta(days=2, hours=1)).isoformat(),
                "sl": 2660.0,
                "tp": 2635.0,
                "exit_px": 2660.0,
                "outcome": "SL",
                "r_mult": -1.0,
            }
            t_win_2 = {
                **t_win_1,
                "entry_utc": (base_dt + timedelta(days=8)).isoformat(),
                "exit_utc": (base_dt + timedelta(days=8, hours=1)).isoformat(),
            }
            base_p = _write_json(
                root2 / "base.json",
                {"start_utc": "2026-11-01T00:00:00+00:00", "trades": [t_win_1, t_loss, t_win_2]},
            )
            cand_mismatch_p = _write_json(
                root2 / "cand_bad_window.json",
                {"start_utc": "2026-10-15T00:00:00+00:00", "trades": [t_win_1, t_win_2]},
            )
            cmp_res = compare_manifests_programmatic(base_p, cand_mismatch_p, flows={"X2"})
            self.assertFalse(cmp_res["start_utc_match"])
            self.assertFalse(cmp_res["all_gates_passed"])
            with self.assertRaises(ValueError) as ctx:
                apply_verified_flow_update(
                    "X2",
                    {"displacement_mult": 0.65},
                    baseline_manifest=base_p,
                    candidate_manifest=cand_mismatch_p,
                    root_dir=root2,
                )
            self.assertIn("start_utc_match=FAIL", str(ctx.exception))

    def test_xray_uses_manifest_config_snapshot_timeframes_and_boss_horizon_strict_lt(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = ParquetOHLCVStore(str(root / "data" / "ohlcv"))
            t0 = pd.Timestamp("2026-12-01T00:00:00+00:00")
            rows_15m = [
                {
                    "datetime": t0 + pd.Timedelta(minutes=15 * i),
                    "open": 2650.0 + 0.2 * i,
                    "high": 2652.0 + 0.2 * i,
                    "low": 2648.0 + 0.2 * i,
                    "close": 2650.5 + 0.2 * i,
                    "volume": 100.0,
                }
                for i in range(80)
            ]
            store.save_frame("15min", "XAUUSDc", pd.DataFrame(rows_15m))
            en_ts = t0 + pd.Timedelta(hours=10)
            mp = _write_json(
                root / "xray_snap.json",
                {
                    "run_id": "run_snap_tf",
                    "start_utc": t0.isoformat(),
                    "config_snapshot": {
                        "experimental_flows": {
                            "X2": {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h", "htf_bias_tf": None, "swing_left": 3}
                        }
                    },
                    "trades": [
                        {
                            "symbol": "XAUUSDc",
                            "flow_id": "X2",
                            "side": "buy",
                            "entry_utc": en_ts.isoformat(),
                            "exit_utc": (en_ts + pd.Timedelta(minutes=30)).isoformat(),
                            "entry": 2655.0,
                            "sl": 2645.0,
                            "tp": 2670.0,
                            "risk": 10.0,
                            "outcome": "SL",
                            "r_mult": -1.0,
                        }
                    ],
                },
            )
            xray = inspect_trade_xray(mp, flow_id="X2", root_dir=root)
            self.assertEqual(xray["trades"][0]["timeframes"]["trigger_tf"], "15min")
            self.assertNotIn("htf_bias_tf", xray["trades"][0]["candles"])

            end_boundary_bar = pd.DataFrame(
                [
                    {"datetime": t0, "open": 2650.0, "high": 2651.0, "low": 2649.0, "close": 2650.0, "volume": 10.0},
                    {"datetime": t0 + pd.Timedelta(hours=1), "open": 2650.0, "high": 2700.0, "low": 2649.0, "close": 2695.0, "volume": 10.0},
                ]
            )
            store.save_frame("15min", "EURUSDc", end_boundary_bar)
            sim = _simulate_setup_forward_ohlc(
                store,
                symbol="EURUSDc",
                as_of_ts=t0,
                setup={"side": "buy", "entry": 2650.0, "stop_loss": 2640.0, "take_profit": 2680.0},
                horizon_hours=1.0,
            )
            self.assertEqual(sim["outcome"], "HORIZON_CLOSE")

            for tf_extra, step_m, cnt_b in (("4h", 240, 40), ("1h", 60, 60), ("5min", 5, 160)):
                store.save_frame(
                    tf_extra,
                    "XAUUSDc",
                    pd.DataFrame(
                        [
                            {
                                "datetime": (t0 - pd.Timedelta(days=5)) + pd.Timedelta(minutes=step_m * i),
                                "open": 2650.0,
                                "high": 2652.0,
                                "low": 2648.0,
                                "close": 2650.5,
                                "volume": 100.0,
                            }
                            for i in range(cnt_b)
                        ]
                    ),
                )
            (root / "prompts").mkdir(parents=True, exist_ok=True)
            (root / "prompts" / "AI_Signal_Review.md").write_text("# Prompt", encoding="utf-8")
            (root / "data" / "boss_reviews.jsonl").write_text(
                json.dumps(
                    {
                        "reviewed_at": (t0 + pd.Timedelta(hours=10)).isoformat(),
                        "status": "ok",
                        "signal_id": "WATCH:XAUUSDc:1765000000000",
                        "flow_id": "WATCH(X2)",
                        "symbol": "XAUUSDc",
                        "review": {"decision": "WAIT_SETUP", "total_score": 66},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            rep_watch = run_boss_replay_harness(root_dir=root, source="boss_reviews", days=3650, limit=1)
            self.assertNotIn("error", rep_watch["items"][0])
            self.assertIsNone(rep_watch["items"][0]["parent_r"])


class TournamentAndScriptsWaveGammaTests(unittest.TestCase):
    def test_tournament_skips_comma_and_bracket_rejected_points_and_rejects_duplicate_point_id(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            seed_cfg = {"X5": {"flow_id": "X5", "symbol": "XAUUSDc", "swing_left": 4, "displacement_mult": 0.55}}
            _write_json(root / "configs" / "flows_seed.json", seed_cfg)
            h_x5 = rj.strategy_hash(seed_cfg["X5"])
            (root / "data" / "research").mkdir(parents=True, exist_ok=True)
            (root / "data" / "research" / "research_journal.jsonl").write_text(
                json.dumps(
                    {
                        "id": "rj_multi_list",
                        "logged_at_utc": datetime.now(timezone.utc).isoformat(),
                        "kind": "plateau",
                        "flows": ["X5"],
                        "verdict": "REJECTED",
                        "params_tested": "X5 swing_left=2,3,5; displacement_mult=[0.40, 0.45]",
                        "config_hash": {"X5": h_x5},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            pts = [
                {"point_id": "p2", "command": None, "overrides": {"X5": {"swing_left": 2}}},
                {"point_id": "p3", "command": None, "overrides": {"X5": {"swing_left": 3}}},
                {"point_id": "p5", "command": None, "overrides": {"X5": {"swing_left": 5}}},
                {"point_id": "p6", "command": None, "overrides": {"X5": {"swing_left": 6}}},
                {"point_id": "d45", "command": None, "overrides": {"X5": {"displacement_mult": 0.45}}},
            ]
            with patch.object(rj, "load_current_configs", return_value=(seed_cfg, "flows_seed", [])):
                kept, skipped = qth.filter_rejected_grid_points(pts, root)
            self.assertEqual([p["point_id"] for p in kept], ["p6"])
            self.assertEqual([s["point_id"] for s in skipped], ["p2", "p3", "p5", "d45"])

            from tools.radartrading_ops.roster_ssot import get_flow_catalog_descriptors

            with self.assertRaises(ValueError):
                qth._normalize_grid_points(
                    {
                        "flow_id": "X5",
                        "param_name": "swing_left",
                        "points": [
                            {"point_id": "dup_pt", "param_value": 3},
                            {"point_id": "dup_pt", "param_value": 4},
                        ],
                    },
                    get_flow_catalog_descriptors(root),
                )

    def test_monthly_audit_covers_34_flows_dol_tp_boss_db_and_fixes_antitrap_counterfactual(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
            live_db = root / "data" / "paper_trading.sqlite3"
            boss_db = root / "data" / "boss_paper.db"

            _insert_closed_trade_row(
                live_db,
                position_id="p_x11",
                symbol="XAUUSDc",
                side="buy",
                opened_at_msc=now_ms - 7_200_000,
                closed_at_msc=now_ms - 3_600_000,
                entry=3650.0,
                sl=3640.0,
                tp=3668.0,
                exit_px=3668.0,
                pnl=180.0,
                origin="auto_x11",
            )
            _insert_closed_trade_row(
                live_db,
                position_id="p_b12_exp",
                symbol="BTCUSDc",
                side="sell",
                opened_at_msc=now_ms - 7_200_000,
                closed_at_msc=now_ms - 3_600_000,
                entry=95000.0,
                sl=95500.0,
                tp=94200.0,
                exit_px=94200.0,
                pnl=160.0,
                origin="exp_b12",
            )
            _insert_closed_trade_row(
                live_db,
                position_id="p_leg_l8",
                symbol="XAUUSDc",
                side="buy",
                opened_at_msc=now_ms - 7_200_000,
                closed_at_msc=now_ms - 3_600_000,
                entry=3650.0,
                sl=3640.0,
                tp=3665.0,
                exit_px=3665.0,
                pnl=120.0,
                origin="legacy",
            )
            _insert_closed_trade_row(
                boss_db,
                position_id="p_boss_paper_1",
                symbol="XAUUSDc",
                side="buy",
                opened_at_msc=now_ms - 7_200_000,
                closed_at_msc=now_ms - 3_600_000,
                entry=3650.0,
                sl=3640.0,
                tp=3668.0,
                exit_px=3668.0,
                pnl=150.0,
                origin="flow_BOSS",
            )

            ohlcv_live = ParquetOHLCVStore(str(root / "data" / "ohlcv"))
            t_base = pd.Timestamp.now(tz="UTC").floor("15min") - pd.Timedelta(hours=10)
            bars_15m = []
            for idx in range(36):
                ts = t_base + pd.Timedelta(minutes=15 * idx)
                hi_v = 3651.0 if idx == 0 else (3645.0 if idx == 1 else 3638.0)
                lo_v = 3648.0 if idx == 0 else (3638.0 if idx == 1 else 3630.0)
                cl_v = 3650.0 if idx == 0 else (3639.0 if idx == 1 else 3632.0)
                bars_15m.append({"datetime": ts, "open": 3650.0, "high": hi_v, "low": lo_v, "close": cl_v, "volume": 100.0})
            ohlcv_live.save_frame("15min", "XAUUSDC", pd.DataFrame(bars_15m))

            bars_5m = [
                {
                    "datetime": t_base + pd.Timedelta(minutes=5 * idx),
                    "open": 3650.0,
                    "high": 3675.0,
                    "low": 3649.0,
                    "close": 3672.0,
                    "volume": 100.0,
                }
                for idx in range(36)
            ]
            ohlcv_live.save_frame("5min", "XAUUSDC", pd.DataFrame(bars_5m))

            journal_lines = [
                {
                    "logged_at": datetime.now(timezone.utc).isoformat(),
                    "event": "filled",
                    "position_id": "p_leg_l8",
                    "flow": "L8",
                    "symbol": "XAUUSDc",
                },
                {
                    "logged_at": datetime.now(timezone.utc).isoformat(),
                    "event": "blocked",
                    "symbol": "XAUUSDc",
                    "flow": "X1",
                    "gate": "antitrap_shield",
                    "trap_code": "TRAP_TEST",
                    "side": "buy",
                    "bar_time": t_base.isoformat(),
                    "entry": 2605.0,
                    "sl_dist": 10.0,
                },
                {
                    "logged_at": datetime.now(timezone.utc).isoformat(),
                    "event": "blocked",
                    "symbol": "XAUUSDc",
                    "flow": "X1",
                    "gate": "antitrap_shield",
                    "trap_code": "REAL_CODE_OFF_MARKET",
                    "side": "buy",
                    "bar_time": t_base.isoformat(),
                    "entry": 2605.0,
                    "sl_dist": 10.0,
                },
                {
                    "logged_at": datetime.now(timezone.utc).isoformat(),
                    "event": "blocked",
                    "symbol": "XAUUSDc",
                    "flow": "X5",
                    "gate": "antitrap_shield",
                    "trap_code": "LIQ_SWEEP_TRAP",
                    "side": "buy",
                    "bar_time": t_base.isoformat(),
                    "entry": 3650.0,
                    "stop": 3640.0,
                },
            ]
            j_path = root / "data" / "tuning" / "live_journal.jsonl"
            j_path.parent.mkdir(parents=True, exist_ok=True)
            j_path.write_text("".join(json.dumps(x) + "\n" for x in journal_lines), encoding="utf-8")

            md_txt, summary = msa.generate_audit_report(days=30, root_dir=root)
            self.assertEqual(len(summary["flow_promotion_scorecard"]), 34)
            self.assertIn("X11", summary["covered_flows"])
            self.assertIn("B12", summary["covered_flows"])
            self.assertIn("X11", summary["tp_mode_breakdown"]["tiered_clear_path_dol_flows"])
            self.assertEqual(summary["boss_flow"]["paper_stats"]["n"], 1)
            self.assertIn("DOL-TP", md_txt)
            self.assertIn("XAU X6", md_txt)

            xau_shield = summary["antitrap_shield_by_symbol"]["XAUUSDc"]
            self.assertEqual(xau_shield["blocked"], 1)
            self.assertEqual(xau_shield["saved_sl"], 1)
            self.assertEqual(xau_shield["missed_win"], 0)
            self.assertGreater(xau_shield["net_r"], 0.0)
            self.assertGreaterEqual(summary["synthetic_blocked_filtered"], 2)

    def test_purge_old_data_protects_research_journal_artifacts_and_fails_closed_on_corrupt_journal(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rep_dir = root / "reports"
            rep_dir.mkdir(parents=True, exist_ok=True)
            keep_rep = rep_dir / "daily_report_2025-01-01.md"
            drop_rep = rep_dir / "daily_report_2025-01-02.md"
            keep_rep.write_text("referenced evidence", encoding="utf-8")
            drop_rep.write_text("unreferenced old report", encoding="utf-8")

            mmap_dir = root / "scratch" / "vector_mmap"
            keep_mmap = mmap_dir / "bundle_ref"
            drop_mmap = mmap_dir / "bundle_old"
            keep_mmap.mkdir(parents=True, exist_ok=True)
            drop_mmap.mkdir(parents=True, exist_ok=True)
            (keep_mmap / "arr.bin").write_bytes(b"1234")
            (drop_mmap / "arr.bin").write_bytes(b"5678")
            old_ts = time.time() - 72 * 3600
            os.utime(keep_mmap, (old_ts, old_ts))
            os.utime(drop_mmap, (old_ts, old_ts))

            journal_file = root / "data" / "research" / "research_journal.jsonl"
            journal_file.parent.mkdir(parents=True, exist_ok=True)
            journal_file.write_text(
                json.dumps(
                    {
                        "id": "rj_keep_1",
                        "logged_at_utc": "2026-12-20T00:00:00+00:00",
                        "flows": ["X2"],
                        "artifacts": ["reports/daily_report_2025-01-01.md", "scratch/vector_mmap/bundle_ref/arr.bin"],
                    }
                )
                + "\n",
                encoding="utf-8",
            )

            removed_rep, _ = pod.purge_old_reports(str(rep_dir), days=30, root_dir=root)
            self.assertEqual(removed_rep, 1)
            self.assertTrue(keep_rep.exists())
            self.assertFalse(drop_rep.exists())

            removed_mmap, _ = pod.purge_stale_vector_mmap(str(mmap_dir), max_age_hours=24.0, root_dir=root)
            self.assertEqual(removed_mmap, 1)
            self.assertTrue(keep_mmap.exists())
            self.assertFalse(drop_mmap.exists())

            journal_file.write_text("{corrupt_line\n", encoding="utf-8")
            with self.assertRaises(RuntimeError):
                pod.load_protected_journal_artifacts(root)

    def test_tuning_unbroken_ob_parity_update_tf_hierarchy_research_journal_root_and_hooks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaises(ValueError):
                usp.update_specialized_flow_params(
                    flow_id="X2",
                    trigger_tf="1h",
                    setup_tf="15min",
                    macro_tf="4h",
                    db_path=root / "ssot.sqlite3",
                    api_url="http://127.0.0.1:9",
                )
            with self.assertRaises(ValueError):
                usp.update_params(
                    symbol="XAUUSDc",
                    trigger_tf="4h",
                    setup_tf="1h",
                    macro_tf="4h",
                    db_path=root / "ssot_core.sqlite3",
                    api_url="http://127.0.0.1:9",
                    log_cooldown=False,
                )

            seed_p = root / "configs" / "flows_seed.json"
            _write_json(seed_p, {"X2": {"flow_id": "X2", "symbol": "XAUUSDc", "swing_left": 2}})
            art_p = root / "scratch" / "exp_art.json"
            _write_json(art_p, {"ok": True})
            rc = rj.main(
                [
                    "--flows-seed",
                    str(seed_p),
                    "--journal",
                    str(root / "data" / "research" / "research_journal.jsonl"),
                    "--md",
                    str(root / "reports" / "research_journal.md"),
                    "add",
                    "--kind",
                    "rnd",
                    "--flows",
                    "X2",
                    "--title",
                    "Isolated artifact validation",
                    "--hypothesis",
                    "Relative artifact resolves under workspace root",
                    "--verdict",
                    "REJECTED",
                    "--artifacts",
                    "scratch/exp_art.json",
                    "--summary",
                    "Verified",
                    "--no-config-snapshot",
                ]
            )
            self.assertEqual(rc, 0)

            tr_p = root / "transcript.jsonl"
            tr_p.write_text(
                "\n".join(
                    [
                        json.dumps({"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "Run R&D"}),
                        json.dumps(
                            {
                                "type": "PLANNER_RESPONSE",
                                "status": "DONE",
                                "tool_calls": [
                                    {"name": "mcp_radartrading-ops-mcp_radartrading_run_backtest", "args": {"flows": "X2"}},
                                    {"name": "run_command", "args": {"CommandLine": 'rg "research_journal.py add" scripts/'}},
                                ],
                            }
                        ),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            hook_res = ah.evaluate_hook_payload(
                {
                    "hookEventName": "Stop",
                    "terminationReason": "NO_TOOL_CALL",
                    "continuationActive": False,
                    "transcriptPath": str(tr_p),
                }
            )
            self.assertEqual(hook_res["decision"], "continue")

            tr_lint_p = root / "transcript_lint_only.jsonl"
            tr_lint_p.write_text(
                "\n".join(
                    [
                        json.dumps({"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "Lint files"}),
                        json.dumps(
                            {
                                "type": "PLANNER_RESPONSE",
                                "status": "DONE",
                                "tool_calls": [
                                    {
                                        "name": "run_command",
                                        "args": {
                                            "CommandLine": ".venv\\Scripts\\python.exe scripts/shift_left_check.py --no-comments scripts/backtest_live_parity.py tools/quant_tournament_harness.py"
                                        },
                                    }
                                ],
                            }
                        ),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            lint_hook_res = ah.evaluate_hook_payload(
                {
                    "hookEventName": "Stop",
                    "terminationReason": "NO_TOOL_CALL",
                    "continuationActive": False,
                    "transcriptPath": str(tr_lint_p),
                }
            )
            self.assertEqual(lint_hook_res, {"decision": "allow"})

            _insert_open_position_row(
                root / "data" / "paper_trading.sqlite3",
                position_id="manual_only_1",
                symbol="XAUUSDc",
                side="buy",
                entry=2650.0,
                sl=2640.0,
                tp=2665.0,
                origin="manual",
            )
            self.assertEqual(ah.count_open_positions_in_data_dir(root), 0)

            _insert_open_position_row(
                root / "data" / "boss_paper.db",
                position_id="boss_auto_1",
                symbol="XAUUSDc",
                side="buy",
                entry=2650.0,
                sl=2640.0,
                tp=2665.0,
                origin="flow_BOSS",
            )
            self.assertEqual(ah.count_open_positions_in_data_dir(root), 1)
            deny_boss = ah.evaluate_hook_payload(
                {
                    "hookEventName": "PreToolUse",
                    "cwd": str(root),
                    "toolCall": {
                        "name": "run_command",
                        "args": {"CommandLine": 'sqlite3 data/boss_paper.db "DELETE FROM open_positions"'},
                    },
                }
            )
            self.assertEqual(deny_boss["decision"], "deny")

        h1_times = pd.date_range("2026-12-01T00:00:00Z", periods=35, freq="1h", tz="UTC")
        h1_rows = []
        for idx, ts in enumerate(h1_times):
            if idx == 6:
                h1_rows.append({"datetime": ts, "open": 3616.0, "high": 3618.0, "low": 3608.0, "close": 3615.0, "volume": 100.0})
            elif idx == 10:
                h1_rows.append({"datetime": ts, "open": 3618.0, "high": 3625.0, "low": 3617.0, "close": 3624.0, "volume": 100.0})
            elif idx == 11:
                h1_rows.append({"datetime": ts, "open": 3624.0, "high": 3624.5, "low": 3598.0, "close": 3600.0, "volume": 100.0})
            elif idx == 15:
                h1_rows.append({"datetime": ts, "open": 3610.0, "high": 3632.0, "low": 3609.0, "close": 3630.0, "volume": 100.0})
            else:
                h1_rows.append({"datetime": ts, "open": 3615.0, "high": 3617.0, "low": 3613.0, "close": 3616.0, "volume": 100.0})
        df_h1_broken = pd.DataFrame(h1_rows)
        from app.smc_strategy import find_order_blocks, find_unbroken_order_blocks

        self.assertGreater(len(find_order_blocks(df_h1_broken, "sell", left=2)), 0)
        self.assertEqual(len(find_unbroken_order_blocks(df_h1_broken, "sell", left=2)), 0)
        self.assertTrue(hasattr(tbd, "find_unbroken_order_blocks"))


if __name__ == "__main__":
    unittest.main()

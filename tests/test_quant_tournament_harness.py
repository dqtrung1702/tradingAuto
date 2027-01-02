from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from typing import Any

import numpy as np
import pandas as pd

from app.ohlcv_store import ParquetOHLCVStore
from tools import quant_tournament_harness as qth
from tools.radartrading_ops import get_flows_roster_ssot
from tools.agent_hooks import scan_python_no_comments_or_docstrings

REPO_ROOT = Path(__file__).resolve().parents[1]
HARNESS_SCRIPT = REPO_ROOT / "tools" / "quant_tournament_harness.py"


def _make_trade(
    *,
    flow_id: str,
    symbol: str,
    side: str,
    entry_utc: str,
    exit_utc: str,
    entry: float,
    sl: float,
    tp: float,
    outcome: str,
    r_mult: float,
    tick_exact: bool = True,
    sl_pathology: str | None = None,
) -> dict[str, Any]:
    rec: dict[str, Any] = {
        "symbol": symbol,
        "flow_id": flow_id,
        "side": side,
        "entry_utc": entry_utc,
        "exit_utc": exit_utc,
        "entry": entry,
        "sl": sl,
        "final_sl": sl,
        "tp": tp,
        "final_tp": tp,
        "exit_px": tp if r_mult > 0 else sl,
        "risk": abs(entry - sl),
        "volume": 0.1,
        "outcome": outcome,
        "r_mult": r_mult,
        "tick_exact": tick_exact,
        "note": "poi_signal",
        "lifecycle_note": "",
    }
    if sl_pathology is not None:
        rec["sl_pathology"] = sl_pathology
    return rec


def _write_manifest(
    path: Path,
    trades: list[dict[str, Any]],
    *,
    start_utc: str = "2026-11-01T00:00:00+00:00",
    config_snapshot: dict[str, Any] | None = None,
    grid_point: dict[str, Any] | None = None,
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload: dict[str, Any] = {
        "schema_version": 1,
        "run_id": path.stem,
        "start_utc": start_utc,
        "trades": trades,
    }
    if config_snapshot is not None:
        payload["config_snapshot"] = config_snapshot
    if grid_point is not None:
        payload["grid_point"] = grid_point
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def _build_baseline_and_candidate_fixture(start_dt: datetime) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    base_trades: list[dict[str, Any]] = []
    for day_offset, is_win in (
        (1, True),
        (2, False),
        (3, False),
        (4, True),
        (10, True),
        (11, False),
        (12, False),
        (13, True),
    ):
        en = (start_dt + timedelta(days=day_offset)).isoformat()
        ex = (start_dt + timedelta(days=day_offset, hours=2)).isoformat()
        base_trades.append(
            _make_trade(
                flow_id="X2",
                symbol="XAUUSDc",
                side="buy" if day_offset % 2 == 0 else "sell",
                entry_utc=en,
                exit_utc=ex,
                entry=2650.0,
                sl=2640.0 if day_offset % 2 == 0 else 2660.0,
                tp=2665.0 if day_offset % 2 == 0 else 2635.0,
                outcome="TP" if is_win else "SL",
                r_mult=1.5 if is_win else -1.0,
            )
        )

    improved_trades = [t for idx, t in enumerate(base_trades) if idx not in (1, 5)]
    stronger_trades = [t for idx, t in enumerate(base_trades) if idx not in (1, 2, 5)]
    degraded_trades = [t for idx, t in enumerate(base_trades) if idx not in (0, 4)]
    return base_trades, improved_trades, stronger_trades if False else degraded_trades


class QuantTournamentHarnessTests(unittest.TestCase):
    def test_all_24_flows_map_cleanly_to_8_canonical_poi_families(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            roster = get_flows_roster_ssot(root_dir=Path(tmp))
            self.assertEqual(len(roster["flows"]), 34)
            seen_families: set[str] = set()
            for fid, entry in roster["flows"].items():
                fam = qth.map_poi_kind_to_family(entry["poi_kind"])
                self.assertIn(fam, qth.CANONICAL_POI_FAMILIES, msg=f"Flow {fid} mapped to unexpected family {fam}")
                seen_families.add(fam)
            self.assertEqual(seen_families, set(qth.CANONICAL_POI_FAMILIES))

    def test_scout_prioritizes_bleeding_and_high_pathology_flows_and_groups_by_poi_family(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            start_dt = datetime(2026, 11, 1, 9, 0, tzinfo=timezone.utc)

            ticks_dir = root / "data" / "parquet_ticks" / "XAUUSDc"
            ticks_dir.mkdir(parents=True, exist_ok=True)
            ohlcv_store = ParquetOHLCVStore(str(root / "data" / "parquet_ohlcv"))
            bars_5m = [
                {
                    "datetime": pd.Timestamp("2026-11-01T00:00:00+00:00") + pd.Timedelta(minutes=5 * i),
                    "open": 2650.0,
                    "high": 2652.0,
                    "low": 2648.0,
                    "close": 2650.5,
                    "volume": 50.0,
                }
                for i in range(120)
            ]
            ohlcv_store.save_frame("5min", "XAUUSDc", pd.DataFrame(bars_5m))

            en_x2 = pd.Timestamp("2026-11-01T03:00:00+00:00")
            ex_x2 = pd.Timestamp("2026-11-01T03:20:00+00:00")
            en_ms = int(en_x2.timestamp() * 1000)
            ex_ms = int(ex_x2.timestamp() * 1000)
            pd.DataFrame(
                [
                    {"time_msc": en_ms + 1000, "bid": 2651.0, "ask": 2651.2},
                    {"time_msc": ex_ms - 1000, "bid": 2640.0, "ask": 2640.2},
                    {"time_msc": ex_ms + 60_000, "bid": 2639.0, "ask": 2639.2},
                    {"time_msc": ex_ms + 300_000, "bid": 2665.0, "ask": 2665.2},
                ]
            ).to_parquet(ticks_dir / "20261101.parquet", index=False)

            trades: list[dict[str, Any]] = [
                _make_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=en_x2.isoformat(),
                    exit_utc=ex_x2.isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2664.0,
                    outcome="SL",
                    r_mult=-1.0,
                ),
            ]
            for i in range(4):
                trades.append(
                    _make_trade(
                        flow_id="X2",
                        symbol="XAUUSDc",
                        side="sell",
                        entry_utc=(start_dt + timedelta(days=i + 1)).isoformat(),
                        exit_utc=(start_dt + timedelta(days=i + 1, hours=1)).isoformat(),
                        entry=2650.0,
                        sl=2660.0,
                        tp=2636.0,
                        outcome="SL",
                        r_mult=-1.0,
                        sl_pathology="STOP_HUNT_INDUCEMENT",
                    )
                )

            for i in range(6):
                is_win = i < 2
                trades.append(
                    _make_trade(
                        flow_id="B4",
                        symbol="BTCUSDc",
                        side="buy",
                        entry_utc=(start_dt + timedelta(days=i + 1)).isoformat(),
                        exit_utc=(start_dt + timedelta(days=i + 1, hours=2)).isoformat(),
                        entry=92000.0,
                        sl=91400.0,
                        tp=93000.0,
                        outcome="TP" if is_win else "SL",
                        r_mult=1.5 if is_win else -1.0,
                        sl_pathology=None if is_win else "WRONG_BIAS_OR_CHASE",
                    )
                )

            for i in range(18):
                is_win = (i % 5) != 0
                trades.append(
                    _make_trade(
                        flow_id="E2",
                        symbol="EURUSDc",
                        side="buy",
                        entry_utc=(start_dt + timedelta(days=i)).isoformat(),
                        exit_utc=(start_dt + timedelta(days=i, hours=1)).isoformat(),
                        entry=1.0800,
                        sl=1.0785,
                        tp=1.0825,
                        outcome="TP" if is_win else "SL",
                        r_mult=1.5 if is_win else -1.0,
                    )
                )

            base_mp = _write_manifest(root / "scratch" / "run_scout_base.json", trades)
            res = qth.run_scout(
                base_mp,
                top_k=2,
                tournament_id="unit_tour_scout",
                root_dir=root,
            )

            out_file = root / "scratch" / "tournaments" / "unit_tour_scout" / "scout_briefs.json"
            self.assertTrue(out_file.exists())
            selected_ids = [it["flow_id"] for it in res["selected_flows"]]
            self.assertEqual(selected_ids, ["X2", "B4"])
            self.assertNotIn("E2", selected_ids)

            x2_diag = res["selected_flows"][0]
            self.assertEqual(x2_diag["poi_family"], "liq_breakout")
            self.assertEqual(x2_diag["sl_pathology"]["dominant_sl_pathology"], "STOP_HUNT_INDUCEMENT")
            self.assertGreaterEqual(x2_diag["sl_pathology"]["dominant_sl_share"], 0.80)

            b4_diag = res["selected_flows"][1]
            self.assertEqual(b4_diag["poi_family"], "v_rev")
            self.assertEqual(b4_diag["sl_pathology"]["dominant_sl_pathology"], "WRONG_BIAS_OR_CHASE")

            self.assertEqual(set(res["poi_family_groups"].keys()), {"liq_breakout", "v_rev"})
            assigned_flows = [f for g in res["subagent_briefs"] for f in g["flows"]]
            self.assertEqual(len(assigned_flows), len(set(assigned_flows)))

            with self.assertRaises(ValueError):
                qth.run_scout(base_mp, top_k=0, root_dir=root)

            cli_proc = subprocess.run(
                [
                    sys.executable,
                    str(HARNESS_SCRIPT),
                    "--root-dir",
                    str(root),
                    "scout",
                    "--manifest",
                    str(base_mp),
                    "--top",
                    "3",
                    "--tournament-id",
                    "cli_scout_tour",
                ],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                encoding="utf-8",
                timeout=30,
            )
            self.assertEqual(cli_proc.returncode, 0, msg=cli_proc.stderr or cli_proc.stdout)
            self.assertTrue((root / "scratch" / "tournaments" / "cli_scout_tour" / "scout_briefs.json").exists())

    def test_windows_memory_probe_and_worker_limit_calculations(self) -> None:
        mem = qth.query_system_memory_gb()
        self.assertGreater(float(mem["total_gb"]), 0.0)
        self.assertGreater(float(mem["available_gb"]), 0.0)
        self.assertLessEqual(float(mem["available_gb"]), float(mem["total_gb"]))
        if os.name == "nt":
            self.assertEqual(mem["source"], "win32_GlobalMemoryStatusEx")

        self.assertAlmostEqual(qth.estimate_worker_ram_gb(["XAUUSDc"]), 1.8)
        self.assertAlmostEqual(qth.estimate_worker_ram_gb("BTCUSDc"), 1.8)
        self.assertAlmostEqual(qth.estimate_worker_ram_gb(["EURUSDc", "USTECc", "USOILc"]), 0.8)
        self.assertAlmostEqual(qth.estimate_worker_ram_gb(["EURUSDc", "XAUUSDc"]), 1.8)

        self.assertEqual(qth.compute_memory_aware_worker_limit(2.8, 1.8, headroom_gb=2.5), 1)
        self.assertEqual(qth.compute_memory_aware_worker_limit(4.2, 1.8, headroom_gb=2.5), 1)
        self.assertEqual(qth.compute_memory_aware_worker_limit(6.2, 1.8, headroom_gb=2.5), 2)
        self.assertEqual(qth.compute_memory_aware_worker_limit(8.0, 1.8, headroom_gb=2.5), 3)
        self.assertEqual(qth.compute_memory_aware_worker_limit(24.0, 0.8, headroom_gb=2.5), 5)
        self.assertEqual(qth.compute_memory_aware_worker_limit(24.0, 0.8, headroom_gb=1.0, max_workers_cap=4), 4)
        self.assertEqual(qth.compute_memory_aware_worker_limit(4.1, 1.8, headroom_gb=0.5), 1)

    def test_run_grid_memory_aware_throttling_and_isolated_worker_execution(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            helper_script = root / "emit_dummy_manifest.py"
            helper_script.write_text(
                "import json, sys, time\n"
                "from pathlib import Path\n"
                "out_d = Path(sys.argv[1])\n"
                "val = float(sys.argv[2])\n"
                "st_utc = sys.argv[3]\n"
                "time.sleep(0.18)\n"
                "out_d.mkdir(parents=True, exist_ok=True)\n"
                "(out_d / 'run_sim.json').write_text(json.dumps({'schema_version': 1, 'run_id': f'run_{val}', 'start_utc': st_utc, 'trades': []}), encoding='utf-8')\n",
                encoding="utf-8",
            )

            tight_spec_path = root / "tight_ram_spec.json"
            tight_spec_path.write_text(
                json.dumps(
                    {
                        "tournament_id": "tight_ram_test",
                        "grid_dir": "scratch/grid_tight",
                        "flow_id": "X2",
                        "symbols": ["XAUUSDc"],
                        "param_name": "displacement_mult",
                        "start_utc": "2026-11-01T00:00:00+00:00",
                        "points": [
                            {
                                "point_id": f"p_{v}",
                                "param_value": v,
                                "command": [sys.executable, str(helper_script), "{out_dir}", "{param_value}", "{start_utc}"],
                            }
                            for v in (0.45, 0.55, 0.65)
                        ],
                    }
                ),
                encoding="utf-8",
            )

            tight_summary = qth.run_grid(
                tight_spec_path,
                root_dir=root,
                poll_interval_sec=0.03,
                ram_probe_fn=lambda: 3.6,
            )
            self.assertTrue(tight_summary["all_succeeded"])
            self.assertEqual(tight_summary["total_points"], 3)
            self.assertEqual(tight_summary["memory_semaphore"]["initial_safe_worker_limit"], 1)
            self.assertEqual(tight_summary["memory_semaphore"]["peak_concurrent_workers"], 1)
            self.assertGreater(tight_summary["memory_semaphore"]["throttle_wait_ticks"], 0)

            wide_spec_path = root / "wide_ram_spec.json"
            wide_spec_path.write_text(
                json.dumps(
                    {
                        "tournament_id": "wide_ram_test",
                        "grid_dir": "scratch/grid_wide",
                        "flow_id": "E2",
                        "symbols": ["EURUSDc"],
                        "param_name": "displacement_mult",
                        "start_utc": "2026-11-01T00:00:00+00:00",
                        "max_workers": 3,
                        "points": [
                            {
                                "point_id": f"p_{v}",
                                "param_value": v,
                                "command": [sys.executable, str(helper_script), "{out_dir}", "{param_value}", "{start_utc}"],
                            }
                            for v in (0.40, 0.50, 0.60, 0.70)
                        ],
                    }
                ),
                encoding="utf-8",
            )
            wide_summary = qth.run_grid(
                wide_spec_path,
                root_dir=root,
                poll_interval_sec=0.02,
                ram_probe_fn=lambda: 12.0,
            )
            self.assertTrue(wide_summary["all_succeeded"])
            self.assertEqual(wide_summary["memory_semaphore"]["initial_safe_worker_limit"], 3)
            self.assertGreaterEqual(wide_summary["memory_semaphore"]["peak_concurrent_workers"], 2)
            self.assertLessEqual(wide_summary["memory_semaphore"]["peak_concurrent_workers"], 3)

            ohlcv_store = ParquetOHLCVStore(str(root / "data" / "parquet_ohlcv"))
            base_ts = pd.Timestamp("2026-11-10T00:00:00+00:00")
            bars = [
                {
                    "datetime": base_ts + pd.Timedelta(minutes=15 * i),
                    "open": 1.0800 + 0.0002 * np.sin(i / 4.0),
                    "high": 1.0808 + 0.0002 * np.sin(i / 4.0),
                    "low": 1.0792 + 0.0002 * np.sin(i / 4.0),
                    "close": 1.0801 + 0.0002 * np.sin((i + 1) / 4.0),
                    "volume": 100.0,
                }
                for i in range(180)
            ]
            ohlcv_store.save_frame("15min", "EURUSDc", pd.DataFrame(bars))

            iso_spec_path = root / "isolated_bt_spec.json"
            iso_spec_path.write_text(
                json.dumps(
                    {
                        "tournament_id": "iso_bt_worker",
                        "grid_dir": "scratch/grid_iso_bt",
                        "flow_id": "E2",
                        "param_name": "displacement_mult",
                        "start_utc": "2026-11-11T00:00:00+00:00",
                        "points": [0.50, 0.60],
                    }
                ),
                encoding="utf-8",
            )
            iso_summary = qth.run_grid(iso_spec_path, root_dir=root, max_workers=2)
            self.assertTrue(iso_summary["all_succeeded"])
            self.assertFalse((root / "data" / "paper_trading.sqlite3").exists())
            self.assertFalse((root / "configs" / "flows_seed.json").exists())
            for pt in iso_summary["points"]:
                mp_file = Path(pt["manifest_path"])
                self.assertTrue(mp_file.exists())
                m_obj = json.loads(mp_file.read_text(encoding="utf-8"))
                self.assertEqual(m_obj["start_utc"], "2026-11-11T00:00:00+00:00")
                self.assertAlmostEqual(
                    float(m_obj["config_snapshot"]["experimental_flows"]["E2"]["displacement_mult"]),
                    float(pt["param_value"]),
                )

    def test_referee_5_gates_approves_3_point_plateau_and_rejects_spike_overfit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            start_dt = datetime(2026, 11, 1, 8, 0, tzinfo=timezone.utc)
            start_iso = "2026-11-01T00:00:00+00:00"
            base_trades, improved_trades, degraded_trades = _build_baseline_and_candidate_fixture(start_dt)
            stronger_trades = [t for idx, t in enumerate(base_trades) if idx not in (1, 2, 5)]

            baseline_mp = _write_manifest(root / "baseline.json", base_trades, start_utc=start_iso)

            plateau_dir = root / "grid_plateau"
            plateau_specs = [
                (0.70, improved_trades),
                (0.40, degraded_trades),
                (0.60, stronger_trades),
                (0.80, degraded_trades),
                (0.50, improved_trades),
            ]
            for idx, (val, tr_list) in enumerate(plateau_specs):
                _write_manifest(
                    plateau_dir / f"cand_{idx}.json",
                    tr_list,
                    start_utc=start_iso,
                    config_snapshot={"experimental_flows": {"X2": {"displacement_mult": val, "primary_rr": 1.35}}},
                )

            plat_report = qth.run_referee(baseline_mp, plateau_dir, flows="X2", root_dir=root)
            self.assertEqual(plat_report["total_candidates"], 5)
            self.assertEqual(plat_report["approved_count"], 3)
            self.assertEqual(plat_report["rejected_spike_count"], 0)
            self.assertIsNotNone(plat_report["recommended_winner"])
            self.assertAlmostEqual(plat_report["recommended_winner"]["param_value"], 0.60)
            self.assertEqual(plat_report["recommended_winner"]["contiguous_span_len"], 3)
            self.assertEqual(plat_report["recommended_winner"]["plateau_range"], [0.50, 0.70])
            self.assertTrue(Path(plat_report["out_json_path"]).exists())
            self.assertTrue(Path(plat_report["out_md_path"]).exists())

            series_plat = plat_report["parameter_grids"]["displacement_mult"]
            self.assertEqual([pt["param_value"] for pt in series_plat], [0.40, 0.50, 0.60, 0.70, 0.80])
            self.assertEqual(
                [pt["plateau_status"] for pt in series_plat],
                ["REJECTED_BASE_GATES", "PLATEAU_PASS", "PLATEAU_PASS", "PLATEAU_PASS", "REJECTED_BASE_GATES"],
            )

            spike_dir = root / "grid_spike"
            for val, tr_list in (
                (0.40, degraded_trades),
                (0.50, degraded_trades),
                (0.60, stronger_trades),
                (0.70, degraded_trades),
                (0.80, degraded_trades),
            ):
                _write_manifest(
                    spike_dir / f"pt_{val}" / "run_spike.json",
                    tr_list,
                    start_utc=start_iso,
                    grid_point={"point_id": f"pt_{val}", "param_name": "displacement_mult", "param_value": val},
                )

            spike_report = qth.run_referee(baseline_mp, spike_dir, flows=["X2"], root_dir=root)
            self.assertEqual(spike_report["approved_count"], 0)
            self.assertEqual(spike_report["rejected_spike_count"], 1)
            self.assertIsNone(spike_report["recommended_winner"])
            by_val_spike = {pt["param_value"]: pt for pt in spike_report["parameter_grids"]["displacement_mult"]}
            self.assertTrue(by_val_spike[0.60]["all_4_standard_gates_passed"])
            self.assertFalse(by_val_spike[0.60]["plateau_gate_passed"])
            self.assertEqual(by_val_spike[0.60]["plateau_status"], "REJECTED_SPIKE")
            self.assertEqual(by_val_spike[0.60]["verdict"], "REJECTED_SPIKE")
            self.assertFalse(by_val_spike[0.60]["all_5_gates_passed"])

            narrow_dir = root / "grid_narrow"
            for val, tr_list in (
                (0.40, degraded_trades),
                (0.50, improved_trades),
                (0.60, stronger_trades),
                (0.70, degraded_trades),
                (0.80, degraded_trades),
            ):
                _write_manifest(
                    narrow_dir / f"pt_{val}.json",
                    tr_list,
                    start_utc=start_iso,
                    grid_point={"point_id": f"pt_{val}", "param_name": "displacement_mult", "param_value": val},
                )

            narrow_report = qth.run_referee(baseline_mp, narrow_dir, flows="X2", root_dir=root)
            self.assertEqual(narrow_report["approved_count"], 0)
            by_val_narrow = {pt["param_value"]: pt for pt in narrow_report["parameter_grids"]["displacement_mult"]}
            self.assertEqual(by_val_narrow[0.50]["plateau_status"], "REJECTED_NARROW_PLATEAU")
            self.assertEqual(by_val_narrow[0.60]["plateau_status"], "REJECTED_NARROW_PLATEAU")

            two_pt_dir = root / "grid_two_pts"
            for val in (0.50, 0.60):
                _write_manifest(
                    two_pt_dir / f"pt_{val}.json",
                    improved_trades,
                    start_utc=start_iso,
                    grid_point={"point_id": f"pt_{val}", "param_name": "displacement_mult", "param_value": val},
                )
            two_pt_report = qth.run_referee(baseline_mp, two_pt_dir, flows="X2", root_dir=root)
            self.assertEqual(two_pt_report["approved_count"], 0)
            for pt in two_pt_report["parameter_grids"]["displacement_mult"]:
                self.assertEqual(pt["plateau_status"], "INSUFFICIENT_GRID_POINTS")

            mismatch_dir = root / "grid_window_mismatch"
            for val in (0.50, 0.60, 0.70):
                bad_start = "2026-10-15T00:00:00+00:00" if val == 0.60 else start_iso
                _write_manifest(
                    mismatch_dir / f"pt_{val}.json",
                    improved_trades,
                    start_utc=bad_start,
                    grid_point={"point_id": f"pt_{val}", "param_name": "displacement_mult", "param_value": val},
                )
            mismatch_rep = qth.run_referee(baseline_mp, mismatch_dir, flows="X2", root_dir=root)
            self.assertEqual(mismatch_rep["approved_count"], 0)

            cli_ref = subprocess.run(
                [
                    sys.executable,
                    str(HARNESS_SCRIPT),
                    "--root-dir",
                    str(root),
                    "referee",
                    "--baseline",
                    str(baseline_mp),
                    "--grid-dir",
                    str(plateau_dir),
                    "--flows",
                    "X2",
                ],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                encoding="utf-8",
                timeout=30,
            )
            self.assertEqual(cli_ref.returncode, 0, msg=cli_ref.stderr or cli_ref.stdout)
            self.assertIn("approved=3", cli_ref.stdout)
            md_text = Path(plat_report["out_md_path"]).read_text(encoding="utf-8")
            self.assertIn("SL Drift (Tail)", md_text)

            tail_creep_dir = root / "grid_tail_creep_reject"
            healthy_b: list[dict[str, Any]] = [
                _make_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(start_dt + timedelta(days=0)).isoformat(),
                    exit_utc=(start_dt + timedelta(days=0, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2680.0,
                    outcome="TP",
                    r_mult=3.0,
                )
            ]
            for d in (1, 2, 3, 4):
                healthy_b.append(
                    _make_trade(
                        flow_id="X2",
                        symbol="XAUUSDc",
                        side="sell",
                        entry_utc=(start_dt + timedelta(days=d)).isoformat(),
                        exit_utc=(start_dt + timedelta(days=d, hours=1)).isoformat(),
                        entry=2650.0,
                        sl=2660.0,
                        tp=2635.0,
                        outcome="SL",
                        r_mult=-1.0,
                    )
                )
            healthy_b.append(
                _make_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(start_dt + timedelta(days=5)).isoformat(),
                    exit_utc=(start_dt + timedelta(days=5, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2675.0,
                    outcome="TP",
                    r_mult=2.5,
                )
            )
            for d in range(6, 12):
                healthy_b.append(
                    _make_trade(
                        flow_id="X2",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc=(start_dt + timedelta(days=d)).isoformat(),
                        exit_utc=(start_dt + timedelta(days=d, hours=1)).isoformat(),
                        entry=2650.0,
                        sl=2640.0,
                        tp=2662.0,
                        outcome="TP",
                        r_mult=1.2,
                    )
                )
            creeping_c: list[dict[str, Any]] = [
                healthy_b[0],
                healthy_b[5],
                _make_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(start_dt + timedelta(days=6)).isoformat(),
                    exit_utc=(start_dt + timedelta(days=6, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2710.0,
                    outcome="TP",
                    r_mult=6.0,
                ),
                _make_trade(
                    flow_id="X2",
                    symbol="XAUUSDc",
                    side="buy",
                    entry_utc=(start_dt + timedelta(days=7)).isoformat(),
                    exit_utc=(start_dt + timedelta(days=7, hours=1)).isoformat(),
                    entry=2650.0,
                    sl=2640.0,
                    tp=2710.0,
                    outcome="TP",
                    r_mult=6.0,
                ),
            ]
            for d in range(8, 12):
                creeping_c.append(
                    _make_trade(
                        flow_id="X2",
                        symbol="XAUUSDc",
                        side="buy",
                        entry_utc=(start_dt + timedelta(days=d)).isoformat(),
                        exit_utc=(start_dt + timedelta(days=d, hours=1)).isoformat(),
                        entry=2650.0,
                        sl=2640.0,
                        tp=2710.0,
                        outcome="SL",
                        r_mult=-1.0,
                    )
                )
            hb_path = _write_manifest(root / "hb_ref.json", healthy_b, start_utc=start_iso)
            for val in (0.50, 0.55, 0.60):
                _write_manifest(
                    tail_creep_dir / f"pt_{val}.json",
                    creeping_c,
                    start_utc=start_iso,
                    grid_point={"point_id": f"pt_{val}", "param_name": "displacement_mult", "param_value": val},
                )
            creep_ref_rep = qth.run_referee(hb_path, tail_creep_dir, flows="X2", root_dir=root)
            self.assertEqual(creep_ref_rep["approved_count"], 0)
            self.assertIsNone(creep_ref_rep["recommended_winner"])
            for item in creep_ref_rep["leaderboard"]:
                self.assertFalse(item["no_new_tail_sl_creep"])
                self.assertIn("gate_no_new_tail_sl_creep", item["failed_gates"])

    def test_run_grid_in_memory_cache_reuses_loaded_symbol_data(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ohlcv_store = ParquetOHLCVStore(str(root / "data" / "parquet_ohlcv"))
            base_ts = pd.Timestamp("2026-11-10T00:00:00+00:00")
            bars = [
                {
                    "datetime": base_ts + pd.Timedelta(minutes=15 * i),
                    "open": 1.0800 + 0.0002 * np.sin(i / 4.0),
                    "high": 1.0808 + 0.0002 * np.sin(i / 4.0),
                    "low": 1.0792 + 0.0002 * np.sin(i / 4.0),
                    "close": 1.0801 + 0.0002 * np.sin((i + 1) / 4.0),
                    "volume": 100.0,
                }
                for i in range(180)
            ]
            ohlcv_store.save_frame("15min", "EURUSDc", pd.DataFrame(bars))

            spec_path = root / "in_mem_grid_spec.json"
            spec_path.write_text(
                json.dumps(
                    {
                        "tournament_id": "in_mem_cache_test",
                        "grid_dir": "scratch/grid_in_mem",
                        "flow_id": "E2",
                        "param_name": "displacement_mult",
                        "start_utc": "2026-11-11T00:00:00+00:00",
                        "points": [0.50, 0.60, 0.70],
                    }
                ),
                encoding="utf-8",
            )
            summary = qth.run_grid(spec_path, root_dir=root, in_memory=True)
            self.assertTrue(summary["all_succeeded"])
            self.assertEqual(summary["execution_mode"], "in_memory")
            self.assertEqual(summary["total_points"], 3)
            cache_stats = summary["in_memory_cache"]
            self.assertIsInstance(cache_stats, dict)
            self.assertEqual(cache_stats["stream_loads"], 1)
            self.assertEqual(cache_stats["stream_hits"], 2)
            self.assertEqual(cache_stats["merge_runs"], 1)
            self.assertEqual(cache_stats["merge_hits"], 2)
            self.assertGreater(cache_stats["ohlcv_hits"], 0)
            self.assertFalse((root / "data" / "paper_trading.sqlite3").exists())
            for pt in summary["points"]:
                mp_file = Path(pt["manifest_path"])
                self.assertTrue(mp_file.exists())
                m_obj = json.loads(mp_file.read_text(encoding="utf-8"))
                self.assertAlmostEqual(
                    float(m_obj["config_snapshot"]["experimental_flows"]["E2"]["displacement_mult"]),
                    float(pt["param_value"]),
                )

    def test_run_grid_patches_delegated_core_flows_in_experimental_configs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ohlcv_store = ParquetOHLCVStore(str(root / "data" / "ohlcv"))
            base_ts = pd.Timestamp("2026-11-10T00:00:00+00:00")
            bars = [
                {
                    "datetime": base_ts + pd.Timedelta(minutes=5 * i),
                    "open": 2650.0 + 0.5 * np.sin(i / 4.0),
                    "high": 2651.5 + 0.5 * np.sin(i / 4.0),
                    "low": 2648.5 + 0.5 * np.sin(i / 4.0),
                    "close": 2650.2 + 0.5 * np.sin((i + 1) / 4.0),
                    "volume": 100.0,
                }
                for i in range(220)
            ]
            ohlcv_store.save_frame("5min", "XAUUSDc", pd.DataFrame(bars))

            spec_path = root / "core_delegated_x1_spec.json"
            spec_path.write_text(
                json.dumps(
                    {
                        "tournament_id": "core_delegated_x1",
                        "grid_dir": "scratch/grid_core_x1",
                        "flows": ["X1", "X5"],
                        "param_name": "displacement_mult",
                        "start_utc": "2026-11-10T12:00:00+00:00",
                        "points": [
                            {
                                "point_id": "pt_x1_045",
                                "param_value": 0.45,
                                "overrides": {
                                    "X1": {"displacement_mult": 0.45, "min_opposing_htf_ob_room_r": 0.8},
                                    "X5": {"l2_min_pool_score": 2.75, "max_setup_adx": 28.0},
                                },
                            },
                            {
                                "point_id": "pt_x1_065",
                                "param_value": 0.65,
                                "overrides": {
                                    "X1": {"displacement_mult": 0.65, "min_opposing_htf_ob_room_r": 0.8},
                                    "X5": {"l2_min_pool_score": 3.25, "max_setup_adx": 28.0},
                                },
                            },
                        ],
                    }
                ),
                encoding="utf-8",
            )
            summary = qth.run_grid(spec_path, root_dir=root, in_memory=True)
            self.assertTrue(summary["all_succeeded"])
            for pt in summary["points"]:
                mp_file = Path(pt["manifest_path"])
                m_obj = json.loads(mp_file.read_text(encoding="utf-8"))
                x1_snap = m_obj["config_snapshot"]["experimental_flows"]["X1"]
                x5_snap = m_obj["config_snapshot"]["experimental_flows"]["X5"]
                self.assertAlmostEqual(float(x1_snap["displacement_mult"]), float(pt["param_value"]))
                self.assertAlmostEqual(float(x1_snap["min_opposing_htf_ob_room_r"]), 0.8)
                expected_sc = 2.75 if pt["point_id"] == "pt_x1_045" else 3.25
                self.assertAlmostEqual(float(x5_snap["min_pool_score"]), expected_sc)
                self.assertAlmostEqual(float(x5_snap["max_setup_adx"]), 28.0)

    def test_referee_rejects_scalp_grid_with_low_tick_coverage_and_approves_high_coverage(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            start_dt = datetime(2026, 11, 1, 8, 0, tzinfo=timezone.utc)
            start_iso = "2026-11-01T00:00:00+00:00"

            def _build_t1_trades(tick_from_idx: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
                base_tr: list[dict[str, Any]] = []
                for idx, (day_offset, is_win) in enumerate(
                    (
                        (1, True),
                        (2, False),
                        (3, False),
                        (4, True),
                        (5, True),
                        (10, True),
                        (11, False),
                        (12, False),
                        (13, True),
                        (14, True),
                    )
                ):
                    en = (start_dt + timedelta(days=day_offset)).isoformat()
                    ex = (start_dt + timedelta(days=day_offset, hours=1)).isoformat()
                    base_tr.append(
                        _make_trade(
                            flow_id="T1",
                            symbol="USTECc",
                            side="buy" if idx % 2 == 0 else "sell",
                            entry_utc=en,
                            exit_utc=ex,
                            entry=21000.0,
                            sl=20950.0 if idx % 2 == 0 else 21050.0,
                            tp=21075.0 if idx % 2 == 0 else 20925.0,
                            outcome="TP" if is_win else "SL",
                            r_mult=1.5 if is_win else -1.0,
                            tick_exact=(idx >= tick_from_idx),
                        )
                    )
                cand_tr = [t for idx, t in enumerate(base_tr) if idx not in (1, 6)]
                return base_tr, cand_tr

            low_base, low_cand = _build_t1_trades(tick_from_idx=9)
            low_base_mp = _write_manifest(root / "t1_low_base.json", low_base, start_utc=start_iso)
            low_grid = root / "t1_low_grid"
            for val in (0.60, 0.70, 0.80):
                _write_manifest(
                    low_grid / f"pt_{val}.json",
                    low_cand,
                    start_utc=start_iso,
                    grid_point={"point_id": f"pt_{val}", "param_name": "displacement_mult", "param_value": val},
                )
            low_rep = qth.run_referee(low_base_mp, low_grid, flows="T1", root_dir=root)
            self.assertEqual(low_rep["approved_count"], 0)
            self.assertIsNone(low_rep["recommended_winner"])
            for item in low_rep["leaderboard"]:
                self.assertFalse(item["tick_coverage_ok"])
                self.assertEqual(item["verdict"], "REJECTED_LOW_TICK_COVERAGE")
            self.assertIn("(LOW)", Path(low_rep["out_md_path"]).read_text(encoding="utf-8"))

            high_base, high_cand = _build_t1_trades(tick_from_idx=2)
            high_base_mp = _write_manifest(root / "t1_high_base.json", high_base, start_utc=start_iso)
            high_grid = root / "t1_high_grid"
            for val in (0.60, 0.70, 0.80):
                _write_manifest(
                    high_grid / f"pt_{val}.json",
                    high_cand,
                    start_utc=start_iso,
                    grid_point={"point_id": f"pt_{val}", "param_name": "displacement_mult", "param_value": val},
                )
            high_rep = qth.run_referee(high_base_mp, high_grid, flows="T1", root_dir=root)
            self.assertEqual(high_rep["approved_count"], 3)
            self.assertIsNotNone(high_rep["recommended_winner"])
            for item in high_rep["leaderboard"]:
                self.assertTrue(item["tick_coverage_ok"])
                self.assertEqual(item["verdict"], "APPROVED")

    def test_shared_mmap_prefers_data_ohlcv_over_empty_parquet_ohlcv_and_falls_back(self) -> None:
        from app.vector_core import MmapBundle
        from tools.radartrading_ops.diagnostics import resolve_main_ohlcv_dir

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertEqual(resolve_main_ohlcv_dir(root), root / "data" / "ohlcv")

            empty_legacy = root / "data" / "parquet_ohlcv" / "5min"
            empty_legacy.mkdir(parents=True, exist_ok=True)
            primary_store = ParquetOHLCVStore(str(root / "data" / "ohlcv"))
            base_ts = pd.Timestamp("2026-11-10T00:00:00+00:00")
            bars = [
                {
                    "datetime": base_ts + pd.Timedelta(minutes=5 * i),
                    "open": 3650.0 + 0.2 * i,
                    "high": 3651.0 + 0.2 * i,
                    "low": 3649.0 + 0.2 * i,
                    "close": 3650.5 + 0.2 * i,
                    "volume": 50.0,
                }
                for i in range(60)
            ]
            primary_store.save_frame("5min", "XAUUSDc", pd.DataFrame(bars))
            self.assertEqual(resolve_main_ohlcv_dir(root), root / "data" / "ohlcv")

            bundle_dir = qth._export_shared_mmap_bundle(
                root,
                "ohlcv_dir_pref",
                ["XAUUSDc"],
                locked_start_utc="2026-11-10T01:00:00+00:00",
                since_vn=None,
                is_full=False,
                days=None,
            )
            self.assertIsNotNone(bundle_dir)
            assert bundle_dir is not None
            try:
                attached = MmapBundle.attach(bundle_dir)
                frames = attached.get_symbol_frames("XAUUSDc", ["5min"])
                self.assertIn("5min", frames)
                self.assertEqual(len(frames["5min"]), 60)
                del attached, frames
            finally:
                MmapBundle.cleanup(bundle_dir)

        with tempfile.TemporaryDirectory() as tmp_leg:
            root_leg = Path(tmp_leg)
            (root_leg / "data" / "ohlcv").mkdir(parents=True, exist_ok=True)
            leg_store = ParquetOHLCVStore(str(root_leg / "data" / "parquet_ohlcv"))
            leg_store.save_frame(
                "15min",
                "EURUSDc",
                pd.DataFrame(
                    [
                        {
                            "datetime": pd.Timestamp("2026-11-10T00:00:00+00:00"),
                            "open": 1.08,
                            "high": 1.081,
                            "low": 1.079,
                            "close": 1.0805,
                            "volume": 10.0,
                        }
                    ]
                ),
            )
            self.assertEqual(resolve_main_ohlcv_dir(root_leg), root_leg / "data" / "parquet_ohlcv")

    def test_evaluate_plateau_series_supports_flat_ab_dict_without_nested_sl_drift(self) -> None:
        points = [
            {
                "param_name": "buffer_atr_mult",
                "param_value": val,
                "window_aligned": True,
                "ab_comparison": {
                    "all_gates_passed": True,
                    "net_r_improved": True,
                    "max_dd_ok": True,
                    "rejected_expectancy_negative": True,
                    "walk_forward_stable": True,
                    "no_new_tail_sl_creep": True,
                    "delta_net_r": 2.5,
                },
            }
            for val in (0.70, 0.80, 0.90)
        ]
        scored = qth.evaluate_plateau_series(points)
        self.assertEqual(len(scored), 3)
        for item in scored:
            self.assertEqual(item["contiguous_span_len"], 3)
            self.assertTrue(item["plateau_gate_passed"])
            self.assertTrue(item["all_5_gates_passed"])
            self.assertEqual(item["verdict"], "APPROVED")

        creeping_points = [
            {
                "param_name": "buffer_atr_mult",
                "param_value": val,
                "window_aligned": True,
                "ab_comparison": {
                    "all_gates_passed": False,
                    "net_r_improved": True,
                    "max_dd_ok": True,
                    "rejected_expectancy_negative": True,
                    "walk_forward_stable": True,
                    "no_new_tail_sl_creep": False,
                    "delta_net_r": 2.5,
                },
            }
            for val in (0.70, 0.80, 0.90)
        ]
        scored_creep = qth.evaluate_plateau_series(creeping_points)
        for item in scored_creep:
            self.assertEqual(item["contiguous_span_len"], 0)
            self.assertIn("gate_no_new_tail_sl_creep", item["failed_gates"])
            self.assertEqual(item["verdict"], "REJECTED_SPIKE")

    def test_filter_rejected_grid_points_skips_same_config_hash_only(self) -> None:
        from unittest.mock import patch
        from scripts import research_journal as rj

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            seed_cfg = {
                "X5": {"flow_id": "X5", "symbol": "XAUUSDc", "swing_left": 4, "displacement_mult": 0.55},
            }
            seed_p = root / "configs" / "flows_seed.json"
            seed_p.parent.mkdir(parents=True, exist_ok=True)
            seed_p.write_text(json.dumps(seed_cfg), encoding="utf-8")
            cur_hash = rj.strategy_hash(seed_cfg["X5"])

            rj_p = root / "data" / "research" / "research_journal.jsonl"
            rj_p.parent.mkdir(parents=True, exist_ok=True)
            entries = [
                {
                    "id": "rj_same_hash",
                    "logged_at_utc": qth._now_utc().isoformat(),
                    "kind": "plateau",
                    "flows": ["X5"],
                    "verdict": "REJECTED",
                    "params_tested": "X5 swing_left=2; displacement_mult=0.40",
                    "config_hash": {"X5": cur_hash},
                },
                {
                    "id": "rj_diff_hash",
                    "logged_at_utc": qth._now_utc().isoformat(),
                    "kind": "plateau",
                    "flows": ["X5"],
                    "verdict": "REJECTED",
                    "params_tested": "X5 swing_left=5",
                    "config_hash": {"X5": "0000000000000000"},
                },
            ]
            rj_p.write_text("".join(json.dumps(e) + "\n" for e in entries), encoding="utf-8")

            pts = [
                {"point_id": "p_sl2", "command": None, "overrides": {"X5": {"swing_left": 2}}},
                {"point_id": "p_disp04", "command": None, "overrides": {"X5": {"displacement_mult": 0.4}}},
                {"point_id": "p_sl5", "command": None, "overrides": {"X5": {"swing_left": 5}}},
                {"point_id": "p_multi", "command": None, "overrides": {"X5": {"swing_left": 2, "displacement_mult": 0.4}}},
            ]
            with patch.object(
                rj,
                "load_current_configs",
                return_value=({"X5": seed_cfg["X5"]}, "flows_seed", []),
            ):
                kept, skipped = qth.filter_rejected_grid_points(pts, root)
            self.assertEqual([p["point_id"] for p in kept], ["p_sl5", "p_multi"])
            self.assertEqual([s["point_id"] for s in skipped], ["p_sl2", "p_disp04"])
            self.assertTrue(all(s["rejected_journal_id"] == "rj_same_hash" for s in skipped))

    def test_zero_comments_and_zero_docstrings_across_all_harness_and_mcp_files(self) -> None:
        py_targets: set[Path] = set()
        for p in (REPO_ROOT / "tools").rglob("*.py"):
            py_targets.add(p.resolve())
        for rel_test in (
            "app/config_ledger.py",
            "tests/test_agent_bus.py",
            "tests/test_radartrading_ops.py",
            "tests/test_radartrading_mcp.py",
            "tests/test_agent_hooks.py",
            "tests/test_parity_drift_audit.py",
            "tests/test_quant_tournament_harness.py",
        ):
            tp = (REPO_ROOT / rel_test).resolve()
            self.assertTrue(tp.exists(), msg=f"Expected test file missing: {tp}")
            py_targets.add(tp)

        violations: list[str] = []
        for py_file in sorted(py_targets):
            violations.extend(scan_python_no_comments_or_docstrings(py_file))
        self.assertEqual(violations, [], msg="AGENTS.md style violations:\n" + "\n".join(violations))


if __name__ == "__main__":
    unittest.main()

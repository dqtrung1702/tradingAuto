from __future__ import annotations

from dataclasses import asdict, replace
import json
from pathlib import Path
import sys
import time
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.effective_config import resolve_effective_config_snapshot
from app.experimental_flows import resolve_effective_flow_configs
from app.flow_storage_identity import resolve_flow_storage_identity
import scripts.backtest_live_parity as blp
from scripts.portfolio_replay import replay_portfolio
from scratch.sl_tp_structure_rnd.run_ablation_and_plateau import (
    EXP_ROOT,
    FLOWS_23,
    FLOWS_BTC,
    FLOWS_XAU,
    MMAP_45D,
    MMAP_90D,
    SINCE_45D_VN,
    SINCE_90D_VN,
    ParallelSymbolPools,
    _run_single_flow_in_worker,
)
from scratch.sl_tp_structure_rnd.structure_dol_engine import StructureDOLParams
from tools.radartrading_ops.safe_patch import compare_manifests_programmatic


def run_subset_variant(
    pools: ParallelSymbolPools,
    wanted_flows: list[str],
    label: str,
    params_by_flow: dict[str, StructureDOLParams],
    out_dir: Path,
) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    existing = sorted(out_dir.glob("run_*.json"))
    if existing:
        return existing[-1]
    t0 = time.time()
    futs = []
    for fid in wanted_flows:
        p = params_by_flow[fid]
        if fid in FLOWS_XAU:
            futs.append(pools.pool_xau.submit(_run_single_flow_in_worker, fid, asdict(p)))
        elif fid in FLOWS_BTC:
            futs.append(pools.pool_btc.submit(_run_single_flow_in_worker, fid, asdict(p)))

    sim_trades: list[blp.SimTrade] = []
    for fut in futs:
        for d in fut.result():
            sim_trades.append(
                blp.SimTrade(
                    symbol=d["symbol"],
                    flow_id=d["flow_id"],
                    entry_utc=pd.Timestamp(d["entry_utc"]),
                    exit_utc=pd.Timestamp(d["exit_utc"]),
                    side=d["side"],
                    entry=float(d["entry"]),
                    sl=float(d["sl"]),
                    final_sl=float(d["final_sl"]),
                    tp=float(d["tp"]),
                    final_tp=float(d["final_tp"]),
                    exit_px=float(d["exit_px"]),
                    risk=float(d["risk"]),
                    volume=float(d["volume"]),
                    outcome=d["outcome"],
                    r_mult=float(d["r_mult"]),
                    note=d["note"],
                    lifecycle_note=d["lifecycle_note"],
                    tick_exact=bool(d["tick_exact"]),
                )
            )
    sim_trades.sort(key=lambda t: (pd.Timestamp(t.entry_utc), t.symbol, t.flow_id))
    rep_sum: dict[str, Any] = {}
    if sim_trades:
        rep = replay_portfolio(sim_trades)
        rep_sum = {
            "accepted": len(rep.accepted),
            "rejected": len(rep.rejected),
            "net_r_accepted": round(rep.net_r_accepted, 2),
        }
    eff_snap = resolve_effective_config_snapshot()
    storage_ids = []
    for sym_i, fid_i in sorted({(t.symbol, t.flow_id) for t in sim_trades}):
        ident = resolve_flow_storage_identity(sym_i, fid_i, ROOT / "data")
        if ident is not None:
            storage_ids.append(ident.to_manifest())

    manifest = blp.build_backtest_run_manifest(
        cli_args=f"plateau:{label} since_vn={pools.since_vn}",
        start_utc=pools.start_utc,
        config_snapshot={"label": label, "flows": wanted_flows},
        cost_model={},
        data_quality_by_symbol={},
        trades=sim_trades,
        portfolio_summary=rep_sum,
        db_comparison_notes=[],
        effective_config=eff_snap.to_manifest(),
        storage_identities=storage_ids,
    )
    saved = blp.save_backtest_run_manifest(manifest, manifest_dir=out_dir)
    print(f"  [{label}] {len(sim_trades)} trades in {time.time() - t0:.1f}s -> {saved.name}", flush=True)
    return saved


def main() -> None:
    cfgs = {x.flow_id: x.poi_kind for x in resolve_effective_flow_configs()}
    center_p = StructureDOLParams(
        sl_mode="legacy_clamped",
        tp_mode="tiered_clear_path_dol",
        min_effective_rr=1.20,
        max_dol_rr_cap=1.85,
        outward_extra_rr=0.25,
        dol_front_run_atr=0.10,
        wall_front_pad_atr=0.15,
        inward_min_score=2.50,
        outward_min_score=2.00,
        hard_wall_min_rr=0.85,
        block_on_4h_ob_wall=True,
    )

    base_45 = sorted((EXP_ROOT / "v0_baseline_45d").glob("run_*.json"))[-1]
    base_90 = sorted((EXP_ROOT / "v0_baseline_90d").glob("run_*.json"))[-1]
    v4_tp_45 = sorted((EXP_ROOT / "v4_tp_tiered_dol_only_45d").glob("run_*.json"))[-1]

    pools_90 = ParallelSymbolPools(MMAP_90D, SINCE_90D_VN, workers_per_symbol=2)
    try:
        print("\n=== [STAGE 1] FULL 23-FLOW 90D OOS VERIFICATION FOR V4_TP ===", flush=True)
        v4_tp_90 = run_subset_variant(
            pools_90,
            FLOWS_23,
            "v4_tp_tiered_dol_only_90d",
            {f: center_p for f in FLOWS_23},
            EXP_ROOT / "v4_tp_tiered_dol_only_90d",
        )

        r90_all = compare_manifests_programmatic(base_90, v4_tp_90, flows=set(FLOWS_23))
        r90_xau = compare_manifests_programmatic(base_90, v4_tp_90, flows=set(FLOWS_XAU))
        r90_btc = compare_manifests_programmatic(base_90, v4_tp_90, flows=set(FLOWS_BTC))
        print(
            f"  90d ALL_23: dNet={r90_all['delta_net_r']:+.2f}R (XAU {r90_xau['delta_net_r']:+.2f}R | BTC {r90_btc['delta_net_r']:+.2f}R) "
            f"| PF {r90_all['baseline']['pf']:.2f}->{r90_all['candidate']['pf']:.2f} "
            f"| WR {r90_all['baseline']['wr_pct']:.1f}%->{r90_all['candidate']['wr_pct']:.1f}% "
            f"| dMDD={r90_all['delta_mdd_r']:+.2f}R | RejExp={r90_all['removed']['expectancy_r']:+.3f}R",
            flush=True,
        )

        dual_candidates: list[str] = []
        cross_90_45: dict[str, Any] = {}
        print("\n  --- PER-FLOW 45D vs 90D OOS COMPARISON (V4_TP CENTER) ---", flush=True)
        for f in FLOWS_23:
            r45 = compare_manifests_programmatic(base_45, v4_tp_45, flows={f})
            r90 = compare_manifests_programmatic(base_90, v4_tp_90, flows={f})
            cross_90_45[f] = {"45d": r45, "90d": r90}
            both_pos = (r45["delta_net_r"] > 0.0 and r90["delta_net_r"] >= 0.0) or (r45["all_gates_passed"] and r90["all_gates_passed"])
            if both_pos:
                dual_candidates.append(f)
            print(
                f"  {f:4s} ({cfgs[f]:20s}) | 45d: {r45['delta_net_r']:+6.2f}R (PASS={str(r45['all_gates_passed']):5s}, PF {r45['baseline']['pf']:.2f}->{r45['candidate']['pf']:.2f}) "
                f"| 90d: {r90['delta_net_r']:+6.2f}R (PASS={str(r90['all_gates_passed']):5s}, PF {r90['baseline']['pf']:.2f}->{r90['candidate']['pf']:.2f}, RejExp={r90['removed']['expectancy_r']:+.3f})",
                flush=True,
            )

        neighbor_grid = [
            ("pt_1_c175_f008", replace(center_p, min_effective_rr=1.15, max_dol_rr_cap=1.75, outward_extra_rr=0.20, dol_front_run_atr=0.08)),
            ("pt_2_c180_f009", replace(center_p, min_effective_rr=1.18, max_dol_rr_cap=1.80, outward_extra_rr=0.22, dol_front_run_atr=0.09)),
            ("pt_4_c190_f011", replace(center_p, min_effective_rr=1.22, max_dol_rr_cap=1.90, outward_extra_rr=0.28, dol_front_run_atr=0.11)),
            ("pt_5_c195_f012", replace(center_p, min_effective_rr=1.25, max_dol_rr_cap=1.95, outward_extra_rr=0.30, dol_front_run_atr=0.12)),
        ]

        plateau_res: dict[str, dict[str, dict[str, Any]]] = {}
        for f in dual_candidates:
            for w_k, rep_c in (("45d", cross_90_45[f]["45d"]), ("90d", cross_90_45[f]["90d"])):
                plateau_res.setdefault(f, {}).setdefault("pt_3_c185_f010", {})[w_k] = {
                    "pass": rep_c["all_gates_passed"],
                    "d_net_r": rep_c["delta_net_r"],
                    "d_mdd_r": rep_c["delta_mdd_r"],
                    "cand_pf": rep_c["candidate"]["pf"],
                    "rej_exp": round(float(rep_c["removed"]["expectancy_r"]), 3),
                }

        if dual_candidates:
            print(f"\n=== [STAGE 2] 90D NEIGHBOR PLATEAU SCAN ON {dual_candidates} ===", flush=True)
            for pt_name, pt_p in neighbor_grid:
                m_90 = run_subset_variant(
                    pools_90,
                    dual_candidates,
                    f"plat_tp_{pt_name}_90d",
                    {f: pt_p for f in dual_candidates},
                    EXP_ROOT / "plateau" / f"tp_{pt_name}_90d",
                )
                for f in dual_candidates:
                    rep = compare_manifests_programmatic(base_90, m_90, flows={f})
                    plateau_res[f].setdefault(pt_name, {})["90d"] = {
                        "pass": rep["all_gates_passed"],
                        "d_net_r": rep["delta_net_r"],
                        "d_mdd_r": rep["delta_mdd_r"],
                        "cand_pf": rep["candidate"]["pf"],
                        "rej_exp": round(float(rep["removed"]["expectancy_r"]), 3),
                    }
    finally:
        pools_90.close()

    if dual_candidates:
        pools_45 = ParallelSymbolPools(MMAP_45D, SINCE_45D_VN, workers_per_symbol=2)
        try:
            print(f"\n=== [STAGE 3] 45D NEIGHBOR PLATEAU SCAN ON {dual_candidates} ===", flush=True)
            for pt_name, pt_p in neighbor_grid:
                m_45 = run_subset_variant(
                    pools_45,
                    dual_candidates,
                    f"plat_tp_{pt_name}_45d",
                    {f: pt_p for f in dual_candidates},
                    EXP_ROOT / "plateau" / f"tp_{pt_name}_45d",
                )
                for f in dual_candidates:
                    rep = compare_manifests_programmatic(base_45, m_45, flows={f})
                    plateau_res[f].setdefault(pt_name, {})["45d"] = {
                        "pass": rep["all_gates_passed"],
                        "d_net_r": rep["delta_net_r"],
                        "d_mdd_r": rep["delta_mdd_r"],
                        "cand_pf": rep["candidate"]["pf"],
                        "rej_exp": round(float(rep["removed"]["expectancy_r"]), 3),
                    }
        finally:
            pools_45.close()

    ordered_pts = [
        "pt_1_c175_f008",
        "pt_2_c180_f009",
        "pt_3_c185_f010",
        "pt_4_c190_f011",
        "pt_5_c195_f012",
    ]
    print("\n================ FINAL 5-GATE + DUAL-WINDOW (45D & 90D) PLATEAU VERDICT ================", flush=True)
    final_summary: dict[str, Any] = {"dual_candidates": dual_candidates, "flows": {}}
    for f in dual_candidates:
        consec_pass = 0
        max_consec_pass = 0
        best_pt = "pt_3_c185_f010"
        best_score = -1e9
        for pt in ordered_pts:
            p45 = plateau_res[f][pt]["45d"]
            p90 = plateau_res[f][pt]["90d"]
            if p45["pass"] and p90["pass"]:
                consec_pass += 1
                max_consec_pass = max(max_consec_pass, consec_pass)
                sc = float(p45["d_net_r"]) + float(p90["d_net_r"])
                if sc > best_score:
                    best_score = sc
                    best_pt = pt
            else:
                consec_pass = 0
        verified = max_consec_pass >= 3
        final_summary["flows"][f] = {
            "poi_kind": cfgs[f],
            "verified_5_gates_and_plateau": verified,
            "max_consecutive_dual_pass": max_consec_pass,
            "best_plateau_point": best_pt,
            "points": plateau_res[f],
        }
        pts_txt = " | ".join(
            f"{pt[:4]}:45d({plateau_res[f][pt]['45d']['d_net_r']:+.2f},{'P' if plateau_res[f][pt]['45d']['pass'] else 'F'})"
            f"/90d({plateau_res[f][pt]['90d']['d_net_r']:+.2f},{'P' if plateau_res[f][pt]['90d']['pass'] else 'F'})"
            for pt in ordered_pts
        )
        print(f"  {f:4s} ({cfgs[f]:20s}) | VERIFIED={'YES' if verified else 'NO '} (consec={max_consec_pass}/5, best={best_pt}) | {pts_txt}", flush=True)

    (EXP_ROOT / "final_plateau_90d_45d_verdict.json").write_text(json.dumps(final_summary, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()

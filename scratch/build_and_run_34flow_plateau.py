from __future__ import annotations

import json
from pathlib import Path
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.experimental_flows import resolve_effective_flow_configs
from tools import quant_tournament_harness as qth


def _around_float(cur: float, step: float, *, min_val: float = 0.05, digits: int = 2) -> list[float]:
    left: list[float] = []
    for k in (3, 2, 1):
        cand = round(cur - k * step, digits)
        if cand >= min_val:
            left.append(cand)
    right: list[float] = [round(cur + k * step, digits) for k in (1, 2, 3)]
    extra_k = 4
    while len(left) + len(right) < 6:
        right.append(round(cur + extra_k * step, digits))
        extra_k += 1
    pts = sorted({v for v in (left + right) if abs(v - round(cur, digits)) > 1e-9})
    while len(pts) < 6:
        nxt = round((pts[-1] if pts else cur) + step, digits)
        if abs(nxt - round(cur, digits)) > 1e-9:
            pts.append(nxt)
    return pts[:6]


def build_two_axis_grids(eff_cfgs: dict[str, Any]) -> tuple[dict[str, tuple[str, Any, list[float]]], dict[str, tuple[str, Any, list[float]]]]:
    axis_a: dict[str, tuple[str, Any, list[float]]] = {}
    axis_b: dict[str, tuple[str, Any, list[float]]] = {}

    for fid, cfg in sorted(eff_cfgs.items()):
        pk = str(cfg.poi_kind)
        if pk in ("sfp_sweep", "key_liquidity_sfp"):
            if fid == "E1":
                cur_adx = float(cfg.max_setup_adx if cfg.max_setup_adx is not None else 22.5)
                axis_a[fid] = ("max_setup_adx", cur_adx, [17.0, 19.0, 21.0, 24.5, 27.5, 31.0])
            else:
                cur_w = float(cfg.min_wick_body_ratio)
                axis_a[fid] = ("min_wick_body_ratio", cur_w, _around_float(cur_w, 0.12, min_val=0.85, digits=2))
            cur_sc = float(cfg.min_pool_score)
            axis_b[fid] = ("min_pool_score", cur_sc, _around_float(cur_sc, 0.25, min_val=1.50, digits=2))

        elif pk == "v_reversal_breakout":
            cur_st = float(cfg.min_stretch_atr)
            axis_a[fid] = ("min_stretch_atr", cur_st, _around_float(cur_st, 0.20, min_val=0.30, digits=2))
            cur_ov = float(cfg.max_macro_e21_overshoot_atr if cfg.max_macro_e21_overshoot_atr is not None else 0.50)
            axis_b[fid] = ("max_macro_e21_overshoot_atr", cur_ov, _around_float(cur_ov, 0.12, min_val=0.08, digits=2))

        elif pk == "swing_sweep_div":
            cur_rsi = float(cfg.min_rsi_diff)
            axis_a[fid] = ("min_rsi_diff", cur_rsi, [1.0, 1.4, 1.8, 2.6, 3.4, 4.2])
            cur_cnt = cfg.counter_htf_min_macro_stretch_atr
            if cur_cnt is None:
                axis_b[fid] = ("counter_htf_min_macro_stretch_atr", None, [0.75, 1.00, 1.25, 1.50, 1.75, 2.00])
            else:
                axis_b[fid] = ("counter_htf_min_macro_stretch_atr", float(cur_cnt), _around_float(float(cur_cnt), 0.25, min_val=0.50, digits=2))

        elif pk == "range_mean_reversion":
            cur_e21 = float(cfg.min_setup_e21_stretch_atr)
            axis_a[fid] = ("min_setup_e21_stretch_atr", cur_e21, _around_float(cur_e21, 0.15, min_val=0.65, digits=2))
            cur_madx = float(cfg.max_macro_adx if cfg.max_macro_adx is not None else 25.0)
            axis_b[fid] = ("max_macro_adx", cur_madx, _around_float(cur_madx, 2.0, min_val=15.0, digits=1))

        elif pk == "ict_2022":
            cur_ch = float(cfg.max_chase_atr)
            axis_a[fid] = ("max_chase_atr", cur_ch, [1.00, 1.40, 1.80, 2.80, 3.10, 3.40])
            cur_rr = float(cfg.primary_rr)
            axis_b[fid] = ("primary_rr", cur_rr, _around_float(cur_rr, 0.15, min_val=1.20, digits=2))

        elif pk == "ema_pullback":
            cur_d = float(cfg.displacement_mult)
            axis_a[fid] = ("displacement_mult", cur_d, _around_float(cur_d, 0.08, min_val=0.25, digits=2))
            cur_mb = float(cfg.max_mss_body_atr)
            step_mb = 0.25 if cur_mb >= 2.2 else 0.15
            axis_b[fid] = ("max_mss_body_atr", cur_mb, _around_float(cur_mb, step_mb, min_val=1.05, digits=2))

        elif pk == "liq_flip_retest":
            cur_d = float(cfg.displacement_mult)
            axis_a[fid] = ("displacement_mult", cur_d, _around_float(cur_d, 0.08, min_val=0.25, digits=2))
            cur_pen = float(cfg.max_penetration_atr)
            axis_b[fid] = ("max_penetration_atr", cur_pen, _around_float(cur_pen, 0.10, min_val=0.25, digits=2))

        elif pk in ("liq_breakout", "range_breakout"):
            cur_d = float(cfg.displacement_mult)
            axis_a[fid] = ("displacement_mult", cur_d, _around_float(cur_d, 0.08, min_val=0.25, digits=2))
            cur_ch = float(cfg.max_chase_atr)
            axis_b[fid] = ("max_chase_atr", cur_ch, _around_float(cur_ch, 0.12, min_val=0.35, digits=2))

        else:
            cur_d = float(cfg.displacement_mult)
            axis_a[fid] = ("displacement_mult", cur_d, _around_float(cur_d, 0.08, min_val=0.25, digits=2))
            cur_ch = float(cfg.max_chase_atr)
            step_ch = 0.40 if cur_ch >= 2.4 else 0.25
            axis_b[fid] = ("max_chase_atr", cur_ch, _around_float(cur_ch, step_ch, min_val=0.65, digits=2))

    return axis_a, axis_b


def run_axis_and_referee(
    axis_tag: str,
    axis_grids: dict[str, tuple[str, Any, list[float]]],
    baseline_mp: Path,
    start_utc: str,
    tour_root: Path,
    mmap_dir: Path,
) -> dict[str, dict[str, Any]]:
    all_flows = sorted(axis_grids.keys())
    points_spec: list[dict[str, Any]] = []
    for rank_idx in range(6):
        ov_map: dict[str, dict[str, Any]] = {}
        for fid in all_flows:
            p_name, _, vals = axis_grids[fid]
            ov_map[fid] = {p_name: vals[rank_idx]}
        points_spec.append(
            {
                "point_id": f"{axis_tag}_rank_{rank_idx + 1:02d}",
                "param_name": "rank_index",
                "param_value": float(rank_idx + 1),
                "flows": all_flows,
                "overrides": ov_map,
            }
        )

    grid_dir = tour_root / f"grid_{axis_tag}"
    spec_path = tour_root / f"spec_{axis_tag}.json"
    qth._write_json_atomic(
        spec_path,
        {
            "tournament_id": f"plateau_97d_{axis_tag}",
            "grid_dir": str(grid_dir),
            "flows": all_flows,
            "start_utc": start_utc,
            "skip_known_rejected": False,
            "max_workers": 4,
            "points": points_spec,
        },
    )

    summary_file = grid_dir / "grid_summary.json"
    if summary_file.exists():
        grid_summary = json.loads(summary_file.read_text(encoding="utf-8"))
        if not grid_summary.get("all_succeeded") or grid_summary.get("total_points") != 6:
            grid_summary = qth.run_grid(
                spec_path,
                root_dir=ROOT,
                skip_known_rejected=False,
                mmap_dir=mmap_dir,
                persist_mmap=True,
            )
    else:
        grid_summary = qth.run_grid(
            spec_path,
            root_dir=ROOT,
            skip_known_rejected=False,
            mmap_dir=mmap_dir,
            persist_mmap=True,
        )

    if not grid_summary["all_succeeded"]:
        raise RuntimeError(f"Grid {axis_tag} failed: {grid_summary['failed_points']}")

    rank_manifests: list[dict[str, Any]] = []
    for pt_rec in grid_summary["points"]:
        mp = Path(pt_rec["manifest_path"])
        rank_manifests.append(json.loads(mp.read_text(encoding="utf-8")))

    reports_by_flow: dict[str, dict[str, Any]] = {}
    per_flow_root = tour_root / "per_flow" / axis_tag
    for fid in all_flows:
        p_name, cur_val, vals = axis_grids[fid]
        f_dir = per_flow_root / fid
        f_dir.mkdir(parents=True, exist_ok=True)
        for rank_idx, m_payload in enumerate(rank_manifests):
            p_val = vals[rank_idx]
            f_trades = [
                tr for tr in (m_payload.get("trades") or [])
                if str(tr.get("flow_id") or "").strip().upper() == fid
            ]
            f_snap = ((m_payload.get("config_snapshot") or {}).get("experimental_flows") or {}).get(fid, {})
            pt_id = f"pt_{rank_idx + 1:02d}_{p_name}_{p_val:g}"
            pt_file = f_dir / f"{pt_id}.json"
            qth._write_json_atomic(
                pt_file,
                {
                    "schema_version": 1,
                    "run_id": f"{m_payload.get('run_id', 'run')}_{fid}_{rank_idx + 1}",
                    "start_utc": start_utc,
                    "grid_point": {
                        "point_id": pt_id,
                        "param_name": p_name,
                        "param_value": float(p_val),
                        "flows": [fid],
                    },
                    "config_snapshot": {"experimental_flows": {fid: f_snap}},
                    "trades": f_trades,
                },
            )
        rep = qth.run_referee(
            baseline_mp,
            f_dir,
            flows=[fid],
            param_name=p_name,
            root_dir=ROOT,
        )
        rep["current_runtime_value"] = cur_val
        rep["tested_values"] = vals
        reports_by_flow[fid] = rep
    return reports_by_flow


def main() -> int:
    tour_root = ROOT / "scratch" / "tournaments" / "plateau_97d_all34"
    base_runs = sorted((tour_root / "baseline").glob("run_*.json"))
    if not base_runs:
        raise FileNotFoundError("97d baseline manifest not found yet.")
    baseline_mp = base_runs[-1]
    base_obj = json.loads(baseline_mp.read_text(encoding="utf-8"))
    start_utc = str(base_obj["start_utc"])
    mmap_dir = ROOT / "scratch" / "vector_mmap" / "plateau_97d_shared"

    eff_list = resolve_effective_flow_configs(root_dir=ROOT)
    eff_map = {c.flow_id.upper(): c for c in eff_list}
    if len(eff_map) != 34:
        raise RuntimeError(f"Expected 34 flows, got {len(eff_map)}")

    axis_a, axis_b = build_two_axis_grids(eff_map)
    for tag, grid_map in (("axis_a", axis_a), ("axis_b", axis_b)):
        if len(grid_map) != 34:
            raise RuntimeError(f"{tag} missing flows: {len(grid_map)}")
        for fid, (p_name, cur_v, vals) in grid_map.items():
            if len(vals) != 6 or sorted(vals) != vals or len(set(vals)) != 6:
                raise ValueError(f"Invalid grid for {fid} ({tag} {p_name}): {vals} (cur={cur_v})")

    print(f"Running Axis A (6 multi-flow MmapBundle points x 34 flows = 204 evals) on start_utc={start_utc} ...", flush=True)
    rep_a = run_axis_and_referee("axis_a", axis_a, baseline_mp, start_utc, tour_root, mmap_dir)

    print(f"Running Axis B (6 multi-flow MmapBundle points x 34 flows = 204 evals) on start_utc={start_utc} ...", flush=True)
    rep_b = run_axis_and_referee("axis_b", axis_b, baseline_mp, start_utc, tour_root, mmap_dir)

    master_summary: dict[str, Any] = {
        "start_utc": start_utc,
        "baseline_manifest": str(baseline_mp),
        "total_flows": 34,
        "total_flow_point_evaluations": 34 * 12,
        "flows": {},
    }
    approved_any: list[str] = []
    for fid in sorted(eff_map.keys()):
        ra = rep_a[fid]
        rb = rep_b[fid]
        wa = ra["recommended_winner"]
        wb = rb["recommended_winner"]
        if wa or wb:
            approved_any.append(fid)
        base_metrics = ra["parameter_grids"][axis_a[fid][0]][0]["ab_comparison"]["baseline"]
        base_drift = ra["parameter_grids"][axis_a[fid][0]][0]["ab_comparison"]["sl_drift"]["baseline"]
        master_summary["flows"][fid] = {
            "symbol": eff_map[fid].symbol,
            "poi_kind": eff_map[fid].poi_kind,
            "live_mode": bool(eff_map[fid].live_mode),
            "baseline": base_metrics,
            "baseline_sl_drift": base_drift,
            "axis_a": {
                "param_name": axis_a[fid][0],
                "current_value": axis_a[fid][1],
                "tested_values": axis_a[fid][2],
                "approved_count": ra["approved_count"],
                "rejected_spike_count": ra["rejected_spike_count"],
                "winner": wa,
                "series": [
                    {
                        "val": pt["param_value"],
                        "n": pt["ab_comparison"]["candidate"]["n"],
                        "net_r": pt["ab_comparison"]["candidate"]["net_r"],
                        "dnet_r": pt["ab_comparison"]["delta_net_r"],
                        "pf": pt["ab_comparison"]["candidate"]["pf"],
                        "mdd_r": pt["ab_comparison"]["candidate"]["mdd_r"],
                        "rej_exp_r": pt["ab_comparison"]["removed"]["exp_r"],
                        "saved_sl": pt["ab_comparison"]["removed"]["saved_sl"],
                        "clipped_win": pt["ab_comparison"]["removed"]["clipped_win"],
                        "wf_ok": pt["ab_comparison"]["walk_forward_stable"],
                        "no_creep": pt["ab_comparison"]["no_new_tail_sl_creep"],
                        "span": pt["contiguous_span_len"],
                        "status": pt["plateau_status"],
                        "verdict": pt["verdict"],
                    }
                    for pt in ra["parameter_grids"][axis_a[fid][0]]
                ],
            },
            "axis_b": {
                "param_name": axis_b[fid][0],
                "current_value": axis_b[fid][1],
                "tested_values": axis_b[fid][2],
                "approved_count": rb["approved_count"],
                "rejected_spike_count": rb["rejected_spike_count"],
                "winner": wb,
                "series": [
                    {
                        "val": pt["param_value"],
                        "n": pt["ab_comparison"]["candidate"]["n"],
                        "net_r": pt["ab_comparison"]["candidate"]["net_r"],
                        "dnet_r": pt["ab_comparison"]["delta_net_r"],
                        "pf": pt["ab_comparison"]["candidate"]["pf"],
                        "mdd_r": pt["ab_comparison"]["candidate"]["mdd_r"],
                        "rej_exp_r": pt["ab_comparison"]["removed"]["exp_r"],
                        "saved_sl": pt["ab_comparison"]["removed"]["saved_sl"],
                        "clipped_win": pt["ab_comparison"]["removed"]["clipped_win"],
                        "wf_ok": pt["ab_comparison"]["walk_forward_stable"],
                        "no_creep": pt["ab_comparison"]["no_new_tail_sl_creep"],
                        "span": pt["contiguous_span_len"],
                        "status": pt["plateau_status"],
                        "verdict": pt["verdict"],
                    }
                    for pt in rb["parameter_grids"][axis_b[fid][0]]
                ],
            },
        }

    master_summary["approved_flows"] = approved_any
    out_master = tour_root / "master_34flow_plateau_summary.json"
    qth._write_json_atomic(out_master, master_summary)
    print(f"=== COMPLETED 34-FLOW x 2-AXIS x 6-POINT PLATEAU TOURNAMENT (408 evals) ===")
    print(f"Approved 5/5-Gate Plateau Winners ({len(approved_any)} flows): {approved_any}")
    print(f"Master Summary saved to: {out_master}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

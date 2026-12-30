from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor, as_completed
import json
import os
from pathlib import Path
import sys
import time
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.experimental_flows import resolve_effective_flow_configs
from tools import quant_tournament_harness as qth


SYMBOL_SHARDS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("shard_btc", ("BTCUSDc",)),
    ("shard_xau", ("XAUUSDc",)),
    ("shard_fx", ("EURUSDc", "GBPUSDc", "USDJPYc")),
    ("shard_idx_oil", ("USTECc", "USOILc")),
)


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


def _run_shard_worker(job: dict[str, Any]) -> dict[str, Any]:
    shard_name = str(job["shard_name"])
    spec_path = Path(job["spec_path"])
    mmap_dir = job.get("mmap_dir")
    if mmap_dir:
        os.environ["RADAR_VECTOR_MMAP_DIR"] = str(mmap_dir)
    else:
        os.environ.pop("RADAR_VECTOR_MMAP_DIR", None)
    t0 = time.monotonic()
    summary = qth.run_grid(
        spec_path,
        root_dir=ROOT,
        in_memory=True,
        skip_known_rejected=False,
    )
    return {
        "shard_name": shard_name,
        "duration_sec": round(time.monotonic() - t0, 2),
        "all_succeeded": bool(summary["all_succeeded"]),
        "summary_path": str(summary["summary_path"]),
        "cache_stats": summary.get("in_memory_cache"),
        "points": summary["points"],
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--window", choices=["45d", "97d"], default="45d")
    parser.add_argument("--flows", default="ALL")
    parser.add_argument("--max-shards", type=int, default=4)
    parser.add_argument("--reuse-baseline", default=None)
    args = parser.parse_args()

    if args.window == "45d":
        start_utc = "2026-11-12T00:28:00+00:00"
    else:
        start_utc = "2026-09-21T00:00:00+00:00"
    mmap_dir: Path | None = None

    eff_list = resolve_effective_flow_configs(root_dir=ROOT)
    eff_map = {c.flow_id.upper(): c for c in eff_list}
    axis_a_all, axis_b_all = build_two_axis_grids(eff_map)

    if args.flows.strip().upper() == "ALL":
        target_flows = sorted(eff_map.keys())
    else:
        target_flows = sorted({f.strip().upper() for f in args.flows.split(",") if f.strip()})
        for f in target_flows:
            if f not in eff_map:
                raise ValueError(f"Unknown flow: {f}")

    tour_tag = f"plateau_{args.window}_{'all34' if len(target_flows) == 34 else f'sub{len(target_flows)}'}"
    tour_root = ROOT / "scratch" / "tournaments" / tour_tag
    tour_root.mkdir(parents=True, exist_ok=True)

    reuse_base_mp: Path | None = Path(args.reuse_baseline).resolve() if args.reuse_baseline else None
    include_base_point = reuse_base_mp is None or not reuse_base_mp.exists()

    shard_jobs: list[dict[str, Any]] = []
    for shard_name, shard_syms in SYMBOL_SHARDS:
        sym_set = {s.upper() for s in shard_syms}
        s_flows = [fid for fid in target_flows if eff_map[fid].symbol.upper() in sym_set]
        if not s_flows:
            continue
        s_syms = sorted({eff_map[fid].symbol for fid in s_flows})
        pts: list[dict[str, Any]] = []
        if include_base_point:
            base_ov = {fid: {"enabled": bool(eff_map[fid].enabled)} for fid in s_flows}
            pts.append(
                {
                    "point_id": "base_00",
                    "param_name": "point_idx",
                    "param_value": 0.0,
                    "flows": s_flows,
                    "symbols": s_syms,
                    "overrides": base_ov,
                }
            )
        for r_idx in range(6):
            ov_a = {fid: {axis_a_all[fid][0]: axis_a_all[fid][2][r_idx]} for fid in s_flows}
            pts.append(
                {
                    "point_id": f"axis_a_{r_idx + 1:02d}",
                    "param_name": "point_idx",
                    "param_value": float(r_idx + 1),
                    "flows": s_flows,
                    "symbols": s_syms,
                    "overrides": ov_a,
                }
            )
        for r_idx in range(6):
            ov_b = {fid: {axis_b_all[fid][0]: axis_b_all[fid][2][r_idx]} for fid in s_flows}
            pts.append(
                {
                    "point_id": f"axis_b_{r_idx + 1:02d}",
                    "param_name": "point_idx",
                    "param_value": float(10 + r_idx + 1),
                    "flows": s_flows,
                    "symbols": s_syms,
                    "overrides": ov_b,
                }
            )
        spec_file = tour_root / f"spec_{shard_name}.json"
        qth._write_json_atomic(
            spec_file,
            {
                "tournament_id": f"{tour_tag}_{shard_name}",
                "grid_dir": str(tour_root / "shards" / shard_name),
                "flows": s_flows,
                "symbols": s_syms,
                "start_utc": start_utc,
                "in_memory": True,
                "skip_known_rejected": False,
                "points": pts,
            },
        )
        shard_jobs.append(
            {
                "shard_name": shard_name,
                "flows": s_flows,
                "spec_path": str(spec_file),
                "mmap_dir": str(mmap_dir) if mmap_dir is not None else None,
            }
        )

    print(
        f"Launching {len(shard_jobs)} parallel in-memory shards for window={args.window} "
        f"(start_utc={start_utc}, flows={len(target_flows)}, include_base={include_base_point}) ...",
        flush=True,
    )
    t_all = time.monotonic()
    shard_results: list[dict[str, Any]] = []
    max_w = max(1, min(int(args.max_shards), len(shard_jobs)))
    with ProcessPoolExecutor(max_workers=max_w) as pool:
        fut_map = {pool.submit(_run_shard_worker, jb): jb["shard_name"] for jb in shard_jobs}
        for fut in as_completed(fut_map):
            res = fut.result()
            shard_results.append(res)
            print(
                f"  [{res['shard_name']}] done in {res['duration_sec']}s | ok={res['all_succeeded']} | cache={res['cache_stats']}",
                flush=True,
            )
            if not res["all_succeeded"]:
                raise RuntimeError(f"Shard {res['shard_name']} failed!")

    print(f"All shards completed in {time.monotonic() - t_all:.1f}s. Materializing per-flow manifests & running 5-Gate Referee ...", flush=True)

    trades_by_point_and_flow: dict[tuple[str, str], list[dict[str, Any]]] = {}
    snap_by_point_and_flow: dict[tuple[str, str], dict[str, Any]] = {}
    for res in shard_results:
        for pt in res["points"]:
            pid = str(pt["point_id"])
            m_obj = json.loads(Path(pt["manifest_path"]).read_text(encoding="utf-8"))
            exp_snaps = (m_obj.get("config_snapshot") or {}).get("experimental_flows") or {}
            for fid_s, s_cfg in exp_snaps.items():
                snap_by_point_and_flow[(pid, str(fid_s).upper())] = s_cfg
            for tr in m_obj.get("trades") or []:
                fid_t = str(tr.get("flow_id") or "").strip().upper()
                trades_by_point_and_flow.setdefault((pid, fid_t), []).append(tr)

    if include_base_point:
        merged_base_trades: list[dict[str, Any]] = []
        merged_base_snaps: dict[str, Any] = {}
        for fid in target_flows:
            merged_base_trades.extend(trades_by_point_and_flow.get(("base_00", fid), []))
            if ("base_00", fid) in snap_by_point_and_flow:
                merged_base_snaps[fid] = snap_by_point_and_flow[("base_00", fid)]
        baseline_mp = tour_root / "baseline" / f"run_baseline_{args.window}.json"
        qth._write_json_atomic(
            baseline_mp,
            {
                "schema_version": 1,
                "run_id": f"run_baseline_{args.window}",
                "start_utc": start_utc,
                "config_snapshot": {"experimental_flows": merged_base_snaps},
                "trades": merged_base_trades,
            },
        )
    else:
        assert reuse_base_mp is not None
        baseline_mp = reuse_base_mp

    master_summary: dict[str, Any] = {
        "window": args.window,
        "start_utc": start_utc,
        "baseline_manifest": str(baseline_mp),
        "total_flows": len(target_flows),
        "total_evaluations": len(target_flows) * 12,
        "wall_clock_sec": round(time.monotonic() - t_all, 2),
        "flows": {},
    }
    approved_any: list[str] = []

    for fid in target_flows:
        flow_entry: dict[str, Any] = {
            "symbol": eff_map[fid].symbol,
            "poi_kind": eff_map[fid].poi_kind,
            "poi_family": qth.map_poi_kind_to_family(eff_map[fid].poi_kind),
            "live_mode": bool(eff_map[fid].live_mode),
        }
        has_win = False
        for axis_tag, axis_map in (("axis_a", axis_a_all), ("axis_b", axis_b_all)):
            p_name, cur_val, vals = axis_map[fid]
            f_dir = tour_root / "per_flow" / axis_tag / fid
            f_dir.mkdir(parents=True, exist_ok=True)
            for r_idx, p_val in enumerate(vals):
                src_pid = f"{axis_tag}_{r_idx + 1:02d}"
                pt_id = f"pt_{r_idx + 1:02d}_{p_name}_{p_val:g}"
                qth._write_json_atomic(
                    f_dir / f"{pt_id}.json",
                    {
                        "schema_version": 1,
                        "run_id": f"run_{args.window}_{fid}_{pt_id}",
                        "start_utc": start_utc,
                        "grid_point": {
                            "point_id": pt_id,
                            "param_name": p_name,
                            "param_value": float(p_val),
                            "flows": [fid],
                        },
                        "config_snapshot": {
                            "experimental_flows": {
                                fid: snap_by_point_and_flow.get((src_pid, fid), {})
                            }
                        },
                        "trades": trades_by_point_and_flow.get((src_pid, fid), []),
                    },
                )
            rep = qth.run_referee(
                baseline_mp,
                f_dir,
                flows=[fid],
                param_name=p_name,
                root_dir=ROOT,
            )
            if axis_tag == "axis_a":
                first_ab = rep["parameter_grids"][p_name][0]["ab_comparison"]
                flow_entry["baseline"] = first_ab["baseline"]
                flow_entry["baseline_sl_drift"] = first_ab["sl_drift"]["baseline"]
            win = rep["recommended_winner"]
            if win is not None:
                has_win = True
            flow_entry[axis_tag] = {
                "param_name": p_name,
                "current_value": cur_val,
                "tested_values": vals,
                "approved_count": rep["approved_count"],
                "rejected_spike_count": rep["rejected_spike_count"],
                "winner": win,
                "referee_md": rep["out_md_path"],
                "series": [
                    {
                        "val": pt["param_value"],
                        "n": pt["ab_comparison"]["candidate"]["n"],
                        "tick_pct": pt["tick_coverage_pct"],
                        "tick_ok": pt["tick_coverage_ok"],
                        "net_r": pt["ab_comparison"]["candidate"]["net_r"],
                        "dnet_r": pt["ab_comparison"]["delta_net_r"],
                        "pf": pt["ab_comparison"]["candidate"]["pf"],
                        "wr_pct": pt["ab_comparison"]["candidate"]["wr_pct"],
                        "mdd_r": pt["ab_comparison"]["candidate"]["mdd_r"],
                        "dmdd_r": pt["ab_comparison"]["delta_mdd_r"],
                        "rej_exp_r": pt["ab_comparison"]["removed"]["exp_r"],
                        "saved_sl": pt["ab_comparison"]["removed"]["saved_sl"],
                        "clipped_win": pt["ab_comparison"]["removed"]["clipped_win"],
                        "h1_net_r": pt["ab_comparison"]["walk_forward"]["candidate_h1"]["net_r"],
                        "h2_net_r": pt["ab_comparison"]["walk_forward"]["candidate_h2"]["net_r"],
                        "wf_ok": pt["ab_comparison"]["walk_forward_stable"],
                        "no_creep": pt["ab_comparison"]["no_new_tail_sl_creep"],
                        "drift_status": pt["ab_comparison"]["sl_drift"]["candidate"]["drift_status"],
                        "span": pt["contiguous_span_len"],
                        "status": pt["plateau_status"],
                        "verdict": pt["verdict"],
                    }
                    for pt in rep["parameter_grids"][p_name]
                ],
            }
        if has_win:
            approved_any.append(fid)
        master_summary["flows"][fid] = flow_entry

    master_summary["approved_flows"] = approved_any
    out_master = tour_root / "master_plateau_summary.json"
    qth._write_json_atomic(out_master, master_summary)
    print(f"\n=== DONE {tour_tag} | wall={master_summary['wall_clock_sec']}s | approved_flows={approved_any} ===")
    print(f"Saved: {out_master}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

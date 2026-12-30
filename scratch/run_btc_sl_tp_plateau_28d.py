from __future__ import annotations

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

from app.configs import EFFECTIVE_BUFFER_CAP_ATR, MAX_SL_ATR_L1, MAX_SL_ATR_L2, MAX_SL_CHASE_ATR_L1, MAX_SL_CHASE_ATR_L2
from app.experimental_flows import resolve_effective_flow_configs
from tools import quant_tournament_harness as qth

BTC_FLOWS = ["B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12"]
AXIS_ORDER = ("sl_buf_atr", "sl_max_atr", "sl_chase_atr", "tp_rr")


def _around_six(cur: float, step: float, *, min_val: float, digits: int = 2) -> list[float]:
    left: list[float] = []
    for k in (3, 2, 1):
        v = round(cur - k * step, digits)
        if v >= min_val:
            left.append(v)
    right: list[float] = [round(cur + k * step, digits) for k in (1, 2, 3)]
    k_ext = 4
    while len(left) + len(right) < 6:
        right.append(round(cur + k_ext * step, digits))
        k_ext += 1
    pts = sorted({x for x in (left + right) if abs(x - round(cur, digits)) > 1e-9})
    while len(pts) < 6:
        nxt = round((pts[-1] if pts else cur) + step, digits)
        if abs(nxt - round(cur, digits)) > 1e-9:
            pts.append(nxt)
    return pts[:6]


def build_btc_sl_tp_grids(eff_map: dict[str, Any]) -> dict[str, dict[str, tuple[str, Any, list[float], list[dict[str, Any]]]]]:
    axes: dict[str, dict[str, tuple[str, Any, list[float], list[dict[str, Any]]]]] = {
        ax: {} for ax in AXIS_ORDER
    }

    for fid in BTC_FLOWS:
        cfg = eff_map[fid]
        is_sfp = cfg.poi_kind in ("sfp_sweep", "key_liquidity_sfp")

        cur_buf = float(cfg.buffer_atr_mult)
        eff_cap = float(cfg.buffer_cap_atr if cfg.buffer_cap_atr is not None else EFFECTIVE_BUFFER_CAP_ATR)
        step_buf = 0.15 if cur_buf >= 0.80 else 0.12
        if fid == "B11":
            buf_vals = [0.26, 0.34, 0.42, 0.62, 0.74, 0.86]
        elif fid == "B12":
            buf_vals = [0.35, 0.45, 0.55, 0.85, 0.95, 1.05]
        else:
            buf_vals = _around_six(cur_buf, step_buf, min_val=0.25, digits=2)
        buf_ovs: list[dict[str, Any]] = []
        for bv in buf_vals:
            ov: dict[str, Any] = {"buffer_atr_mult": bv}
            if bv > eff_cap - 0.02 or cfg.buffer_cap_atr is None:
                ov["buffer_cap_atr"] = round(max(eff_cap, bv + 0.15), 2)
            buf_ovs.append(ov)
        axes["sl_buf_atr"][fid] = ("buffer_atr_mult", cur_buf, buf_vals, buf_ovs)

        cur_max_sl = float(cfg.max_sl_atr if cfg.max_sl_atr is not None else (MAX_SL_ATR_L2 if is_sfp else MAX_SL_ATR_L1))
        cur_chase_sl = float(
            cfg.max_sl_chase_atr if cfg.max_sl_chase_atr is not None else (MAX_SL_CHASE_ATR_L2 if is_sfp else MAX_SL_CHASE_ATR_L1)
        )
        if fid == "B11":
            msl_vals = [3.00, 3.40, 3.80, 4.20, 4.60, 5.00]
        elif fid == "B12":
            msl_vals = [2.60, 3.00, 3.40, 3.80, 4.20, 4.60]
        else:
            step_msl = 0.40 if cfg.trigger_tf in ("3min", "5min") else 0.35
            msl_vals = _around_six(cur_max_sl, step_msl, min_val=1.60, digits=2)
        msl_ovs: list[dict[str, Any]] = []
        for mv in msl_vals:
            ov_m: dict[str, Any] = {
                "max_sl_atr": mv,
                "max_sl_chase_atr": round(max(cur_chase_sl, mv + 0.40), 2),
            }
            msl_ovs.append(ov_m)
        axes["sl_max_atr"][fid] = ("max_sl_atr", cfg.max_sl_atr, msl_vals, msl_ovs)

        step_ch = 0.50 if cur_chase_sl >= 4.20 else 0.40
        ch_vals = _around_six(cur_chase_sl, step_ch, min_val=2.00, digits=2)
        ch_ovs: list[dict[str, Any]] = []
        for cv in ch_vals:
            ov_c: dict[str, Any] = {"max_sl_chase_atr": cv}
            if cv < max(cur_max_sl, 4.25) + 0.05:
                ov_c["max_sl_atr"] = round(min(cur_max_sl, cv), 2)
            ch_ovs.append(ov_c)
        axes["sl_chase_atr"][fid] = ("max_sl_chase_atr", cfg.max_sl_chase_atr, ch_vals, ch_ovs)

        cur_rr = float(cfg.primary_rr)
        if fid == "B8":
            rr_vals = [1.05, 1.15, 1.25, 1.47, 1.59, 1.71]
        else:
            rr_vals = _around_six(cur_rr, 0.12, min_val=1.04, digits=2)
        sl_min_ref = float(cfg.sl_min_dist or 420.0)
        sl_max_ref = float(cfg.sl_max_dist or 1000.0)
        cur_tpf = float(cfg.tp_floor or 672.0)
        cur_tpc = float(cfg.tp_ceiling or 1750.0)
        rr_ovs: list[dict[str, Any]] = []
        for rv in rr_vals:
            scaled_floor = round(sl_min_ref * rv, 1)
            scaled_ceil = round(sl_max_ref * rv, 1)
            ov_r: dict[str, Any] = {"primary_rr": rv}
            if rv < cur_rr and scaled_floor < cur_tpf:
                ov_r["tp_floor"] = scaled_floor
            elif rv > cur_rr:
                ov_r["tp_floor"] = round(min(cur_tpf * (rv / cur_rr), scaled_floor), 1)
                if scaled_ceil > cur_tpc:
                    ov_r["tp_ceiling"] = scaled_ceil
            rr_ovs.append(ov_r)
        axes["tp_rr"][fid] = ("primary_rr", cur_rr, rr_vals, rr_ovs)

    return axes


def _find_cached_manifest(tour_root: Path, pid: str) -> Path | None:
    for w_dir in (tour_root / "shards").glob("*/grid"):
        p_dir = w_dir / pid
        if p_dir.exists():
            runs = sorted(p_dir.glob("run_*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
            if runs:
                return runs[0]
    return None


def _run_worker(job: dict[str, Any]) -> dict[str, Any]:
    os.environ.pop("RADAR_VECTOR_MMAP_DIR", None)
    spec_path = Path(job["spec_path"])
    t0 = time.monotonic()
    res = qth.run_grid(spec_path, root_dir=ROOT, in_memory=True, skip_known_rejected=False)
    return {
        "worker_name": job["worker_name"],
        "duration_sec": round(time.monotonic() - t0, 2),
        "all_succeeded": bool(res["all_succeeded"]),
        "cache_stats": res.get("in_memory_cache"),
        "points": res["points"],
    }


def main() -> int:
    tour_root = ROOT / "scratch" / "tournaments" / "btc_sl_tp_28d"
    base_mp = tour_root / "baseline" / "run_baseline_28d.json"
    if not base_mp.exists():
        raise FileNotFoundError(f"Missing 28d baseline: {base_mp}")
    base_meta = json.loads(base_mp.read_text(encoding="utf-8"))
    start_utc = str(base_meta.get("start_utc"))

    eff_map = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT) if c.symbol.upper() == "BTCUSDC"}
    axes = build_btc_sl_tp_grids(eff_map)

    cached_manifests: dict[str, Path] = {}
    missing_by_worker: dict[str, list[dict[str, Any]]] = {
        "worker_sl_rem": [],
        "worker_chase_rem": [],
    }
    worker_map = {
        "sl_buf_atr": "worker_sl_rem",
        "sl_max_atr": "worker_sl_rem",
        "sl_chase_atr": "worker_chase_rem",
        "tp_rr": "worker_chase_rem",
    }

    p_num = 0
    for ax_name in AXIS_ORDER:
        for r_idx in range(6):
            p_num += 1
            pid = f"{ax_name}_{r_idx + 1:02d}"
            found = _find_cached_manifest(tour_root, pid)
            if found is not None:
                cached_manifests[pid] = found
            else:
                ov_all = {fid: axes[ax_name][fid][3][r_idx] for fid in BTC_FLOWS}
                missing_by_worker[worker_map[ax_name]].append(
                    {
                        "point_id": pid,
                        "param_name": "point_idx",
                        "param_value": float(p_num),
                        "flows": BTC_FLOWS,
                        "symbols": ["BTCUSDc"],
                        "overrides": ov_all,
                    }
                )

    print(f"Reusing {len(cached_manifests)}/24 completed manifests; running {sum(len(v) for v in missing_by_worker.values())} remaining points...", flush=True)

    jobs: list[dict[str, Any]] = []
    for w_name, pts in missing_by_worker.items():
        if not pts:
            continue
        w_dir = tour_root / "shards" / w_name
        w_dir.mkdir(parents=True, exist_ok=True)
        sp = w_dir / "grid_spec.json"
        qth._write_json_atomic(
            sp,
            {
                "tournament_id": f"btc_28d_{w_name}",
                "grid_dir": str(w_dir / "grid"),
                "flows": BTC_FLOWS,
                "symbols": ["BTCUSDc"],
                "start_utc": start_utc,
                "in_memory": True,
                "skip_known_rejected": False,
                "points": pts,
            },
        )
        jobs.append({"worker_name": w_name, "spec_path": str(sp)})

    t_start = time.monotonic()
    worker_logs: list[dict[str, Any]] = []
    if jobs:
        with ProcessPoolExecutor(max_workers=len(jobs)) as pool:
            futs = [pool.submit(_run_worker, j) for j in jobs]
            for fut in as_completed(futs):
                w_res = fut.result()
                worker_logs.append(
                    {
                        "worker": w_res["worker_name"],
                        "duration_sec": w_res["duration_sec"],
                        "all_succeeded": w_res["all_succeeded"],
                        "cache_stats": w_res["cache_stats"],
                    }
                )
                if not w_res["all_succeeded"]:
                    raise RuntimeError(f"Worker failed: {w_res['worker_name']}")
                for pt in w_res["points"]:
                    cached_manifests[str(pt["point_id"])] = Path(pt["manifest_path"])

    trades_by_pid_fid: dict[tuple[str, str], list[dict[str, Any]]] = {}
    snap_by_pid_fid: dict[tuple[str, str], dict[str, Any]] = {}
    for pid, mp in cached_manifests.items():
        m_obj = json.loads(mp.read_text(encoding="utf-8"))
        exp_snaps = (m_obj.get("config_snapshot") or {}).get("experimental_flows") or {}
        for fid_s, s_cfg in exp_snaps.items():
            snap_by_pid_fid[(pid, str(fid_s).upper())] = s_cfg
        for tr in m_obj.get("trades") or []:
            fid_t = str(tr.get("flow_id") or "").strip().upper()
            trades_by_pid_fid.setdefault((pid, fid_t), []).append(tr)

    per_flow_summary: dict[str, dict[str, Any]] = {fid: {} for fid in BTC_FLOWS}
    approved_by_axis: dict[str, list[str]] = {ax: [] for ax in AXIS_ORDER}

    for fid in BTC_FLOWS:
        per_flow_summary[fid]["meta"] = {
            "poi_kind": eff_map[fid].poi_kind,
            "trigger_tf": eff_map[fid].trigger_tf,
            "setup_tf": eff_map[fid].setup_tf,
            "macro_tf": eff_map[fid].macro_tf,
            "live_mode": bool(eff_map[fid].live_mode),
        }
        for ax_name in AXIS_ORDER:
            p_name, cur_val, p_vals, p_ovs = axes[ax_name][fid]
            f_dir = tour_root / "per_flow" / ax_name / fid
            f_dir.mkdir(parents=True, exist_ok=True)
            for old_j in f_dir.glob("pt_*.json"):
                old_j.unlink()
            for r_idx, p_val in enumerate(p_vals):
                src_pid = f"{ax_name}_{r_idx + 1:02d}"
                pt_id = f"pt_{r_idx + 1:02d}_{p_name}_{p_val:g}"
                qth._write_json_atomic(
                    f_dir / f"{pt_id}.json",
                    {
                        "schema_version": 1,
                        "run_id": f"run_28d_{fid}_{ax_name}_{pt_id}",
                        "start_utc": start_utc,
                        "grid_point": {
                            "point_id": pt_id,
                            "param_name": p_name,
                            "param_value": float(p_val),
                            "flows": [fid],
                            "overrides": p_ovs[r_idx],
                        },
                        "config_snapshot": {
                            "experimental_flows": {
                                fid: snap_by_pid_fid.get((src_pid, fid), {})
                            }
                        },
                        "trades": trades_by_pid_fid.get((src_pid, fid), []),
                    },
                )
            ref_rep = qth.run_referee(
                base_mp,
                f_dir,
                flows=[fid],
                param_name=p_name,
                root_dir=ROOT,
            )
            if ax_name == "sl_buf_atr":
                first_ab = ref_rep["parameter_grids"][p_name][0]["ab_comparison"]
                per_flow_summary[fid]["baseline"] = first_ab["baseline"]
                per_flow_summary[fid]["baseline_wf"] = first_ab["walk_forward"]
                per_flow_summary[fid]["baseline_sl_drift"] = first_ab["sl_drift"]["baseline"]
            win = ref_rep.get("recommended_winner")
            if win is not None:
                approved_by_axis[ax_name].append(fid)
            lb_sorted = sorted(ref_rep.get("leaderboard") or [], key=lambda r: float(r["param_value"]))
            per_flow_summary[fid][ax_name] = {
                "param_name": p_name,
                "current_value": cur_val,
                "tested_values": p_vals,
                "tested_overrides": p_ovs,
                "approved_count": ref_rep.get("approved_count", 0),
                "rejected_spike_count": ref_rep.get("rejected_spike_count", 0),
                "winner": win,
                "curve": [
                    {
                        "val": r["param_value"],
                        "n": r["candidate_n"],
                        "net_r": r["candidate_net_r"],
                        "d_net_r": r["delta_net_r"],
                        "pf": r["candidate_pf"],
                        "mdd_r": r["candidate_mdd_r"],
                        "d_mdd_r": r["delta_mdd_r"],
                        "sav_sl": r["saved_sl"],
                        "clip_w": r["clipped_win"],
                        "rej_exp": r["rejected_exp_r"],
                        "wf_ok": r["walk_forward_stable"],
                        "creep_ok": r["no_new_tail_sl_creep"],
                        "p_stat": r["plateau_status"],
                        "verdict": r["verdict"],
                        "failed_gates": r["failed_gates"],
                    }
                    for r in lb_sorted
                ],
            }

    master = {
        "window_days": 28,
        "start_utc": start_utc,
        "baseline_manifest": str(base_mp),
        "total_evals": 12 * 4 * 6,
        "reused_points": 20,
        "elapsed_sec": round(time.monotonic() - t_start, 2),
        "workers": worker_logs,
        "approved_by_axis": approved_by_axis,
        "flows": per_flow_summary,
    }
    master_path = tour_root / "master_btc_sl_tp_28d.json"
    master_path.write_text(json.dumps(master, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"elapsed_sec": master["elapsed_sec"], "approved_by_axis": approved_by_axis, "workers": worker_logs}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

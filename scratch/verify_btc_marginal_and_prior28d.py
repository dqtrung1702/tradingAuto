from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor, as_completed
import json
import os
from pathlib import Path
import sys
import time
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools import quant_tournament_harness as qth
from tools.radartrading_ops.safe_patch import compare_manifests_programmatic

SUB_FLOWS = ["B1", "B2", "B3", "B4", "B7", "B11"]
RECENT_START = "2026-11-29T23:44:00+00:00"
PRIOR_START = "2026-11-01T23:44:00+00:00"

VARIANTS: dict[str, dict[str, dict[str, Any]]] = {
    "base_00": {fid: {} for fid in SUB_FLOWS},
    "var_1": {
        "B1": {"max_sl_atr": 5.00, "max_sl_chase_atr": 5.50},
        "B2": {"max_sl_atr": 2.10},
        "B3": {"max_sl_atr": 2.60},
        "B4": {"buffer_atr_mult": 0.51},
        "B7": {"buffer_atr_mult": 0.50},
        "B11": {"max_sl_atr": 3.40, "max_sl_chase_atr": 4.20},
    },
    "var_2": {
        "B1": {"max_sl_chase_atr": 6.50},
        "B2": {"buffer_atr_mult": 0.46},
        "B3": {"primary_rr": 1.36, "tp_floor": 571.2},
        "B4": {"primary_rr": 1.84, "tp_floor": 772.8, "tp_ceiling": 2116.0},
        "B7": {"primary_rr": 1.69, "tp_floor": 606.1, "tp_ceiling": 1605.5},
        "B11": {"max_sl_atr": 3.40, "max_sl_chase_atr": 4.20, "primary_rr": 1.84, "tp_floor": 772.8, "tp_ceiling": 1840.0},
    },
    "var_3": {
        "B1": {"max_sl_atr": 5.00, "max_sl_chase_atr": 6.50},
        "B2": {"buffer_atr_mult": 0.46, "max_sl_atr": 2.10},
        "B3": {"max_sl_atr": 2.60, "primary_rr": 1.36, "tp_floor": 571.2},
        "B4": {"buffer_atr_mult": 0.51, "primary_rr": 1.84, "tp_floor": 772.8, "tp_ceiling": 2116.0},
        "B7": {"buffer_atr_mult": 0.50, "primary_rr": 1.69, "tp_floor": 606.1, "tp_ceiling": 1605.5},
        "B11": {"max_sl_atr": 3.40, "max_sl_chase_atr": 4.20, "primary_rr": 1.36, "tp_floor": 571.2},
    },
    "var_4": {
        "B1": {"buffer_atr_mult": 0.65, "max_sl_atr": 5.00, "max_sl_chase_atr": 6.50},
        "B2": {"max_sl_atr": 2.10, "primary_rr": 1.48, "tp_floor": 621.6},
        "B3": {"max_sl_atr": 2.20},
        "B4": {"buffer_atr_mult": 0.51, "primary_rr": 1.36, "tp_floor": 571.2},
        "B7": {"buffer_atr_mult": 0.50, "max_sl_chase_atr": 3.20, "max_sl_atr": 3.20, "primary_rr": 1.69, "tp_floor": 606.1, "tp_ceiling": 1605.5},
        "B11": {"max_sl_atr": 3.00, "max_sl_chase_atr": 4.20},
    },
}


def _run_worker(job: dict[str, Any]) -> dict[str, Any]:
    os.environ.pop("RADAR_VECTOR_MMAP_DIR", None)
    t0 = time.monotonic()
    res = qth.run_grid(Path(job["spec_path"]), root_dir=ROOT, in_memory=True, skip_known_rejected=False)
    return {
        "name": job["name"],
        "duration_sec": round(time.monotonic() - t0, 2),
        "all_succeeded": bool(res["all_succeeded"]),
        "points": res["points"],
    }


def _slice_manifest_before(src_mp: Path, dst_mp: Path, start_iso: str, cutoff_iso: str) -> Path:
    pay = json.loads(src_mp.read_text(encoding="utf-8"))
    cut_ts = pd.to_datetime(cutoff_iso, utc=True)
    st_ts = pd.to_datetime(start_iso, utc=True)
    kept = []
    for t in pay.get("trades") or []:
        e_ts = pd.to_datetime(t.get("entry_utc"), utc=True)
        if st_ts <= e_ts < cut_ts:
            kept.append(t)
    out = {
        "schema_version": pay.get("schema_version", 1),
        "run_id": f"{pay.get('run_id', 'oos')}_prior28d",
        "start_utc": start_iso,
        "config_snapshot": pay.get("config_snapshot", {}),
        "trades": kept,
    }
    qth._write_json_atomic(dst_mp, out)
    return dst_mp


def main() -> int:
    ver_root = ROOT / "scratch" / "tournaments" / "btc_sl_tp_28d" / "marginal_and_oos28d"
    ver_root.mkdir(parents=True, exist_ok=True)

    jobs: list[dict[str, Any]] = []
    for w_name, st_utc, v_keys in (
        ("recent_28d", RECENT_START, ["base_00", "var_1", "var_2", "var_3", "var_4"]),
        ("prior_56d_raw", PRIOR_START, ["base_00", "var_1", "var_2", "var_3", "var_4"]),
    ):
        w_dir = ver_root / w_name
        w_dir.mkdir(parents=True, exist_ok=True)
        pts = []
        for idx, vk in enumerate(v_keys):
            ov = {fid: (VARIANTS[vk][fid] if VARIANTS[vk][fid] else {"enabled": True}) for fid in SUB_FLOWS}
            pts.append(
                {
                    "point_id": vk,
                    "param_name": "variant_idx",
                    "param_value": float(idx),
                    "flows": SUB_FLOWS,
                    "symbols": ["BTCUSDc"],
                    "overrides": ov,
                }
            )
        sp = w_dir / "grid_spec.json"
        qth._write_json_atomic(
            sp,
            {
                "tournament_id": f"btc_ver_{w_name}",
                "grid_dir": str(w_dir / "grid"),
                "flows": SUB_FLOWS,
                "symbols": ["BTCUSDc"],
                "start_utc": st_utc,
                "in_memory": True,
                "skip_known_rejected": False,
                "points": pts,
            },
        )
        jobs.append({"name": w_name, "spec_path": str(sp)})

    results: dict[str, dict[str, Path]] = {"recent_28d": {}, "prior_56d_raw": {}}
    with ProcessPoolExecutor(max_workers=2) as pool:
        futs = [pool.submit(_run_worker, j) for j in jobs]
        for fut in as_completed(futs):
            res = fut.result()
            if not res["all_succeeded"]:
                raise RuntimeError(f"Verification worker failed: {res['name']}")
            for pt in res["points"]:
                results[res["name"]][str(pt["point_id"])] = Path(pt["manifest_path"])

    oos_dir = ver_root / "prior_28d_oos_sliced"
    oos_dir.mkdir(parents=True, exist_ok=True)
    oos_mps: dict[str, Path] = {}
    for vk, raw_mp in results["prior_56d_raw"].items():
        oos_mps[vk] = _slice_manifest_before(raw_mp, oos_dir / f"{vk}_prior28d.json", PRIOR_START, RECENT_START)

    rec_mps = results["recent_28d"]
    report: dict[str, Any] = {"flows": {}}

    print("=== MARGINAL VALUE & DUAL <30D WINDOW (RECENT 28D vs PRIOR 28D OOS) VERIFICATION ===\n")
    for fid in SUB_FLOWS:
        report["flows"][fid] = {}
        b_rec = compare_manifests_programmatic(rec_mps["base_00"], rec_mps["base_00"], flows={fid})["baseline"]
        b_oos = compare_manifests_programmatic(oos_mps["base_00"], oos_mps["base_00"], flows={fid})["baseline"]
        print(
            f"[{fid:3s}] RECENT 28D Base: n={b_rec['n']:2d} Net={b_rec['net_r']:+6.2f}R PF={b_rec['pf']:5.2f} DD={b_rec['mdd_r']:4.2f}R | "
            f"PRIOR 28D OOS Base: n={b_oos['n']:2d} Net={b_oos['net_r']:+6.2f}R PF={b_oos['pf']:5.2f} DD={b_oos['mdd_r']:4.2f}R"
        )
        for vk in ("var_1", "var_2", "var_3", "var_4"):
            ov_f = VARIANTS[vk][fid]
            ab_rec = compare_manifests_programmatic(rec_mps["base_00"], rec_mps[vk], flows={fid})
            ab_oos = compare_manifests_programmatic(oos_mps["base_00"], oos_mps[vk], flows={fid})
            report["flows"][fid][vk] = {
                "overrides": ov_f,
                "recent_28d_manifest": str(rec_mps[vk]),
                "recent_28d_base_manifest": str(rec_mps["base_00"]),
                "recent_28d": ab_rec,
                "prior_28d_oos": ab_oos,
            }
            rec_c = ab_rec["candidate"]
            oos_c = ab_oos["candidate"]
            rec_wf = ab_rec["walk_forward"]
            oos_wf = ab_oos["walk_forward"]
            print(
                f"  {vk} {json.dumps(ov_f)}:\n"
                f"    Recent 28d : dNet={ab_rec['delta_net_r']:+6.2f}R (Net={rec_c['net_r']:+6.2f}R, PF={rec_c['pf']:5.2f}, DD={rec_c['mdd_r']:4.2f}R [{ab_rec['delta_mdd_r']:+.2f}], "
                f"H1/H2={rec_wf['candidate_h1']['net_r']:+.2f}/{rec_wf['candidate_h2']['net_r']:+.2f}R, sav/clip={ab_rec['removed']['saved_sl']}/{ab_rec['removed']['clipped_win']}, "
                f"RejExp={ab_rec['removed']['exp_r']:+.3f}R, GATES={'PASS' if ab_rec['all_gates_passed'] else 'FAIL'})\n"
                f"    Prior28dOOS: dNet={ab_oos['delta_net_r']:+6.2f}R (Net={oos_c['net_r']:+6.2f}R, PF={oos_c['pf']:5.2f}, DD={oos_c['mdd_r']:4.2f}R [{ab_oos['delta_mdd_r']:+.2f}], "
                f"H1/H2={oos_wf['candidate_h1']['net_r']:+.2f}/{oos_wf['candidate_h2']['net_r']:+.2f}R, sav/clip={ab_oos['removed']['saved_sl']}/{ab_oos['removed']['clipped_win']}, "
                f"RejExp={ab_oos['removed']['exp_r']:+.3f}R, GATES={'PASS' if ab_oos['all_gates_passed'] else 'FAIL'})"
            )
        print()

    (ver_root / "verification_report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())

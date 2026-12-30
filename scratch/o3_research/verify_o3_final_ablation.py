from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import replace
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

from app.experimental_flows import resolve_effective_flow_configs
from app.vector_core import MmapBundle
from scratch.o3_research.run_o3_phase3_plateau import (
    OUT_ROOT,
    W_17M,
    W_1Y,
    W_AUG15,
    W_END,
    W_TICK,
    _atomic_write_json,
    _attach_env,
    _export_mmap,
    _install_memoizer,
    _run_cfg,
    _save_light_manifest,
    _stats,
)
from tools.quant_tournament_harness import evaluate_plateau_series
from tools.radartrading_ops import compare_manifests_programmatic


def _worker_run_variant(task: dict[str, Any]) -> dict[str, Any]:
    _install_memoizer()
    label: str = task["label"]
    ov: dict[str, Any] = task["ov"]
    mmap_17m = Path(task["mmap_17m"])
    mmap_aug = Path(task["mmap_aug"])
    mmap_tick = Path(task["mmap_tick"])
    manifests_dir = Path(task["manifests_dir"])

    cfgs = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    cfg = replace(cfgs["O3"], **ov)

    f_17m, s_17m, nw_17m = _attach_env(mmap_17m)
    f_aug, s_aug, nw_aug = _attach_env(mmap_aug)
    f_tick, s_tick, nw_tick = _attach_env(mmap_tick)

    t_17m = _run_cfg(cfg, f_17m, s_17m, nw_17m, W_17M)
    t_aug = _run_cfg(cfg, f_aug, s_aug, nw_aug, W_AUG15)
    t_tick = _run_cfg(cfg, f_tick, s_tick, nw_tick, W_TICK)

    mp_17m = _save_light_manifest(manifests_dir / "17m" / f"{label}.json", W_17M, cfg, t_17m, grid_meta=task.get("grid_meta"))
    mp_aug = _save_light_manifest(manifests_dir / "aug15" / f"{label}.json", W_AUG15, cfg, t_aug, grid_meta=task.get("grid_meta"))
    mp_tick = _save_light_manifest(manifests_dir / "tick95d" / f"{label}.json", W_TICK, cfg, t_tick, grid_meta=task.get("grid_meta"))

    return {
        "label": label,
        "ov": ov,
        "grid_meta": task.get("grid_meta"),
        "mp_17m": str(mp_17m),
        "mp_aug": str(mp_aug),
        "mp_tick": str(mp_tick),
        "s_tick95d": _stats(t_tick, W_TICK, W_END),
        "s_aug15": _stats(t_aug, W_AUG15, W_END),
        "s_1y": _stats(t_17m, W_1Y, W_END),
        "s_oos26": _stats(t_17m, W_1Y, W_AUG15 - pd.Timedelta(seconds=1)),
        "s_oos25": _stats(t_17m, W_17M, W_1Y - pd.Timedelta(seconds=1)),
        "s_17m": _stats(t_17m, W_17M, W_END),
    }


def main() -> int:
    t0 = time.monotonic()
    mmap_17m = _export_mmap(W_17M, "p4_17m")
    mmap_aug = _export_mmap(W_AUG15, "p4_aug15")
    mmap_tick = _export_mmap(W_TICK, "p4_tick95d")
    manifests_dir = OUT_ROOT / "phase4_manifests"

    mp_base_aug = sorted((OUT_ROOT / "baseline_aug15").glob("run_*.json"))[-1]
    mp_base_tick = sorted((OUT_ROOT / "baseline_tick95d").glob("run_*.json"))[-1]

    try:
        base_5m_nymex = {
            "trigger_tf": "5min",
            "setup_tf": "15min",
            "macro_tf": "1h",
            "session_start_utc": 12,
            "session_end_utc": 20,
        }
        tasks: list[dict[str, Any]] = [
            {
                "label": "step0_base_15m1h4h",
                "ov": {},
            },
            {
                "label": "step1_tf_5m15m1h_raw",
                "ov": {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"},
            },
            {
                "label": "step2_tf_plus_nymex12_20",
                "ov": dict(base_5m_nymex),
            },
            {
                "label": "step3a_nymex_chase2.5",
                "ov": {**base_5m_nymex, "max_chase_atr": 2.5},
            },
            {
                "label": "step3b_nymex_ret16",
                "ov": {**base_5m_nymex, "retest_window_bars": 16},
            },
            {
                "label": "step3c_nymex_chase2.5_ret16",
                "ov": {**base_5m_nymex, "max_chase_atr": 2.5, "retest_window_bars": 16},
            },
        ]
        chase_vals = [1.8, 2.0, 2.25, 2.5, 2.75, 3.0, 3.5]
        for cv in chase_vals:
            tasks.append(
                {
                    "label": f"chase_grid_{cv:g}",
                    "ov": {**base_5m_nymex, "max_chase_atr": float(cv)},
                    "grid_meta": {"point_id": f"O3_chase_{cv:g}", "param_name": "max_chase_atr", "param_value": float(cv)},
                }
            )

        for tk in tasks:
            tk["mmap_17m"] = str(mmap_17m)
            tk["mmap_aug"] = str(mmap_aug)
            tk["mmap_tick"] = str(mmap_tick)
            tk["manifests_dir"] = str(manifests_dir)

        results: dict[str, dict[str, Any]] = {}
        with ProcessPoolExecutor(max_workers=4) as pool:
            futs = [pool.submit(_worker_run_variant, tk) for tk in tasks]
            for fut in as_completed(futs):
                r = fut.result()
                results[r["label"]] = r
                print(f"[DONE] {r['label']} at {time.monotonic() - t0:.1f}s", flush=True)

        print("\n================ 1. MARGINAL VALUE ABLATION LADDER ================")
        ablation_keys = [
            "step0_base_15m1h4h",
            "step1_tf_5m15m1h_raw",
            "step2_tf_plus_nymex12_20",
            "step3a_nymex_chase2.5",
            "step3b_nymex_ret16",
            "step3c_nymex_chase2.5_ret16",
        ]
        for k in ablation_keys:
            r = results[k]
            st, sa, sy, sm, o26, o25 = r["s_tick95d"], r["s_aug15"], r["s_1y"], r["s_17m"], r["s_oos26"], r["s_oos25"]
            print(
                f"  {k:28s} | TICK95D: n={st['n']:2d} Net={st['net_r']:+6.2f}R PF={st['pf']:4.2f} DD={st['mdd_r']:4.2f} (100%Tick) "
                f"|| AUG15: n={sa['n']:2d} Net={sa['net_r']:+6.2f}R PF={sa['pf']:4.2f} WR={sa['wr_pct']:4.1f}% DD={sa['mdd_r']:4.2f} "
                f"|| 1Y: n={sy['n']:2d} Net={sy['net_r']:+6.2f}R PF={sy['pf']:4.2f} "
                f"|| OOS26={o26['net_r']:+5.2f}R(PF={o26['pf']:4.2f}) OOS25={o25['net_r']:+5.2f}R(PF={o25['pf']:4.2f}) "
                f"|| 17M: n={sm['n']:3d} Net={sm['net_r']:+6.2f}R PF={sm['pf']:4.2f} DD={sm['mdd_r']:4.2f} (B={sm['buy_r']:+5.1f}/S={sm['sell_r']:+5.1f})"
            )

        print("\n================ 2. PAIRWISE A/B MARGINAL GATES (STEP-BY-STEP) ================")
        pairs = [
            ("Step1(5m15m1h) -> Step2(+NYMEX 12-20) [17M]", results["step1_tf_5m15m1h_raw"]["mp_17m"], results["step2_tf_plus_nymex12_20"]["mp_17m"]),
            ("Step1(5m15m1h) -> Step2(+NYMEX 12-20) [TICK95D]", results["step1_tf_5m15m1h_raw"]["mp_tick"], results["step2_tf_plus_nymex12_20"]["mp_tick"]),
            ("Step2(NYMEX) -> Step3a(+chase=2.5) [17M]", results["step2_tf_plus_nymex12_20"]["mp_17m"], results["step3a_nymex_chase2.5"]["mp_17m"]),
            ("Step2(NYMEX) -> Step3a(+chase=2.5) [AUG15]", results["step2_tf_plus_nymex12_20"]["mp_aug"], results["step3a_nymex_chase2.5"]["mp_aug"]),
            ("Step2(NYMEX) -> Step3a(+chase=2.5) [TICK95D]", results["step2_tf_plus_nymex12_20"]["mp_tick"], results["step3a_nymex_chase2.5"]["mp_tick"]),
            ("Step3a(chase=2.5) -> Step3c(+ret=16) [17M]", results["step3a_nymex_chase2.5"]["mp_17m"], results["step3c_nymex_chase2.5_ret16"]["mp_17m"]),
            ("Base(15m1h4h) -> Step2(5m15m1h NYMEX) [AUG15]", str(mp_base_aug), results["step2_tf_plus_nymex12_20"]["mp_aug"]),
            ("Base(15m1h4h) -> Step2(5m15m1h NYMEX) [TICK95D]", str(mp_base_tick), results["step2_tf_plus_nymex12_20"]["mp_tick"]),
            ("Base(15m1h4h) -> Step3a(NYMEX+chase2.5) [AUG15]", str(mp_base_aug), results["step3a_nymex_chase2.5"]["mp_aug"]),
            ("Base(15m1h4h) -> Step3a(NYMEX+chase2.5) [TICK95D]", str(mp_base_tick), results["step3a_nymex_chase2.5"]["mp_tick"]),
        ]
        ab_summary: dict[str, Any] = {}
        for title, p_a, p_b in pairs:
            ab = compare_manifests_programmatic(Path(p_a), Path(p_b), flows={"O3"})
            ab_summary[title] = ab
            print(
                f"  {title:50s} | dNet={ab['delta_net_r']:+6.2f}R dDD={ab['delta_mdd_r']:+5.2f}R "
                f"| Rem={ab['removed']['n']:2d}(S/C={ab['removed']['saved_sl']}/{ab['removed']['clipped_win']}, RejE={ab['removed']['exp_r']:+6.3f}) "
                f"| Add={ab['added']['n']:2d}(W/SL={ab['added']['added_win']}/{ab['added']['added_sl']}, AddE={ab['added']['exp_r']:+6.3f}) "
                f"| WF={str(ab['walk_forward_stable']):<5s} TailOK={str(ab['no_new_tail_sl_creep']):<5s} ALL_GATES={ab['all_gates_passed']}"
            )

        print("\n================ 3. RIGHT-HAND PLATEAU OF max_chase_atr [1.8 .. 3.5] ================")
        pts_aug: list[dict[str, Any]] = []
        pts_tick: list[dict[str, Any]] = []
        for cv in chase_vals:
            r = results[f"chase_grid_{cv:g}"]
            ab_a = compare_manifests_programmatic(mp_base_aug, Path(r["mp_aug"]), flows={"O3"})
            ab_t = compare_manifests_programmatic(mp_base_tick, Path(r["mp_tick"]), flows={"O3"})
            pts_aug.append(
                {
                    "point_id": f"O3_chase_{cv:g}",
                    "param_name": "max_chase_atr",
                    "param_value": float(cv),
                    "manifest_path": r["mp_aug"],
                    "window_aligned": True,
                    "ab_comparison": ab_a,
                    "r": r,
                }
            )
            pts_tick.append(
                {
                    "point_id": f"O3_chase_{cv:g}",
                    "param_name": "max_chase_atr",
                    "param_value": float(cv),
                    "manifest_path": r["mp_tick"],
                    "window_aligned": True,
                    "ab_comparison": ab_t,
                }
            )
        plat_a = evaluate_plateau_series(pts_aug, min_span=3)
        plat_t = evaluate_plateau_series(pts_tick, min_span=3)
        for pa, pt in zip(plat_a, plat_t):
            r = pa["r"]
            st, sa, sy, sm, o26, o25 = r["s_tick95d"], r["s_aug15"], r["s_1y"], r["s_17m"], r["s_oos26"], r["s_oos25"]
            print(
                f"  chase={pa['param_value']:<4g} | TICK95D: n={st['n']:2d} Net={st['net_r']:+5.2f}R PF={st['pf']:4.2f} DD={st['mdd_r']:4.2f} [{pt['plateau_status']}:{pt['contiguous_span_len']}] "
                f"|| AUG15: n={sa['n']:2d} Net={sa['net_r']:+5.2f}R PF={sa['pf']:4.2f} DD={sa['mdd_r']:4.2f} TickCov={sa['tick_cov']:4.1f}% [{pa['plateau_status']}:{pa['contiguous_span_len']}] "
                f"|| 1Y={sy['net_r']:+6.2f}R(PF={sy['pf']:4.2f}) || OOS26={o26['net_r']:+5.2f}R OOS25={o25['net_r']:+5.2f}R "
                f"|| 17M: n={sm['n']:2d} Net={sm['net_r']:+6.2f}R PF={sm['pf']:4.2f} DD={sm['mdd_r']:4.2f} (B={sm['buy_r']:+4.1f}/S={sm['sell_r']:+4.1f})"
            )

        _atomic_write_json(OUT_ROOT / "phase4_ablation_report.json", {"results": results, "ab_summary": ab_summary})
        print(f"\n[DONE PHASE 4] Elapsed={time.monotonic() - t0:.1f}s", flush=True)
    finally:
        MmapBundle.cleanup(mmap_17m)
        MmapBundle.cleanup(mmap_aug)
        MmapBundle.cleanup(mmap_tick)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

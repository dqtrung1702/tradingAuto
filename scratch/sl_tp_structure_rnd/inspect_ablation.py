from __future__ import annotations

import json
from pathlib import Path
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.experimental_flows import resolve_effective_flow_configs
from tools.radartrading_ops.safe_patch import compare_manifests_programmatic

EXP = ROOT / "scratch" / "sl_tp_structure_rnd"
FLOWS = [
    "X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11",
    "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12",
]
VARIANTS = (
    "v1_sl_strict_nonclamp",
    "v1b_sl_geom_deinflate",
    "v2_tp_clear_path_dol",
    "v3_full_indep_sl_dol",
    "v4_sl_shield_only",
    "v4_tp_tiered_dol_only",
    "v4_full_indep_sl_dol",
)


def main() -> None:
    cfgs = {x.flow_id: x.poi_kind for x in resolve_effective_flow_configs()}
    cross_table: dict[str, dict[str, dict[str, Any]]] = {}

    for win in ("45d", "90d"):
        b_list = sorted((EXP / f"v0_baseline_{win}").glob("run_*.json"))
        if not b_list:
            continue
        b = b_list[-1]
        for vname in VARIANTS:
            c_list = sorted((EXP / f"{vname}_{win}").glob("run_*.json"))
            if not c_list:
                continue
            c = c_list[-1]
            r_all = compare_manifests_programmatic(b, c, flows=set(FLOWS))
            print(
                f"\n=== {vname} ({win}) | ALL_23 dNet={r_all['delta_net_r']:+.2f}R "
                f"| PF {r_all['baseline']['pf']:.2f}->{r_all['candidate']['pf']:.2f} "
                f"| WR {r_all['baseline']['wr_pct']:.1f}%->{r_all['candidate']['wr_pct']:.1f}% "
                f"| dMDD={r_all['delta_mdd_r']:+.2f}R | RejExp={r_all['removed']['expectancy_r']:+.3f}R ==="
            )
            for f in FLOWS:
                r = compare_manifests_programmatic(b, c, flows={f})
                cross_table.setdefault(f, {}).setdefault(vname, {})[win] = r
                bm, cm = r["baseline"], r["candidate"]
                if abs(r["delta_net_r"]) > 0.01 or bm["n"] != cm["n"]:
                    wf = r["walk_forward"]
                    dh1 = wf["candidate_h1"]["net_r"] - wf["baseline_h1"]["net_r"]
                    dh2 = wf["candidate_h2"]["net_r"] - wf["baseline_h2"]["net_r"]
                    print(
                        f"  {f:4s} ({cfgs[f]:20s}) | PASS={str(r['all_gates_passed']):5s} "
                        f"| n:{bm['n']:2d}->{cm['n']:2d} | Net:{bm['net_r']:+6.2f}->{cm['net_r']:+6.2f} ({r['delta_net_r']:+6.2f}R) "
                        f"| PF:{bm['pf']:4.2f}->{cm['pf']:4.2f} | WR:{bm['wr_pct']:4.1f}->{cm['wr_pct']:4.1f}% "
                        f"| dMDD:{r['delta_mdd_r']:+5.2f} | RejExp:{r['removed']['expectancy_r']:+6.3f} "
                        f"| H1:{dh1:+5.2f} H2:{dh2:+5.2f} | CreepOK={r['no_new_tail_sl_creep']}"
                    )

    print("\n================ CROSS-WINDOW 45D + 90D WINNERS (5/5 GATES ON BOTH) ================")
    for f in FLOWS:
        for vname in ("v4_sl_shield_only", "v4_tp_tiered_dol_only", "v4_full_indep_sl_dol"):
            d = cross_table.get(f, {}).get(vname, {})
            if "45d" in d and "90d" in d:
                r45, r90 = d["45d"], d["90d"]
                if r45["all_gates_passed"] and r90["all_gates_passed"]:
                    print(
                        f"  WINNER {f:4s} ({cfgs[f]:20s}) [{vname:22s}] "
                        f"| 45d: {r45['delta_net_r']:+5.2f}R (PF {r45['baseline']['pf']:.2f}->{r45['candidate']['pf']:.2f}) "
                        f"| 90d: {r90['delta_net_r']:+5.2f}R (PF {r90['baseline']['pf']:.2f}->{r90['candidate']['pf']:.2f})"
                    )

    (EXP / "cross_window_matrix.json").write_text(
        json.dumps(
            {
                f: {
                    v: {
                        w: {
                            "pass": r["all_gates_passed"],
                            "delta_net_r": r["delta_net_r"],
                            "delta_mdd_r": r["delta_mdd_r"],
                            "base_pf": r["baseline"]["pf"],
                            "cand_pf": r["candidate"]["pf"],
                            "rej_exp": round(float(r["removed"]["expectancy_r"]), 3),
                        }
                        for w, r in wd.items()
                    }
                    for v, wd in vd.items()
                }
                for f, vd in cross_table.items()
            },
            indent=2,
        ),
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()

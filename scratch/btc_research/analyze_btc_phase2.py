from __future__ import annotations

import json
from pathlib import Path
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scratch" / "btc_research") not in sys.path:
    sys.path.insert(0, str(ROOT / "scratch" / "btc_research"))

import btc_engine as be


def main() -> int:
    p1_path = be.OUT_ROOT / "phase1_xray_report.json"
    p2_path = be.OUT_ROOT / "phase2_6window_plateau_report.json"
    if not p1_path.exists() or not p2_path.exists():
        raise FileNotFoundError("Missing phase1 or phase2 report JSON")

    p1 = json.loads(p1_path.read_text(encoding="utf-8"))
    p2 = json.loads(p2_path.read_text(encoding="utf-8"))

    print(f"=== PHASE 1 CLI vs MMAP 1:1 PARITY: {p1['all_parity_ok']} ===")
    for fid in be.BTC_FLOWS:
        eff_r = p1["results"][f"{fid}_effective"]
        a, y, oh1 = eff_r["aug15_exact"], eff_r["full_1y_2026"], eff_r["oos_h1_2026"]
        print(
            f"  [EFF {fid:3s}] ({eff_r['tfs']:13s}) | "
            f"Aug15: n={a['n']:2d} {a['net_r']:+6.2f}R PF={a['pf']:4.2f} DD={a['mdd_r']:5.2f}R ({a['sl_drift_status']}) | "
            f"1Y26: n={y['n']:3d} {y['net_r']:+6.2f}R PF={y['pf']:4.2f} DD={y['mdd_r']:5.2f}R (B/S={y['buy_r']:+.1f}/{y['sell_r']:+.1f}) | "
            f"OOSH1: n={oh1['n']:2d} {oh1['net_r']:+6.2f}R PF={oh1['pf']:4.2f}"
        )

    by_flow: dict[str, list[tuple[str, dict[str, Any]]]] = {}
    for sid, sdata in sorted(p2.items()):
        by_flow.setdefault(str(sdata["flow_id"]), []).append((sid, sdata))

    scored_out: dict[str, Any] = {}
    for fid in be.BTC_FLOWS:
        print(f"\n==================== FLOW {fid} ====================")
        f_series = by_flow.get(fid, [])
        scored_out[fid] = {}
        for sid, sdata in f_series:
            print(
                f"  Series {sid} (param={sdata['param_name']} | "
                f"EffSpan Aug/1Y={sdata['eff_aug_plateau_span']}/{sdata['eff_1y_plateau_span']} | "
                f"AncSpan Aug/1Y={sdata['anc_aug_plateau_span']}/{sdata['anc_1y_plateau_span']} | "
                f"HealthySpan={sdata['multi_window_healthy_span']})"
            )
            pts_out = []
            for pt in sdata["points"]:
                a = pt["aug15"]
                r45 = pt["recent45d"]
                y = pt["full1y"]
                oh1 = pt["oos_h1_2026"]
                oq1 = pt["oos_q1_2026"]
                oq2 = pt["oos_q2_2026"]
                ge = pt["ab_vs_eff"]
                ga = pt["ab_vs_anc"]
                g1e = pt["ab_1y_vs_eff"]
                g1a = pt["ab_1y_vs_anc"]
                print(
                    f"    val={str(pt['param_val']):15s} ({pt['tfs']:13s}) | "
                    f"Aug15: n={a['n']:2d} {a['net_r']:+6.2f}R PF={a['pf']:4.2f} DD={a['mdd_r']:5.2f}R (H1/H2={a['h1_r']:+5.1f}/{a['h2_r']:+5.1f}) | "
                    f"45d={r45['net_r']:+5.1f}R | "
                    f"1Y26: n={y['n']:3d} {y['net_r']:+6.2f}R PF={y['pf']:4.2f} DD={y['mdd_r']:5.2f}R (B/S={y['buy_r']:+.1f}/{y['sell_r']:+.1f}) | "
                    f"OOSH1={oh1['net_r']:+6.2f}R (Q1/Q2={oq1['net_r']:+5.1f}/{oq2['net_r']:+5.1f}) | "
                    f"Gates(AugE/1YE/AugA/1YA)={int(ge['all_gates_passed'])}/{int(g1e['all_gates_passed'])}/{int(ga['all_gates_passed'])}/{int(g1a['all_gates_passed'])} "
                    f"Rej1YE={g1e['saved_sl']}SL/{g1e['clipped_win']}W({g1e['rejected_exp_r']:+.2f})"
                )
                pts_out.append(
                    {
                        "param_val": pt["param_val"],
                        "tfs": pt["tfs"],
                        "aug15_net_r": a["net_r"],
                        "aug15_pf": a["pf"],
                        "aug15_dd": a["mdd_r"],
                        "full1y_net_r": y["net_r"],
                        "full1y_pf": y["pf"],
                        "full1y_dd": y["mdd_r"],
                        "oosh1_net_r": oh1["net_r"],
                        "gates_aug_eff": ge["all_gates_passed"],
                        "gates_1y_eff": g1e["all_gates_passed"],
                        "gates_aug_anc": ga["all_gates_passed"],
                        "gates_1y_anc": g1a["all_gates_passed"],
                    }
                )
            scored_out[fid][sid] = {
                "eff_aug_span": sdata["eff_aug_plateau_span"],
                "eff_1y_span": sdata["eff_1y_plateau_span"],
                "anc_aug_span": sdata["anc_aug_plateau_span"],
                "anc_1y_span": sdata["anc_1y_plateau_span"],
                "healthy_span": sdata["multi_window_healthy_span"],
                "points": pts_out,
            }

    be.atomic_write_json(be.OUT_ROOT / "phase2_scored_summary.json", scored_out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

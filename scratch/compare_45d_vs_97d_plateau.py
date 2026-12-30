from __future__ import annotations

import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.radartrading_ops.roster_ssot import check_open_positions_for_flow, get_flow_catalog_descriptors


def main() -> None:
    p45 = ROOT / "scratch" / "tournaments" / "plateau_45d_all34" / "master_plateau_summary.json"
    p97 = ROOT / "scratch" / "tournaments" / "plateau_97d_sub10" / "master_plateau_summary.json"
    d45 = json.loads(p45.read_text(encoding="utf-8"))
    d97 = json.loads(p97.read_text(encoding="utf-8"))

    print("=== 97-DAY vs 45-DAY SIDE-BY-SIDE CROSS-VALIDATION (10 CANDIDATE & WEAK FLOWS) ===\n")
    catalog = get_flow_catalog_descriptors(ROOT)
    for fid in sorted(d97["flows"].keys()):
        f45 = d45["flows"][fid]
        f97 = d97["flows"][fid]
        open_pos = check_open_positions_for_flow(fid, root_dir=ROOT, catalog=catalog)
        b45 = f45["baseline"]
        b97 = f97["baseline"]
        dr45 = f45["baseline_sl_drift"]["drift_status"]
        dr97 = f97["baseline_sl_drift"]["drift_status"]
        print(
            f"[{fid:3s}] {f97['symbol']:7s} | {f97['poi_kind']:20s} | open_pos={len(open_pos)} | "
            f"45d Base: n={b45['n']:2d} Net={b45['net_r']:+6.2f}R PF={b45['pf']:5.2f} DD={b45['mdd_r']:5.2f}R ({dr45}) | "
            f"97d Base: n={b97['n']:2d} Net={b97['net_r']:+6.2f}R PF={b97['pf']:5.2f} DD={b97['mdd_r']:5.2f}R ({dr97})"
        )
        for ax in ("axis_a", "axis_b"):
            a45 = f45[ax]
            a97 = f97[ax]
            w45 = a45["winner"]
            w97 = a97["winner"]
            w45_txt = (
                f"{w45['param_value']:g} (dNet={w45['delta_net_r']:+.2f}R, dDD={w45['delta_mdd_r']:+.2f}R, span={w45['contiguous_span_len']} {w45['plateau_range']}, sav/clip={w45['saved_sl']}/{w45['clipped_win']}, RejExp={w45['rejected_exp_r']:+.3f}R)"
                if w45
                else "NONE"
            )
            w97_txt = (
                f"{w97['param_value']:g} (dNet={w97['delta_net_r']:+.2f}R, dDD={w97['delta_mdd_r']:+.2f}R, span={w97['contiguous_span_len']} {w97['plateau_range']}, sav/clip={w97['saved_sl']}/{w97['clipped_win']}, RejExp={w97['rejected_exp_r']:+.3f}R, drift={w97['candidate_sl_drift_status']})"
                if w97
                else "NONE"
            )
            print(f"  {ax.upper()} ({a97['param_name']} cur={a97['current_value']}):")
            print(f"    45d Win: {w45_txt}")
            print(
                "    45d Crv: "
                + " | ".join(
                    f"{s['val']:g}:{s['dnet_r']:+.2f}R(n={s['n']},PF={s['pf']:.2f},DD={s['mdd_r']:.2f},H1/H2={s['h1_net_r']:+.1f}/{s['h2_net_r']:+.1f},{s['status'][:11]})"
                    for s in a45["series"]
                )
            )
            print(f"    97d Win: {w97_txt}")
            print(
                "    97d Crv: "
                + " | ".join(
                    f"{s['val']:g}:{s['dnet_r']:+.2f}R(n={s['n']},PF={s['pf']:.2f},DD={s['mdd_r']:.2f},H1/H2={s['h1_net_r']:+.1f}/{s['h2_net_r']:+.1f},{s['status'][:11]})"
                    for s in a97["series"]
                )
            )
        print()


if __name__ == "__main__":
    main()

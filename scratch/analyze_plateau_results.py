from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    p45 = ROOT / "scratch" / "tournaments" / "plateau_45d_all34" / "master_plateau_summary.json"
    s97 = ROOT / "scratch" / "tournaments" / "plateau_97d_all34" / "scout_briefs.json"
    d45 = json.loads(p45.read_text(encoding="utf-8"))
    d97 = json.loads(s97.read_text(encoding="utf-8"))
    m97_by_fid = {x["flow_id"]: x for x in d97["selected_flows"]}

    print(f"=== 34-FLOW PLATEAU TOURNAMENT OVERVIEW (45d evals={d45['total_evaluations']}) ===")
    print(f"45d 5/5-Gate Approved Flows ({len(d45['approved_flows'])}): {d45['approved_flows']}\n")

    for fid, info in sorted(d45["flows"].items()):
        bm = info["baseline"]
        bdr = info["baseline_sl_drift"]
        m97 = m97_by_fid[fid]["metrics"]
        dr97 = m97_by_fid[fid]["manifest_sl_drift"]
        aa = info["axis_a"]
        ab = info["axis_b"]
        wa = aa["winner"]
        wb = ab["winner"]

        wa_str = (
            f"WIN:{aa['param_name']}={wa['param_value']:g} (dNet={wa['delta_net_r']:+.2f}R, dDD={wa['delta_mdd_r']:+.2f}R, span={wa['contiguous_span_len']} {wa['plateau_range']}, RejExp={wa['rejected_exp_r']:+.3f}R, savSL/clipW={wa['saved_sl']}/{wa['clipped_win']})"
            if wa
            else f"NONE (cur={aa['current_value']}, spikes={aa['rejected_spike_count']}, max_dNet={max(s['dnet_r'] for s in aa['series']):+.2f}R)"
        )
        wb_str = (
            f"WIN:{ab['param_name']}={wb['param_value']:g} (dNet={wb['delta_net_r']:+.2f}R, dDD={wb['delta_mdd_r']:+.2f}R, span={wb['contiguous_span_len']} {wb['plateau_range']}, RejExp={wb['rejected_exp_r']:+.3f}R, savSL/clipW={wb['saved_sl']}/{wb['clipped_win']})"
            if wb
            else f"NONE (cur={ab['current_value']}, spikes={ab['rejected_spike_count']}, max_dNet={max(s['dnet_r'] for s in ab['series']):+.2f}R)"
        )
        print(
            f"[{fid:3s}] {info['symbol']:7s} | {info['poi_kind']:20s} | mode={'LIVE' if info['live_mode'] else 'PAPER':5s} | "
            f"45d: n={bm['n']:2d} Net={bm['net_r']:+6.2f}R PF={bm['pf']:5.2f} DD={bm['mdd_r']:5.2f}R ({bdr['drift_status']}) | "
            f"97d: n={m97['n']:2d} Net={m97['net_r']:+6.2f}R PF={m97['pf']:5.2f} DD={m97['max_dd_r']:5.2f}R ({dr97.get('drift_status')})"
        )
        print(f"      Axis-A ({aa['param_name']} cur={aa['current_value']}): {wa_str}")
        print(
            "             curve: "
            + " | ".join(f"{s['val']:g}:{s['dnet_r']:+.2f}R(n={s['n']},{s['status'][:12]})" for s in aa["series"])
        )
        print(f"      Axis-B ({ab['param_name']} cur={ab['current_value']}): {wb_str}")
        print(
            "             curve: "
            + " | ".join(f"{s['val']:g}:{s['dnet_r']:+.2f}R(n={s['n']},{s['status'][:12]})" for s in ab["series"])
        )


if __name__ == "__main__":
    main()

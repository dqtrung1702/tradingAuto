from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BTC_FLOWS = ["B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12"]
AXIS_ORDER = ("sl_buf_atr", "sl_max_atr", "sl_chase_atr", "tp_rr")


def main() -> None:
    mp = ROOT / "scratch" / "tournaments" / "btc_sl_tp_28d" / "master_btc_sl_tp_28d.json"
    data = json.loads(mp.read_text(encoding="utf-8"))
    print(f"=== BTC 28D ATR SL & TP PLATEAU TOURNAMENT (evals={data['total_evals']}, elapsed={data['elapsed_sec']}s) ===")
    print(f"5/5-Gate Approved by Axis: {data['approved_by_axis']}\n")

    flows = data["flows"]
    for fid in BTC_FLOWS:
        f = flows[fid]
        meta = f["meta"]
        bm = f["baseline"]
        bwf = f["baseline_wf"]
        bdr = f["baseline_sl_drift"]
        mode = "LIVE " if meta["live_mode"] else "PAPER"
        print(
            f"[{fid:3s}] {mode} | {meta['poi_kind']:20s} ({meta['trigger_tf']}/{meta['setup_tf']}/{meta['macro_tf']}) | "
            f"Base 28d: n={bm['n']:2d} Net={bm['net_r']:+6.2f}R PF={bm['pf']:5.2f} WR={bm['wr_pct']:4.1f}% DD={bm['mdd_r']:4.2f}R "
            f"(H1/H2={bwf['baseline_h1']['net_r']:+.2f}/{bwf['baseline_h2']['net_r']:+.2f}R, {bdr['drift_status']})"
        )
        for ax in AXIS_ORDER:
            ad = f[ax]
            win = ad["winner"]
            win_s = (
                f"WIN:{win['param_value']} (dNet={win['delta_net_r']:+.2f}R, dDD={win['delta_mdd_r']:+.2f}R, "
                f"span={win['contiguous_span_len']} {win['plateau_range']}, sav/clip={win['saved_sl']}/{win['clipped_win']}, RejExp={win['rejected_exp_r']:+.3f}R)"
                if win
                else f"NONE (spikes={ad['rejected_spike_count']})"
            )
            crv_parts = []
            for c in ad["curve"]:
                tag = "PASS" if c["verdict"] == "APPROVED" else c["p_stat"].replace("REJECTED_", "REJ_")[:8]
                crv_parts.append(f"{c['val']:g}:{c['d_net_r']:+.2f}R(n={c['n']},PF={c['pf']:.2f},DD={c['mdd_r']:.2f},{tag})")
            print(f"  {ax:12s} ({ad['param_name']} cur={ad['current_value']}): {win_s}")
            print(f"    curve: {' | '.join(crv_parts)}")
        print()


if __name__ == "__main__":
    main()

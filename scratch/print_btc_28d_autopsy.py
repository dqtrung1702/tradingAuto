from __future__ import annotations

import json
from pathlib import Path
import numpy as np

ROOT = Path(__file__).resolve().parents[1]
BTC_FLOWS = ["B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12"]


def calc_stats(rows: list[dict]) -> tuple[int, float, float, float, float]:
    n = len(rows)
    if n == 0:
        return 0, 0.0, 0.0, 0.0, 0.0
    rs = [float(r.get("r_mult") or 0.0) for r in rows]
    net = sum(rs)
    pos = sum(x for x in rs if x > 0)
    neg = abs(sum(x for x in rs if x < 0))
    pf = (pos / neg) if neg > 0 else (99.0 if pos > 0 else 0.0)
    wr = 100.0 * sum(1 for x in rs if x > 0) / n
    eq = 0.0
    pk = 0.0
    mdd = 0.0
    for x in rs:
        eq += x
        if eq > pk:
            pk = eq
        if pk - eq > mdd:
            mdd = pk - eq
    return n, net, pf, wr, mdd


def main() -> None:
    aut_path = ROOT / "scratch" / "tournaments" / "btc_sl_tp_28d" / "autopsy_28d.json"
    aut = json.loads(aut_path.read_text(encoding="utf-8"))
    trades = aut.get("trades_enriched") or []
    drifts = (aut.get("sl_drift") or {}).get("by_flow") or {}
    print(f"OVERALL 28D BTC: {aut.get('overall')} | pathologies={aut.get('sl_pathology_counts')}\n")
    for fid in BTC_FLOWS:
        ft = [t for t in trades if t.get("flow_id") == fid]
        n, net, pf, wr, mdd = calc_stats(ft)
        _, h1_net, _, _, _ = calc_stats([t for t in ft if t.get("wf_half") == "Half-1"])
        _, h2_net, _, _, _ = calc_stats([t for t in ft if t.get("wf_half") == "Half-2"])
        sls = [t for t in ft if t.get("outcome") == "SL"]
        tps = [t for t in ft if t.get("outcome") == "TP"]
        trs = [t for t in ft if t.get("outcome") in ("TRAIL", "BE")]
        p_cnt: dict[str, int] = {}
        for t in sls:
            k = str(t.get("sl_pathology") or "NONE")
            p_cnt[k] = p_cnt.get(k, 0) + 1
        sl_mfes = [round(float(t.get("mfe_r") or 0.0), 2) for t in sls]
        all_mfes = [float(t.get("mfe_r") or 0.0) for t in ft]
        med_mfe = float(np.median(all_mfes)) if all_mfes else 0.0
        p75_mfe = float(np.percentile(all_mfes, 75)) if all_mfes else 0.0
        dr_st = (drifts.get(fid) or {}).get("drift_status", "N/A")
        print(
            f"[{fid:3s}] n={n:2d} (TP={len(tps)} TR/BE={len(trs)} SL={len(sls)}) | "
            f"Net={net:+6.2f}R PF={pf:5.2f} WR={wr:4.1f}% DD={mdd:4.2f}R | "
            f"H1/H2={h1_net:+5.2f}/{h2_net:+5.2f}R | drift={dr_st:19s} | "
            f"MFE(med/p75)={med_mfe:.2f}/{p75_mfe:.2f}R | SL_MFEs={sl_mfes} | path={p_cnt}"
        )


if __name__ == "__main__":
    main()

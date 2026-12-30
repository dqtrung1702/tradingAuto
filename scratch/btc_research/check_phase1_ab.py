from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scratch" / "btc_research") not in sys.path:
    sys.path.insert(0, str(ROOT / "scratch" / "btc_research"))

import btc_engine as be
from tools.radartrading_ops import compare_manifests_programmatic


def _load_entries(path: Path) -> list[tuple[str, pd.Timestamp]]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    return [
        (str(t["side"]).lower(), pd.Timestamp(t["entry_utc"]))
        for t in (payload.get("trades") or [])
        if str(t.get("outcome") or "").upper() != "OPEN"
    ]


def _ov_pct(a: list[tuple[str, pd.Timestamp]], b: list[tuple[str, pd.Timestamp]]) -> float:
    if not a or not b:
        return 0.0
    sm, lg = (a, b) if len(a) <= len(b) else (b, a)
    hits = sum(1 for sd, ts in sm if any(sd2 == sd and abs(ts2 - ts) <= pd.Timedelta(minutes=30) for sd2, ts2 in lg))
    return round((hits / len(sm)) * 100.0, 1)


def main() -> int:
    pairs = [
        ("B1", "B1_effective", "B1_seed_5m1h4h"),
        ("B2", "B2_effective", "B2_seed_15m1h4h"),
        ("B3", "B3_effective", "B3_seed_9m20m4h"),
        ("B3", "B3_effective", "B3_5m15m1h"),
        ("B3", "B3_seed_9m20m4h", "B3_5m15m1h"),
        ("B5", "B5_effective", "B5_seed_15m1h4h"),
        ("B6", "B6_effective", "B6_seed_15m1h4h"),
        ("B8", "B8_effective", "B8_seed_5m15m1h"),
        ("B8", "B8_effective", "B8_3m9m1h"),
        ("B8", "B8_seed_5m15m1h", "B8_3m9m1h"),
        ("B10", "B10_effective", "B10_code_ob10"),
    ]
    for win in ("aug15", "full1y", "oosh1"):
        print(f"=== PHASE 1 A/B 5-GATE AUDIT ({win.upper()}) ===")
        wdir = be.OUT_ROOT / "phase1_manifests" / win
        for fid, base_lbl, cand_lbl in pairs:
            rep = compare_manifests_programmatic(wdir / f"{base_lbl}.json", wdir / f"{cand_lbl}.json", flows={fid})
            bm, cm = rep["baseline"], rep["candidate"]
            rem = rep["removed"]
            wf = rep["walk_forward"]
            print(
                f"  [{fid:3s}] {base_lbl:16s} -> {cand_lbl:16s} | "
                f"Net: {bm['net_r']:+6.2f} -> {cm['net_r']:+6.2f}R ({rep['delta_net_r']:+6.2f}R) | "
                f"PF: {bm['pf']:4.2f}->{cm['pf']:4.2f} | DD: {bm['mdd_r']:5.2f}->{cm['mdd_r']:5.2f}R | "
                f"Rej: n={rem['n']:2d} ({rem['saved_sl']}SL/{rem['clipped_win']}W exp={rem['expectancy_r']:+.3f}R) | "
                f"WF(H1/H2)={int(wf['h1_ok'])}/{int(wf['h2_ok'])} ({wf['baseline_h1']['net_r']:+.1f}->{wf['candidate_h1']['net_r']:+.1f} / "
                f"{wf['baseline_h2']['net_r']:+.1f}->{wf['candidate_h2']['net_r']:+.1f}) | "
                f"NoCreep={int(rep['no_new_tail_sl_creep'])} | ALL_5={rep['all_gates_passed']}"
            )

    w1y = be.OUT_ROOT / "phase1_manifests" / "full1y"
    cands = {
        "B1": _load_entries(w1y / "B1_seed_5m1h4h.json"),
        "B2": _load_entries(w1y / "B2_seed_15m1h4h.json"),
        "B3_9m": _load_entries(w1y / "B3_seed_9m20m4h.json"),
        "B3_5m": _load_entries(w1y / "B3_5m15m1h.json"),
        "B4": _load_entries(w1y / "B4_effective.json"),
        "B5": _load_entries(w1y / "B5_seed_15m1h4h.json"),
        "B6": _load_entries(w1y / "B6_seed_15m1h4h.json"),
        "B7": _load_entries(w1y / "B7_effective.json"),
        "B8_5m": _load_entries(w1y / "B8_seed_5m15m1h.json"),
        "B8_3m": _load_entries(w1y / "B8_3m9m1h.json"),
        "B9": _load_entries(w1y / "B9_effective.json"),
        "B10": _load_entries(w1y / "B10_code_ob10.json"),
        "B11": _load_entries(w1y / "B11_effective.json"),
    }
    print("\n=== PAIRWISE +/-30m SAME-SIDE OVERLAP >= 15% (1Y-2026) ===")
    ks = sorted(cands.keys())
    for i, k1 in enumerate(ks):
        for k2 in ks[i + 1 :]:
            if k1.split("_")[0] == k2.split("_")[0]:
                continue
            ov = _ov_pct(cands[k1], cands[k2])
            if ov >= 15.0:
                print(f"  {k1:6s} (n={len(cands[k1]):3d}) <-> {k2:6s} (n={len(cands[k2]):3d}): {ov:5.1f}%")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

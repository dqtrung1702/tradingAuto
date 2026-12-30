from __future__ import annotations

import json
from pathlib import Path
import sys
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scratch" / "btc_research") not in sys.path:
    sys.path.insert(0, str(ROOT / "scratch" / "btc_research"))

import btc_engine as be


def _load_manifest_entries(path: Path) -> list[tuple[str, pd.Timestamp]]:
    if not path.exists():
        return []
    payload = json.loads(path.read_text(encoding="utf-8"))
    out: list[tuple[str, pd.Timestamp]] = []
    for t in payload.get("trades") or []:
        if str(t.get("outcome") or "").upper() == "OPEN":
            continue
        out.append((str(t["side"]).lower(), pd.Timestamp(t["entry_utc"])))
    return out


def _overlap_pct(a: list[tuple[str, pd.Timestamp]], b: list[tuple[str, pd.Timestamp]]) -> float:
    if not a or not b:
        return 0.0
    smaller, larger = (a, b) if len(a) <= len(b) else (b, a)
    hits = 0
    for side_s, ts_s in smaller:
        if any(side_l == side_s and abs(ts_l - ts_s) <= pd.Timedelta(minutes=30) for side_l, ts_l in larger):
            hits += 1
    return round((hits / len(smaller)) * 100.0, 1)


def main() -> int:
    p1 = json.loads((be.OUT_ROOT / "phase1_xray_report.json").read_text(encoding="utf-8"))
    p2 = json.loads((be.OUT_ROOT / "phase2_6window_plateau_report.json").read_text(encoding="utf-8"))
    p3_path = be.OUT_ROOT / "phase3_6window_verify.json"
    p3 = json.loads(p3_path.read_text(encoding="utf-8")) if p3_path.exists() else {}

    print("=== 1. PHASE 1 BASELINE vs SEED/CODE SUMMARY ===")
    for k, r in sorted(p1["results"].items()):
        a, r45, y, oh1 = r["aug15_exact"], r["recent_45d"], r["full_1y_2026"], r["oos_h1_2026"]
        print(
            f"  {k:20s} ({r['tfs']:13s}) | "
            f"Aug15: n={a['n']:3d} {a['net_r']:+6.2f}R PF={a['pf']:4.2f} WR={a['wr_pct']:4.1f}% DD={a['mdd_r']:5.2f}R ({a['sl_drift_status']}) | "
            f"45d: {r45['net_r']:+6.2f}R | "
            f"1Y26: n={y['n']:3d} {y['net_r']:+6.2f}R PF={y['pf']:4.2f} DD={y['mdd_r']:5.2f}R | "
            f"OOSH1: n={oh1['n']:3d} {oh1['net_r']:+6.2f}R PF={oh1['pf']:4.2f}"
        )

    print("\n=== 2. PHASE 2 SERIES WINNERS & PLATEAU SPANS ===")
    for sid, sdata in sorted(p2.items()):
        print(
            f"  [{sdata['flow_id']:3s}] {sid:26s} | "
            f"EffSpan(Aug/1Y)={sdata['eff_aug_plateau_span']}/{sdata['eff_1y_plateau_span']} | "
            f"AncSpan(Aug/1Y)={sdata['anc_aug_plateau_span']}/{sdata['anc_1y_plateau_span']} | "
            f"HealthySpan={sdata['multi_window_healthy_span']}"
        )
        for pt in sdata["points"]:
            a, y, oh1 = pt["aug15"], pt["full1y"], pt["oos_h1_2026"]
            ge, g1e = pt["ab_vs_eff"], pt["ab_1y_vs_eff"]
            ga, g1a = pt["ab_vs_anc"], pt["ab_1y_vs_anc"]
            if ge["all_gates_passed"] or g1e["all_gates_passed"] or ga["all_gates_passed"] or g1a["all_gates_passed"]:
                print(
                    f"      * val={str(pt['param_val']):16s} ({pt['tfs']:13s}) | "
                    f"Aug15: n={a['n']:2d} {a['net_r']:+6.2f}R PF={a['pf']:4.2f} DD={a['mdd_r']:4.2f}R | "
                    f"1Y26: n={y['n']:3d} {y['net_r']:+6.2f}R PF={y['pf']:4.2f} DD={y['mdd_r']:4.2f}R | "
                    f"OOSH1: {oh1['net_r']:+6.2f}R | "
                    f"Gates(EA/E1/AA/A1)={int(ge['all_gates_passed'])}/{int(g1e['all_gates_passed'])}/{int(ga['all_gates_passed'])}/{int(g1a['all_gates_passed'])} | "
                    f"RejAugE={ge['saved_sl']}SL/{ge['clipped_win']}W({ge['rejected_exp_r']:+.2f}) "
                    f"Rej1YE={g1e['saved_sl']}SL/{g1e['clipped_win']}W({g1e['rejected_exp_r']:+.2f})"
                )

    if p3:
        print("\n=== 3. PHASE 3 FOCUSED VERIFICATION & ABLATION ===")
        for sid, sdata in sorted(p3.items()):
            print(
                f"  [{sdata['flow_id']:3s}] {sid:26s} | "
                f"EffSpan(Aug/1Y)={sdata['span_eff_aug']}/{sdata['span_eff_1y']} | "
                f"RefSpan(Aug/1Y)={sdata['span_ref_aug']}/{sdata['span_ref_1y']}"
            )
            for pt in sdata["points"]:
                a, y, oh1 = pt["aug15"], pt["full1y"], pt["oos_h1_2026"]
                ge, g1e = pt["ab_vs_eff"], pt["ab_1y_vs_eff"]
                gr, g1r = pt["ab_vs_ref"], pt["ab_1y_vs_ref"]
                print(
                    f"      - val={str(pt['param_val']):16s} ({pt['tfs']:13s}) | "
                    f"Aug15: n={a['n']:2d} {a['net_r']:+6.2f}R PF={a['pf']:4.2f} DD={a['mdd_r']:4.2f}R | "
                    f"1Y26: n={y['n']:3d} {y['net_r']:+6.2f}R PF={y['pf']:4.2f} DD={y['mdd_r']:4.2f}R | "
                    f"OOSH1: {oh1['net_r']:+6.2f}R | "
                    f"Gates(EA/E1/RA/R1)={int(ge['all_gates_passed'])}/{int(g1e['all_gates_passed'])}/{int(gr['all_gates_passed'])}/{int(g1r['all_gates_passed'])} | "
                    f"Rej1YR={g1r['saved_sl']}SL/{g1r['clipped_win']}W({g1r['rejected_exp_r']:+.2f})"
                )

    cand_1y_map = {
        "B1": be.OUT_ROOT / "phase1_manifests" / "full1y" / "B1_seed_5m1h4h.json",
        "B2": be.OUT_ROOT / "phase1_manifests" / "full1y" / "B2_seed_15m1h4h.json",
        "B3_9m": be.OUT_ROOT / "phase1_manifests" / "full1y" / "B3_seed_9m20m4h.json",
        "B3_5m": be.OUT_ROOT / "phase1_manifests" / "full1y" / "B3_5m15m1h.json",
        "B4": be.OUT_ROOT / "phase1_manifests" / "full1y" / "B4_effective.json",
        "B5": be.OUT_ROOT / "phase1_manifests" / "full1y" / "B5_seed_15m1h4h.json",
        "B6": be.OUT_ROOT / "phase1_manifests" / "full1y" / "B6_seed_15m1h4h.json",
        "B7": be.OUT_ROOT / "phase1_manifests" / "full1y" / "B7_effective.json",
        "B8_5m": be.OUT_ROOT / "phase1_manifests" / "full1y" / "B8_seed_5m15m1h.json",
        "B8_3m": be.OUT_ROOT / "phase1_manifests" / "full1y" / "B8_3m9m1h.json",
        "B9": be.OUT_ROOT / "phase1_manifests" / "full1y" / "B9_effective.json",
        "B10": be.OUT_ROOT / "phase1_manifests" / "full1y" / "B10_code_ob10.json",
        "B11": be.OUT_ROOT / "phase1_manifests" / "full1y" / "B11_effective.json",
    }
    loaded_entries = {k: _load_manifest_entries(p) for k, p in cand_1y_map.items()}
    high_overlaps: list[dict[str, Any]] = []
    keys = sorted(loaded_entries.keys())
    print("\n=== 4. PAIRWISE +/-30m SAME-SIDE OVERLAP AUDIT (FULL 1Y-2026) ===")
    for i, k1 in enumerate(keys):
        for k2 in keys[i + 1 :]:
            if k1[:2] == k2[:2]:
                continue
            ov = _overlap_pct(loaded_entries[k1], loaded_entries[k2])
            if ov >= 20.0:
                print(f"  {k1:6s} <-> {k2:6s}: {ov:5.1f}% (n1={len(loaded_entries[k1])}, n2={len(loaded_entries[k2])})")
            if ov >= 50.0:
                high_overlaps.append({"pair": f"{k1}<->{k2}", "overlap_pct": ov})
    if not high_overlaps:
        print("  PASS: Zero cross-flow pairs exceed 50% same-side +/-30m overlap threshold!")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

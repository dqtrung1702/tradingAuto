from __future__ import annotations

import json
from pathlib import Path
import sys
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scratch" / "xau_research") not in sys.path:
    sys.path.insert(0, str(ROOT / "scratch" / "xau_research"))

from app.sl_drift import compute_rolling_sl_drift
from tools.quant_tournament_harness import evaluate_plateau_series
from tools.radartrading_ops import compare_manifests_programmatic
import xau_engine as xe


def _metrics_from_manifest(path: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    raw = [t for t in (payload.get("trades") or []) if str(t.get("outcome", "")).upper() != "OPEN"]
    meta = payload.get("grid_point") or {}
    cfg_map = (payload.get("config_snapshot") or {}).get("experimental_flows") or {}
    fid = next(iter(cfg_map.keys())) if cfg_map else ""
    cfg_d = cfg_map.get(fid) or {}
    tfs = f"{cfg_d.get('trigger_tf')}/{cfg_d.get('setup_tf')}/{cfg_d.get('macro_tf')}"
    n = len(raw)
    if n == 0:
        return {
            "n": 0,
            "net_r": 0.0,
            "pf": 0.0,
            "wr_pct": 0.0,
            "mdd_r": 0.0,
            "buy_n": 0,
            "buy_r": 0.0,
            "sell_n": 0,
            "sell_r": 0.0,
            "h1_r": 0.0,
            "h2_r": 0.0,
            "sl_drift_status": "INSUFFICIENT_SAMPLE",
            "sl_drift_alert": False,
        }, {"flow_id": fid, "tfs": tfs, **meta}

    gw = sum(float(t["r_mult"]) for t in raw if float(t["r_mult"]) > 0)
    gl = -sum(float(t["r_mult"]) for t in raw if float(t["r_mult"]) < 0)
    pf = round(gw / gl, 2) if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
    eq = pk = mdd = 0.0
    for t in raw:
        eq += float(t["r_mult"])
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    wins = sum(1 for t in raw if str(t["outcome"]).upper() in ("TP", "TRAIL"))
    buys = [t for t in raw if str(t["side"]).lower() == "buy"]
    sells = [t for t in raw if str(t["side"]).lower() == "sell"]
    mid = xe.W_AUG15 + (xe.W_END - xe.W_AUG15) / 2
    h1_r = sum(float(t["r_mult"]) for t in raw if pd.Timestamp(t["entry_utc"]) < mid)
    h2_r = sum(float(t["r_mult"]) for t in raw if pd.Timestamp(t["entry_utc"]) >= mid)
    dr = compute_rolling_sl_drift(
        [{"exit_utc": pd.Timestamp(t["exit_utc"]), "outcome": str(t["outcome"]).upper()} for t in raw]
    )
    return {
        "n": n,
        "net_r": round(sum(float(t["r_mult"]) for t in raw), 2),
        "pf": pf,
        "wr_pct": round(wins / n * 100.0, 1),
        "mdd_r": round(mdd, 2),
        "buy_n": len(buys),
        "buy_r": round(sum(float(t["r_mult"]) for t in buys), 2),
        "sell_n": len(sells),
        "sell_r": round(sum(float(t["r_mult"]) for t in sells), 2),
        "h1_r": round(h1_r, 2),
        "h2_r": round(h2_r, 2),
        "sl_drift_status": str(dr.get("drift_status", "")),
        "sl_drift_alert": bool(dr.get("alert", False)),
    }, {"flow_id": fid, "tfs": tfs, **meta}


def main() -> int:
    m_root = xe.OUT_ROOT / "phase2_manifests"
    all_files = sorted(m_root.rglob("*.json"))
    print(f"Loaded {len(all_files)} Phase 2 Aug15 manifests from disk.", flush=True)

    by_series: dict[str, list[dict[str, Any]]] = {}
    for fp in all_files:
        stem = fp.stem
        sid, idx_str = stem.rsplit("_", 1)
        idx = int(idx_str)
        aug_s, meta = _metrics_from_manifest(fp)
        fid = str(meta["flow_id"])
        eff_m = xe.OUT_ROOT / "phase1_manifests" / "aug15" / f"{fid}_effective.json"
        if fid == "X1":
            anc_m = xe.OUT_ROOT / "phase1_manifests" / "aug15" / "X1_seed_5m1h4h.json"
        elif fid == "X6":
            anc_m = xe.OUT_ROOT / "phase1_manifests" / "aug15" / "X6_seed_3m9m45m.json"
        else:
            anc_m = eff_m

        rep_eff = compare_manifests_programmatic(eff_m, fp, flows={fid})
        rep_anc = compare_manifests_programmatic(anc_m, fp, flows={fid})

        by_series.setdefault(sid, []).append(
            {
                "flow_id": fid,
                "series_id": sid,
                "idx": idx,
                "param_name": str(meta.get("param", "")),
                "param_val": meta.get("value"),
                "tfs": meta["tfs"],
                "manifest_aug15": str(fp),
                "aug15": aug_s,
                "rep_eff": rep_eff,
                "rep_anc": rep_anc,
            }
        )

    out_summary: dict[str, Any] = {}
    for sid, items in sorted(by_series.items()):
        items.sort(key=lambda x: x["idx"])
        pname = items[0]["param_name"]
        fid = items[0]["flow_id"]

        num_eff: list[dict[str, Any]] = []
        num_anc: list[dict[str, Any]] = []
        for it in items:
            pv = it["param_val"]
            if isinstance(pv, (int, float)) and not isinstance(pv, bool):
                num_eff.append(
                    {
                        "param_name": pname,
                        "param_value": float(pv),
                        "window_aligned": True,
                        "ab_comparison": it["rep_eff"],
                    }
                )
                num_anc.append(
                    {
                        "param_name": pname,
                        "param_value": float(pv),
                        "window_aligned": True,
                        "ab_comparison": it["rep_anc"],
                    }
                )

        plat_eff = evaluate_plateau_series(num_eff) if len(num_eff) >= 3 else []
        plat_anc = evaluate_plateau_series(num_anc) if len(num_anc) >= 3 else []

        eff_span = max((int(p.get("plateau_span", 0)) for p in plat_eff), default=0)
        anc_span = max((int(p.get("plateau_span", 0)) for p in plat_anc), default=0)

        healthy_span = 0
        cur_h = 0
        for it in items:
            a = it["aug15"]
            if a["n"] >= 15 and a["net_r"] > 0 and a["pf"] >= 1.30 and a["mdd_r"] <= 6.50 and not a["sl_drift_alert"]:
                cur_h += 1
                healthy_span = max(healthy_span, cur_h)
            else:
                cur_h = 0

        print(f"\n--- {sid} ({fid} | eff_span={eff_span} | anc_span={anc_span} | healthy_span={healthy_span}) ---", flush=True)
        for it in items:
            a = it["aug15"]
            re = it["rep_eff"]
            ra = it["rep_anc"]
            print(
                f"  val={str(it['param_val']):15s} ({it['tfs']:13s}) | n={a['n']:2d} Net={a['net_r']:+6.2f}R "
                f"PF={a['pf']:4.2f} WR={a['wr_pct']:4.1f}% DD={a['mdd_r']:4.2f}R H1/H2={a['h1_r']:+5.2f}/{a['h2_r']:+5.2f} "
                f"({a['sl_drift_status']:8s}) | vsEff: dNet={re['delta_net_r']:+6.2f} dDD={re['delta_mdd_r']:+5.2f} "
                f"Rej={re['removed']['saved_sl']}SL/{re['removed']['clipped_win']}W({re['removed']['exp_r']:+.2f}) "
                f"WF={re['walk_forward_stable']} GATES={re['all_gates_passed']} | vsAnc: GATES={ra['all_gates_passed']}",
                flush=True,
            )

        out_summary[sid] = {
            "flow_id": fid,
            "param_name": pname,
            "eff_plateau_span": eff_span,
            "anc_plateau_span": anc_span,
            "healthy_span": healthy_span,
            "points": [
                {
                    "idx": it["idx"],
                    "param_val": it["param_val"],
                    "tfs": it["tfs"],
                    "aug15": it["aug15"],
                    "vs_eff_gates": it["rep_eff"]["all_gates_passed"],
                    "vs_eff_dnet": it["rep_eff"]["delta_net_r"],
                    "vs_eff_ddd": it["rep_eff"]["delta_mdd_r"],
                    "vs_eff_rej_exp": it["rep_eff"]["removed"]["exp_r"],
                    "vs_eff_wf": it["rep_eff"]["walk_forward_stable"],
                    "vs_anc_gates": it["rep_anc"]["all_gates_passed"],
                    "vs_anc_dnet": it["rep_anc"]["delta_net_r"],
                    "vs_anc_ddd": it["rep_anc"]["delta_mdd_r"],
                    "vs_anc_rej_exp": it["rep_anc"]["removed"]["exp_r"],
                    "vs_anc_wf": it["rep_anc"]["walk_forward_stable"],
                }
                for it in items
            ],
        }

    xe.atomic_write_json(xe.OUT_ROOT / "phase2_aug15_scored.json", out_summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

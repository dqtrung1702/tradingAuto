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

from app.experimental_flows import DEFAULT_BTC_FLOWS, resolve_effective_flow_configs
from app.sl_drift import compute_rolling_sl_drift
import btc_engine as be
from run_btc_phase2_plateau import _build_all_series
from run_btc_phase3_verify import _build_p3_jobs
from tools.quant_tournament_harness import evaluate_plateau_series


def _summarize_manifest_trades(raw_trades: list[dict[str, Any]], start_utc: pd.Timestamp, end_utc: pd.Timestamp) -> dict[str, Any]:
    closed = []
    for t in raw_trades:
        if str(t.get("outcome") or "").upper() == "OPEN":
            continue
        e_ts = pd.Timestamp(t["entry_utc"])
        if start_utc <= e_ts <= end_utc:
            closed.append((t, e_ts))
    n = len(closed)
    if n == 0:
        return {
            "n": 0,
            "net_r": 0.0,
            "pf": 0.0,
            "wr_pct": 0.0,
            "tp_pct": 0.0,
            "sl_pct": 0.0,
            "mdd_r": 0.0,
            "tick_n": 0,
            "tick_cov_pct": 0.0,
            "buy_n": 0,
            "buy_r": 0.0,
            "sell_n": 0,
            "sell_r": 0.0,
            "h1_n": 0,
            "h1_r": 0.0,
            "h2_n": 0,
            "h2_r": 0.0,
            "sl_drift_status": "INSUFFICIENT_SAMPLE",
            "sl_drift_alert": False,
        }
    gw = sum(float(t["r_mult"]) for t, _ in closed if float(t["r_mult"]) > 0)
    gl = -sum(float(t["r_mult"]) for t, _ in closed if float(t["r_mult"]) < 0)
    pf = round(gw / gl, 2) if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
    eq = 0.0
    pk = 0.0
    mdd = 0.0
    for t, _ in closed:
        eq += float(t["r_mult"])
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    wins = sum(1 for t, _ in closed if str(t["outcome"]).upper() in ("TP", "TRAIL"))
    tps = sum(1 for t, _ in closed if str(t["outcome"]).upper() == "TP")
    sls = sum(1 for t, _ in closed if str(t["outcome"]).upper() == "SL")
    tick_n = sum(1 for t, _ in closed if bool(t.get("tick_exact", False)))
    buys = [float(t["r_mult"]) for t, _ in closed if str(t["side"]).lower() == "buy"]
    sells = [float(t["r_mult"]) for t, _ in closed if str(t["side"]).lower() == "sell"]
    mid = start_utc + (end_utc - start_utc) / 2
    h1 = [float(t["r_mult"]) for t, e_ts in closed if e_ts < mid]
    h2 = [float(t["r_mult"]) for t, e_ts in closed if e_ts >= mid]
    dr = compute_rolling_sl_drift(
        [{"exit_utc": pd.Timestamp(t["exit_utc"]), "outcome": str(t["outcome"])} for t, _ in closed]
    )
    return {
        "n": n,
        "net_r": round(sum(float(t["r_mult"]) for t, _ in closed), 2),
        "pf": pf,
        "wr_pct": round(wins / n * 100.0, 1),
        "tp_pct": round(tps / n * 100.0, 1),
        "sl_pct": round(sls / n * 100.0, 1),
        "mdd_r": round(mdd, 2),
        "tick_n": tick_n,
        "tick_cov_pct": round(tick_n / n * 100.0, 1),
        "buy_n": len(buys),
        "buy_r": round(sum(buys), 2),
        "sell_n": len(sells),
        "sell_r": round(sum(sells), 2),
        "h1_n": len(h1),
        "h1_r": round(sum(h1), 2),
        "h2_n": len(h2),
        "h2_r": round(sum(h2), 2),
        "sl_drift_status": str(dr.get("drift_status", "")),
        "sl_drift_alert": bool(dr.get("alert", False)),
    }


def score_phase3(eff_map: dict[str, Any], code_map: dict[str, Any]) -> dict[str, Any]:
    jobs = _build_p3_jobs(eff_map, code_map)
    by_series: dict[str, list[dict[str, Any]]] = {}
    for job in jobs:
        fid = str(job["flow_id"])
        sid = str(job["series_id"])
        idx = int(job["idx"])
        cfg = job["cfg"]
        m_aug = be.OUT_ROOT / "phase3_manifests" / "aug15" / fid / f"{sid}_{idx:02d}.json"
        m_1y = be.OUT_ROOT / "phase3_manifests" / "full1y" / fid / f"{sid}_{idx:02d}.json"
        if not m_aug.exists() or not m_1y.exists():
            raise FileNotFoundError(f"Missing Phase 3 manifest: {m_aug} or {m_1y}")
        raw_aug = json.loads(m_aug.read_text(encoding="utf-8")).get("trades") or []
        raw_1y = json.loads(m_1y.read_text(encoding="utf-8")).get("trades") or []
        rec = {
            "flow_id": fid,
            "series_id": sid,
            "param_name": str(job["param_name"]),
            "param_val": job["param_val"],
            "idx": idx,
            "tfs": f"{cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf}",
            "manifest_aug15": str(m_aug),
            "manifest_1y": str(m_1y),
            "aug15": _summarize_manifest_trades(raw_aug, be.W_AUG15, be.W_END),
            "recent45d": _summarize_manifest_trades(raw_aug, be.W_45D, be.W_END),
            "full1y": _summarize_manifest_trades(raw_1y, be.W_1Y, be.W_END),
            "oos_h1_2026": _summarize_manifest_trades(raw_1y, be.W_1Y, be.W_OOS26_END),
            "oos_q1_2026": _summarize_manifest_trades(raw_1y, be.W_1Y, be.W_OOS_Q1_END),
            "oos_q2_2026": _summarize_manifest_trades(raw_1y, be.W_OOS_Q2_START, be.W_OOS26_END),
            "ab_vs_eff": be.ab_gate_summary(Path(job["eff_aug"]), m_aug, fid),
            "ab_vs_ref": be.ab_gate_summary(Path(job["ref_aug"]), m_aug, fid),
            "ab_1y_vs_eff": be.ab_gate_summary(Path(job["eff_1y"]), m_1y, fid),
            "ab_1y_vs_ref": be.ab_gate_summary(Path(job["ref_1y"]), m_1y, fid),
        }
        by_series.setdefault(sid, []).append(rec)

    out_summary: dict[str, Any] = {}
    for sid, items in sorted(by_series.items()):
        items.sort(key=lambda x: x["idx"])
        pname = items[0]["param_name"]
        num_ea, num_ra, num_e1, num_r1 = [], [], [], []
        for it in items:
            pv = it["param_val"]
            if isinstance(pv, (int, float)) and not isinstance(pv, bool):
                for lst, src in (
                    (num_ea, it["ab_vs_eff"]),
                    (num_ra, it["ab_vs_ref"]),
                    (num_e1, it["ab_1y_vs_eff"]),
                    (num_r1, it["ab_1y_vs_ref"]),
                ):
                    ab_c = dict(src)
                    ab_c["delta_net_r"] = ab_c["d_net_r"]
                    lst.append({"param_name": pname, "param_value": float(pv), "window_aligned": True, "ab_comparison": ab_c})
        p_ea = evaluate_plateau_series(num_ea) if len(num_ea) >= 3 else []
        p_ra = evaluate_plateau_series(num_ra) if len(num_ra) >= 3 else []
        p_e1 = evaluate_plateau_series(num_e1) if len(num_e1) >= 3 else []
        p_r1 = evaluate_plateau_series(num_r1) if len(num_r1) >= 3 else []
        out_summary[sid] = {
            "flow_id": items[0]["flow_id"],
            "param_name": pname,
            "span_eff_aug": max((int(p.get("contiguous_span_len", 0)) for p in p_ea), default=0),
            "span_eff_1y": max((int(p.get("contiguous_span_len", 0)) for p in p_e1), default=0),
            "span_ref_aug": max((int(p.get("contiguous_span_len", 0)) for p in p_ra), default=0),
            "span_ref_1y": max((int(p.get("contiguous_span_len", 0)) for p in p_r1), default=0),
            "points": items,
        }
    be.atomic_write_json(be.OUT_ROOT / "phase3_6window_verify.json", out_summary)
    return out_summary


def score_phase2(eff_map: dict[str, Any], code_map: dict[str, Any]) -> dict[str, Any]:
    _, jobs = _build_all_series(eff_map, code_map)
    by_series: dict[str, list[dict[str, Any]]] = {}
    for job in jobs:
        fid = str(job["flow_id"])
        sid = str(job["series_id"])
        idx = int(job["idx"])
        cfg = job["cfg"]
        m_aug = be.OUT_ROOT / "phase2_manifests" / "aug15" / fid / f"{sid}_{idx:02d}.json"
        m_1y = be.OUT_ROOT / "phase2_manifests" / "full1y" / fid / f"{sid}_{idx:02d}.json"
        if not m_aug.exists() or not m_1y.exists():
            raise FileNotFoundError(f"Missing Phase 2 manifest: {m_aug} or {m_1y}")
        raw_aug = json.loads(m_aug.read_text(encoding="utf-8")).get("trades") or []
        raw_1y = json.loads(m_1y.read_text(encoding="utf-8")).get("trades") or []
        rec = {
            "flow_id": fid,
            "series_id": sid,
            "param_name": str(job["param_name"]),
            "param_val": job["param_val"],
            "idx": idx,
            "tfs": f"{cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf}",
            "manifest_aug15": str(m_aug),
            "manifest_1y": str(m_1y),
            "aug15": _summarize_manifest_trades(raw_aug, be.W_AUG15, be.W_END),
            "recent45d": _summarize_manifest_trades(raw_aug, be.W_45D, be.W_END),
            "full1y": _summarize_manifest_trades(raw_1y, be.W_1Y, be.W_END),
            "oos_h1_2026": _summarize_manifest_trades(raw_1y, be.W_1Y, be.W_OOS26_END),
            "oos_q1_2026": _summarize_manifest_trades(raw_1y, be.W_1Y, be.W_OOS_Q1_END),
            "oos_q2_2026": _summarize_manifest_trades(raw_1y, be.W_OOS_Q2_START, be.W_OOS26_END),
            "ab_vs_eff": be.ab_gate_summary(Path(job["eff_base_manifest"]), m_aug, fid),
            "ab_vs_anc": be.ab_gate_summary(Path(job["anc_base_manifest"]), m_aug, fid),
            "ab_1y_vs_eff": be.ab_gate_summary(Path(job["eff_1y_manifest"]), m_1y, fid),
            "ab_1y_vs_anc": be.ab_gate_summary(Path(job["anc_1y_manifest"]), m_1y, fid),
        }
        by_series.setdefault(sid, []).append(rec)

    plateau_summaries: dict[str, Any] = {}
    for sid, items in sorted(by_series.items()):
        items.sort(key=lambda x: x["idx"])
        fid = items[0]["flow_id"]
        pname = items[0]["param_name"]
        num_ea, num_aa, num_e1, num_a1 = [], [], [], []
        for it in items:
            pv = it["param_val"]
            if isinstance(pv, (int, float)) and not isinstance(pv, bool):
                for lst, src in (
                    (num_ea, it["ab_vs_eff"]),
                    (num_aa, it["ab_vs_anc"]),
                    (num_e1, it["ab_1y_vs_eff"]),
                    (num_a1, it["ab_1y_vs_anc"]),
                ):
                    ab_c = dict(src)
                    ab_c["delta_net_r"] = ab_c["d_net_r"]
                    lst.append({"param_name": pname, "param_value": float(pv), "window_aligned": True, "ab_comparison": ab_c})
        p_ea = evaluate_plateau_series(num_ea) if len(num_ea) >= 3 else []
        p_aa = evaluate_plateau_series(num_aa) if len(num_aa) >= 3 else []
        p_e1 = evaluate_plateau_series(num_e1) if len(num_e1) >= 3 else []
        p_a1 = evaluate_plateau_series(num_a1) if len(num_a1) >= 3 else []
        healthy_span = 0
        cur_s = 0
        for it in items:
            if (
                it["aug15"]["net_r"] > 0
                and it["aug15"]["pf"] >= 1.25
                and it["aug15"]["mdd_r"] <= 6.50
                and it["full1y"]["net_r"] > 0
                and it["full1y"]["pf"] >= 1.15
                and not it["aug15"]["sl_drift_alert"]
            ):
                cur_s += 1
                healthy_span = max(healthy_span, cur_s)
            else:
                cur_s = 0
        plateau_summaries[sid] = {
            "flow_id": fid,
            "param_name": pname,
            "eff_aug_plateau_span": max((int(p.get("contiguous_span_len", 0)) for p in p_ea), default=0),
            "eff_1y_plateau_span": max((int(p.get("contiguous_span_len", 0)) for p in p_e1), default=0),
            "anc_aug_plateau_span": max((int(p.get("contiguous_span_len", 0)) for p in p_aa), default=0),
            "anc_1y_plateau_span": max((int(p.get("contiguous_span_len", 0)) for p in p_a1), default=0),
            "multi_window_healthy_span": healthy_span,
            "plat_eff_aug": p_ea,
            "plat_anc_aug": p_aa,
            "plat_eff_1y": p_e1,
            "plat_anc_1y": p_a1,
            "points": items,
        }
    be.atomic_write_json(be.OUT_ROOT / "phase2_6window_plateau_report.json", plateau_summaries)
    return plateau_summaries


def main() -> int:
    eff_map = {c.flow_id: c for c in resolve_effective_flow_configs() if c.symbol == be.SYM}
    code_map = {c.flow_id: c for c in DEFAULT_BTC_FLOWS if c.symbol == be.SYM}
    p3 = score_phase3(eff_map, code_map)
    print(f"[Scorer] Scored Phase 3: {len(p3)} series -> phase3_6window_verify.json", flush=True)
    for sid, sdata in sorted(p3.items()):
        print(
            f"  [P3 {sdata['flow_id']:3s}] {sid:26s} | Span(EA/E1/RA/R1)={sdata['span_eff_aug']}/{sdata['span_eff_1y']}/{sdata['span_ref_aug']}/{sdata['span_ref_1y']}"
        )
        for pt in sdata["points"]:
            a, r45, y, oh1 = pt["aug15"], pt["recent45d"], pt["full1y"], pt["oos_h1_2026"]
            ge, gr, g1e, g1r = pt["ab_vs_eff"], pt["ab_vs_ref"], pt["ab_1y_vs_eff"], pt["ab_1y_vs_ref"]
            print(
                f"    val={str(pt['param_val']):17s} ({pt['tfs']:13s}) | "
                f"Aug15: n={a['n']:3d} {a['net_r']:+6.2f}R PF={a['pf']:4.2f} DD={a['mdd_r']:5.2f}R | "
                f"45d={r45['net_r']:+5.1f}R | "
                f"1Y26: n={y['n']:3d} {y['net_r']:+6.2f}R PF={y['pf']:4.2f} DD={y['mdd_r']:5.2f}R | "
                f"OOSH1={oh1['net_r']:+6.2f}R | "
                f"Gates(EA/E1/RA/R1)={int(ge['all_gates_passed'])}/{int(g1e['all_gates_passed'])}/{int(gr['all_gates_passed'])}/{int(g1r['all_gates_passed'])} "
                f"Rej1YR={g1r['saved_sl']}SL/{g1r['clipped_win']}W({g1r['rejected_exp_r']:+.2f})"
            )

    p2_1y_cnt = len(list((be.OUT_ROOT / "phase2_manifests" / "full1y").rglob("*.json")))
    print(f"[Scorer] Phase 2 1Y manifests currently on disk: {p2_1y_cnt}/273", flush=True)
    if p2_1y_cnt >= 273:
        p2 = score_phase2(eff_map, code_map)
        print(f"[Scorer] Scored Phase 2: {len(p2)} series -> phase2_6window_plateau_report.json", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

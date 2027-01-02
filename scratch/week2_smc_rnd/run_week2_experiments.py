from __future__ import annotations

import gc
from pathlib import Path
import sys
import time
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(Path(__file__).resolve().parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

from week2_engine import (
    OUT_ROOT,
    W_1Y_START,
    W_AUG15_START,
    W_END,
    W_OOS25_START,
    atomic_write_json,
    attach_symbol_env,
    backtest_ote_confluence_flow,
    backtest_silver_bullet_flow,
    backtest_smt_divergence_flow,
    build_synthetic_usdx,
    compute_ablation_rejected_expectancy,
    compute_co_entry_overlap,
    ensure_mmap_exported,
    evaluate_multi_window,
    load_peer_ohlcv,
    save_candidate_manifest,
)

XAU_REF_MANIFEST = ROOT / "scratch" / "xau_research" / "post_sync_verify" / "run_20261225T025051Z_d8b5d2a5.json"
BTC_REF_MANIFEST = ROOT / "scratch" / "btc_research" / "post_sync_verify" / "run_20261225T074153Z_54f1ec06.json"

_PEER_CACHE: dict[str, pd.DataFrame] = {}


def get_peer(peer_key: str) -> pd.DataFrame:
    if peer_key not in _PEER_CACHE:
        sym_part, tf = peer_key.split(":")
        if sym_part == "USDX":
            _PEER_CACHE[peer_key] = build_synthetic_usdx(tf)
        else:
            _PEER_CACHE[peer_key] = load_peer_ohlcv(sym_part, tf)
    return _PEER_CACHE[peer_key]


def run_single_job(
    job: dict[str, Any],
    fr: dict[str, pd.DataFrame],
    st: Any,
    nw: list[tuple[int, int, str]],
    *,
    with_excursion: bool = False,
) -> dict[str, Any]:
    kind = job["kind"]
    sym = job["symbol"]
    trig_tf, setup_tf, macro_tf = job["tf"]
    has_25 = bool(job.get("has_25", False))
    eff_start = W_OOS25_START if has_25 else W_1Y_START
    kw = dict(job["kwargs"])
    if kind == "sb":
        tr = backtest_silver_bullet_flow(sym, job["flow_id"], trig_tf, setup_tf, macro_tf, fr, st, nw, eff_start, **kw)
    elif kind == "ote":
        tr = backtest_ote_confluence_flow(sym, job["flow_id"], trig_tf, setup_tf, macro_tf, fr, st, nw, eff_start, **kw)
    elif kind == "smt":
        p_specs = [(p_name, get_peer(p_key), p_sign) for p_name, p_key, p_sign in job["peer_keys"]]
        tr = backtest_smt_divergence_flow(
            sym, job["flow_id"], trig_tf, setup_tf, macro_tf, fr, p_specs, st, nw, eff_start, **kw
        )
    else:
        raise ValueError(kind)
    mw = evaluate_multi_window(tr, stream=(st if with_excursion else None), has_2025=has_25)
    return {"job": job, "metrics": mw, "trades": tr}


def is_healthy_point(mw: dict[str, dict[str, Any]], min_n_1y: int = 15) -> bool:
    w1y = mw["full_1y_2026"]
    woos = mw["blind_oos_h1_2026"]
    waug = mw["aug15_2026"]
    if w1y["n"] < min_n_1y:
        return False
    if w1y["net_r"] <= 0 or w1y["pf"] < 1.25:
        return False
    if woos["net_r"] <= 0 or waug["net_r"] <= 0:
        return False
    if w1y["h1_r"] <= -2.0 or w1y["h2_r"] <= 0:
        return False
    if w1y["sl_drift_alert"] or waug["sl_drift_alert"]:
        return False
    return True


def longest_contiguous_span(flags: list[bool]) -> tuple[int, list[int]]:
    best_len = 0
    best_idx: list[int] = []
    cur: list[int] = []
    for idx, fl in enumerate(flags):
        if fl:
            cur.append(idx)
            if len(cur) > best_len:
                best_len = len(cur)
                best_idx = list(cur)
        else:
            cur = []
    return best_len, best_idx


def print_row(label: str, mw: dict[str, dict[str, Any]]) -> None:
    w1y = mw["full_1y_2026"]
    woos = mw["blind_oos_h1_2026"]
    waug = mw["aug15_2026"]
    w45 = mw["recent_45d"]
    w25 = mw.get("blind_oos_2025")
    s25 = f" | OOS25={w25['net_r']:+5.1f}R(n={w25['n']})" if w25 else ""
    print(
        f"  {label:58s} | 1Y: n={w1y['n']:3d} WR={w1y['wr_pct']:4.1f}% PF={w1y['pf']:4.2f} DD={w1y['mdd_r']:4.1f}R Net={w1y['net_r']:+6.2f}R "
        f"(H1={w1y['h1_r']:+5.1f} H2={w1y['h2_r']:+5.1f} B={w1y['buy_r']:+5.1f} S={w1y['sell_r']:+5.1f}) "
        f"| OOSH1={woos['net_r']:+5.1f}R | Aug15={waug['net_r']:+5.1f}R(PF={waug['pf']:4.2f}) | 45d={w45['net_r']:+5.1f}R{s25}",
        flush=True,
    )


def build_jobs_for_symbol(sym: str) -> list[dict[str, Any]]:
    jobs: list[dict[str, Any]] = []
    tfs_sb = [("3min", "15min", "1h"), ("5min", "15min", "1h"), ("5min", "1h", "4h")]
    w_modes = ["ldn_nyam_60m", "ldn_nyam_nypm_60m", "ldn_nyam_90m"] if sym == "XAUUSDc" else ["ny_am_only", "ldn_nyam_nypm_60m", "ldn_nyam_90m"]
    for trig_tf, setup_tf, macro_tf in tfs_sb:
        has_25 = sym == "XAUUSDc" and trig_tf != "3min"
        for wm in w_modes:
            for rm in ["dol_target", "prior_raid"]:
                for em in ["disp_fvg", "retest_fvg"]:
                    for alm in ([True, False] if sym == "XAUUSDc" else [True]):
                        jobs.append(
                            {
                                "kind": "sb",
                                "symbol": sym,
                                "flow_id": "SB_P1",
                                "tf": [trig_tf, setup_tf, macro_tf],
                                "has_25": has_25,
                                "label": f"SB {sym[:3]} {trig_tf}/{setup_tf} {wm} {rm[:4]} {em[:4]} alM={int(alm)}",
                                "kwargs": {
                                    "window_mode": wm,
                                    "entry_mode": em,
                                    "raid_mode": rm,
                                    "disp_mult": 0.45,
                                    "buf_mult": 0.55 if sym == "XAUUSDc" else 0.70,
                                    "primary_rr": 1.60,
                                    "align_macro": alm,
                                },
                            }
                        )

    tfs_ote = [("5min", "15min", "1h"), ("5min", "1h", "4h"), ("15min", "1h", "4h")]
    ob_rooms = [None, 0.85] if sym == "BTCUSDc" else [None]
    for trig_tf, setup_tf, macro_tf in tfs_ote:
        has_25 = sym == "XAUUSDc"
        for la in [1.8, 2.4]:
            for obr in ob_rooms:
                for als in [False, True]:
                    jobs.append(
                        {
                            "kind": "ote",
                            "symbol": sym,
                            "flow_id": "OTE_P1",
                            "tf": [trig_tf, setup_tf, macro_tf],
                            "has_25": has_25,
                            "label": f"OTE {sym[:3]} {trig_tf}/{setup_tf}/{macro_tf} leg={la:.1f} obR={obr} alS={int(als)}",
                            "kwargs": {
                                "min_leg_atr": la,
                                "disp_mult": 0.50,
                                "buf_mult": 0.75 if sym == "BTCUSDc" else 0.65,
                                "primary_rr": 1.65,
                                "london_ny_only": (sym == "XAUUSDc"),
                                "align_setup": als,
                                "min_opposing_htf_ob_room_r": obr,
                            },
                        }
                    )

    if sym == "XAUUSDc":
        xau_smt_specs = [
            ("5min", "15min", "1h", "trigger", "USDX_SYNTH", [("USDX", "USDX:5min", -1)], 1),
            ("5min", "15min", "1h", "setup", "USDX_SYNTH", [("USDX", "USDX:15min", -1)], 1),
            ("15min", "1h", "4h", "trigger", "USDX_SYNTH", [("USDX", "USDX:15min", -1)], 1),
            ("15min", "1h", "4h", "setup", "USDX_SYNTH", [("USDX", "USDX:1h", -1)], 1),
            ("5min", "15min", "1h", "trigger", "EURUSDc", [("EUR", "EURUSDC:5min", 1)], 1),
            ("15min", "1h", "4h", "trigger", "EURUSDc", [("EUR", "EURUSDC:15min", 1)], 1),
            ("15min", "1h", "4h", "setup", "EURUSDc", [("EUR", "EURUSDC:1h", 1)], 1),
            (
                "15min",
                "1h",
                "4h",
                "trigger",
                "USDX+EUR+GBP_2of3",
                [("USDX", "USDX:15min", -1), ("EUR", "EURUSDC:15min", 1), ("GBP", "GBPUSDC:15min", 1)],
                2,
            ),
        ]
        for trig_tf, setup_tf, macro_tf, lvl, p_tag, p_keys, min_p in xau_smt_specs:
            for alm in [True, False]:
                for tb in [False, True]:
                    jobs.append(
                        {
                            "kind": "smt",
                            "symbol": "XAUUSDc",
                            "flow_id": "SMT_P1",
                            "tf": [trig_tf, setup_tf, macro_tf],
                            "has_25": True,
                            "peer_keys": p_keys,
                            "peer_tag": p_tag,
                            "label": f"SMT XAU {trig_tf}/{setup_tf} {lvl[:4]} {p_tag[:10]} alM={int(alm)} tB={int(tb)}",
                            "kwargs": {
                                "smt_tf_level": lvl,
                                "recent_sweep_bars": 6,
                                "allow_type_b": tb,
                                "min_peers_confirmed": min_p,
                                "disp_mult": 0.50,
                                "buf_mult": 0.60,
                                "primary_rr": 1.60,
                                "london_ny_only": True,
                                "align_macro": alm,
                            },
                        }
                    )
    else:
        btc_smt_specs = [
            ("5min", "15min", "1h", "trigger", "USTECc_NY", [("USTEC", "USTECC:5min", 1)]),
            ("15min", "1h", "4h", "trigger", "USTECc_NY", [("USTEC", "USTECC:15min", 1)]),
            ("15min", "1h", "4h", "setup", "USTECc_NY", [("USTEC", "USTECC:1h", 1)]),
        ]
        for trig_tf, setup_tf, macro_tf, lvl, p_tag, p_keys in btc_smt_specs:
            for alm in [True, False]:
                jobs.append(
                    {
                        "kind": "smt",
                        "symbol": "BTCUSDc",
                        "flow_id": "SMT_BTC_P1",
                        "tf": [trig_tf, setup_tf, macro_tf],
                        "has_25": False,
                        "peer_keys": p_keys,
                        "peer_tag": p_tag,
                        "label": f"SMT BTC {trig_tf}/{setup_tf} {lvl[:4]} USTEC_NY alM={int(alm)}",
                        "kwargs": {
                            "smt_tf_level": lvl,
                            "recent_sweep_bars": 6,
                            "allow_type_b": True,
                            "min_peers_confirmed": 1,
                            "disp_mult": 0.50,
                            "buf_mult": 0.75,
                            "primary_rr": 1.60,
                            "london_ny_only": False,
                            "session_start_utc": 13,
                            "session_end_utc": 21,
                            "align_macro": alm,
                            "min_opposing_htf_ob_room_r": 0.85,
                        },
                    }
                )
    return jobs


def process_symbol_pipeline(sym: str, report: dict[str, Any]) -> tuple[int, int]:
    t_sym = time.time()
    tag = "xau_w2_20250815" if sym == "XAUUSDc" else "btc_w2_20260101"
    start_ts = W_OOS25_START if sym == "XAUUSDc" else W_1Y_START
    ensure_mmap_exported(sym, start_ts, tag)
    fr, st, nw = attach_symbol_env(sym, tag)
    print(f"\n[{sym}] Attached MmapBundle in {time.time() - t_sym:.1f}s", flush=True)

    p1_jobs = build_jobs_for_symbol(sym)
    p1_results: list[dict[str, Any]] = []
    t_p1 = time.time()
    for idx, jb in enumerate(p1_jobs, 1):
        res = run_single_job(jb, fr, st, nw, with_excursion=False)
        p1_results.append(res)
        if idx % 20 == 0 or idx == len(p1_jobs):
            print(f"  [{sym}] Phase 1 progress: {idx}/{len(p1_jobs)} ({time.time() - t_p1:.1f}s)", flush=True)

    for kc, hdr in [("sb", "SILVER BULLET"), ("ote", "OTE + POI CONFLUENCE"), ("smt", "SMT DIVERGENCE")]:
        print(f"\n=== [{sym}] {hdr} Top Discovery Hits ===", flush=True)
        sub = [r for r in p1_results if r["job"]["kind"] == kc and r["metrics"]["full_1y_2026"]["n"] >= 12]
        sub.sort(
            key=lambda r: (
                1 if is_healthy_point(r["metrics"], min_n_1y=15) else 0,
                1 if (r["metrics"]["blind_oos_h1_2026"]["net_r"] > 0 and r["metrics"]["aug15_2026"]["net_r"] > 0) else 0,
                r["metrics"]["full_1y_2026"]["net_r"],
            ),
            reverse=True,
        )
        for r in sub[:6]:
            print_row(r["job"]["label"], r["metrics"])

    def pick_top(kind_code: str, k: int) -> list[dict[str, Any]]:
        cands = [
            r
            for r in p1_results
            if r["job"]["kind"] == kind_code
            and r["metrics"]["full_1y_2026"]["n"] >= 14
            and r["metrics"]["full_1y_2026"]["net_r"] > 0
        ]
        cands.sort(
            key=lambda r: (
                1 if is_healthy_point(r["metrics"], min_n_1y=15) else 0,
                1 if (r["metrics"]["blind_oos_h1_2026"]["net_r"] > 0 and r["metrics"]["aug15_2026"]["net_r"] > 0) else 0,
                r["metrics"]["full_1y_2026"]["net_r"],
                r["metrics"]["full_1y_2026"]["pf"],
            ),
            reverse=True,
        )
        return cands[:k]

    anchors: list[tuple[str, dict[str, Any]]] = []
    k_map = {"sb": 2, "ote": 1, "smt": 2} if sym == "XAUUSDc" else {"sb": 1, "ote": 2, "smt": 1}
    for kc, k_cnt in k_map.items():
        for idx_a, r in enumerate(pick_top(kc, k_cnt), 1):
            anchors.append((f"{kc}_{sym[:3].lower()}_{idx_a}", r))

    p2_total = 0
    ref_man = XAU_REF_MANIFEST if sym == "XAUUSDc" else BTC_REF_MANIFEST

    for aid, anch in anchors:
        jb = anch["job"]
        kc = jb["kind"]
        base_kw = dict(jb["kwargs"])
        center_full = evaluate_multi_window(anch["trades"], stream=st, has_2025=bool(jb.get("has_25", False)))
        p2_jobs: list[dict[str, Any]] = []
        if kc == "sb":
            for dm in [0.30, 0.38, 0.45, 0.52, 0.60, 0.68]:
                p2_jobs.append({**jb, "axis": "disp_mult", "val": dm, "kwargs": {**base_kw, "disp_mult": dm}})
            for rr in [1.4, 1.5, 1.6, 1.7, 1.8, 2.0]:
                p2_jobs.append({**jb, "axis": "primary_rr", "val": rr, "kwargs": {**base_kw, "primary_rr": rr}})
            p2_jobs.append({**jb, "axis": "ablation_no_raid", "val": "none", "kwargs": {**base_kw, "raid_mode": "none"}})
        elif kc == "ote":
            for la in [1.5, 1.8, 2.1, 2.4, 2.7, 3.0]:
                p2_jobs.append({**jb, "axis": "min_leg_atr", "val": la, "kwargs": {**base_kw, "min_leg_atr": la}})
            for dm in [0.35, 0.42, 0.50, 0.58, 0.65]:
                p2_jobs.append({**jb, "axis": "disp_mult", "val": dm, "kwargs": {**base_kw, "disp_mult": dm}})
            for rr in [1.45, 1.55, 1.65, 1.75, 1.85, 2.00]:
                p2_jobs.append({**jb, "axis": "primary_rr", "val": rr, "kwargs": {**base_kw, "primary_rr": rr}})
            p2_jobs.append(
                {
                    **jb,
                    "axis": "ablation_wide_fib",
                    "val": "0.20..0.95",
                    "kwargs": {**base_kw, "ote_low_fib": 0.20, "ote_high_fib": 0.95},
                }
            )
        elif kc == "smt":
            for swb in [4, 5, 6, 8, 10]:
                p2_jobs.append({**jb, "axis": "recent_sweep_bars", "val": swb, "kwargs": {**base_kw, "recent_sweep_bars": swb}})
            for dm in [0.35, 0.42, 0.50, 0.58, 0.65]:
                p2_jobs.append({**jb, "axis": "disp_mult", "val": dm, "kwargs": {**base_kw, "disp_mult": dm}})
            for rr in [1.4, 1.5, 1.6, 1.7, 1.8, 2.0]:
                p2_jobs.append({**jb, "axis": "primary_rr", "val": rr, "kwargs": {**base_kw, "primary_rr": rr}})

        p2_total += len(p2_jobs)
        sub_p2 = [run_single_job(pjb, fr, st, nw, with_excursion=False) for pjb in p2_jobs]

        ov_aug = compute_co_entry_overlap(anch["trades"], ref_man, W_AUG15_START, W_END)
        max_ov = max(ov_aug.values()) if ov_aug else 0.0
        by_axis: dict[str, list[dict[str, Any]]] = {}
        for r in sub_p2:
            by_axis.setdefault(r["job"]["axis"], []).append(r)

        print(f"\n--- PLATEAU VERIFICATION [{aid}] {jb['label']} ---", flush=True)
        print_row("CENTER", center_full)
        axes_summary: dict[str, Any] = {}
        ablation_summary: dict[str, Any] = {}
        for ax_name, ax_list in by_axis.items():
            if ax_name.startswith("ablation_"):
                abl_r = ax_list[0]
                print_row(f"ABLATION ({ax_name})", abl_r["metrics"])
                ablation_summary[ax_name] = {
                    "unfiltered_metrics": abl_r["metrics"],
                    "rejected_expectancy_1y": compute_ablation_rejected_expectancy(
                        abl_r["trades"], anch["trades"], W_1Y_START, W_END
                    ),
                }
            else:
                ax_list.sort(key=lambda x: float(x["job"]["val"]))
                flags = [is_healthy_point(x["metrics"], min_n_1y=15) for x in ax_list]
                span, idxs = longest_contiguous_span(flags)
                for x in ax_list:
                    print_row(f"  {ax_name}={x['job']['val']}", x["metrics"])
                axes_summary[ax_name] = {
                    "plateau_span": span,
                    "healthy_values": [ax_list[i]["job"]["val"] for i in idxs],
                    "points": [
                        {
                            "val": x["job"]["val"],
                            "healthy": is_healthy_point(x["metrics"], min_n_1y=15),
                            "metrics": x["metrics"],
                        }
                        for x in ax_list
                    ],
                }
        print(
            f"  -> Spans: { {k: v['plateau_span'] for k, v in axes_summary.items()} } | MaxOverlap={max_ov}% ({ov_aug}) |Pathology(1Y)={center_full['full_1y_2026']['sl_pathologies']} | Ablation={ {k: v['rejected_expectancy_1y'] for k, v in ablation_summary.items()} }",
            flush=True,
        )
        man_path = save_candidate_manifest(
            OUT_ROOT / "manifests" / f"{aid}.json",
            W_1Y_START,
            aid.upper(),
            {"label": jb["label"], "symbol": sym, "tf": jb["tf"], "kwargs": jb["kwargs"]},
            anch["trades"],
            W_END,
        )
        report["anchors"][aid] = {
            "label": jb["label"],
            "kind": jb["kind"],
            "symbol": sym,
            "tf": jb["tf"],
            "kwargs": jb["kwargs"],
            "manifest_path": str(man_path.relative_to(ROOT)),
            "center_metrics": center_full,
            "axes_plateau": axes_summary,
            "ablation": ablation_summary,
            "co_entry_overlap_aug15_pct": ov_aug,
            "max_co_entry_overlap_pct": max_ov,
        }

    report["phase1_top_by_symbol"][sym] = [
        {"label": r["job"]["label"], "kind": r["job"]["kind"], "tf": r["job"]["tf"], "kwargs": r["job"]["kwargs"], "metrics": r["metrics"]}
        for r in sorted(
            p1_results,
            key=lambda r: r["metrics"]["full_1y_2026"]["net_r"],
            reverse=True,
        )[:18]
    ]
    del fr, st, nw
    gc.collect()
    return len(p1_jobs), p2_total


def run_all() -> None:
    t0 = time.time()
    report: dict[str, Any] = {
        "generated_at_utc": pd.Timestamp.now(tz="UTC").isoformat(),
        "phase1_total_jobs": 0,
        "phase2_total_jobs": 0,
        "phase1_top_by_symbol": {},
        "anchors": {},
    }
    for sym in ["XAUUSDc", "BTCUSDc"]:
        n1, n2 = process_symbol_pipeline(sym, report)
        report["phase1_total_jobs"] += n1
        report["phase2_total_jobs"] += n2

    out_path = OUT_ROOT / "week2_rnd_report.json"
    atomic_write_json(out_path, report)
    print(
        f"\n=== COMPLETED {report['phase1_total_jobs'] + report['phase2_total_jobs']} RUNS IN {time.time() - t0:.1f}s -> {out_path} ===",
        flush=True,
    )


if __name__ == "__main__":
    run_all()

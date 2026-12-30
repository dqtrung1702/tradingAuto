from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import replace
from pathlib import Path
import sys
import time
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scratch" / "btc_research") not in sys.path:
    sys.path.insert(0, str(ROOT / "scratch" / "btc_research"))

from app.experimental_flows import DEFAULT_BTC_FLOWS, ExperimentalFlowConfig, resolve_effective_flow_configs
import btc_engine as be
from tools.quant_tournament_harness import evaluate_plateau_series

_P3_ENV: dict[str, Any] = {}


def _init_p3_worker(mmap_str: str) -> None:
    be.install_memoizer()
    _P3_ENV["env"] = be.attach_btc_env(Path(mmap_str))


def _eval_p3_aug_batch(batch: list[dict[str, Any]]) -> list[dict[str, Any]]:
    f_aug, s_aug, nw_aug = _P3_ENV["env"]
    out: list[dict[str, Any]] = []
    for job in batch:
        fid = str(job["flow_id"])
        sid = str(job["series_id"])
        idx = int(job["idx"])
        cfg: ExperimentalFlowConfig = job["cfg"]
        trs = be.dispatch_btc_cfg(cfg, f_aug, s_aug, nw_aug, be.W_AUG15)
        m_path = be.OUT_ROOT / "phase3_manifests" / "aug15" / fid / f"{sid}_{idx:02d}.json"
        be.save_light_manifest(
            m_path,
            be.W_AUG15,
            cfg,
            trs,
            be.W_END,
            grid_meta={"param": job["param_name"], "value": job["param_val"], "idx": idx},
        )
        out.append(
            {
                "flow_id": fid,
                "series_id": sid,
                "param_name": str(job["param_name"]),
                "param_val": job["param_val"],
                "idx": idx,
                "tfs": f"{cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf}",
                "manifest_aug15": str(m_path),
                "aug15": be.summarize_window(trs, be.W_AUG15, be.W_END, None),
                "recent45d": be.summarize_window(trs, be.W_45D, be.W_END, None),
                "ab_vs_eff": be.ab_gate_summary(Path(job["eff_aug"]), m_path, fid),
                "ab_vs_ref": be.ab_gate_summary(Path(job["ref_aug"]), m_path, fid),
            }
        )
    return out


def _eval_p3_1y_batch(batch: list[dict[str, Any]]) -> list[dict[str, Any]]:
    f_1y, s_1y, nw_1y = _P3_ENV["env"]
    out: list[dict[str, Any]] = []
    for job in batch:
        fid = str(job["flow_id"])
        sid = str(job["series_id"])
        idx = int(job["idx"])
        cfg: ExperimentalFlowConfig = job["cfg"]
        trs = be.dispatch_btc_cfg(cfg, f_1y, s_1y, nw_1y, be.W_1Y)
        m_path = be.OUT_ROOT / "phase3_manifests" / "full1y" / fid / f"{sid}_{idx:02d}.json"
        be.save_light_manifest(
            m_path,
            be.W_1Y,
            cfg,
            trs,
            be.W_END,
            grid_meta={"param": job["param_name"], "value": job["param_val"], "idx": idx},
        )
        out.append(
            {
                "series_id": sid,
                "idx": idx,
                "manifest_1y": str(m_path),
                "full1y": be.summarize_window(trs, be.W_1Y, be.W_END, None),
                "oos_h1_2026": be.summarize_window(trs, be.W_1Y, be.W_OOS26_END, None),
                "oos_q1_2026": be.summarize_window(trs, be.W_1Y, be.W_OOS_Q1_END, None),
                "oos_q2_2026": be.summarize_window(trs, be.W_OOS_Q2_START, be.W_OOS26_END, None),
                "ab_1y_vs_eff": be.ab_gate_summary(Path(job["eff_1y"]), m_path, fid),
                "ab_1y_vs_ref": be.ab_gate_summary(Path(job["ref_1y"]), m_path, fid),
            }
        )
    return out


def _build_p3_jobs(
    eff_map: dict[str, ExperimentalFlowConfig],
    code_map: dict[str, ExperimentalFlowConfig],
) -> list[dict[str, Any]]:
    b3_5m = replace(
        code_map["B3"],
        live_mode=eff_map["B3"].live_mode,
        trigger_tf="5min",
        setup_tf="15min",
        macro_tf="1h",
    )
    b11_cur = eff_map["B11"]
    b10_cur = eff_map["B10"]
    b5_15m = replace(code_map["B5"], live_mode=eff_map["B5"].live_mode)
    b2_15m = replace(code_map["B2"], live_mode=eff_map["B2"].live_mode)
    b8_3m1h = replace(
        code_map["B8"],
        live_mode=eff_map["B8"].live_mode,
        trigger_tf="3min",
        setup_tf="9min",
        macro_tf="1h",
    )

    specs: list[tuple[str, str, str, ExperimentalFlowConfig, str, list[tuple[Any, dict[str, Any]]]]] = [
        (
            "B3",
            "B3_5m_tf_harmonic",
            "tf_harmonic",
            b3_5m,
            "B3_seed_9m20m4h",
            [
                ("3m/15m/1h", {"trigger_tf": "3min", "setup_tf": "15min", "macro_tf": "1h"}),
                ("5m/15m/45m", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "45min"}),
                ("5m/15m/1h", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"}),
                ("5m/20m/1h", {"trigger_tf": "5min", "setup_tf": "20min", "macro_tf": "1h"}),
                ("5m/15m/2h", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "2h"}),
                ("9m/20m/1h", {"trigger_tf": "9min", "setup_tf": "20min", "macro_tf": "1h"}),
            ],
        ),
        (
            "B3",
            "B3_5m_displacement_mult",
            "displacement_mult",
            b3_5m,
            "B3_seed_9m20m4h",
            [(v, {"displacement_mult": v}) for v in [0.45, 0.50, 0.55, 0.60, 0.70, 0.80]],
        ),
        (
            "B3",
            "B3_5m_buffer_atr_mult",
            "buffer_atr_mult",
            b3_5m,
            "B3_seed_9m20m4h",
            [(v, {"buffer_atr_mult": v}) for v in [0.65, 0.80, 0.95, 1.10]],
        ),
        (
            "B3",
            "B3_5m_max_chase_atr",
            "max_chase_atr",
            b3_5m,
            "B3_seed_9m20m4h",
            [(v, {"max_chase_atr": v}) for v in [2.00, 2.50, 3.00, 3.50]],
        ),
        (
            "B3",
            "B3_5m_macro_e21_shield",
            "max_macro_e21_counter_atr",
            b3_5m,
            "B3_seed_9m20m4h",
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.15, 0.25, 0.35, 0.50, None]],
        ),
        (
            "B3",
            "B3_5m_sl_bounds",
            "sl_bounds",
            b3_5m,
            "B3_seed_9m20m4h",
            [
                ("cur_420_1050_3.4", {}),
                (
                    "5m_380_950_3.6",
                    {
                        "sl_min_dist": 380.0,
                        "sl_max_dist": 950.0,
                        "max_sl_atr": 3.6,
                        "max_sl_chase_atr": 4.8,
                        "tp_floor": 608.0,
                        "tp_ceiling": 1650.0,
                    },
                ),
                (
                    "5m_420_1000_3.8",
                    {
                        "sl_min_dist": 420.0,
                        "sl_max_dist": 1000.0,
                        "max_sl_atr": 3.8,
                        "max_sl_chase_atr": 5.0,
                        "tp_floor": 672.0,
                        "tp_ceiling": 1750.0,
                    },
                ),
                (
                    "5m_420_1050_3.8",
                    {
                        "sl_min_dist": 420.0,
                        "sl_max_dist": 1050.0,
                        "max_sl_atr": 3.8,
                        "max_sl_chase_atr": 5.0,
                    },
                ),
            ],
        ),
        (
            "B11",
            "B11_3m_sl_atr_cap",
            "max_sl_atr",
            b11_cur,
            "B11_effective",
            [
                (2.2, {"buffer_cap_atr": None, "max_sl_atr": None, "max_sl_chase_atr": None}),
                (3.2, {"buffer_cap_atr": 1.05, "max_sl_atr": 3.2, "max_sl_chase_atr": 4.0}),
                (3.6, {"buffer_cap_atr": 1.15, "max_sl_atr": 3.6, "max_sl_chase_atr": 4.5}),
                (4.2, {"buffer_cap_atr": 1.15, "max_sl_atr": 4.2, "max_sl_chase_atr": 5.0}),
                (4.5, {"buffer_cap_atr": 1.25, "max_sl_atr": 4.5, "max_sl_chase_atr": 5.5}),
            ],
        ),
        (
            "B11",
            "B11_3m_primary_rr",
            "primary_rr",
            b11_cur,
            "B11_effective",
            [
                (1.35, {"primary_rr": 1.35, "tp_floor": 567.0}),
                (1.45, {"primary_rr": 1.45, "tp_floor": 609.0}),
                (1.60, {"primary_rr": 1.60, "tp_floor": 672.0}),
                (1.75, {"primary_rr": 1.75, "tp_floor": 672.0}),
            ],
        ),
        (
            "B11",
            "B11_3m_max_mss_body",
            "max_mss_body_atr",
            b11_cur,
            "B11_effective",
            [(v, {"max_mss_body_atr": v}) for v in [1.30, 1.45, 1.65, 1.85]],
        ),
        (
            "B10",
            "B10_d1_trend_adx",
            "d1_trend_align_adx",
            b10_cur,
            "B10_effective",
            [(v, {"d1_trend_align_adx": v}) for v in [18.0, 20.0, 22.0, 25.0, 28.0]],
        ),
        (
            "B10",
            "B10_max_setup_adx",
            "max_setup_adx",
            b10_cur,
            "B10_effective",
            [(v, {"max_setup_adx": v}) for v in [24.0, 28.0, 32.0, 36.0]],
        ),
        (
            "B5",
            "B5_tf_harmonic",
            "tf_harmonic",
            b5_15m,
            "B5_seed_15m1h4h",
            [
                ("5m/15m/1h", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"}),
                ("9m/45m/3h", {"trigger_tf": "9min", "setup_tf": "45min", "macro_tf": "3h"}),
                ("15m/1h/4h", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h"}),
                ("15m/1h/2h", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "2h"}),
            ],
        ),
        (
            "B2",
            "B2_ob_room_gate",
            "min_opposing_htf_ob_room_r",
            b2_15m,
            "B2_seed_15m1h4h",
            [(v, {"min_opposing_htf_ob_room_r": v}) for v in [0.60, 0.80, 1.00, 1.20, None]],
        ),
        (
            "B8",
            "B8_3m1h_setup_harmonic",
            "setup_tf",
            b8_3m1h,
            "B8_seed_5m15m1h",
            [(v, {"setup_tf": v}) for v in ["6min", "9min", "12min", "15min"]],
        ),
        (
            "B8",
            "B8_3m1h_min_pool_score",
            "min_pool_score",
            b8_3m1h,
            "B8_seed_5m15m1h",
            [(v, {"min_pool_score": v}) for v in [2.50, 2.75, 3.00, 3.25]],
        ),
    ]

    jobs: list[dict[str, Any]] = []
    for fid, sid, pname, base_c, ref_lbl, pts in specs:
        eff_aug = be.OUT_ROOT / "phase1_manifests" / "aug15" / f"{fid}_effective.json"
        ref_aug = be.OUT_ROOT / "phase1_manifests" / "aug15" / f"{ref_lbl}.json"
        eff_1y = be.OUT_ROOT / "phase1_manifests" / "full1y" / f"{fid}_effective.json"
        ref_1y = be.OUT_ROOT / "phase1_manifests" / "full1y" / f"{ref_lbl}.json"
        for idx, (val, ov) in enumerate(pts):
            jobs.append(
                {
                    "flow_id": fid,
                    "series_id": sid,
                    "param_name": pname,
                    "param_val": val,
                    "idx": idx,
                    "cfg": replace(base_c, **ov),
                    "eff_aug": str(eff_aug),
                    "ref_aug": str(ref_aug),
                    "eff_1y": str(eff_1y),
                    "ref_1y": str(ref_1y),
                }
            )
    return jobs


def main() -> int:
    t0 = time.time()
    eff_map = {c.flow_id: c for c in resolve_effective_flow_configs() if c.symbol == be.SYM}
    code_map = {c.flow_id: c for c in DEFAULT_BTC_FLOWS if c.symbol == be.SYM}
    jobs = _build_p3_jobs(eff_map, code_map)

    b_map: dict[tuple[str, str, str, str], list[dict[str, Any]]] = {}
    for j in jobs:
        c_j: ExperimentalFlowConfig = j["cfg"]
        b_map.setdefault((str(j["flow_id"]), c_j.trigger_tf, c_j.setup_tf, c_j.macro_tf), []).append(j)
    batches = list(b_map.values())

    mmap_aug = sorted((be.OUT_ROOT / "mmap_cache").glob("p1_aug15_*"))[-1]
    mmap_1y = sorted((be.OUT_ROOT / "mmap_cache").glob("p1_1y_*"))[-1]

    print(f"[Phase3-StageA] Scanning {len(jobs)} points in {len(batches)} batches on Aug15...", flush=True)
    by_key: dict[tuple[str, int], dict[str, Any]] = {}
    with ProcessPoolExecutor(max_workers=2, initializer=_init_p3_worker, initargs=(str(mmap_aug),)) as pool_a:
        futs_a = [pool_a.submit(_eval_p3_aug_batch, b) for b in batches]
        for fut in as_completed(futs_a):
            for rec in fut.result():
                by_key[(rec["series_id"], rec["idx"])] = rec

    print(f"[Phase3-StageB] Scanning {len(jobs)} points in {len(batches)} batches on 1Y-2026 & OOS ({time.time() - t0:.1f}s)...", flush=True)
    with ProcessPoolExecutor(max_workers=2, initializer=_init_p3_worker, initargs=(str(mmap_1y),)) as pool_b:
        futs_b = [pool_b.submit(_eval_p3_1y_batch, b) for b in batches]
        for fut in as_completed(futs_b):
            for rec_1y in fut.result():
                rec = by_key[(rec_1y["series_id"], rec_1y["idx"])]
                rec.update(rec_1y)

    by_series: dict[str, list[dict[str, Any]]] = {}
    for rec in by_key.values():
        by_series.setdefault(rec["series_id"], []).append(rec)

    out_summary: dict[str, Any] = {}
    print("\n=== PHASE 3 FOCUSED VERIFICATION & ABLATION ===", flush=True)
    for sid, items in sorted(by_series.items()):
        items.sort(key=lambda x: x["idx"])
        pname = items[0]["param_name"]
        num_eff_aug: list[dict[str, Any]] = []
        num_ref_aug: list[dict[str, Any]] = []
        num_eff_1y: list[dict[str, Any]] = []
        num_ref_1y: list[dict[str, Any]] = []
        for it in items:
            pv = it["param_val"]
            if isinstance(pv, (int, float)) and not isinstance(pv, bool):
                for lst, ab_src in (
                    (num_eff_aug, it["ab_vs_eff"]),
                    (num_ref_aug, it["ab_vs_ref"]),
                    (num_eff_1y, it["ab_1y_vs_eff"]),
                    (num_ref_1y, it["ab_1y_vs_ref"]),
                ):
                    ab_c = dict(ab_src)
                    ab_c["delta_net_r"] = ab_c["d_net_r"]
                    lst.append({"param_name": pname, "param_value": float(pv), "window_aligned": True, "ab_comparison": ab_c})
        plat_eff_aug = evaluate_plateau_series(num_eff_aug) if len(num_eff_aug) >= 3 else []
        plat_ref_aug = evaluate_plateau_series(num_ref_aug) if len(num_ref_aug) >= 3 else []
        plat_eff_1y = evaluate_plateau_series(num_eff_1y) if len(num_eff_1y) >= 3 else []
        plat_ref_1y = evaluate_plateau_series(num_ref_1y) if len(num_ref_1y) >= 3 else []
        span_ea = max((int(p.get("plateau_span", 0)) for p in plat_eff_aug), default=0)
        span_ra = max((int(p.get("plateau_span", 0)) for p in plat_ref_aug), default=0)
        span_e1 = max((int(p.get("plateau_span", 0)) for p in plat_eff_1y), default=0)
        span_r1 = max((int(p.get("plateau_span", 0)) for p in plat_ref_1y), default=0)
        print(f"\n  Series {sid} (Span EffAug={span_ea} Eff1Y={span_e1} RefAug={span_ra} Ref1Y={span_r1}):", flush=True)
        for pt in items:
            a, r45, y, oh1 = pt["aug15"], pt["recent45d"], pt["full1y"], pt["oos_h1_2026"]
            ge, gr, g1e, g1r = pt["ab_vs_eff"], pt["ab_vs_ref"], pt["ab_1y_vs_eff"], pt["ab_1y_vs_ref"]
            print(
                f"    val={str(pt['param_val']):17s} ({pt['tfs']:13s}) | "
                f"Aug15: n={a['n']:2d} {a['net_r']:+6.2f}R PF={a['pf']:4.2f} DD={a['mdd_r']:5.2f}R | "
                f"45d={r45['net_r']:+5.1f}R | "
                f"1Y26: n={y['n']:3d} {y['net_r']:+6.2f}R PF={y['pf']:4.2f} DD={y['mdd_r']:5.2f}R | "
                f"OOSH1={oh1['net_r']:+6.2f}R | "
                f"Gates(EA/E1/RA/R1)={int(ge['all_gates_passed'])}/{int(g1e['all_gates_passed'])}/{int(gr['all_gates_passed'])}/{int(g1r['all_gates_passed'])}",
                flush=True,
            )
        out_summary[sid] = {
            "flow_id": items[0]["flow_id"],
            "param_name": pname,
            "span_eff_aug": span_ea,
            "span_eff_1y": span_e1,
            "span_ref_aug": span_ra,
            "span_ref_1y": span_r1,
            "points": items,
        }

    be.atomic_write_json(be.OUT_ROOT / "phase3_6window_verify.json", out_summary)
    print(f"[Phase3] Saved scratch/btc_research/phase3_6window_verify.json in {time.time() - t0:.1f}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

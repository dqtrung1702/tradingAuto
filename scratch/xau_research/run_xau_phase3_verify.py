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
if str(ROOT / "scratch" / "xau_research") not in sys.path:
    sys.path.insert(0, str(ROOT / "scratch" / "xau_research"))

from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, ExperimentalFlowConfig, resolve_effective_flow_configs
from tools.quant_tournament_harness import evaluate_plateau_series
from tools.radartrading_ops import compare_manifests_programmatic
import xau_engine as xe

_P3_SINGLE: dict[str, Any] = {}


def _init_p3_single(mmap_str: str) -> None:
    xe.install_memoizer()
    frames, stream, nw = xe.attach_xau_env(Path(mmap_str))
    _P3_SINGLE["env"] = (frames, stream, nw)


def _eval_stage_aug15(series_batch: list[dict[str, Any]]) -> list[dict[str, Any]]:
    f_aug, s_aug, nw_aug = _P3_SINGLE["env"]
    out: list[dict[str, Any]] = []
    for job in series_batch:
        fid = str(job["flow_id"])
        sid = str(job["series_id"])
        pname = str(job["param_name"])
        pval = job["param_val"]
        idx = int(job["idx"])
        cfg: ExperimentalFlowConfig = job["cfg"]

        trs_aug = xe.dispatch_xau_cfg(cfg, f_aug, s_aug, nw_aug, xe.W_AUG15)
        aug_m_path = xe.OUT_ROOT / "phase3_manifests" / "aug15" / fid / f"{sid}_{idx:02d}.json"
        xe.save_light_manifest(
            aug_m_path,
            xe.W_AUG15,
            cfg,
            trs_aug,
            xe.W_END,
            grid_meta={"param": pname, "value": pval, "idx": idx},
        )
        eff_aug_m = xe.OUT_ROOT / "phase1_manifests" / "aug15" / f"{fid}_effective.json"
        rep_aug = compare_manifests_programmatic(eff_aug_m, aug_m_path, flows={fid})
        out.append(
            {
                "series_id": sid,
                "idx": idx,
                "manifest_aug15": str(aug_m_path),
                "aug15": xe.summarize_window(trs_aug, xe.W_AUG15, xe.W_END, None),
                "recent45d": xe.summarize_window(trs_aug, xe.W_45D, xe.W_END, None),
                "rep_aug15": rep_aug,
            }
        )
    return out


def _eval_stage_17m(series_batch: list[dict[str, Any]]) -> list[dict[str, Any]]:
    f_17m, s_17m, nw_17m = _P3_SINGLE["env"]
    out: list[dict[str, Any]] = []
    for job in series_batch:
        fid = str(job["flow_id"])
        sid = str(job["series_id"])
        pname = str(job["param_name"])
        pval = job["param_val"]
        idx = int(job["idx"])
        cfg: ExperimentalFlowConfig = job["cfg"]

        trs_17m = xe.dispatch_xau_cfg(cfg, f_17m, s_17m, nw_17m, xe.W_17M)
        y1_m_path = xe.OUT_ROOT / "phase3_manifests" / "full1y" / fid / f"{sid}_{idx:02d}.json"
        xe.save_light_manifest(
            y1_m_path,
            xe.W_1Y,
            cfg,
            trs_17m,
            xe.W_END,
            grid_meta={"param": pname, "value": pval, "idx": idx},
        )
        eff_1y_m = xe.OUT_ROOT / "phase1_manifests" / "full1y" / f"{fid}_effective.json"
        rep_1y = compare_manifests_programmatic(eff_1y_m, y1_m_path, flows={fid})
        out.append(
            {
                "series_id": sid,
                "idx": idx,
                "manifest_1y": str(y1_m_path),
                "full1y": xe.summarize_window(trs_17m, xe.W_1Y, xe.W_END, None),
                "oos_h1_2026": xe.summarize_window(trs_17m, xe.W_1Y, xe.W_OOS26_END, None),
                "oos_2025": xe.summarize_window(trs_17m, xe.W_17M, xe.W_OOS25_END, None),
                "full17m": xe.summarize_window(trs_17m, xe.W_17M, xe.W_END, None),
                "rep_1y": rep_1y,
            }
        )
    return out


def main() -> int:
    t0 = time.time()
    eff_map = {c.flow_id: c for c in resolve_effective_flow_configs() if c.symbol == xe.SYM}
    code_map = {c.flow_id: c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.symbol == xe.SYM}

    x1_5m = replace(code_map["X1"], live_mode=eff_map["X1"].live_mode)
    x6_9m = replace(code_map["X6"], live_mode=eff_map["X6"].live_mode)
    x3_al = replace(eff_map["X3"], align_setup_bias=True)

    specs: list[tuple[str, str, str, ExperimentalFlowConfig, list[tuple[Any, dict[str, Any]]]]] = [
        (
            "X1",
            "X1_5m_e21_shield",
            "max_macro_e21_counter_atr",
            x1_5m,
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.15, 0.25, 0.35, 0.50, None]],
        ),
        (
            "X1",
            "X1_5m_chase_plateau",
            "max_chase_atr",
            x1_5m,
            [(v, {"max_chase_atr": v}) for v in [1.75, 2.00, 2.25, 2.50]],
        ),
        (
            "X3",
            "X3_aligned_disp_plateau",
            "displacement_mult",
            x3_al,
            [(v, {"displacement_mult": v}) for v in [0.42, 0.46, 0.50, 0.54, 0.58]],
        ),
        (
            "X3",
            "X3_aligned_chase_plateau",
            "max_chase_atr",
            x3_al,
            [(v, {"max_chase_atr": v}) for v in [0.80, 0.85, 0.90, 0.95]],
        ),
        (
            "X5",
            "X5_buf_plateau",
            "buffer_atr_mult",
            eff_map["X5"],
            [(v, {"buffer_atr_mult": v}) for v in [0.40, 0.45, 0.50, 0.55, 0.65]],
        ),
        (
            "X6",
            "X6_9m_buf_plateau",
            "buffer_atr_mult",
            x6_9m,
            [(v, {"buffer_atr_mult": v}) for v in [0.85, 1.00, 1.15, 1.30]],
        ),
        (
            "X7",
            "X7_rr_plateau",
            "primary_rr",
            eff_map["X7"],
            [(v, {"primary_rr": v}) for v in [1.40, 1.45, 1.50, 1.55, 1.60, 1.65, 1.75]],
        ),
        (
            "X7",
            "X7_disp_plateau",
            "displacement_mult",
            eff_map["X7"],
            [(v, {"displacement_mult": v}) for v in [0.45, 0.50, 0.55, 0.60]],
        ),
        (
            "X9",
            "X9_buf_plateau",
            "buffer_atr_mult",
            eff_map["X9"],
            [(v, {"buffer_atr_mult": v}) for v in [0.50, 0.58, 0.65, 0.72, 0.80, 0.90]],
        ),
        (
            "X10",
            "X10_mss_body_plateau",
            "max_mss_body_atr",
            eff_map["X10"],
            [(v, {"max_mss_body_atr": v}) for v in [1.15, 1.25, 1.35, 1.45, 1.55, 1.65]],
        ),
    ]

    batches: list[list[dict[str, Any]]] = []
    job_meta: dict[tuple[str, int], dict[str, Any]] = {}
    total_pts = 0
    for fid, sid, pname, base_cfg, pts in specs:
        batch: list[dict[str, Any]] = []
        for idx, (val, ov) in enumerate(pts):
            cfg_i = replace(base_cfg, **ov)
            j = {
                "flow_id": fid,
                "series_id": sid,
                "param_name": pname,
                "param_val": val,
                "idx": idx,
                "cfg": cfg_i,
            }
            batch.append(j)
            job_meta[(sid, idx)] = {
                "flow_id": fid,
                "series_id": sid,
                "param_name": pname,
                "param_val": val,
                "idx": idx,
                "tfs": f"{cfg_i.trigger_tf}/{cfg_i.setup_tf}/{cfg_i.macro_tf}",
            }
            total_pts += 1
        batches.append(batch)

    mmap_aug15 = xe.OUT_ROOT / "mmap_cache" / "p3_aug15"
    if not (mmap_aug15 / "bundle_manifest.json").exists():
        mmap_aug15 = xe.export_xau_mmap(xe.W_AUG15, "p3_aug15")
    print(f"[Phase3 StageA] Running {total_pts} Aug15 points across {len(batches)} series batches...", flush=True)
    aug_map: dict[tuple[str, int], dict[str, Any]] = {}
    done_a = 0
    with ProcessPoolExecutor(
        max_workers=3,
        initializer=_init_p3_single,
        initargs=(str(mmap_aug15),),
    ) as pool_a:
        futs_a = [pool_a.submit(_eval_stage_aug15, b) for b in batches]
        for fut in as_completed(futs_a):
            res_list = fut.result()
            for r in res_list:
                aug_map[(r["series_id"], r["idx"])] = r
                done_a += 1
            s0 = res_list[0]["series_id"]
            print(f"  [StageA {done_a:2d}/{total_pts}] {s0} done ({time.time() - t0:.1f}s)", flush=True)

    mmap_17m = xe.OUT_ROOT / "mmap_cache" / "p3_17m"
    if not (mmap_17m / "bundle_manifest.json").exists():
        mmap_17m = xe.export_xau_mmap(xe.W_17M, "p3_17m")
    print(f"[Phase3 StageB] Running {total_pts} Full-17M/1Y/OOS points across {len(batches)} series batches...", flush=True)
    m17_map: dict[tuple[str, int], dict[str, Any]] = {}
    done_b = 0
    with ProcessPoolExecutor(
        max_workers=3,
        initializer=_init_p3_single,
        initargs=(str(mmap_17m),),
    ) as pool_b:
        futs_b = [pool_b.submit(_eval_stage_17m, b) for b in batches]
        for fut in as_completed(futs_b):
            res_list = fut.result()
            for r in res_list:
                m17_map[(r["series_id"], r["idx"])] = r
                done_b += 1
            s0 = res_list[0]["series_id"]
            print(f"  [StageB {done_b:2d}/{total_pts}] {s0} done ({time.time() - t0:.1f}s)", flush=True)

    by_series: dict[str, list[dict[str, Any]]] = {}
    for key, meta in job_meta.items():
        merged = {**meta, **aug_map[key], **m17_map[key]}
        by_series.setdefault(meta["series_id"], []).append(merged)

    report_out: dict[str, Any] = {}
    for sid, items in sorted(by_series.items()):
        items.sort(key=lambda x: x["idx"])
        pname = items[0]["param_name"]
        fid = items[0]["flow_id"]
        num_aug: list[dict[str, Any]] = []
        num_1y: list[dict[str, Any]] = []
        for it in items:
            pv = it["param_val"]
            if isinstance(pv, (int, float)) and not isinstance(pv, bool):
                num_aug.append({"param_name": pname, "param_value": float(pv), "window_aligned": True, "ab_comparison": it["rep_aug15"]})
                num_1y.append({"param_name": pname, "param_value": float(pv), "window_aligned": True, "ab_comparison": it["rep_1y"]})
        plat_aug = evaluate_plateau_series(num_aug) if len(num_aug) >= 3 else []
        plat_1y = evaluate_plateau_series(num_1y) if len(num_1y) >= 3 else []
        span_aug = max((int(p.get("plateau_span", 0)) for p in plat_aug), default=0)
        span_1y = max((int(p.get("plateau_span", 0)) for p in plat_1y), default=0)

        print(f"\n=== {sid} ({fid} | Aug15_PlateauSpan={span_aug} | 1Y_PlateauSpan={span_1y}) ===", flush=True)
        for it in items:
            a = it["aug15"]
            y = it["full1y"]
            oh1 = it["oos_h1_2026"]
            o25 = it["oos_2025"]
            m17 = it["full17m"]
            ra = it["rep_aug15"]
            ry = it["rep_1y"]
            print(
                f"  val={str(it['param_val']):6s} | Aug15: n={a['n']:2d} {a['net_r']:+6.2f}R PF={a['pf']:4.2f} DD={a['mdd_r']:4.2f}R "
                f"(Gates={ra['all_gates_passed']} Rej={ra['removed']['saved_sl']}SL/{ra['removed']['clipped_win']}W {ra['removed']['exp_r']:+.2f} WF={ra['walk_forward_stable']}) | "
                f"1Y26: n={y['n']:3d} {y['net_r']:+6.2f}R PF={y['pf']:4.2f} DD={y['mdd_r']:4.2f}R (1YGates={ry['all_gates_passed']}) | "
                f"OOSH1={oh1['net_r']:+6.2f}R | OOS25={o25['net_r']:+6.2f}R | 17M={m17['net_r']:+6.2f}R (B/S={m17['buy_r']:+.1f}/{m17['sell_r']:+.1f})",
                flush=True,
            )

        report_out[sid] = {
            "flow_id": fid,
            "param_name": pname,
            "aug15_plateau_span": span_aug,
            "full1y_plateau_span": span_1y,
            "plat_aug": plat_aug,
            "plat_1y": plat_1y,
            "points": [
                {
                    "idx": it["idx"],
                    "param_val": it["param_val"],
                    "tfs": it["tfs"],
                    "manifest_aug15": it["manifest_aug15"],
                    "manifest_1y": it["manifest_1y"],
                    "aug15": it["aug15"],
                    "recent45d": it["recent45d"],
                    "full1y": it["full1y"],
                    "oos_h1_2026": it["oos_h1_2026"],
                    "oos_2025": it["oos_2025"],
                    "full17m": it["full17m"],
                    "aug15_gates": it["rep_aug15"]["all_gates_passed"],
                    "aug15_rej_exp": it["rep_aug15"]["removed"]["exp_r"],
                    "aug15_wf": it["rep_aug15"]["walk_forward_stable"],
                    "full1y_gates": it["rep_1y"]["all_gates_passed"],
                    "full1y_rej_exp": it["rep_1y"]["removed"]["exp_r"],
                    "full1y_wf": it["rep_1y"]["walk_forward_stable"],
                }
                for it in items
            ],
        }

    xe.atomic_write_json(xe.OUT_ROOT / "phase3_6window_verify.json", report_out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

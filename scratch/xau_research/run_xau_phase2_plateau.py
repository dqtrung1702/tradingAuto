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
import scripts.backtest_live_parity as btlp
from tools.quant_tournament_harness import evaluate_plateau_series
import xau_engine as xe

_W_SINGLE_ENV: dict[str, Any] = {}


def _init_single_worker(mmap_str: str) -> None:
    xe.install_memoizer()
    frames, stream, nw = xe.attach_xau_env(Path(mmap_str))
    for extra_tf in ("6min", "12min"):
        btlp._ensure_tf_frame(frames, extra_tf)
    _W_SINGLE_ENV["env"] = (frames, stream, nw)


def _eval_aug15_item(job: dict[str, Any]) -> dict[str, Any]:
    fid = str(job["flow_id"])
    series_id = str(job["series_id"])
    param_name = str(job["param_name"])
    param_val = job["param_val"]
    idx = int(job["idx"])
    cfg: ExperimentalFlowConfig = job["cfg"]
    eff_base_manifest = Path(job["eff_base_manifest"])
    anc_base_manifest = Path(job["anc_base_manifest"])

    f_aug, s_aug, nw_aug = _W_SINGLE_ENV["env"]
    trs_aug = xe.dispatch_xau_cfg(cfg, f_aug, s_aug, nw_aug, xe.W_AUG15)
    cand_aug_path = xe.OUT_ROOT / "phase2_manifests" / fid / f"{series_id}_{idx:02d}.json"
    xe.save_light_manifest(
        cand_aug_path,
        xe.W_AUG15,
        cfg,
        trs_aug,
        xe.W_END,
        grid_meta={"param": param_name, "value": param_val, "idx": idx},
    )
    aug_s = xe.summarize_window(trs_aug, xe.W_AUG15, xe.W_END, None)
    r45_s = xe.summarize_window(trs_aug, xe.W_45D, xe.W_END, None)
    vs_eff = xe.ab_gate_summary(eff_base_manifest, cand_aug_path, fid)
    vs_anc = xe.ab_gate_summary(anc_base_manifest, cand_aug_path, fid)
    return {
        "flow_id": fid,
        "series_id": series_id,
        "param_name": param_name,
        "param_val": param_val,
        "idx": idx,
        "tfs": f"{cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf}",
        "manifest_aug15": str(cand_aug_path),
        "aug15": aug_s,
        "recent45d": r45_s,
        "ab_vs_eff": vs_eff,
        "ab_vs_anc": vs_anc,
    }


def _eval_1y_item(job: dict[str, Any]) -> tuple[str, int, dict[str, Any], dict[str, Any]]:
    series_id = str(job["series_id"])
    idx = int(job["idx"])
    cfg: ExperimentalFlowConfig = job["cfg"]
    f_1y, s_1y, nw_1y = _W_SINGLE_ENV["env"]
    trs_1y = xe.dispatch_xau_cfg(cfg, f_1y, s_1y, nw_1y, xe.W_1Y)
    y1_s = xe.summarize_window(trs_1y, xe.W_1Y, xe.W_END, None)
    oosh1_s = xe.summarize_window(trs_1y, xe.W_1Y, xe.W_OOS26_END, None)
    return series_id, idx, y1_s, oosh1_s


def _build_all_series(
    eff_map: dict[str, ExperimentalFlowConfig],
    code_map: dict[str, ExperimentalFlowConfig],
) -> tuple[dict[str, ExperimentalFlowConfig], list[dict[str, Any]]]:
    anchors: dict[str, ExperimentalFlowConfig] = {}

    x1_anc = replace(code_map["X1"], live_mode=eff_map["X1"].live_mode)
    anchors["X1"] = x1_anc

    anchors["X2"] = eff_map["X2"]
    anchors["X3"] = eff_map["X3"]
    anchors["X4"] = eff_map["X4"]
    anchors["X5"] = eff_map["X5"]

    x6_anc = replace(code_map["X6"], live_mode=eff_map["X6"].live_mode)
    anchors["X6"] = x6_anc

    anchors["X7"] = eff_map["X7"]
    anchors["X8"] = eff_map["X8"]
    anchors["X9"] = eff_map["X9"]
    anchors["X10"] = eff_map["X10"]

    specs: list[tuple[str, str, str, list[tuple[Any, dict[str, Any]]]]] = [
        (
            "X1",
            "X1_tf_arch",
            "tf_arch",
            [
                ("20m/1h/3h_eff", {"trigger_tf": "20min", "setup_tf": "1h", "macro_tf": "3h"}),
                ("15m/1h/3h", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "3h"}),
                ("15m/1h/4h", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h"}),
                ("5m/1h/4h_seed", {"trigger_tf": "5min", "setup_tf": "1h", "macro_tf": "4h"}),
                ("5m/15m/1h", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"}),
            ],
        ),
        (
            "X1",
            "X1_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [1.25, 1.50, 1.75, 2.00, 2.25, 2.50]],
        ),
        (
            "X1",
            "X1_displacement_mult",
            "displacement_mult",
            [(v, {"displacement_mult": v}) for v in [0.40, 0.50, 0.55, 0.65, 0.75]],
        ),
        (
            "X1",
            "X1_buffer_atr_mult",
            "buffer_atr_mult",
            [(v, {"buffer_atr_mult": v}) for v in [0.50, 0.60, 0.70, 0.85, 1.00]],
        ),
        (
            "X1",
            "X1_primary_rr",
            "primary_rr",
            [(v, {"primary_rr": v}) for v in [1.40, 1.50, 1.60, 1.75, 1.90]],
        ),
        (
            "X1",
            "X1_macro_e21_shield",
            "max_macro_e21_counter_atr",
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.15, 0.25, 0.35, 0.50, 0.75, None]],
        ),
        (
            "X1",
            "X1_trig_inv_and_ob_room",
            "struct_gate",
            [
                ("trig_inv_on", {"trigger_invalidation": True}),
                ("ob_room_0.8", {"min_opposing_htf_ob_room_r": 0.80}),
                ("ob_room_1.0", {"min_opposing_htf_ob_room_r": 1.00}),
                ("ob_room_1.2", {"min_opposing_htf_ob_room_r": 1.20}),
            ],
        ),
        (
            "X2",
            "X2_displacement_mult",
            "displacement_mult",
            [(v, {"displacement_mult": v}) for v in [0.45, 0.55, 0.60, 0.70, 0.80]],
        ),
        (
            "X2",
            "X2_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [0.55, 0.70, 0.80, 0.95, 1.10]],
        ),
        (
            "X2",
            "X2_min_pool_score",
            "min_pool_score",
            [(v, {"min_pool_score": v}) for v in [2.25, 2.50, 2.75, 3.00, 3.25]],
        ),
        (
            "X2",
            "X2_setup_e21_stretch",
            "max_setup_e21_stretch_atr",
            [(v, {"max_setup_e21_stretch_atr": v}) for v in [1.40, 1.70, 2.00, 2.40, None]],
        ),
        (
            "X2",
            "X2_failed_pool_cd",
            "failed_pool_cooldown_hours",
            [(v, {"failed_pool_cooldown_hours": v}) for v in [0.0, 4.0, 8.0, 12.0, 16.0]],
        ),
        (
            "X2",
            "X2_macro_e21_shield",
            "max_macro_e21_counter_atr",
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.20, 0.35, 0.50, 0.75, None]],
        ),
        (
            "X3",
            "X3_macro_e21_shield",
            "max_macro_e21_counter_atr",
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.15, 0.25, 0.35, 0.50, 0.75, None]],
        ),
        (
            "X3",
            "X3_ob_room_gate",
            "min_opposing_htf_ob_room_r",
            [(v, {"min_opposing_htf_ob_room_r": v}) for v in [0.75, 0.90, 1.05, 1.20, None]],
        ),
        (
            "X3",
            "X3_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [0.60, 0.75, 0.85, 1.00, 1.15]],
        ),
        (
            "X3",
            "X3_min_pool_score",
            "min_pool_score",
            [(v, {"min_pool_score": v}) for v in [2.50, 2.75, 3.00, 3.25, 3.50]],
        ),
        (
            "X3",
            "X3_align_and_disp",
            "align_disp",
            [
                ("align_true_d0.4", {"align_setup_bias": True, "displacement_mult": 0.40}),
                ("align_true_d0.5", {"align_setup_bias": True, "displacement_mult": 0.50}),
                ("align_true_d0.6", {"align_setup_bias": True, "displacement_mult": 0.60}),
                ("align_false_d0.6", {"align_setup_bias": False, "displacement_mult": 0.60}),
            ],
        ),
        (
            "X4",
            "X4_macro_e21_shield",
            "max_macro_e21_counter_atr",
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.15, 0.25, 0.35, 0.50, 0.75, None]],
        ),
        (
            "X4",
            "X4_displacement_mult",
            "displacement_mult",
            [(v, {"displacement_mult": v}) for v in [0.45, 0.55, 0.65, 0.75]],
        ),
        (
            "X4",
            "X4_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [1.75, 2.00, 2.25, 2.50, 2.75]],
        ),
        (
            "X4",
            "X4_tf_and_align",
            "tf_align",
            [
                ("5m/1h/4h_align", {"align_setup_bias": True}),
                ("5m/15m/1h_raw", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "align_setup_bias": False}),
                ("5m/15m/1h_align", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "align_setup_bias": True}),
                ("3m/9m/1h_align", {"trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "1h", "align_setup_bias": True}),
            ],
        ),
        (
            "X5",
            "X5_swing_left",
            "swing_left",
            [(v, {"swing_left": v}) for v in [2, 3, 4, 5, 6]],
        ),
        (
            "X5",
            "X5_macro_e21_shield",
            "max_macro_e21_counter_atr",
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.20, 0.35, 0.50, 0.75, 1.00, None]],
        ),
        (
            "X5",
            "X5_max_setup_adx",
            "max_setup_adx",
            [(v, {"max_setup_adx": v}) for v in [24.0, 28.0, 32.0, 36.0, None]],
        ),
        (
            "X5",
            "X5_buffer_atr_mult",
            "buffer_atr_mult",
            [(v, {"buffer_atr_mult": v}) for v in [0.45, 0.55, 0.70, 0.85]],
        ),
        (
            "X5",
            "X5_min_wick_body_ratio",
            "min_wick_body_ratio",
            [(v, {"min_wick_body_ratio": v}) for v in [1.10, 1.25, 1.40, 1.60]],
        ),
        (
            "X6",
            "X6_setup_tf",
            "setup_tf",
            [(v, {"setup_tf": v}) for v in ["6min", "9min", "12min", "15min"]],
        ),
        (
            "X6",
            "X6_session_gate",
            "session",
            [
                ("all_sessions", {"london_ny_only": False, "session_start_utc": None, "session_end_utc": None}),
                ("lon_ny_06_20", {"london_ny_only": True, "session_start_utc": None, "session_end_utc": None}),
                ("sess_07_20", {"london_ny_only": True, "session_start_utc": 7, "session_end_utc": 20}),
                ("sess_08_20", {"london_ny_only": True, "session_start_utc": 8, "session_end_utc": 20}),
            ],
        ),
        (
            "X6",
            "X6_macro_e21_shield",
            "max_macro_e21_counter_atr",
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.20, 0.35, 0.50, 0.75, None]],
        ),
        (
            "X6",
            "X6_min_pool_score",
            "min_pool_score",
            [(v, {"min_pool_score": v}) for v in [2.75, 3.00, 3.25, 3.50]],
        ),
        (
            "X6",
            "X6_buffer_atr_mult",
            "buffer_atr_mult",
            [(v, {"buffer_atr_mult": v}) for v in [0.85, 1.00, 1.15, 1.30]],
        ),
        (
            "X6",
            "X6_primary_rr",
            "primary_rr",
            [(v, {"primary_rr": v}) for v in [1.20, 1.30, 1.45, 1.60]],
        ),
        (
            "X6",
            "X6_align_setup",
            "align_setup_bias",
            [(v, {"align_setup_bias": v}) for v in [False, True]],
        ),
        (
            "X7",
            "X7_displacement_mult",
            "displacement_mult",
            [(v, {"displacement_mult": v}) for v in [0.40, 0.50, 0.55, 0.60, 0.65, 0.75]],
        ),
        (
            "X7",
            "X7_max_mss_body_atr",
            "max_mss_body_atr",
            [(v, {"max_mss_body_atr": v}) for v in [1.25, 1.40, 1.55, 1.70, 1.90, 2.20, 3.00]],
        ),
        (
            "X7",
            "X7_macro_e21_shield",
            "max_macro_e21_counter_atr",
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.15, 0.25, 0.35, 0.50, 0.75, None]],
        ),
        (
            "X7",
            "X7_buffer_atr_mult",
            "buffer_atr_mult",
            [(v, {"buffer_atr_mult": v}) for v in [0.45, 0.55, 0.70, 0.85]],
        ),
        (
            "X7",
            "X7_primary_rr",
            "primary_rr",
            [(v, {"primary_rr": v}) for v in [1.30, 1.40, 1.50, 1.65]],
        ),
        (
            "X7",
            "X7_late_stretch",
            "late_session_max_setup_e21_stretch_atr",
            [(v, {"late_session_max_setup_e21_stretch_atr": v}) for v in [1.00, 1.25, 1.50, 1.80]],
        ),
        (
            "X8",
            "X8_ob_room_gate",
            "min_opposing_htf_ob_room_r",
            [(v, {"min_opposing_htf_ob_room_r": v}) for v in [0.70, 0.85, 1.00, 1.15, 1.30, None]],
        ),
        (
            "X8",
            "X8_max_box_width_atr",
            "max_box_width_atr",
            [(v, {"max_box_width_atr": v}) for v in [3.4, 3.8, 4.2, 4.6, 5.2, None]],
        ),
        (
            "X8",
            "X8_setup_e21_stretch",
            "max_setup_e21_stretch_atr",
            [(v, {"max_setup_e21_stretch_atr": v}) for v in [1.5, 1.8, 2.1, 2.5, None]],
        ),
        (
            "X8",
            "X8_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [0.70, 0.85, 1.00, 1.15, 1.30]],
        ),
        (
            "X8",
            "X8_breakout_lookback",
            "breakout_lookback",
            [(v, {"breakout_lookback": v}) for v in [16, 18, 20, 22, 24]],
        ),
        (
            "X9",
            "X9_displacement_mult",
            "displacement_mult",
            [(v, {"displacement_mult": v}) for v in [0.45, 0.55, 0.65, 0.75]],
        ),
        (
            "X9",
            "X9_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [1.75, 2.00, 2.25, 2.50, 2.75]],
        ),
        (
            "X9",
            "X9_buffer_atr_mult",
            "buffer_atr_mult",
            [(v, {"buffer_atr_mult": v}) for v in [0.40, 0.50, 0.65, 0.80]],
        ),
        (
            "X9",
            "X9_macro_e21_shield",
            "max_macro_e21_counter_atr",
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.20, 0.35, 0.50, 0.75, None]],
        ),
        (
            "X10",
            "X10_macro_tf",
            "macro_tf",
            [(v, {"macro_tf": v}) for v in ["30min", "45min", "1h", "2h"]],
        ),
        (
            "X10",
            "X10_macro_e21_shield",
            "max_macro_e21_counter_atr",
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.20, 0.35, 0.50, 0.75, None]],
        ),
        (
            "X10",
            "X10_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [1.50, 1.85, 2.20, 2.50, 2.85]],
        ),
        (
            "X10",
            "X10_max_mss_body_atr",
            "max_mss_body_atr",
            [(v, {"max_mss_body_atr": v}) for v in [1.20, 1.40, 1.65, 1.90]],
        ),
        (
            "X10",
            "X10_primary_rr",
            "primary_rr",
            [(v, {"primary_rr": v}) for v in [1.50, 1.65, 1.80, 1.95]],
        ),
    ]

    jobs: list[dict[str, Any]] = []
    for fid, series_id, param_name, pts in specs:
        base_anc = anchors[fid]
        eff_m = xe.OUT_ROOT / "phase1_manifests" / "aug15" / f"{fid}_effective.json"
        if fid == "X1":
            anc_m = xe.OUT_ROOT / "phase1_manifests" / "aug15" / "X1_seed_5m1h4h.json"
        elif fid == "X6":
            anc_m = xe.OUT_ROOT / "phase1_manifests" / "aug15" / "X6_seed_3m9m45m.json"
        else:
            anc_m = eff_m
        for idx, (val, ov) in enumerate(pts):
            jobs.append(
                {
                    "flow_id": fid,
                    "series_id": series_id,
                    "param_name": param_name,
                    "param_val": val,
                    "idx": idx,
                    "cfg": replace(base_anc, **ov),
                    "eff_base_manifest": str(eff_m),
                    "anc_base_manifest": str(anc_m),
                }
            )
    return anchors, jobs


def main() -> int:
    t0 = time.time()
    eff_map = {c.flow_id: c for c in resolve_effective_flow_configs() if c.symbol == xe.SYM}
    code_map = {c.flow_id: c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.symbol == xe.SYM}
    _, jobs = _build_all_series(eff_map, code_map)

    print(f"[Phase2-StageA] Exporting Aug15 MmapBundle & scanning {len(jobs)} points (3 workers)...", flush=True)
    mmap_aug15 = xe.export_xau_mmap(xe.W_AUG15, "p2_aug15")
    by_key: dict[tuple[str, int], dict[str, Any]] = {}
    done_cnt = 0
    with ProcessPoolExecutor(
        max_workers=3,
        initializer=_init_single_worker,
        initargs=(str(mmap_aug15),),
    ) as pool:
        futs = [pool.submit(_eval_aug15_item, j) for j in jobs]
        for fut in as_completed(futs):
            res = fut.result()
            done_cnt += 1
            by_key[(res["series_id"], res["idx"])] = res
            if done_cnt % 25 == 0 or done_cnt == len(jobs):
                print(
                    f"  [StageA {done_cnt:3d}/{len(jobs)}] {res['series_id']}({res['param_val']}) "
                    f"Aug15={res['aug15']['net_r']:+.2f}R PF={res['aug15']['pf']:.2f} Gates={res['ab_vs_eff']['all_gates_passed']} ({time.time() - t0:.1f}s)",
                    flush=True,
                )

    print(f"[Phase2-StageB] Exporting 1Y-2026 MmapBundle & scanning {len(jobs)} points (3 workers)...", flush=True)
    mmap_1y = xe.export_xau_mmap(xe.W_1Y, "p2_1y")
    done_1y = 0
    with ProcessPoolExecutor(
        max_workers=3,
        initializer=_init_single_worker,
        initargs=(str(mmap_1y),),
    ) as pool:
        futs_1y = [pool.submit(_eval_1y_item, j) for j in jobs]
        for fut in as_completed(futs_1y):
            sid, idx, y1_s, oosh1_s = fut.result()
            done_1y += 1
            rec = by_key[(sid, idx)]
            rec["full1y"] = y1_s
            rec["oos_h1_2026"] = oosh1_s
            if done_1y % 25 == 0 or done_1y == len(jobs):
                print(
                    f"  [StageB {done_1y:3d}/{len(jobs)}] {sid}({rec['param_val']}) "
                    f"1Y26={y1_s['net_r']:+.2f}R PF={y1_s['pf']:.2f} OOSH1={oosh1_s['net_r']:+.2f}R ({time.time() - t0:.1f}s)",
                    flush=True,
                )

    by_series: dict[str, list[dict[str, Any]]] = {}
    for rec in by_key.values():
        by_series.setdefault(rec["series_id"], []).append(rec)

    plateau_summaries: dict[str, Any] = {}
    for sid, items in sorted(by_series.items()):
        items.sort(key=lambda x: x["idx"])
        fid = items[0]["flow_id"]
        pname = items[0]["param_name"]

        num_inputs: list[dict[str, Any]] = []
        for it in items:
            pv = it["param_val"]
            if isinstance(pv, (int, float)) and not isinstance(pv, bool):
                ab_e = dict(it["ab_vs_eff"])
                ab_e["delta_net_r"] = ab_e["d_net_r"]
                num_inputs.append(
                    {
                        "param_name": pname,
                        "param_value": float(pv),
                        "window_aligned": True,
                        "ab_comparison": ab_e,
                    }
                )
        plat_pts = evaluate_plateau_series(num_inputs) if len(num_inputs) >= 3 else []
        max_gate_span = 0
        cur_g = 0
        for it in items:
            if it["ab_vs_eff"]["all_gates_passed"]:
                cur_g += 1
                max_gate_span = max(max_gate_span, cur_g)
            else:
                cur_g = 0

        multi_win_positive_span = 0
        cur_span = 0
        for it in items:
            if (
                it["aug15"]["net_r"] > 0
                and it["aug15"]["pf"] >= 1.30
                and it["aug15"]["mdd_r"] <= 6.50
                and it["full1y"]["net_r"] > 0
                and it["full1y"]["pf"] >= 1.15
                and not it["aug15"]["sl_drift_alert"]
            ):
                cur_span += 1
                multi_win_positive_span = max(multi_win_positive_span, cur_span)
            else:
                cur_span = 0

        plateau_summaries[sid] = {
            "flow_id": fid,
            "param_name": pname,
            "vs_eff_gate_span": max_gate_span,
            "multi_window_healthy_span": multi_win_positive_span,
            "harness_plateau_points": plat_pts,
            "points": items,
        }

    print("\n=== PHASE 2 PLATEAU SUMMARY BY FLOW ===", flush=True)
    for sid, sdata in sorted(plateau_summaries.items()):
        best_pt = max(
            sdata["points"],
            key=lambda p: (
                p["ab_vs_eff"]["all_gates_passed"],
                p["full1y"]["net_r"] > 0 and p["aug15"]["net_r"] > 0,
                round(p["aug15"]["net_r"] + 0.5 * p["full1y"]["net_r"], 2),
            ),
        )
        print(
            f"  {sid:28s} | GateSpan={sdata['vs_eff_gate_span']} "
            f"| Healthy1YSpan={sdata['multi_window_healthy_span']} "
            f"| Best={best_pt['param_val']!s:14s} -> Aug15: n={best_pt['aug15']['n']:2d} {best_pt['aug15']['net_r']:+6.2f}R "
            f"(PF={best_pt['aug15']['pf']:4.2f} DD={best_pt['aug15']['mdd_r']:4.2f}R Gates={best_pt['ab_vs_eff']['all_gates_passed']}) "
            f"| 1Y26: n={best_pt['full1y']['n']:3d} {best_pt['full1y']['net_r']:+6.2f}R (PF={best_pt['full1y']['pf']:4.2f} DD={best_pt['full1y']['mdd_r']:4.2f}R) "
            f"| OOSH1: {best_pt['oos_h1_2026']['net_r']:+6.2f}R",
            flush=True,
        )

    xe.atomic_write_json(xe.OUT_ROOT / "phase2_plateau_report.json", plateau_summaries)
    print(f"[Phase2] Saved scratch/xau_research/phase2_plateau_report.json in {time.time() - t0:.1f}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

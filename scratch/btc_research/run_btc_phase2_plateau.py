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

_W_SINGLE_ENV: dict[str, Any] = {}


def _init_single_worker(mmap_str: str) -> None:
    be.install_memoizer()
    frames, stream, nw = be.attach_btc_env(Path(mmap_str))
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
    trs_aug = be.dispatch_btc_cfg(cfg, f_aug, s_aug, nw_aug, be.W_AUG15)
    cand_aug_path = be.OUT_ROOT / "phase2_manifests" / "aug15" / fid / f"{series_id}_{idx:02d}.json"
    be.save_light_manifest(
        cand_aug_path,
        be.W_AUG15,
        cfg,
        trs_aug,
        be.W_END,
        grid_meta={"param": param_name, "value": param_val, "idx": idx},
    )
    aug_s = be.summarize_window(trs_aug, be.W_AUG15, be.W_END, None)
    r45_s = be.summarize_window(trs_aug, be.W_45D, be.W_END, None)
    vs_eff = be.ab_gate_summary(eff_base_manifest, cand_aug_path, fid)
    vs_anc = be.ab_gate_summary(anc_base_manifest, cand_aug_path, fid)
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


def _eval_aug15_batch(batch: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [_eval_aug15_item(j) for j in batch]


def _eval_1y_item(job: dict[str, Any]) -> tuple[str, int, str, dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]:
    fid = str(job["flow_id"])
    series_id = str(job["series_id"])
    param_name = str(job["param_name"])
    param_val = job["param_val"]
    idx = int(job["idx"])
    cfg: ExperimentalFlowConfig = job["cfg"]
    eff_1y_manifest = Path(job["eff_1y_manifest"])
    anc_1y_manifest = Path(job["anc_1y_manifest"])

    f_1y, s_1y, nw_1y = _W_SINGLE_ENV["env"]
    trs_1y = be.dispatch_btc_cfg(cfg, f_1y, s_1y, nw_1y, be.W_1Y)
    cand_1y_path = be.OUT_ROOT / "phase2_manifests" / "full1y" / fid / f"{series_id}_{idx:02d}.json"
    be.save_light_manifest(
        cand_1y_path,
        be.W_1Y,
        cfg,
        trs_1y,
        be.W_END,
        grid_meta={"param": param_name, "value": param_val, "idx": idx},
    )
    y1_s = be.summarize_window(trs_1y, be.W_1Y, be.W_END, None)
    oosh1_s = be.summarize_window(trs_1y, be.W_1Y, be.W_OOS26_END, None)
    oosq1_s = be.summarize_window(trs_1y, be.W_1Y, be.W_OOS_Q1_END, None)
    oosq2_s = be.summarize_window(trs_1y, be.W_OOS_Q2_START, be.W_OOS26_END, None)
    vs_eff_1y = be.ab_gate_summary(eff_1y_manifest, cand_1y_path, fid)
    vs_anc_1y = be.ab_gate_summary(anc_1y_manifest, cand_1y_path, fid)
    return series_id, idx, str(cand_1y_path), y1_s, oosh1_s, oosq1_s, oosq2_s, vs_eff_1y, vs_anc_1y


def _eval_1y_batch(batch: list[dict[str, Any]]) -> list[tuple[str, int, str, dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]]:
    return [_eval_1y_item(j) for j in batch]


def _build_all_series(
    eff_map: dict[str, ExperimentalFlowConfig],
    code_map: dict[str, ExperimentalFlowConfig],
) -> tuple[dict[str, ExperimentalFlowConfig], list[dict[str, Any]]]:
    anchors: dict[str, ExperimentalFlowConfig] = {
        "B1": replace(code_map["B1"], live_mode=eff_map["B1"].live_mode),
        "B2": replace(code_map["B2"], live_mode=eff_map["B2"].live_mode),
        "B3": replace(code_map["B3"], live_mode=eff_map["B3"].live_mode),
        "B4": eff_map["B4"],
        "B5": replace(code_map["B5"], live_mode=eff_map["B5"].live_mode),
        "B6": replace(code_map["B6"], live_mode=eff_map["B6"].live_mode),
        "B7": eff_map["B7"],
        "B8": replace(code_map["B8"], live_mode=eff_map["B8"].live_mode),
        "B9": eff_map["B9"],
        "B10": eff_map["B10"],
        "B11": eff_map["B11"],
    }

    anc_label_map = {
        "B1": "B1_seed_5m1h4h",
        "B2": "B2_seed_15m1h4h",
        "B3": "B3_seed_9m20m4h",
        "B4": "B4_effective",
        "B5": "B5_seed_15m1h4h",
        "B6": "B6_seed_15m1h4h",
        "B7": "B7_effective",
        "B8": "B8_seed_5m15m1h",
        "B9": "B9_effective",
        "B10": "B10_effective",
        "B11": "B11_effective",
    }

    specs: list[tuple[str, str, str, list[tuple[Any, dict[str, Any]]]]] = [
        (
            "B1",
            "B1_tf_arch",
            "tf_arch",
            [
                ("1h/4h/12h_eff", {"trigger_tf": "1h", "setup_tf": "4h", "macro_tf": "12h"}),
                ("15m/1h/4h", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h"}),
                ("9m/45m/3h", {"trigger_tf": "9min", "setup_tf": "45min", "macro_tf": "3h"}),
                ("5m/1h/4h_seed", {"trigger_tf": "5min", "setup_tf": "1h", "macro_tf": "4h"}),
                ("5m/15m/1h", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"}),
            ],
        ),
        (
            "B1",
            "B1_displacement_mult",
            "displacement_mult",
            [(v, {"displacement_mult": v}) for v in [0.60, 0.70, 0.80, 0.90, 1.00]],
        ),
        (
            "B1",
            "B1_buffer_atr_mult",
            "buffer_atr_mult",
            [(v, {"buffer_atr_mult": v}) for v in [0.75, 0.85, 0.95, 1.05, 1.15]],
        ),
        (
            "B1",
            "B1_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [2.00, 2.50, 3.00, 3.50]],
        ),
        (
            "B1",
            "B1_macro_e21_shield",
            "max_macro_e21_counter_atr",
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.15, 0.25, 0.35, 0.50, None]],
        ),
        (
            "B1",
            "B1_primary_rr",
            "primary_rr",
            [(v, {"primary_rr": v}) for v in [1.45, 1.60, 1.75, 1.90]],
        ),
        (
            "B1",
            "B1_struct_gates",
            "struct_gate",
            [
                ("ob_only_on", {"ob_only": True}),
                ("ob_room_0.8", {"min_opposing_htf_ob_room_r": 0.80}),
                ("ob_room_1.0", {"min_opposing_htf_ob_room_r": 1.00}),
                ("trig_inv_off", {"trigger_invalidation": False}),
            ],
        ),
        (
            "B2",
            "B2_tf_arch",
            "tf_arch",
            [
                ("45m/3h/12h_eff", {"trigger_tf": "45min", "setup_tf": "3h", "macro_tf": "12h"}),
                ("45m/3h/6h", {"trigger_tf": "45min", "setup_tf": "3h", "macro_tf": "6h"}),
                ("30m/1h/4h", {"trigger_tf": "30min", "setup_tf": "1h", "macro_tf": "4h"}),
                ("15m/1h/4h_seed", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h"}),
                ("15m/1h/3h", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "3h"}),
            ],
        ),
        (
            "B2",
            "B2_displacement_mult",
            "displacement_mult",
            [(v, {"displacement_mult": v}) for v in [0.40, 0.45, 0.50, 0.55, 0.65]],
        ),
        (
            "B2",
            "B2_max_mss_body_atr",
            "max_mss_body_atr",
            [(v, {"max_mss_body_atr": v}) for v in [1.30, 1.45, 1.60, 1.80, 2.10]],
        ),
        (
            "B2",
            "B2_buffer_atr_mult",
            "buffer_atr_mult",
            [(v, {"buffer_atr_mult": v}) for v in [0.55, 0.70, 0.85, 1.00]],
        ),
        (
            "B2",
            "B2_primary_rr",
            "primary_rr",
            [(v, {"primary_rr": v}) for v in [1.40, 1.50, 1.60, 1.75]],
        ),
        (
            "B2",
            "B2_macro_e21_shield",
            "max_macro_e21_counter_atr",
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.15, 0.25, 0.35, 0.50, None]],
        ),
        (
            "B3",
            "B3_tf_arch",
            "tf_arch",
            [
                ("9m/45m/3h_eff", {"trigger_tf": "9min", "setup_tf": "45min", "macro_tf": "3h"}),
                ("9m/45m/4h", {"trigger_tf": "9min", "setup_tf": "45min", "macro_tf": "4h"}),
                ("9m/20m/4h_seed", {"trigger_tf": "9min", "setup_tf": "20min", "macro_tf": "4h"}),
                ("15m/1h/4h", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h"}),
                ("5m/15m/1h", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"}),
            ],
        ),
        (
            "B3",
            "B3_displacement_mult",
            "displacement_mult",
            [(v, {"displacement_mult": v}) for v in [0.45, 0.55, 0.60, 0.70, 0.80]],
        ),
        (
            "B3",
            "B3_buffer_atr_mult",
            "buffer_atr_mult",
            [(v, {"buffer_atr_mult": v}) for v in [0.65, 0.80, 0.95, 1.10]],
        ),
        (
            "B3",
            "B3_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [2.00, 2.50, 3.00, 3.50]],
        ),
        (
            "B3",
            "B3_macro_e21_shield",
            "max_macro_e21_counter_atr",
            [(v, {"max_macro_e21_counter_atr": v}) for v in [0.15, 0.25, 0.35, 0.50, None]],
        ),
        (
            "B3",
            "B3_align_variants",
            "tf_align",
            [
                ("9m20m4h_align", {"trigger_tf": "9min", "setup_tf": "20min", "macro_tf": "4h", "align_setup_bias": True}),
                ("9m45m3h_align", {"trigger_tf": "9min", "setup_tf": "45min", "macro_tf": "3h", "align_setup_bias": True}),
                ("15m1h4h_align", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h", "align_setup_bias": True}),
                ("5m15m1h_align", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "align_setup_bias": True}),
            ],
        ),
        (
            "B4",
            "B4_min_stretch_atr",
            "min_stretch_atr",
            [(v, {"min_stretch_atr": v}) for v in [0.80, 1.00, 1.20, 1.40]],
        ),
        (
            "B4",
            "B4_macro_e21_overshoot",
            "max_macro_e21_overshoot_atr",
            [(v, {"max_macro_e21_overshoot_atr": v}) for v in [0.40, 0.55, 0.70, 0.85, None]],
        ),
        (
            "B4",
            "B4_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [0.90, 1.05, 1.20, 1.35, 1.50]],
        ),
        (
            "B4",
            "B4_ob_room_gate",
            "min_opposing_htf_ob_room_r",
            [(v, {"min_opposing_htf_ob_room_r": v}) for v in [0.45, 0.60, 0.80, 1.00, None]],
        ),
        (
            "B4",
            "B4_breakout_lookback",
            "breakout_lookback",
            [(v, {"breakout_lookback": v}) for v in [14, 16, 18, 20, 22]],
        ),
        (
            "B4",
            "B4_primary_rr",
            "primary_rr",
            [(v, {"primary_rr": v}) for v in [1.35, 1.45, 1.60, 1.75]],
        ),
        (
            "B5",
            "B5_trigger_tf",
            "trigger_tf",
            [(v, {"trigger_tf": v}) for v in ["9min", "15min", "20min", "30min"]],
        ),
        (
            "B5",
            "B5_min_rsi_diff",
            "min_rsi_diff",
            [(v, {"min_rsi_diff": v}) for v in [1.5, 2.0, 3.0, 4.0]],
        ),
        (
            "B5",
            "B5_counter_stretch",
            "counter_htf_min_macro_stretch_atr",
            [(v, {"counter_htf_min_macro_stretch_atr": v}) for v in [1.20, 1.50, 1.80, 2.10, None]],
        ),
        (
            "B5",
            "B5_buffer_atr_mult",
            "buffer_atr_mult",
            [(v, {"buffer_atr_mult": v}) for v in [0.60, 0.75, 0.90, 1.05]],
        ),
        (
            "B5",
            "B5_ob_room_and_dble",
            "struct_gate",
            [
                ("double_sweep_on", {"allow_double_sweep": True}),
                ("ob_room_0.7", {"min_opposing_htf_ob_room_r": 0.70}),
                ("ob_room_0.9", {"min_opposing_htf_ob_room_r": 0.90}),
                ("ob_room_1.1", {"min_opposing_htf_ob_room_r": 1.10}),
            ],
        ),
        (
            "B6",
            "B6_tf_arch",
            "tf_arch",
            [
                ("45m/3h/12h_eff", {"trigger_tf": "45min", "setup_tf": "3h", "macro_tf": "12h"}),
                ("30m/1h/4h", {"trigger_tf": "30min", "setup_tf": "1h", "macro_tf": "4h"}),
                ("15m/1h/4h_seed", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h"}),
                ("15m/1h/3h", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "3h"}),
                ("5m/15m/1h", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"}),
            ],
        ),
        (
            "B6",
            "B6_displacement_mult",
            "displacement_mult",
            [(v, {"displacement_mult": v}) for v in [0.45, 0.55, 0.60, 0.70, 0.80]],
        ),
        (
            "B6",
            "B6_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [0.65, 0.75, 0.85, 1.00, 1.15]],
        ),
        (
            "B6",
            "B6_min_pool_score",
            "min_pool_score",
            [(v, {"min_pool_score": v}) for v in [2.50, 2.75, 3.00, 3.25]],
        ),
        (
            "B6",
            "B6_align_and_e21",
            "struct_gate",
            [
                ("align_on", {"align_setup_bias": True}),
                ("e21_0.25", {"max_macro_e21_counter_atr": 0.25}),
                ("e21_0.35", {"max_macro_e21_counter_atr": 0.35}),
                ("e21_0.50", {"max_macro_e21_counter_atr": 0.50}),
            ],
        ),
        (
            "B7",
            "B7_min_pool_score",
            "min_pool_score",
            [(v, {"min_pool_score": v}) for v in [2.65, 2.80, 2.90, 3.05, 3.20]],
        ),
        (
            "B7",
            "B7_ob_room_gate",
            "min_opposing_htf_ob_room_r",
            [(v, {"min_opposing_htf_ob_room_r": v}) for v in [0.70, 0.80, 0.90, 1.05, 1.20, None]],
        ),
        (
            "B7",
            "B7_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [0.70, 0.85, 1.00, 1.15]],
        ),
        (
            "B7",
            "B7_buffer_atr_mult",
            "buffer_atr_mult",
            [(v, {"buffer_atr_mult": v}) for v in [0.65, 0.80, 0.95, 1.10]],
        ),
        (
            "B7",
            "B7_primary_rr",
            "primary_rr",
            [(v, {"primary_rr": v}) for v in [1.35, 1.45, 1.55, 1.65]],
        ),
        (
            "B8",
            "B8_tf_arch",
            "tf_arch",
            [
                ("3m/9m/45m_eff", {"trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "45min"}),
                ("3m/9m/1h", {"trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "1h"}),
                ("5m/15m/1h_seed", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"}),
                ("9m/45m/3h", {"trigger_tf": "9min", "setup_tf": "45min", "macro_tf": "3h"}),
                ("15m/1h/4h", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "4h"}),
            ],
        ),
        (
            "B8",
            "B8_min_pool_score",
            "min_pool_score",
            [(v, {"min_pool_score": v}) for v in [2.50, 2.75, 3.00, 3.25]],
        ),
        (
            "B8",
            "B8_buffer_atr_mult",
            "buffer_atr_mult",
            [(v, {"buffer_atr_mult": v}) for v in [0.85, 1.00, 1.15, 1.30]],
        ),
        (
            "B8",
            "B8_primary_rr",
            "primary_rr",
            [(v, {"primary_rr": v}) for v in [1.25, 1.35, 1.45, 1.60]],
        ),
        (
            "B8",
            "B8_align_and_e21",
            "struct_gate",
            [
                ("align_on", {"align_setup_bias": True}),
                ("e21_0.25", {"max_macro_e21_counter_atr": 0.25}),
                ("e21_0.35", {"max_macro_e21_counter_atr": 0.35}),
                ("e21_0.50", {"max_macro_e21_counter_atr": 0.50}),
            ],
        ),
        (
            "B9",
            "B9_max_box_width_atr",
            "max_box_width_atr",
            [(v, {"max_box_width_atr": v}) for v in [3.8, 4.0, 4.2, 4.5, 4.8, None]],
        ),
        (
            "B9",
            "B9_setup_e21_stretch",
            "max_setup_e21_stretch_atr",
            [(v, {"max_setup_e21_stretch_atr": v}) for v in [2.0, 2.2, 2.4, 2.7, None]],
        ),
        (
            "B9",
            "B9_ob_room_gate",
            "min_opposing_htf_ob_room_r",
            [(v, {"min_opposing_htf_ob_room_r": v}) for v in [0.60, 0.80, 1.00, 1.20, None]],
        ),
        (
            "B9",
            "B9_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [0.75, 0.90, 1.00, 1.15, 1.30]],
        ),
        (
            "B9",
            "B9_breakout_lookback",
            "breakout_lookback",
            [(v, {"breakout_lookback": v}) for v in [16, 18, 20, 22, 24]],
        ),
        (
            "B10",
            "B10_ob_room_gate",
            "min_opposing_htf_ob_room_r",
            [(v, {"min_opposing_htf_ob_room_r": v}) for v in [0.60, 0.80, 1.00, 1.20, None]],
        ),
        (
            "B10",
            "B10_max_macro_adx",
            "max_macro_adx",
            [(v, {"max_macro_adx": v}) for v in [22.0, 25.0, 28.0, 31.0]],
        ),
        (
            "B10",
            "B10_min_setup_stretch",
            "min_setup_e21_stretch_atr",
            [(v, {"min_setup_e21_stretch_atr": v}) for v in [1.0, 1.2, 1.4, 1.6]],
        ),
        (
            "B10",
            "B10_sweep_lookback",
            "sweep_lookback_bars",
            [(v, {"sweep_lookback_bars": v}) for v in [6, 8, 10, 12]],
        ),
        (
            "B10",
            "B10_session_scope",
            "asia_weekend_only",
            [(v, {"asia_weekend_only": v}) for v in [True, False]],
        ),
        (
            "B11",
            "B11_tf_arch",
            "tf_arch",
            [
                ("3m/9m/1h_seed", {"trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "1h"}),
                ("3m/9m/45m", {"trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "45min"}),
                ("5m/15m/1h", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"}),
                ("9m/45m/3h", {"trigger_tf": "9min", "setup_tf": "45min", "macro_tf": "3h"}),
                ("5m/1h/4h", {"trigger_tf": "5min", "setup_tf": "1h", "macro_tf": "4h"}),
            ],
        ),
        (
            "B11",
            "B11_displacement_mult",
            "displacement_mult",
            [(v, {"displacement_mult": v}) for v in [0.45, 0.55, 0.65, 0.75]],
        ),
        (
            "B11",
            "B11_buffer_atr_mult",
            "buffer_atr_mult",
            [(v, {"buffer_atr_mult": v}) for v in [0.40, 0.50, 0.65, 0.80]],
        ),
        (
            "B11",
            "B11_max_chase_atr",
            "max_chase_atr",
            [(v, {"max_chase_atr": v}) for v in [1.75, 2.15, 2.50, 2.85]],
        ),
        (
            "B11",
            "B11_align_and_e21",
            "struct_gate",
            [
                ("align_on", {"align_setup_bias": True}),
                ("e21_0.25", {"max_macro_e21_counter_atr": 0.25}),
                ("e21_0.35", {"max_macro_e21_counter_atr": 0.35}),
                ("e21_0.50", {"max_macro_e21_counter_atr": 0.50}),
            ],
        ),
        (
            "B11",
            "B11_ob_room_gate",
            "min_opposing_htf_ob_room_r",
            [(v, {"min_opposing_htf_ob_room_r": v}) for v in [0.70, 0.90, 1.10, None]],
        ),
    ]

    jobs: list[dict[str, Any]] = []
    for fid, series_id, param_name, pts in specs:
        base_anc = anchors[fid]
        eff_aug = be.OUT_ROOT / "phase1_manifests" / "aug15" / f"{fid}_effective.json"
        anc_aug = be.OUT_ROOT / "phase1_manifests" / "aug15" / f"{anc_label_map[fid]}.json"
        eff_1y = be.OUT_ROOT / "phase1_manifests" / "full1y" / f"{fid}_effective.json"
        anc_1y = be.OUT_ROOT / "phase1_manifests" / "full1y" / f"{anc_label_map[fid]}.json"
        for idx, (val, ov) in enumerate(pts):
            jobs.append(
                {
                    "flow_id": fid,
                    "series_id": series_id,
                    "param_name": param_name,
                    "param_val": val,
                    "idx": idx,
                    "cfg": replace(base_anc, **ov),
                    "eff_base_manifest": str(eff_aug),
                    "anc_base_manifest": str(anc_aug),
                    "eff_1y_manifest": str(eff_1y),
                    "anc_1y_manifest": str(anc_1y),
                }
            )
    return anchors, jobs


def main() -> int:
    t0 = time.time()
    eff_map = {c.flow_id: c for c in resolve_effective_flow_configs() if c.symbol == be.SYM}
    code_map = {c.flow_id: c for c in DEFAULT_BTC_FLOWS if c.symbol == be.SYM}
    _, jobs = _build_all_series(eff_map, code_map)

    batches_map: dict[tuple[str, str, str, str], list[dict[str, Any]]] = {}
    for j in jobs:
        c_j: ExperimentalFlowConfig = j["cfg"]
        b_key = (str(j["flow_id"]), c_j.trigger_tf, c_j.setup_tf, c_j.macro_tf)
        batches_map.setdefault(b_key, []).append(j)
    batches = list(batches_map.values())

    p1_caches_aug = [p for p in sorted((be.OUT_ROOT / "mmap_cache").glob("p1_aug15_*")) if p.is_dir() and any(p.iterdir())]
    mmap_aug15 = p1_caches_aug[-1] if p1_caches_aug else be.export_btc_mmap(be.W_AUG15, "p2_aug15")
    print(
        f"[Phase2-StageA] Scanning {len(jobs)} Aug15 points in {len(batches)} TF-coherent batches using {mmap_aug15.name} (3 workers)...",
        flush=True,
    )

    by_key: dict[tuple[str, int], dict[str, Any]] = {}
    done_cnt = 0
    with ProcessPoolExecutor(
        max_workers=3,
        initializer=_init_single_worker,
        initargs=(str(mmap_aug15),),
    ) as pool:
        futs = [pool.submit(_eval_aug15_batch, b) for b in batches]
        for fut in as_completed(futs):
            res_list = fut.result()
            for res in res_list:
                done_cnt += 1
                by_key[(res["series_id"], res["idx"])] = res
            last_r = res_list[-1]
            print(
                f"  [StageA {done_cnt:3d}/{len(jobs)}] {last_r['flow_id']} ({last_r['tfs']}) batch={len(res_list)} "
                f"last={last_r['series_id']}({last_r['param_val']}) Aug15={last_r['aug15']['net_r']:+.2f}R ({time.time() - t0:.1f}s)",
                flush=True,
            )

    p1_caches_1y = [p for p in sorted((be.OUT_ROOT / "mmap_cache").glob("p1_1y_*")) if p.is_dir() and any(p.iterdir())]
    mmap_1y = p1_caches_1y[-1] if p1_caches_1y else be.export_btc_mmap(be.W_1Y, "p2_1y")
    print(
        f"[Phase2-StageB] Scanning {len(jobs)} 1Y-2026 & OOS points in {len(batches)} TF-coherent batches using {mmap_1y.name} (3 workers)...",
        flush=True,
    )

    done_1y = 0
    with ProcessPoolExecutor(
        max_workers=3,
        initializer=_init_single_worker,
        initargs=(str(mmap_1y),),
    ) as pool:
        futs_1y = [pool.submit(_eval_1y_batch, b) for b in batches]
        for fut in as_completed(futs_1y):
            res_1y_list = fut.result()
            for sid, idx, m1y_path, y1_s, oosh1_s, oosq1_s, oosq2_s, vs_eff_1y, vs_anc_1y in res_1y_list:
                done_1y += 1
                rec = by_key[(sid, idx)]
                rec["manifest_1y"] = m1y_path
                rec["full1y"] = y1_s
                rec["oos_h1_2026"] = oosh1_s
                rec["oos_q1_2026"] = oosq1_s
                rec["oos_q2_2026"] = oosq2_s
                rec["ab_1y_vs_eff"] = vs_eff_1y
                rec["ab_1y_vs_anc"] = vs_anc_1y
            last_sid, last_idx = res_1y_list[-1][0], res_1y_list[-1][1]
            last_rec = by_key[(last_sid, last_idx)]
            print(
                f"  [StageB {done_1y:3d}/{len(jobs)}] {last_rec['flow_id']} ({last_rec['tfs']}) batch={len(res_1y_list)} "
                f"last={last_sid}({last_rec['param_val']}) 1Y26={last_rec['full1y']['net_r']:+.2f}R OOSH1={last_rec['oos_h1_2026']['net_r']:+.2f}R ({time.time() - t0:.1f}s)",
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

        num_eff_aug: list[dict[str, Any]] = []
        num_anc_aug: list[dict[str, Any]] = []
        num_eff_1y: list[dict[str, Any]] = []
        num_anc_1y: list[dict[str, Any]] = []
        for it in items:
            pv = it["param_val"]
            if isinstance(pv, (int, float)) and not isinstance(pv, bool):
                for lst, ab_src in (
                    (num_eff_aug, it["ab_vs_eff"]),
                    (num_anc_aug, it["ab_vs_anc"]),
                    (num_eff_1y, it["ab_1y_vs_eff"]),
                    (num_anc_1y, it["ab_1y_vs_anc"]),
                ):
                    ab_c = dict(ab_src)
                    ab_c["delta_net_r"] = ab_c["d_net_r"]
                    lst.append(
                        {
                            "param_name": pname,
                            "param_value": float(pv),
                            "window_aligned": True,
                            "ab_comparison": ab_c,
                        }
                    )

        plat_eff_aug = evaluate_plateau_series(num_eff_aug) if len(num_eff_aug) >= 3 else []
        plat_anc_aug = evaluate_plateau_series(num_anc_aug) if len(num_anc_aug) >= 3 else []
        plat_eff_1y = evaluate_plateau_series(num_eff_1y) if len(num_eff_1y) >= 3 else []
        plat_anc_1y = evaluate_plateau_series(num_anc_1y) if len(num_anc_1y) >= 3 else []

        max_gate_span_aug = max((int(p.get("plateau_span", 0)) for p in plat_eff_aug), default=0)
        max_gate_span_1y = max((int(p.get("plateau_span", 0)) for p in plat_eff_1y), default=0)
        anc_gate_span_aug = max((int(p.get("plateau_span", 0)) for p in plat_anc_aug), default=0)
        anc_gate_span_1y = max((int(p.get("plateau_span", 0)) for p in plat_anc_1y), default=0)

        multi_win_positive_span = 0
        cur_span = 0
        for it in items:
            if (
                it["aug15"]["net_r"] > 0
                and it["aug15"]["pf"] >= 1.25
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
            "eff_aug_plateau_span": max_gate_span_aug,
            "eff_1y_plateau_span": max_gate_span_1y,
            "anc_aug_plateau_span": anc_gate_span_aug,
            "anc_1y_plateau_span": anc_gate_span_1y,
            "multi_window_healthy_span": multi_win_positive_span,
            "plat_eff_aug": plat_eff_aug,
            "plat_anc_aug": plat_anc_aug,
            "plat_eff_1y": plat_eff_1y,
            "plat_anc_1y": plat_anc_1y,
            "points": items,
        }

    print("\n=== PHASE 2 BTC PLATEAU SUMMARY BY SERIES ===", flush=True)
    for sid, sdata in sorted(plateau_summaries.items()):
        best_pt = max(
            sdata["points"],
            key=lambda p: (
                p["ab_vs_eff"]["all_gates_passed"] and p["ab_1y_vs_eff"]["all_gates_passed"],
                p["full1y"]["net_r"] > 0 and p["aug15"]["net_r"] > 0 and p["oos_h1_2026"]["net_r"] > 0,
                round(p["aug15"]["net_r"] + 0.5 * p["full1y"]["net_r"], 2),
            ),
        )
        print(
            f"  {sid:26s} | Span(AugE/1YE/AugA)={sdata['eff_aug_plateau_span']}/{sdata['eff_1y_plateau_span']}/{sdata['anc_aug_plateau_span']} "
            f"| HealthySpan={sdata['multi_window_healthy_span']} "
            f"| Best={best_pt['param_val']!s:15s} -> Aug15: n={best_pt['aug15']['n']:2d} {best_pt['aug15']['net_r']:+6.2f}R "
            f"(PF={best_pt['aug15']['pf']:4.2f} DD={best_pt['aug15']['mdd_r']:4.2f}R G={best_pt['ab_vs_eff']['all_gates_passed']}) "
            f"| 1Y26: n={best_pt['full1y']['n']:3d} {best_pt['full1y']['net_r']:+6.2f}R (PF={best_pt['full1y']['pf']:4.2f} DD={best_pt['full1y']['mdd_r']:4.2f}R 1YG={best_pt['ab_1y_vs_eff']['all_gates_passed']}) "
            f"| OOSH1: {best_pt['oos_h1_2026']['net_r']:+6.2f}R",
            flush=True,
        )

    be.atomic_write_json(be.OUT_ROOT / "phase2_6window_plateau_report.json", plateau_summaries)
    print(f"[Phase2] Saved scratch/btc_research/phase2_6window_plateau_report.json in {time.time() - t0:.1f}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import replace
from pathlib import Path
import sys
import time
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.experimental_flows import resolve_effective_flow_configs
from app.vector_core import MmapBundle
from scratch.plateau_x4_x10.run_deep_plateau import (
    OUT_ROOT,
    _atomic_write_json,
    _attach_mmap_window,
    _compact_series,
    _evaluate_1d_grid_against_ref,
    _export_mmap_for_window,
    _install_pure_smc_memoizer,
    _run_single_cfg,
    _save_light_manifest,
    _summarize_trades,
)


def _worker_aligned_grid(task: dict[str, Any]) -> dict[str, Any]:
    _install_pure_smc_memoizer()
    fid: str = task["fid"]
    trio_key: str = task["trio_key"]
    t_tf, s_tf, m_tf = task["tfs"]
    grids_def: dict[str, list[float | int]] = task["grids_def"]
    mmap_dir = Path(task["mmap_dir"])
    cur_mp = Path(task["cur_mp"])
    manifests_dir = Path(task["manifests_dir"])
    start_full = pd.Timestamp(task["start_utc"])
    end_utc = pd.Timestamp(task["end_utc"])

    cfgs_map = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    base_cfg = replace(cfgs_map[fid], trigger_tf=t_tf, setup_tf=s_tf, macro_tf=m_tf, align_setup_bias=True)
    frames, stream, news_wins = _attach_mmap_window(mmap_dir)

    anc_trs = _run_single_cfg(base_cfg, frames, stream, news_wins, start_full)
    anc_mp = _save_light_manifest(
        manifests_dir / f"{fid}_{trio_key}_aligned_anchor.json",
        start_full,
        base_cfg,
        anc_trs,
    )
    anc_metrics = _summarize_trades(anc_trs, start_full, end_utc, stream=stream)

    vs_cur: dict[str, Any] = {}
    vs_anc: dict[str, Any] = {}
    for p_name, vals in grids_def.items():
        pts_info: list[dict[str, Any]] = []
        for val in vals:
            cast_val = int(val) if p_name in ("swing_left", "retest_window_bars", "zone_ttl_bars") else float(val)
            cand_cfg = replace(base_cfg, **{p_name: cast_val})
            if p_name == "sl_min_dist" and float(cast_val) < 10.0:
                cand_cfg = replace(cand_cfg, tp_floor=round(float(cast_val) * 1.5, 2))
            cand_trs = _run_single_cfg(cand_cfg, frames, stream, news_wins, start_full)
            pid = f"{fid}_{trio_key}_aligned_{p_name}_{val:g}"
            mp = _save_light_manifest(
                manifests_dir / f"{trio_key}_aligned" / p_name / f"{pid}.json",
                start_full,
                cand_cfg,
                cand_trs,
                grid_meta={"point_id": pid, "param_name": p_name, "param_value": float(val)},
            )
            pts_info.append(
                {
                    "point_id": pid,
                    "param_name": p_name,
                    "param_value": float(val),
                    "manifest_path": mp,
                    "metrics": _summarize_trades(cand_trs, start_full, end_utc, stream=None),
                }
            )
        vs_cur[p_name] = _compact_series(_evaluate_1d_grid_against_ref(cur_mp, pts_info, fid, True))
        vs_anc[p_name] = _compact_series(_evaluate_1d_grid_against_ref(anc_mp, pts_info, fid, True))

    return {
        "fid": fid,
        "trio_key": trio_key,
        "anchor_metrics": anc_metrics,
        "vs_cur": vs_cur,
        "vs_anc": vs_anc,
    }


def _worker_year_variant(task: dict[str, Any]) -> dict[str, Any]:
    _install_pure_smc_memoizer()
    fid: str = task["fid"]
    label: str = task["label"]
    overrides: dict[str, Any] = task["overrides"]
    mmap_dir = Path(task["mmap_dir"])
    start_utc = pd.Timestamp(task["start_utc"])
    end_utc = pd.Timestamp(task["end_utc"])

    cfgs_map = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    cfg = replace(cfgs_map[fid], **overrides)
    frames, stream, news_wins = _attach_mmap_window(mmap_dir)
    trs = _run_single_cfg(cfg, frames, stream, news_wins, start_utc)
    return {
        "fid": fid,
        "label": label,
        "metrics": _summarize_trades(trs, start_utc, end_utc, stream=stream),
    }


def main() -> int:
    t0 = time.monotonic()
    start_full = pd.Timestamp("2026-08-15 00:00:00+00:00")
    start_year = pd.Timestamp("2026-01-05 00:00:00+00:00")
    end_utc = pd.Timestamp("2026-12-23 02:39:00+00:00")
    manifests_dir = OUT_ROOT / "manifests_full"

    x4_cur_mp = manifests_dir / "X4_5m_1h_4h_base.json"
    x10_cur_mp = manifests_dir / "X10_5m_1h_4h_base.json"

    mmap_full = _export_mmap_for_window(start_full, "aligned_full")
    out: dict[str, Any] = {"aligned_full": {"X4": {}, "X10": {}}, "year_2026_variants": {"X4": {}, "X10": {}}}
    try:
        x4_g = {
            "displacement_mult": [0.40, 0.50, 0.55, 0.65, 0.75],
            "primary_rr": [1.45, 1.60, 1.75, 1.90],
            "sl_min_dist": [6.0, 7.5, 9.0, 10.0, 11.5],
            "retest_window_bars": [8, 12, 16, 20],
        }
        x10_g = {
            "buffer_atr_mult": [0.35, 0.50, 0.65, 0.80, 0.95],
            "primary_rr": [1.50, 1.65, 1.80, 1.95, 2.10],
            "max_chase_atr": [1.20, 1.60, 2.00, 2.50, 3.00],
            "swing_left": [2, 3, 4],
        }
        tasks = [
            {
                "fid": "X4",
                "trio_key": "3m_9m_1h",
                "tfs": ("3min", "9min", "1h"),
                "grids_def": x4_g,
                "mmap_dir": str(mmap_full),
                "cur_mp": str(x4_cur_mp),
                "manifests_dir": str(manifests_dir),
                "start_utc": start_full.isoformat(),
                "end_utc": end_utc.isoformat(),
            },
            {
                "fid": "X4",
                "trio_key": "3m_9m_45m",
                "tfs": ("3min", "9min", "45min"),
                "grids_def": x4_g,
                "mmap_dir": str(mmap_full),
                "cur_mp": str(x4_cur_mp),
                "manifests_dir": str(manifests_dir),
                "start_utc": start_full.isoformat(),
                "end_utc": end_utc.isoformat(),
            },
            {
                "fid": "X10",
                "trio_key": "3m_9m_1h",
                "tfs": ("3min", "9min", "1h"),
                "grids_def": x10_g,
                "mmap_dir": str(mmap_full),
                "cur_mp": str(x10_cur_mp),
                "manifests_dir": str(manifests_dir),
                "start_utc": start_full.isoformat(),
                "end_utc": end_utc.isoformat(),
            },
            {
                "fid": "X10",
                "trio_key": "3m_9m_45m",
                "tfs": ("3min", "9min", "45min"),
                "grids_def": x10_g,
                "mmap_dir": str(mmap_full),
                "cur_mp": str(x10_cur_mp),
                "manifests_dir": str(manifests_dir),
                "start_utc": start_full.isoformat(),
                "end_utc": end_utc.isoformat(),
            },
        ]
        with ProcessPoolExecutor(max_workers=4) as pool:
            futs = [pool.submit(_worker_aligned_grid, tk) for tk in tasks]
            for fut in as_completed(futs):
                res = fut.result()
                out["aligned_full"][res["fid"]][res["trio_key"]] = res
                am = res["anchor_metrics"]
                print(
                    f"[ALIGNED GRID DONE] {res['fid']} {res['trio_key']}: n={am['n']}, Net={am['net_r']:+.2f}R, PF={am['pf']:.2f}, DD={am['mdd_r']:.2f}R",
                    flush=True,
                )

        cfgs_map = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
        frames_f, stream_f, news_f = _attach_mmap_window(mmap_full)
        for fid in ("X4", "X10"):
            c5 = replace(cfgs_map[fid], align_setup_bias=True)
            t5 = _run_single_cfg(c5, frames_f, stream_f, news_f, start_full)
            out["aligned_full"][fid]["5m_1h_4h_aligned_anchor"] = _summarize_trades(
                t5, start_full, end_utc, stream=stream_f
            )
        del frames_f, stream_f
    finally:
        MmapBundle.cleanup(mmap_full)

    mmap_yr = _export_mmap_for_window(start_year, "aligned_yr2026")
    try:
        yr_tasks = [
            {
                "fid": "X4",
                "label": "5m_1h_4h_aligned",
                "overrides": {"trigger_tf": "5min", "setup_tf": "1h", "macro_tf": "4h", "align_setup_bias": True},
                "mmap_dir": str(mmap_yr),
                "start_utc": start_year.isoformat(),
                "end_utc": end_utc.isoformat(),
            },
            {
                "fid": "X4",
                "label": "3m_9m_1h_aligned",
                "overrides": {"trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "1h", "align_setup_bias": True},
                "mmap_dir": str(mmap_yr),
                "start_utc": start_year.isoformat(),
                "end_utc": end_utc.isoformat(),
            },
            {
                "fid": "X4",
                "label": "3m_9m_45m_aligned",
                "overrides": {"trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "45min", "align_setup_bias": True},
                "mmap_dir": str(mmap_yr),
                "start_utc": start_year.isoformat(),
                "end_utc": end_utc.isoformat(),
            },
            {
                "fid": "X4",
                "label": "3m_9m_1h_slmin7",
                "overrides": {"trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "1h", "sl_min_dist": 7.0, "tp_floor": 10.5},
                "mmap_dir": str(mmap_yr),
                "start_utc": start_year.isoformat(),
                "end_utc": end_utc.isoformat(),
            },
            {
                "fid": "X10",
                "label": "5m_1h_4h_aligned",
                "overrides": {"trigger_tf": "5min", "setup_tf": "1h", "macro_tf": "4h", "align_setup_bias": True},
                "mmap_dir": str(mmap_yr),
                "start_utc": start_year.isoformat(),
                "end_utc": end_utc.isoformat(),
            },
            {
                "fid": "X10",
                "label": "3m_9m_1h_aligned",
                "overrides": {"trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "1h", "align_setup_bias": True},
                "mmap_dir": str(mmap_yr),
                "start_utc": start_year.isoformat(),
                "end_utc": end_utc.isoformat(),
            },
            {
                "fid": "X10",
                "label": "3m_9m_45m_aligned",
                "overrides": {"trigger_tf": "3min", "setup_tf": "9min", "macro_tf": "45min", "align_setup_bias": True},
                "mmap_dir": str(mmap_yr),
                "start_utc": start_year.isoformat(),
                "end_utc": end_utc.isoformat(),
            },
        ]
        with ProcessPoolExecutor(max_workers=4) as pool:
            futs_y = [pool.submit(_worker_year_variant, tk) for tk in yr_tasks]
            for fut in as_completed(futs_y):
                ry = fut.result()
                out["year_2026_variants"][ry["fid"]][ry["label"]] = ry["metrics"]
                my = ry["metrics"]
                print(
                    f"[YEAR-2026 ALIGNED] {ry['fid']} {ry['label']}: n={my['n']}, Net={my['net_r']:+.2f}R, PF={my['pf']:.2f}, DD={my['mdd_r']:.2f}R",
                    flush=True,
                )
    finally:
        MmapBundle.cleanup(mmap_yr)

    out["elapsed_sec"] = round(time.monotonic() - t0, 2)
    out_p = OUT_ROOT / "aligned_plateau_report.json"
    _atomic_write_json(out_p, out)
    print(f"[DONE] Saved {out_p} in {out['elapsed_sec']}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

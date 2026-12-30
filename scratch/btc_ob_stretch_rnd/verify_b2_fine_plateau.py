from __future__ import annotations

from dataclasses import replace
from pathlib import Path
import shutil
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))
if str(ROOT / "scratch" / "btc_research") not in sys.path:
    sys.path.insert(0, str(ROOT / "scratch" / "btc_research"))

from app.experimental_flows import resolve_effective_flow_configs
import btc_engine as be
from tools.quant_tournament_harness import evaluate_plateau_series

EXP_DIR = ROOT / "scratch" / "btc_ob_stretch_rnd"


def _ab_d(bp: Path, cp: Path) -> dict[str, Any]:
    s = be.ab_gate_summary(bp, cp, "B2")
    s["delta_net_r"] = s["d_net_r"]
    return s


def main() -> None:
    b2_base = next(c for c in resolve_effective_flow_configs() if c.flow_id == "B2")
    vals = [0.80, 0.84, 0.87, 0.90, 0.93, 0.96, 1.00]
    mmap_aug: Path | None = None
    mmap_1y: Path | None = None
    try:
        be.install_memoizer()
        mmap_aug = be.export_btc_mmap(be.W_AUG15, "b2_fine_aug")
        mmap_1y = be.export_btc_mmap(be.W_1Y, "b2_fine_1y")
        f_aug, s_aug, nw_aug = be.attach_btc_env(mmap_aug)
        f_1y, s_1y, nw_1y = be.attach_btc_env(mmap_1y)

        base_aug = EXP_DIR / "baseline" / "B2_aug15.json"
        base_1y = EXP_DIR / "baseline" / "B2_full1y.json"

        plat_a: list[dict[str, Any]] = []
        plat_y: list[dict[str, Any]] = []
        rows: list[dict[str, Any]] = []
        for idx, v in enumerate(vals):
            cfg = replace(b2_base, min_opposing_htf_ob_room_r=v)
            tr_a = be.dispatch_btc_cfg(cfg, f_aug, s_aug, nw_aug, be.W_AUG15)
            tr_y = be.dispatch_btc_cfg(cfg, f_1y, s_1y, nw_1y, be.W_1Y)
            pa = EXP_DIR / "manifests" / "aug15" / "B2" / f"B2_fine_ob_{idx:02d}.json"
            py = EXP_DIR / "manifests" / "full1y" / "B2" / f"B2_fine_ob_{idx:02d}.json"
            be.save_light_manifest(pa, be.W_AUG15, cfg, tr_a, be.W_END, grid_meta={"param": "min_opposing_htf_ob_room_r", "value": v, "idx": idx})
            be.save_light_manifest(py, be.W_1Y, cfg, tr_y, be.W_END, grid_meta={"param": "min_opposing_htf_ob_room_r", "value": v, "idx": idx})
            aba = _ab_d(base_aug, pa)
            aby = _ab_d(base_1y, py)
            plat_a.append({"param_name": "min_opposing_htf_ob_room_r", "param_value": v, "window_aligned": True, "ab_comparison": aba})
            plat_y.append({"param_name": "min_opposing_htf_ob_room_r", "param_value": v, "window_aligned": True, "ab_comparison": aby})
            rows.append(
                {
                    "val": v,
                    "aug15": be.summarize_window(tr_a, be.W_AUG15, be.W_END, None),
                    "recent45d": be.summarize_window(tr_a, be.W_45D, be.W_END, None),
                    "full1y": be.summarize_window(tr_y, be.W_1Y, be.W_END, None),
                    "oos_h1": be.summarize_window(tr_y, be.W_1Y, be.W_OOS26_END, None),
                    "ab_aug": aba,
                    "ab_1y": aby,
                    "manifest_aug15": str(pa),
                    "manifest_1y": str(py),
                }
            )
        eva = evaluate_plateau_series(plat_a, min_span=3)
        evy = evaluate_plateau_series(plat_y, min_span=3)
        for idx, r in enumerate(rows):
            a, y, oh = r["aug15"], r["full1y"], r["oos_h1"]
            aba, aby = r["ab_aug"], r["ab_1y"]
            print(
                f"val={r['val']:.2f} | Aug15: {a['net_r']:+6.2f}R (d={aba['d_net_r']:+5.2f}R) PF={a['pf']:.2f} DD={a['mdd_r']:.2f}R "
                f"RejExp={aba['rejected_exp_r']:+.3f}R ({aba['saved_sl']}SL/{aba['clipped_win']}W) [{eva[idx]['verdict']} span={eva[idx]['contiguous_span_len']}] "
                f"| 1Y: {y['net_r']:+6.2f}R (d={aby['d_net_r']:+5.2f}R) PF={y['pf']:.2f} DD={y['mdd_r']:.2f}R "
                f"RejExp={aby['rejected_exp_r']:+.3f}R ({aby['saved_sl']}SL/{aby['clipped_win']}W) [{evy[idx]['verdict']} span={evy[idx]['contiguous_span_len']}] "
                f"| OOS_H1: {oh['net_r']:+5.2f}R PF={oh['pf']:.2f}"
            )
        be.atomic_write_json(EXP_DIR / "b2_fine_plateau.json", {"rows": rows, "eval_aug15": eva, "eval_full1y": evy})
    finally:
        for mp in (mmap_aug, mmap_1y):
            if mp is not None and mp.exists():
                shutil.rmtree(mp, ignore_errors=True)


if __name__ == "__main__":
    main()

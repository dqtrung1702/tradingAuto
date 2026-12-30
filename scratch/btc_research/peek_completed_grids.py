from __future__ import annotations

import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scratch" / "btc_research") not in sys.path:
    sys.path.insert(0, str(ROOT / "scratch" / "btc_research"))

import btc_engine as be
from tools.radartrading_ops import compare_manifests_programmatic


def _scan_dir(base_dir: Path, p1_dir: Path, tag: str) -> None:
    if not base_dir.exists():
        return
    files = sorted(base_dir.rglob("*.json"))
    print(f"=== {tag}: {len(files)} manifests ===")
    for fp in files:
        fid = fp.parent.name
        payload = json.loads(fp.read_text(encoding="utf-8"))
        gm = payload.get("grid_meta") or {}
        eff_p = p1_dir / f"{fid}_effective.json"
        if not eff_p.exists():
            continue
        rep = compare_manifests_programmatic(eff_p, fp, flows={fid})
        cm = rep["candidate"]
        rem = rep["removed"]
        f_cfg = ((payload.get("flow_configs") or {}).get(fid)) or {}
        tfs = f"{f_cfg.get('trigger_tf')}/{f_cfg.get('setup_tf')}/{f_cfg.get('macro_tf')}"
        print(
            f"  [{fid:3s}] {fp.stem:30s} val={str(gm.get('value')):15s} ({tfs:13s}) | "
            f"n={cm['n']:3d} Net={cm['net_r']:+6.2f}R PF={cm['pf']:4.2f} WR={cm['wr_pct']:4.1f}% DD={cm['mdd_r']:5.2f}R | "
            f"Rej={rem['saved_sl']}SL/{rem['clipped_win']}W({rem['expectancy_r']:+.2f}) | "
            f"WF={int(rep['walk_forward_stable'])} NoCreep={int(rep['no_new_tail_sl_creep'])} ALL5={rep['all_gates_passed']}"
        )


def main() -> int:
    _scan_dir(be.OUT_ROOT / "phase2_manifests" / "aug15", be.OUT_ROOT / "phase1_manifests" / "aug15", "P2 AUG15")
    _scan_dir(be.OUT_ROOT / "phase3_manifests" / "aug15", be.OUT_ROOT / "phase1_manifests" / "aug15", "P3 AUG15")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.configs import LIVE_SYMBOLS
from tools import quant_tournament_harness as qth


def main() -> int:
    mem = qth.query_system_memory_gb()
    print(f"SYSTEM RAM: total={mem['total_gb']}GB | avail={mem['available_gb']}GB | load={mem['memory_load_pct']}%")

    start_utc = "2026-09-21T00:00:00+00:00"
    since_vn = "2026-09-21 07:00"
    mmap_dir = ROOT / "scratch" / "vector_mmap" / "plateau_97d_shared"
    base_dir = ROOT / "scratch" / "tournaments" / "plateau_97d_all34" / "baseline"
    base_dir.mkdir(parents=True, exist_ok=True)

    t0 = time.monotonic()
    if not (mmap_dir / "manifest.json").exists():
        print(f"Exporting shared MmapBundle to {mmap_dir} ...")
        exported = qth._export_shared_mmap_bundle(
            ROOT,
            "plateau_97d_all34",
            list(LIVE_SYMBOLS),
            locked_start_utc=start_utc,
            since_vn=since_vn,
            is_full=False,
            days=None,
            target_dir=mmap_dir,
        )
        print(f"Exported MmapBundle={exported} in {time.monotonic() - t0:.1f}s")
    else:
        print(f"Reusing existing MmapBundle at {mmap_dir}")

    existing_runs = sorted(base_dir.glob("run_*.json"))
    if not existing_runs:
        t1 = time.monotonic()
        env = dict(os.environ)
        env["RADAR_VECTOR_MMAP_DIR"] = str(mmap_dir)
        env["PYTHONIOENCODING"] = "utf-8"
        cmd = [
            sys.executable,
            str(ROOT / "scripts" / "backtest_live_parity.py"),
            "--since-vn",
            since_vn,
            "--manifest-dir",
            str(base_dir),
        ]
        proc = subprocess.run(cmd, cwd=str(ROOT), env=env, capture_output=True, text=True, encoding="utf-8")
        if proc.returncode != 0:
            print(proc.stdout)
            print(proc.stderr, file=sys.stderr)
            return proc.returncode
        print(f"97d Baseline completed in {time.monotonic() - t1:.1f}s")
        existing_runs = sorted(base_dir.glob("run_*.json"))

    base_mp = existing_runs[-1]
    m_obj = json.loads(base_mp.read_text(encoding="utf-8"))
    m_obj["start_utc"] = start_utc
    qth._write_json_atomic(base_mp, m_obj)
    print(f"Baseline manifest: {base_mp} | trades={len(m_obj.get('trades') or [])} | split={m_obj.get('execution_source_split')}")

    scout = qth.run_scout(
        base_mp,
        top_k=34,
        tournament_id="plateau_97d_all34",
        root_dir=ROOT,
    )
    print(f"\n=== 97-DAY FULL-TICK SCOUT & AUTOPSY (34 FLOWS, start={start_utc}) ===")
    for x in scout["selected_flows"]:
        m = x["metrics"]
        sl = x["sl_pathology"]
        dr = x["manifest_sl_drift"]
        dom = str(sl["dominant_sl_pathology"] or "-")
        sh = float(sl["dominant_sl_share"] or 0.0) * 100.0
        print(
            f"{x['flow_id']:3s} | {x['symbol']:7s} | {x['poi_family']:12s} | {x['poi_kind']:21s} | "
            f"n={m['n']:3d} (tk={m['tick_n']:3d}) | Net={m['net_r']:+6.2f}R | PF={m['pf']:5.2f} | "
            f"WR={m['wr_pct']:4.1f}% | DD={m['max_dd_r']:5.2f}R | H1/H2={m['h1_net_r']:+6.2f}/{m['h2_net_r']:+6.2f} | "
            f"domSL={dom:25s} ({sh:4.0f}%, sl={sl['sl_count']:2d}) | drift={str(dr.get('drift_status')):19s} | prio={x['priority_score']:6.2f}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

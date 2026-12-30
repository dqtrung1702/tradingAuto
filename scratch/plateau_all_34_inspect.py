from __future__ import annotations

import json
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    scout_path = ROOT / "scratch" / "tournaments" / "plateau_all_34" / "scout_briefs.json"
    d = json.loads(scout_path.read_text(encoding="utf-8"))
    print(f"TOTAL FLOWS: {len(d['selected_flows'])} | start_utc={d['start_utc']}")
    for x in d["selected_flows"]:
        m = x["metrics"]
        sl = x["sl_pathology"]
        dr = x["manifest_sl_drift"]
        dom = str(sl["dominant_sl_pathology"] or "-")
        sh = float(sl["dominant_sl_share"] or 0.0) * 100.0
        print(
            f"{x['flow_id']:3s} | {x['symbol']:7s} | {x['engine']:12s} | {x['poi_family']:12s} | {x['poi_kind']:21s} | "
            f"mode={x['current_mode']:5s} | n={m['n']:2d} (tk={m['tick_n']:2d}) | Net={m['net_r']:+6.2f}R | "
            f"PF={m['pf']:5.2f} | WR={m['wr_pct']:4.1f}% | DD={m['max_dd_r']:5.2f}R | "
            f"H1/H2={m['h1_net_r']:+5.2f}/{m['h2_net_r']:+5.2f} | "
            f"domSL={dom:25s} ({sh:4.0f}%, sl={sl['sl_count']:2d}) | "
            f"drift={str(dr.get('drift_status')):19s} | prio={x['priority_score']:6.2f}"
        )

    base_mp = Path(d["manifest_path"])
    m_data = json.loads(base_mp.read_text(encoding="utf-8"))
    dq = m_data.get("data_quality_by_symbol") or {}
    print("\n=== DATA QUALITY BY SYMBOL (45d Baseline) ===")
    for sym, info in sorted(dq.items()):
        print(
            f"{sym:8s} | ticks={info.get('tick_count', 0):10,d} | "
            f"first={info.get('tick_first_utc')} | last={info.get('tick_last_utc')} | "
            f"warn={info.get('quality_warning')}"
        )

    snap = m_data.get("config_snapshot") or {}
    print("\n=== CONFIG SNAPSHOT KEYS IN BASELINE MANIFEST ===")
    print("symbols keys:", sorted((snap.get("symbols") or {}).keys()))
    print("experimental_flows keys:", sorted((snap.get("experimental_flows") or {}).keys()))


if __name__ == "__main__":
    main()

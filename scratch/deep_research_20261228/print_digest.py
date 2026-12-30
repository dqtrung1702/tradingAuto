from __future__ import annotations

import json
from pathlib import Path

OUT_DIR = Path(__file__).resolve().parent
d = json.loads((OUT_DIR / "compiled_master_34.json").read_text(encoding="utf-8"))

print("=== OPEN POSITIONS ===")
for fid, f in d["flows_master"].items():
    if f["open_positions_count"] > 0:
        print(fid, f["mode"], f["open_positions"])

print("\n=== 34 FLOWS MASTER TABLE ===")
for fid, f in d["flows_master"].items():
    b45 = f["bt_45d_latest_ssot"]
    b90 = f["bt_full_tick_latest_ssot"]
    b97 = f["bt_97d_pre_dol_ref"]
    p14 = f["perf_14d_tuning"]
    l30 = f["live_30d_epoch"] or {}
    pa30 = f["paper_30d_epoch"] or {}
    path97 = (b97.get("sl_pathology_97d") or {})
    dom_p = path97.get("dominant_sl_pathology")
    dom_sh = path97.get("dominant_sl_share")
    tfs = f["timeframes"] or {}
    tf_str = f"{tfs.get('trigger_tf')}/{tfs.get('setup_tf')}/{tfs.get('macro_tf')}"
    if tfs.get("htf_bias_tf"):
        tf_str += f"({tfs.get('htf_bias_tf')})"
    print(
        f"{fid:3s} | {f['symbol']:7s} | {f['mode']:5s} | {f['poi_kind']:19s} | {tf_str:19s} | hash={f['config_hash']} | "
        f"open={f['open_positions_count']} | "
        f"L30={l30.get('n',0)}/{l30.get('pf')}({l30.get('net_usc',0):+.0f}) | "
        f"P30={pa30.get('n',0)}/{pa30.get('pf')}({pa30.get('net_usc',0):+.0f}) | "
        f"BT45: n={b45.get('n')} net={b45.get('net_r')} pf={b45.get('pf')} wr={b45.get('wr_pct')}% dd={b45.get('max_dd_r')} drift={b45.get('sl_drift_status')} | "
        f"BT90/97: n={b90.get('n')} net={b90.get('net_r')} pf={b90.get('pf')} wr={b90.get('wr_pct')}% dd={b90.get('max_dd_r')} tick={b90.get('tick_coverage_pct')}% drift={b90.get('sl_drift_status')} gate={b90.get('gate_recommendation')} | "
        f"domSL={dom_p}({dom_sh})"
    )

print("\n=== REJECTED ON CURRENT HASH / CARD JOURNAL ===")
for fid, f in d["flows_master"].items():
    rejs = f["card_rejected_journal"]
    if rejs:
        print(fid, [(r.get("id"), r.get("config_hash"), r.get("tested")) for r in rejs])

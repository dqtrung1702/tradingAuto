from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

OUT_DIR = Path(__file__).resolve().parent

ALL_FLOWS = [
    "X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11",
    "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12",
    "G1", "G2", "G4",
    "E1", "E2", "E3",
    "J1",
    "T1",
    "O1", "O2", "O3",
]


def rj(p: Path) -> Any:
    if not p.exists():
        return {}
    raw = p.read_bytes()
    for enc in ("utf-8-sig", "utf-16", "utf-8"):
        try:
            return json.loads(raw.decode(enc))
        except Exception:
            continue
    return {}


def main() -> None:
    from tools.radartrading_ops import evaluate_graduation_gates

    raw_intel = rj(OUT_DIR / "raw_intel.json")
    ohlcv_cov = rj(OUT_DIR / "ohlcv_coverage_exact.json")
    roster = rj(OUT_DIR / "roster_ssot.json")
    cards_wrap = rj(OUT_DIR / "all_flow_cards.json")
    cards = cards_wrap.get("cards") or {}
    promo = rj(ROOT / "data" / "agent_bus" / "inputs" / "promotion_latest.json")
    promo_by_id = {c["flow_id"]: c for c in (promo.get("scorecard") or [])}
    drift = rj(OUT_DIR / "journal_drift.json")
    drift_by_id = {r["flow"]: r for r in (drift.get("rows") or [])}

    grad_97 = rj(OUT_DIR / "graduation_gates_97d.json")
    grad_45 = rj(OUT_DIR / "graduation_gates_45d.json")

    p_g0_45 = ROOT / "scratch" / "group1_sl_rnd" / "g0_ssot_baseline_45d" / "run_20261228T094612Z_7152dfb3.json"
    p_g0_90 = ROOT / "scratch" / "group1_sl_rnd" / "g0_ssot_baseline_90d" / "run_20261228T100141Z_54f3c645.json"
    grad_g0_45 = evaluate_graduation_gates(manifest_path=p_g0_45, root_dir=ROOT) if p_g0_45.exists() else {}
    grad_g0_90 = evaluate_graduation_gates(manifest_path=p_g0_90, root_dir=ROOT) if p_g0_90.exists() else {}

    scout_97 = (raw_intel.get("manifests") or {}).get("scout_97d_pathologies") or {}
    rj_info = raw_intel.get("research_journal") or {}
    adopted_map = rj_info.get("adopted_since_1225_by_flow") or {}
    rej_cur_map = rj_info.get("rejected_on_current_hash_by_flow") or {}

    flow_rows = {}
    for fid in ALL_FLOWS:
        rf = (roster.get("flows") or {}).get(fid) or {}
        cf = cards.get(fid) or {}
        pf = promo_by_id.get(fid) or {}
        df = drift_by_id.get(fid) or {}
        sc = scout_97.get(fid) or {}

        is_xb = fid.startswith("X") or fid.startswith("B")
        bt45_src = "g0_ssot_45d_20261228" if is_xb else "plateau_45d_20261227"
        bt90_src = "g0_ssot_90d_20261228" if is_xb else "plateau_97d_20261227"
        bt45 = ((grad_g0_45.get("flows") or {}).get(fid) if is_xb else (grad_45.get("flows") or {}).get(fid)) or {}
        bt90 = ((grad_g0_90.get("flows") or {}).get(fid) if is_xb else (grad_97.get("flows") or {}).get(fid)) or {}
        bt97_pre = (grad_97.get("flows") or {}).get(fid) or {}

        flow_rows[fid] = {
            "flow_id": fid,
            "symbol": rf.get("symbol"),
            "engine": rf.get("engine"),
            "poi_kind": rf.get("poi_kind"),
            "mode": rf.get("requested_mode"),
            "enabled": rf.get("enabled"),
            "timeframes": rf.get("timeframes"),
            "key_params": rf.get("key_params"),
            "config_hash": df.get("current_hash") or cf.get("config_hash"),
            "drift_status": df.get("status"),
            "anchor_journal_id": df.get("anchor_id"),
            "open_positions_count": len(rf.get("open_positions") or []),
            "open_positions": rf.get("open_positions") or [],
            "perf_14d_tuning": {
                "n": (cf.get("perf") or {}).get("n"),
                "pf": (cf.get("perf") or {}).get("pf"),
                "wr": (cf.get("perf") or {}).get("wr"),
                "exp": (cf.get("perf") or {}).get("exp"),
                "sum_r": (cf.get("perf") or {}).get("sum_r"),
                "max_dd": (cf.get("perf") or {}).get("max_dd"),
                "funnel": (cf.get("perf") or {}).get("funnel"),
            },
            "live_30d_epoch": pf.get("live_stats"),
            "paper_30d_epoch": pf.get("paper_stats"),
            "epoch_since_utc": pf.get("epoch_since_utc"),
            "prior_epoch_live_n": pf.get("prior_epoch_live_n"),
            "prior_epoch_paper_n": pf.get("prior_epoch_paper_n"),
            "promotion_30d_verdict": pf.get("verdict"),
            "sl_drift_30d_sqlite": rf.get("sl_drift_30d"),
            "bt_45d_latest_ssot": {
                "source": bt45_src,
                "n": bt45.get("n"),
                "net_r": bt45.get("net_r"),
                "pf": bt45.get("pf"),
                "wr_pct": bt45.get("wr_pct"),
                "max_dd_r": bt45.get("max_dd_r"),
                "h1_net_r": bt45.get("h1_net_r"),
                "h2_net_r": bt45.get("h2_net_r"),
                "tick_n": bt45.get("tick_n"),
                "tick_coverage_pct": bt45.get("tick_coverage_pct"),
                "sl_pct": (bt45.get("sl_drift") or {}).get("overall_sl_pct"),
                "sl_drift_status": (bt45.get("sl_drift") or {}).get("drift_status"),
                "sl_drift_alert": (bt45.get("sl_drift") or {}).get("alert"),
                "sl_drift_badge": (bt45.get("sl_drift") or {}).get("badge"),
                "gate_recommendation": bt45.get("recommendation"),
            },
            "bt_full_tick_latest_ssot": {
                "source": bt90_src,
                "n": bt90.get("n"),
                "net_r": bt90.get("net_r"),
                "pf": bt90.get("pf"),
                "wr_pct": bt90.get("wr_pct"),
                "max_dd_r": bt90.get("max_dd_r"),
                "h1_net_r": bt90.get("h1_net_r"),
                "h2_net_r": bt90.get("h2_net_r"),
                "tick_n": bt90.get("tick_n"),
                "tick_coverage_pct": bt90.get("tick_coverage_pct"),
                "sl_pct": (bt90.get("sl_drift") or {}).get("overall_sl_pct"),
                "sl_drift_status": (bt90.get("sl_drift") or {}).get("drift_status"),
                "sl_drift_alert": (bt90.get("sl_drift") or {}).get("alert"),
                "sl_drift_badge": (bt90.get("sl_drift") or {}).get("badge"),
                "gate_recommendation": bt90.get("recommendation"),
            },
            "bt_97d_pre_dol_ref": {
                "n": bt97_pre.get("n"),
                "net_r": bt97_pre.get("net_r"),
                "pf": bt97_pre.get("pf"),
                "wr_pct": bt97_pre.get("wr_pct"),
                "max_dd_r": bt97_pre.get("max_dd_r"),
                "sl_pathology_97d": sc.get("sl_pathology_97d"),
            },
            "card_rejected_journal": (cf.get("journal") or {}).get("rejected") or [],
            "rejected_on_current_hash": rej_cur_map.get(fid) or [],
            "adopted_since_1225": [
                {"id": x["id"], "at": x["logged_at_utc"], "title": x["title"], "params_proven": x["params_proven"]}
                for x in (adopted_map.get(fid) or [])
            ],
        }

    out = {
        "ohlcv_merged_key_tfs": ohlcv_cov.get("merged_key_tfs"),
        "ohlcv_live_only": ohlcv_cov.get("live_ohlcv"),
        "ohlcv_tuning_only": ohlcv_cov.get("tuning_ohlcv"),
        "parquet_ticks": (raw_intel.get("data_coverage") or {}).get("parquet_ticks"),
        "roster_ssot_summary": raw_intel.get("roster_ssot_summary"),
        "flows_master": flow_rows,
    }
    p = OUT_DIR / "compiled_master_34.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"WROTE {p} ({p.stat().st_size} bytes)")


if __name__ == "__main__":
    main()

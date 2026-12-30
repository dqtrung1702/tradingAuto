import json
import sys
from datetime import datetime, timezone
from pathlib import Path
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

SYMBOLS = ["XAUUSDc", "BTCUSDc", "GBPUSDc", "EURUSDc", "USDJPYc", "USTECc", "USOILc"]
KEY_TFS = ["1min", "3min", "5min", "9min", "15min", "30min", "45min", "1h", "2h", "4h", "1d"]
FLOW_ORDER = [
    "X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11",
    "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12",
    "G1", "G2", "G4",
    "E1", "E2", "E3",
    "J1",
    "T1",
    "O1", "O2", "O3",
]


def fmt_ts(val):
    if val is None:
        return None
    if isinstance(val, datetime):
        if val.tzinfo is None:
            val = val.replace(tzinfo=timezone.utc)
        return val.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(val, (int, float)):
        v = float(val)
        if v > 1e14:
            v = v / 1e6
        elif v > 1e11:
            v = v / 1e3
        return datetime.fromtimestamp(v, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    s = str(val)
    if s.isdigit():
        return fmt_ts(int(s))
    return s


report = {}

ohlcv_summary = {s: {} for s in SYMBOLS}
ohlcv_root = ROOT / "data" / "ohlcv"
for tf in KEY_TFS:
    tf_dir = ohlcv_root / tf
    if not tf_dir.exists():
        continue
    for sym in SYMBOLS:
        matches = list(tf_dir.glob(f"{sym}.*"))
        if not matches:
            matches = [p for p in tf_dir.iterdir() if p.stem.upper() == sym.upper()]
        if not matches:
            continue
        p = matches[0]
        if p.suffix.lower() == ".parquet":
            pf = pq.ParquetFile(p)
            cols = pf.schema.names
            tcol = next((c for c in ("time", "timestamp", "dt", "open_time") if c in cols), cols[0])
            tbl = pq.read_table(p, columns=[tcol])
            col = tbl.column(tcol)
            n = len(col)
            ohlcv_summary[sym][tf] = {
                "file": f"{tf}/{p.name}",
                "rows": n,
                "min_utc": fmt_ts(col[0].as_py()) if n > 0 else None,
                "max_utc": fmt_ts(col[-1].as_py()) if n > 0 else None,
            }
        else:
            ohlcv_summary[sym][tf] = {"file": f"{tf}/{p.name}", "size_kb": round(p.stat().st_size / 1024, 1)}

report["ohlcv_coverage"] = ohlcv_summary

tick_summary = {}
ticks_root = ROOT / "data" / "parquet_ticks"
for sym in SYMBOLS:
    matches = [d for d in ticks_root.iterdir() if d.is_dir() and d.name.upper() == sym.upper()]
    if not matches:
        tick_summary[sym] = {"files": 0}
        continue
    sdir = matches[0]
    files = sorted(sdir.rglob("*.parquet"))
    if not files:
        tick_summary[sym] = {"files": 0}
        continue
    f0, f1 = files[0], files[-1]
    t0 = pq.read_table(f0, columns=["time_msc"]).column("time_msc")
    t1 = pq.read_table(f1, columns=["time_msc"]).column("time_msc")
    min_ms = int(t0[0].as_py()) if len(t0) > 0 else None
    max_ms = int(t1[-1].as_py()) if len(t1) > 0 else None
    span_days = round((max_ms - min_ms) / 86400000.0, 2) if (min_ms and max_ms) else 0.0
    tick_summary[sym] = {
        "dir": sdir.name,
        "file_count": len(files),
        "total_mb": round(sum(f.stat().st_size for f in files) / (1024 * 1024), 2),
        "first_file": f0.name,
        "last_file": f1.name,
        "min_utc": fmt_ts(min_ms),
        "max_utc": fmt_ts(max_ms),
        "calendar_span_days": span_days,
    }

report["tick_coverage"] = tick_summary

cards_dir = ROOT / "data" / "agent_bus" / "flow_cards"
cards_summary = {}
for fid in FLOW_ORDER:
    cp = cards_dir / f"{fid}.json"
    if cp.exists():
        cards_summary[fid] = json.loads(cp.read_text(encoding="utf-8"))

report["flow_cards_count"] = len(cards_summary)
report["flow_cards"] = cards_summary

try:
    from tools import agent_bus as ab
    paths = ab.BusPaths(ROOT)
    report["bus_boss_detail"] = ab.cmd_detail_data(paths, "ALL", "boss") if hasattr(ab, "cmd_detail_data") else None
except Exception as e:
    report["bus_boss_detail_err"] = str(e)

try:
    from tools.radartrading_ops.boss_ops import audit_boss_flow
    report["boss_audit_30d"] = audit_boss_flow(days=30)
    report["boss_audit_90d"] = audit_boss_flow(days=90)
except Exception as e:
    report["boss_audit_err"] = str(e)

try:
    from tools.radartrading_ops.graduation_ops import evaluate_graduation_gates
    report["graduation_gates_live"] = evaluate_graduation_gates()
except Exception as e:
    report["graduation_gates_err"] = str(e)

lj_path = ROOT / "data" / "tuning" / "live_journal.jsonl"
shield_clean = {}
if lj_path.exists():
    with lj_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except Exception:
                continue
            gate = str(r.get("gate") or r.get("block_reason") or r.get("reason") or "")
            sym = str(r.get("symbol") or "")
            trap = str(r.get("trap_code") or "")
            status = str(r.get("status") or r.get("action") or r.get("event") or "")
            key = f"{sym}|{status}|{gate}|{trap}"
            shield_clean[key] = shield_clean.get(key, 0) + 1
report["live_journal_breakdown_top"] = dict(sorted(shield_clean.items(), key=lambda kv: -kv[1])[:60])


def summarize_manifest(rel_path):
    p = ROOT / rel_path
    if not p.exists():
        return None
    d = json.loads(p.read_text(encoding="utf-8"))
    trades = d.get("trades") or []
    by_flow = {}
    for t in trades:
        fid = t.get("flow_id") or t.get("flow") or "UNK"
        rec = by_flow.setdefault(fid, {"n": 0, "wins": 0, "sl": 0, "net_r": 0.0, "gross_win": 0.0, "gross_loss": 0.0, "tick_exact": 0})
        r_val = float(t.get("realized_r", t.get("r_multiple", t.get("net_r", 0.0))) or 0.0)
        rec["n"] += 1
        rec["net_r"] += r_val
        if r_val > 0:
            rec["wins"] += 1
            rec["gross_win"] += r_val
        elif r_val < 0:
            rec["gross_loss"] += abs(r_val)
        reason = str(t.get("exit_reason") or t.get("reason") or "").lower()
        if "sl" in reason and r_val < 0:
            rec["sl"] += 1
        if t.get("tick_exact") or str(t.get("exec_source") or "").lower() == "tick":
            rec["tick_exact"] += 1
    for fid, rec in by_flow.items():
        n = rec["n"]
        rec["net_r"] = round(rec["net_r"], 2)
        rec["wr_pct"] = round(100.0 * rec["wins"] / n, 1) if n else 0.0
        rec["pf"] = round(rec["gross_win"] / rec["gross_loss"], 2) if rec["gross_loss"] > 1e-9 else (99.0 if rec["gross_win"] > 0 else 0.0)
        rec["tick_pct"] = round(100.0 * rec["tick_exact"] / n, 1) if n else 0.0
        del rec["gross_win"]
        del rec["gross_loss"]
    return {
        "path": rel_path,
        "window": [d.get("start_utc"), d.get("end_utc")],
        "total_trades": len(trades),
        "summary": d.get("summary"),
        "by_flow": by_flow,
    }


manifest_candidates = [
    "scratch/deep_research_all_flows/run_20261227T003600Z_504335f4.json",
    "scratch/tournaments/plateau_45d_all34/baseline/run_baseline_45d.json",
    "scratch/tournaments/plateau_97d_all34/baseline/run_20261227T085504Z_504335f4.json",
]
report["manifests_summary"] = {}
for mc in manifest_candidates:
    s = summarize_manifest(mc)
    if s:
        report["manifests_summary"][mc] = s

for extra_json in [
    "scratch/sl_tp_structure_rnd/prod_apply_and_1to1_parity_report.json",
    "scratch/tournaments/b11_applied_verification.json",
    "scratch/tournaments/btc_sl_tp_28d/b7_applied_verification.json",
]:
    ep = ROOT / extra_json
    if ep.exists():
        report[extra_json] = json.loads(ep.read_text(encoding="utf-8"))

out_path = ROOT / "scratch" / "wave1_audit" / "deep_baseline_extract.json"
out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
print("DONE", out_path)

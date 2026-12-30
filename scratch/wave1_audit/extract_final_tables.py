import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.sl_drift import compute_rolling_sl_drift
from tools import agent_bus as ab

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


out = {}

ohlcv_cov = {s: {} for s in SYMBOLS}
ohlcv_root = ROOT / "data" / "ohlcv"
for tf in KEY_TFS:
    tf_dir = ohlcv_root / tf
    if not tf_dir.exists():
        continue
    for sym in SYMBOLS:
        matches = [d for d in tf_dir.iterdir() if d.name.upper().startswith(sym.upper())]
        if not matches:
            continue
        target = matches[0]
        if target.is_dir():
            pfiles = sorted(target.rglob("*.parquet"))
            if not pfiles:
                ohlcv_cov[sym][tf] = {"files": 0}
                continue
            f0, f1 = pfiles[0], pfiles[-1]
            pf0 = pq.ParquetFile(f0)
            cols = pf0.schema.names
            tcol = next((c for c in ("time", "timestamp", "dt", "open_time", "time_msc") if c in cols), cols[0])
            c0 = pq.read_table(f0, columns=[tcol]).column(tcol)
            c1 = pq.read_table(f1, columns=[tcol]).column(tcol)
            total_rows = sum(pq.ParquetFile(fp).metadata.num_rows for fp in pfiles)
            ohlcv_cov[sym][tf] = {
                "shards": len(pfiles),
                "rows": total_rows,
                "min_utc": fmt_ts(c0[0].as_py()) if len(c0) else None,
                "max_utc": fmt_ts(c1[-1].as_py()) if len(c1) else None,
            }
        elif target.suffix.lower() == ".parquet":
            pf0 = pq.ParquetFile(target)
            cols = pf0.schema.names
            tcol = next((c for c in ("time", "timestamp", "dt", "open_time", "time_msc") if c in cols), cols[0])
            c0 = pq.read_table(target, columns=[tcol]).column(tcol)
            ohlcv_cov[sym][tf] = {
                "shards": 1,
                "rows": len(c0),
                "min_utc": fmt_ts(c0[0].as_py()) if len(c0) else None,
                "max_utc": fmt_ts(c0[-1].as_py()) if len(c0) else None,
            }

out["ohlcv_coverage"] = ohlcv_cov


def _calc_df_metrics(sub: pd.DataFrame) -> dict:
    if sub.empty:
        return {"n": 0, "net_r": 0.0, "pf": 0.0, "wr_pct": 0.0, "sl_pct": 0.0, "mdd_r": 0.0, "tick_pct": 0.0}
    r = sub["r_mult"].astype(float)
    gw = float(r[r > 0].sum())
    gl = float(-r[r < 0].sum())
    pf = round(gw / gl, 2) if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
    eq = r.cumsum()
    mdd = float((eq.cummax() - eq).max())
    oc = sub["outcome"].astype(str).str.upper()
    if "tick_exact" in sub.columns:
        tk = float(sub["tick_exact"].astype(bool).mean() * 100.0)
    elif "exec_mode" in sub.columns:
        tk = float(sub["exec_mode"].astype(str).str.lower().str.contains("tick").mean() * 100.0)
    else:
        tk = 100.0
    return {
        "n": int(len(sub)),
        "net_r": round(float(r.sum()), 2),
        "pf": pf,
        "wr_pct": round(float(oc.isin(["TP", "TRAIL"]).mean() * 100.0), 1),
        "sl_pct": round(float((oc == "SL").mean() * 100.0), 1),
        "mdd_r": round(mdd, 2),
        "tick_pct": round(tk, 1),
    }


def parse_manifest_flows(rel_path):
    p = ROOT / rel_path
    if not p.exists():
        return None
    d = json.loads(p.read_text(encoding="utf-8"))
    raw = d.get("trades") or []
    sample_trade = raw[0] if raw else None
    df = pd.DataFrame(raw) if raw else pd.DataFrame()
    if not df.empty:
        df = df[df["outcome"].astype(str).str.upper() != "OPEN"].reset_index(drop=True)
        df["entry_dt"] = pd.to_datetime(df["entry_utc"], format="ISO8601", utc=True)
        df["exit_dt"] = pd.to_datetime(df["exit_utc"], format="ISO8601", utc=True)
        df["r_mult"] = df["r_mult"].astype(float)
        df = df.sort_values(["entry_dt", "symbol", "flow_id"]).reset_index(drop=True)
        mid_dt = df["entry_dt"].min() + (df["entry_dt"].max() - df["entry_dt"].min()) / 2
    else:
        mid_dt = None
    res = {}
    for fid in FLOW_ORDER:
        if df.empty:
            res[fid] = {"n": 0, "net_r": 0.0}
            continue
        sub = df[df["flow_id"].astype(str).str.upper() == fid].reset_index(drop=True)
        m = _calc_df_metrics(sub)
        if sub.empty:
            m.update({"h1_r": 0.0, "h2_r": 0.0, "drift_status": "INSUFFICIENT_SAMPLE", "drift_alert": False, "slope": 0.0})
        else:
            h1 = _calc_df_metrics(sub[sub["entry_dt"] <= mid_dt])
            h2 = _calc_df_metrics(sub[sub["entry_dt"] > mid_dt])
            sd = compute_rolling_sl_drift(sub)
            m.update({
                "h1_r": h1["net_r"],
                "h2_r": h2["net_r"],
                "drift_status": sd.get("drift_status"),
                "drift_alert": bool(sd.get("alert")),
                "slope": sd.get("daily_sl_slope_pct_per_day"),
                "prior_sl_pct": sd.get("prior_sl_pct"),
                "tail_sl_pct": sd.get("tail_sl_pct"),
            })
        res[fid] = m
    return {
        "window": [d.get("start_utc"), d.get("end_utc")],
        "sample_trade_keys": list(sample_trade.keys()) if isinstance(sample_trade, dict) else [],
        "portfolio": _calc_df_metrics(df),
        "flows": res,
    }


out["bt_45d_all34"] = parse_manifest_flows("scratch/tournaments/plateau_45d_all34/baseline/run_baseline_45d.json")
out["bt_97d_all34"] = parse_manifest_flows("scratch/tournaments/plateau_97d_all34/baseline/run_20261227T085504Z_504335f4.json")
out["bt_45d_post_dol_23"] = parse_manifest_flows("scratch/sl_tp_structure_rnd/prod_23flows_combined_45d/run_20261228T080254Z_3ca1b91e.json")
out["bt_90d_post_dol_23"] = parse_manifest_flows("scratch/sl_tp_structure_rnd/prod_23flows_combined_90d/run_20261228T080637Z_3ca1b91e.json")

paths = ab.BusPaths(ROOT)
now = datetime.now(timezone.utc)
cutoff = now - timedelta(days=30)
min_closed_msc = int((cutoff - timedelta(days=14)).timestamp() * 1000)
outcomes = ab._read_closed_trade_outcomes_readonly(ROOT / "data", min_closed_msc=min_closed_msc)

matched_boss_cases = []
if paths.boss_reviews.exists():
    with paths.boss_reviews.open("r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            if not line.strip():
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue
            if obj.get("status") != "ok":
                continue
            rev = obj.get("review") or {}
            if "MISSING_INPUT_JSON_FROM_STDIN" in (rev.get("gate_failures") or []):
                continue
            raw_fid = str(obj.get("origin_flow_id") or obj.get("flow_id") or "").strip().upper()
            if raw_fid.startswith("WATCH(") and raw_fid.endswith(")"):
                fid = raw_fid[6:-1].strip()
            elif raw_fid.startswith("MANUAL(") and raw_fid.endswith(")"):
                fid = raw_fid[7:-1].strip()
            else:
                fid = raw_fid
            sig_id = str(obj.get("signal_id") or "").strip()
            sig_up = sig_id.upper()
            if sig_up.startswith(("WATCH:", "MANUAL:", "REPLAY:", "PIT:")):
                pos_id = ""
            else:
                pos_id = sig_id.split(":", 1)[1].strip() if ":" in sig_id else ""
            parent_out = outcomes.get(pos_id) if pos_id else None
            dec = str(rev.get("decision") or "").strip().upper()
            if parent_out is not None or dec == "ENTER_NOW":
                sc_obj = rev.get("scores") or {}
                subs = {k: (sc_obj.get(k) or {}).get("subtotal") for k in ("structure", "location", "momentum", "psychology", "risk")}
                matched_boss_cases.append({
                    "reviewed_at": obj.get("reviewed_at"),
                    "flow": fid,
                    "symbol": obj.get("symbol"),
                    "side": obj.get("side") or rev.get("bias") or rev.get("direction"),
                    "signal_id": sig_id,
                    "decision": dec,
                    "total_score": rev.get("total_score"),
                    "subscores": subs,
                    "gate_failures": rev.get("gate_failures"),
                    "strongest_reason_against": rev.get("strongest_reason_against"),
                    "strongest_reason_for": rev.get("strongest_reason_for"),
                    "missing_confirmation": rev.get("missing_confirmation") or (rev.get("watch_plan") or {}).get("trigger_condition"),
                    "archetype": rev.get("archetype") or obj.get("archetype"),
                    "parent_outcome": parent_out,
                })

out["boss_matched_and_enter_cases"] = matched_boss_cases

boss_dbs = list((ROOT / "data").glob("*boss*.sqlite3"))
boss_db_summary = {}
for bdb in boss_dbs:
    conn = sqlite3.connect(f"file:{bdb.as_posix()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
    tinfo = {}
    for tb in tables:
        cnt = conn.execute(f"SELECT COUNT(*) FROM {tb}").fetchone()[0]
        tinfo[tb] = cnt
        if tb in ("open_positions", "closed_trades") and cnt > 0:
            rows = [dict(r) for r in conn.execute(f"SELECT * FROM {tb} ORDER BY rowid DESC LIMIT 10").fetchall()]
            tinfo[f"{tb}_sample"] = rows
    conn.close()
    boss_db_summary[bdb.name] = tinfo
out["boss_dbs"] = boss_db_summary

raw_roster_bytes = (ROOT / "scratch" / "wave1_audit_roster_ssot.json").read_bytes()
roster_enc = "utf-16" if raw_roster_bytes[:2] in (b"\xff\xfe", b"\xfe\xff") else "utf-8-sig"
roster = json.loads(raw_roster_bytes.decode(roster_enc))
promo = json.loads((ROOT / "data" / "agent_bus" / "inputs" / "promotion_latest.json").read_text(encoding="utf-8"))
promo_map = {item["flow_id"]: item for item in promo.get("scorecard", [])}
seed = json.loads((ROOT / "configs" / "flows_seed.json").read_text(encoding="utf-8"))
seed_flows = seed.get("flows") if isinstance(seed, dict) and "flows" in seed else seed

roster_table = {}
for fid in FLOW_ORDER:
    rf = roster["flows"].get(fid, {})
    pf = promo_map.get(fid, {})
    cp = ROOT / "data" / "agent_bus" / "flow_cards" / f"{fid}.json"
    cf = json.loads(cp.read_text(encoding="utf-8")) if cp.exists() else {}
    sf = seed_flows.get(fid, {}) if isinstance(seed_flows, dict) else {}
    roster_table[fid] = {
        "symbol": rf.get("symbol"),
        "engine": rf.get("engine"),
        "poi_kind": rf.get("poi_kind"),
        "mode": rf.get("requested_mode"),
        "tfs": rf.get("timeframes"),
        "tp_mode": sf.get("tp_mode", "legacy_rr"),
        "key_params": rf.get("key_params"),
        "open_positions": rf.get("open_positions"),
        "today_r": rf.get("today_realized_r_est"),
        "sl_drift_30d_all": rf.get("sl_drift_30d"),
        "promo_epoch_since": pf.get("epoch_since_utc"),
        "promo_prior_live_n": pf.get("prior_epoch_live_n"),
        "promo_live_stats": pf.get("live_stats"),
        "promo_paper_stats": pf.get("paper_stats"),
        "promo_verdict": pf.get("verdict"),
        "card_config_hash": cf.get("config_hash"),
        "card_perf": cf.get("perf"),
        "card_flags": cf.get("flags"),
        "card_rejected": (cf.get("journal") or {}).get("rejected", []),
    }
out["roster_34_combined"] = roster_table

dest = ROOT / "scratch" / "wave1_audit" / "final_tables.json"
dest.write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding="utf-8")
print("WROTE", dest)

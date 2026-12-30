from __future__ import annotations

import json
import sqlite3
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

OUT_DIR = Path(__file__).resolve().parent

SYMBOLS = [
    "XAUUSDc",
    "BTCUSDc",
    "GBPUSDc",
    "EURUSDc",
    "USDJPYc",
    "USTECc",
    "USOILc",
]

ALL_FLOWS = [
    "X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11",
    "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12",
    "G1", "G2", "G4",
    "E1", "E2", "E3",
    "J1",
    "T1",
    "O1", "O2", "O3",
]


def read_json(p: Path) -> Any:
    if not p.exists():
        return None
    raw = p.read_bytes()
    for enc in ("utf-8-sig", "utf-16", "utf-8"):
        try:
            return json.loads(raw.decode(enc))
        except Exception:
            continue
    return None


def read_jsonl(p: Path) -> list[dict[str, Any]]:
    if not p.exists():
        return []
    out = []
    with p.open("r", encoding="utf-8") as fh:
        for line in fh:
            s = line.strip()
            if s:
                try:
                    out.append(json.loads(s))
                except Exception:
                    pass
    return out


def survey_ohlcv_dir(base_dir: Path) -> dict[str, dict[str, Any]]:
    res: dict[str, dict[str, Any]] = {s: {} for s in SYMBOLS}
    if not base_dir.exists():
        return res
    for tf_dir in sorted(p for p in base_dir.iterdir() if p.is_dir()):
        tf = tf_dir.name
        for sym in SYMBOLS:
            candidates = sorted(tf_dir.glob(f"{sym.upper()}*.parquet"))
            if not candidates:
                candidates = sorted(
                    p for p in tf_dir.glob("*.parquet")
                    if p.stem.upper().startswith(sym.upper())
                )
            if not candidates:
                continue
            min_ts = None
            max_ts = None
            total_rows = 0
            active_dates: set[str] = set()
            for fp in candidates:
                try:
                    df = pd.read_parquet(fp, columns=["datetime"])
                    if df.empty:
                        continue
                    dts = pd.to_datetime(df["datetime"], utc=True).dropna()
                    if dts.empty:
                        continue
                    total_rows += len(dts)
                    lo = dts.min()
                    hi = dts.max()
                    min_ts = lo if (min_ts is None or lo < min_ts) else min_ts
                    max_ts = hi if (max_ts is None or hi > max_ts) else max_ts
                    active_dates.update(dts.dt.strftime("%Y-%m-%d").unique().tolist())
                except Exception as exc:
                    res[sym][tf] = {"error": str(exc)}
            if min_ts is not None and max_ts is not None:
                span_days = round((max_ts - min_ts).total_seconds() / 86400.0, 2)
                res[sym][tf] = {
                    "files": len(candidates),
                    "rows": total_rows,
                    "start_utc": min_ts.isoformat(),
                    "end_utc": max_ts.isoformat(),
                    "span_days": span_days,
                    "active_days": len(active_dates),
                }
    return res


def survey_ticks(tick_dir: Path) -> dict[str, Any]:
    res: dict[str, Any] = {}
    if not tick_dir.exists():
        return res
    entries = list(tick_dir.iterdir())
    for sym in SYMBOLS:
        sym_up = sym.upper()
        matched_dirs = [p for p in entries if p.is_dir() and p.name.upper() == sym_up]
        matched_files = [
            p for p in entries
            if p.is_file() and p.suffix == ".parquet" and p.stem.upper().startswith(sym_up)
        ]
        all_parquets: list[Path] = list(matched_files)
        for d in matched_dirs:
            all_parquets.extend(sorted(d.rglob("*.parquet")))
        all_parquets = sorted(set(all_parquets))
        if not all_parquets:
            res[sym] = {"files": 0, "rows": 0}
            continue
        total_rows = 0
        total_bytes = 0
        file_dates: list[str] = []
        col_names: list[str] = []
        first_min_ts = None
        last_max_ts = None
        for fp in all_parquets:
            total_bytes += fp.stat().st_size
            try:
                meta = pq.read_metadata(fp)
                total_rows += meta.num_rows
                if not col_names:
                    col_names = pq.read_schema(fp).names
            except Exception:
                pass
            parts = fp.stem.split("_")
            for pt in parts:
                if len(pt) == 10 and pt[4] == "-" and pt[7] == "-":
                    file_dates.append(pt)
                elif len(pt) == 8 and pt.isdigit() and pt.startswith("202"):
                    file_dates.append(f"{pt[:4]}-{pt[4:6]}-{pt[6:8]}")
            for parent_pt in fp.parts:
                if "=" in parent_pt:
                    k, v = parent_pt.split("=", 1)
                    if "date" in k.lower() or "day" in k.lower():
                        file_dates.append(v)
                elif len(parent_pt) == 10 and parent_pt[4] == "-" and parent_pt[7] == "-":
                    file_dates.append(parent_pt)

        ts_col = None
        for cand_col in ("time_msc", "timestamp", "datetime", "time", "ts_msc", "ts"):
            if cand_col in col_names:
                ts_col = cand_col
                break

        def read_edge_ts(fp_list: list[Path], pick_min: bool, col: str | None = ts_col) -> str | None:
            if not col:
                return None
            subset = fp_list[:3] if pick_min else fp_list[-3:]
            best = None
            for fp in subset:
                try:
                    s = pd.read_parquet(fp, columns=[col])[col].dropna()
                    if s.empty:
                        continue
                    v = s.min() if pick_min else s.max()
                    if pd.api.types.is_numeric_dtype(s):
                        if float(v) > 1e14:
                            dt = pd.to_datetime(int(v), unit="us", utc=True)
                        elif float(v) > 1e11:
                            dt = pd.to_datetime(int(v), unit="ms", utc=True)
                        else:
                            dt = pd.to_datetime(float(v), unit="s", utc=True)
                    else:
                        dt = pd.to_datetime(v, utc=True)
                    best = dt if best is None else (min(best, dt) if pick_min else max(best, dt))
                except Exception:
                    pass
            return best.isoformat() if best is not None else None

        first_min_ts = read_edge_ts(all_parquets, True)
        last_max_ts = read_edge_ts(all_parquets, False)
        uniq_dates = sorted(set(file_dates))
        span_days = None
        if first_min_ts and last_max_ts:
            t0 = datetime.fromisoformat(first_min_ts)
            t1 = datetime.fromisoformat(last_max_ts)
            span_days = round((t1 - t0).total_seconds() / 86400.0, 2)
        gap_ranges: list[dict[str, Any]] = []
        if len(uniq_dates) >= 2:
            parsed_d = [datetime.strptime(d[:10], "%Y-%m-%d").date() for d in uniq_dates if len(d) >= 10]
            for i in range(1, len(parsed_d)):
                diff = (parsed_d[i] - parsed_d[i - 1]).days
                if diff > 3:
                    gap_ranges.append({
                        "from": str(parsed_d[i - 1]),
                        "to": str(parsed_d[i]),
                        "missing_calendar_days": diff - 1,
                    })
        res[sym] = {
            "files": len(all_parquets),
            "rows": total_rows,
            "size_mb": round(total_bytes / (1024 * 1024), 2),
            "schema_cols": col_names,
            "ts_col": ts_col,
            "start_utc": first_min_ts,
            "end_utc": last_max_ts,
            "span_days": span_days,
            "partition_dates_count": len(uniq_dates),
            "first_partition_date": uniq_dates[0] if uniq_dates else None,
            "last_partition_date": uniq_dates[-1] if uniq_dates else None,
            "sample_paths": [str(p.relative_to(ROOT)) for p in (all_parquets[:2] + all_parquets[-2:])],
            "large_gaps_gt3d": gap_ranges,
        }
    return res


def analyze_research_journal() -> dict[str, Any]:
    rj_path = ROOT / "data" / "research" / "research_journal.jsonl"
    entries = read_jsonl(rj_path)
    drift_data = read_json(OUT_DIR / "journal_drift.json") or {}
    cur_hashes = {r["flow"]: r["current_hash"] for r in drift_data.get("rows", [])}

    recent_entries = []
    adopted_by_flow: dict[str, list[dict[str, Any]]] = defaultdict(list)
    rejected_on_current_hash: dict[str, list[dict[str, Any]]] = defaultdict(list)
    rejected_recent_all: list[dict[str, Any]] = []

    for e in entries:
        ts_str = str(e.get("logged_at_utc") or e.get("created_at_utc") or e.get("timestamp") or "")
        eid = e.get("id") or e.get("entry_id")
        verdict = str(e.get("verdict") or "")
        flows = e.get("flows") or []
        if isinstance(flows, str):
            flows = [x.strip() for x in flows.split(",") if x.strip()]
        snap = e.get("config_snapshot") or {}
        snap_hashes: dict[str, str] = {}
        if isinstance(snap, dict):
            per_fl = snap.get("flows") if isinstance(snap.get("flows"), dict) else snap
            if isinstance(per_fl, dict):
                for fk, fv in per_fl.items():
                    if isinstance(fv, dict) and fv.get("config_hash"):
                        snap_hashes[fk.upper()] = str(fv["config_hash"])
        if isinstance(e.get("flow_hashes"), dict):
            for fk, fh in e["flow_hashes"].items():
                snap_hashes[fk.upper()] = str(fh)

        rec = {
            "id": eid,
            "logged_at_utc": ts_str,
            "kind": e.get("kind"),
            "verdict": verdict,
            "applied": e.get("applied"),
            "flows": flows,
            "title": e.get("title"),
            "hypothesis": e.get("hypothesis"),
            "params_tested": e.get("params_tested"),
            "params_proven": e.get("params_proven"),
            "summary": e.get("summary"),
            "config_changed_keys": e.get("config_changed_keys"),
            "snap_hashes": snap_hashes,
        }
        if ts_str >= "2026-12-25":
            recent_entries.append(rec)

        for fl in flows:
            fl_u = fl.upper()
            eh = snap_hashes.get(fl_u)
            ch = cur_hashes.get(fl_u)
            matches_cur = bool(eh and ch and eh == ch)
            if verdict == "ADOPTED" and ts_str >= "2026-12-25":
                adopted_by_flow[fl_u].append({**rec, "matches_current_hash": matches_cur})
            if verdict in ("REJECTED", "INCONCLUSIVE"):
                if matches_cur:
                    rejected_on_current_hash[fl_u].append({
                        "id": eid,
                        "logged_at_utc": ts_str,
                        "kind": e.get("kind"),
                        "verdict": verdict,
                        "title": e.get("title"),
                        "params_tested": e.get("params_tested"),
                        "hypothesis": e.get("hypothesis"),
                        "summary": e.get("summary"),
                        "config_hash": eh,
                    })
                if ts_str >= "2026-12-25":
                    rejected_recent_all.append({**rec, "flow": fl_u, "matches_current_hash": matches_cur})

    return {
        "total_entries": len(entries),
        "current_hashes": cur_hashes,
        "recent_entries_since_1225": recent_entries,
        "adopted_since_1225_by_flow": dict(adopted_by_flow),
        "rejected_on_current_hash_by_flow": dict(rejected_on_current_hash),
        "rejected_recent_count": len(rejected_recent_all),
    }


def analyze_three_alerts() -> dict[str, Any]:
    from app.routine_state import (
        compute_group_stats,
        load_closed_trades_readonly,
        load_live_params_readonly,
    )
    from app.configs import core_slot_flow_id
    from app.ohlcv_store import ParquetOHLCVStore
    from tuning_common import JOURNAL_PATH, OHLCV_DIR, PRIMARY_RR, simulate_trade, to_utc

    db_path = ROOT / "data" / "paper_trading.sqlite3"
    now_28 = datetime(2026, 12, 28, 12, 0, 0, tzinfo=timezone.utc)
    cut_28 = now_28 - timedelta(days=30)
    cut_23 = datetime(2026, 11, 23, 0, 29, 4, tzinfo=timezone.utc)
    end_23 = datetime(2026, 12, 23, 0, 29, 4, tzinfo=timezone.utc)

    j_all = read_jsonl(JOURNAL_PATH)

    def map_trades(cutoff_dt: datetime, end_dt: datetime | None = None) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        trades = load_closed_trades_readonly(db_path, int(cutoff_dt.timestamp() * 1000), default_origin="legacy")
        if end_dt is not None:
            trades = [t for t in trades if t["closed_at"] <= end_dt]
        fill_map: dict[str, str] = {}
        blocked: list[dict[str, Any]] = []
        for ev in j_all:
            raw_ts = str(ev.get("logged_at") or "")
            if not raw_ts:
                continue
            if raw_ts.endswith("Z"):
                raw_ts = raw_ts[:-1] + "+00:00"
            try:
                dt = datetime.fromisoformat(raw_ts)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                else:
                    dt = dt.astimezone(timezone.utc)
            except Exception:
                continue
            if dt < cutoff_dt:
                continue
            if end_dt is not None and dt > end_dt:
                continue
            if ev.get("event") == "filled" and ev.get("position_id") is not None:
                fill_map[str(ev["position_id"])] = str(ev.get("flow") or "UNKNOWN")
            elif ev.get("event") == "blocked":
                blocked.append({**ev, "_dt": dt.isoformat()})

        auto_t = [
            t for t in trades
            if t["origin"] != "manual"
            and not (t["origin"] in ("legacy", "unknown") and t["position_id"] not in fill_map)
        ]
        aliases = {
            "auto_l8": "X6",
            "auto_l9": "X7",
            "auto_l10": "X8",
            "auto_u1": "O1",
            "auto_u2": "O2",
            "auto_b2_legacy": "B2_LEGACY",
            "flow_boss": "BOSS",
        }
        for t in auto_t:
            orig_raw = str(t.get("origin") or "").strip().lower()
            sym_up = str(t.get("symbol") or "").strip().upper()
            if orig_raw in aliases:
                t["flow"] = aliases[orig_raw]
            elif orig_raw in ("auto_smc", "auto_l1"):
                t["flow"] = core_slot_flow_id(sym_up, 1)
            elif orig_raw == "auto_l2":
                t["flow"] = core_slot_flow_id(sym_up, 2)
            elif orig_raw.startswith("auto_") and len(orig_raw) >= 7 and orig_raw[5] in ("x", "b", "j", "g", "e", "t", "o") and orig_raw[6:].isdigit():
                t["flow"] = orig_raw[5:].upper()
            else:
                raw_fl = fill_map.get(t["position_id"], "L1" if orig_raw == "auto_smc" else "UNKNOWN").upper()
                if raw_fl == "L1":
                    t["flow"] = core_slot_flow_id(sym_up, 1)
                elif raw_fl == "L2":
                    t["flow"] = core_slot_flow_id(sym_up, 2)
                else:
                    t["flow"] = raw_fl
        return auto_t, blocked

    auto_23, blocked_23 = map_trades(cut_23, end_23)
    auto_28, blocked_28 = map_trades(cut_28, now_28)

    btc_23 = [t for t in auto_23 if t["symbol"].upper() == "BTCUSDC"]
    btc_28 = [t for t in auto_28 if t["symbol"].upper() == "BTCUSDC"]

    def group_by_flow(tlist: list[dict[str, Any]]) -> dict[str, Any]:
        by_f: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for t in tlist:
            by_f[t["flow"]].append(t)
        out = {"ALL": compute_group_stats(tlist), "by_flow": {}}
        for fk in sorted(by_f.keys()):
            st = compute_group_stats(by_f[fk])
            out["by_flow"][fk] = {
                **st,
                "trades": [
                    {
                        "id": x["position_id"],
                        "opened_at": x["opened_at"].isoformat(),
                        "closed_at": x["closed_at"].isoformat(),
                        "side": x.get("side"),
                        "outcome": x.get("outcome"),
                        "pnl_usc": round(float(x.get("pnl_usd", 0.0)) * 100.0, 2),
                        "session": x.get("session"),
                        "origin": x.get("origin"),
                        "note": x.get("note") or x.get("comment"),
                    }
                    for x in by_f[fk]
                ],
            }
        return out

    x1_23 = [t for t in auto_23 if t["symbol"].upper() == "XAUUSDC" and t["flow"] == "X1"]
    x1_28 = [t for t in auto_28 if t["symbol"].upper() == "XAUUSDC" and t["flow"] == "X1"]

    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
    pos_tbl = "paper_positions" if "paper_positions" in tables else ("positions" if "positions" in tables else None)
    pos_cols = [r[1] for r in conn.execute(f"PRAGMA table_info({pos_tbl})").fetchall()] if pos_tbl else []
    id_col = "position_id" if "position_id" in pos_cols else ("id" if "id" in pos_cols else None)
    x1_ids = [str(t["position_id"]) for t in x1_23] + [str(t["position_id"]) for t in x1_28]
    x1_db_rows = []
    if x1_ids and pos_tbl and id_col:
        q_marks = ",".join("?" for _ in set(x1_ids))
        raw_rows = conn.execute(f"SELECT * FROM {pos_tbl} WHERE CAST({id_col} AS TEXT) IN ({q_marks})", tuple(set(x1_ids))).fetchall()
        x1_db_rows = [dict(r) for r in raw_rows]
    conn.close()

    x1_merged_trades = {str(t["position_id"]): t for t in (x1_23 + x1_28)}
    x1_db_by_id = {str(r.get(id_col)): r for r in x1_db_rows} if id_col else {}

    xau_at_23 = [b for b in blocked_23 if b.get("gate") == "antitrap_shield" and str(b.get("symbol", "")).upper() == "XAUUSDC"]
    xau_at_28 = [b for b in blocked_28 if b.get("gate") == "antitrap_shield" and str(b.get("symbol", "")).upper() == "XAUUSDC"]

    live_ohlcv = ParquetOHLCVStore(str(ROOT / "data" / "ohlcv"))
    tune_ohlcv = ParquetOHLCVStore(str(OHLCV_DIR))
    lp_xau = load_live_params_readonly(db_path, "XAUUSDc")

    def load_tf_df(sym_u: str, tf_name: str) -> pd.DataFrame:
        parts = []
        for st_o in (tune_ohlcv, live_ohlcv):
            dfo = st_o.load_frame(tf_name, sym_u)
            if dfo is not None and not dfo.empty:
                parts.append(to_utc(dfo))
        return to_utc(pd.concat(parts, ignore_index=True)) if parts else pd.DataFrame()

    df_xau_5m = load_tf_df("XAUUSDC", lp_xau["trigger_tf"])
    df_xau_15m = load_tf_df("XAUUSDC", "15min")

    def audit_shield_list(ev_list: list[dict[str, Any]]) -> dict[str, Any]:
        trap_counter = Counter(str(e.get("trap_code") or "unknown") for e in ev_list)
        flow_trap_counter = Counter(f"{e.get('flow')}|{e.get('trap_code')}" for e in ev_list)
        details = []
        real_only_net_r = 0.0
        real_saved = 0
        real_missed = 0
        dedup_seen: set[tuple[Any, ...]] = set()
        dedup_real_net_r = 0.0
        dedup_real_saved = 0
        dedup_real_missed = 0
        dedup_real_n = 0

        for e in ev_list:
            tcode = str(e.get("trap_code") or "unknown")
            fl = str(e.get("flow") or "-")
            bar_iso = e.get("bar_time")
            entry_v = float(e.get("entry") or 0.0)
            sl_d = float(e.get("sl_dist") or 0.0)
            side_v = str(e.get("side") or "buy")
            r_5m = None
            out_5m = None
            r_15m_spread = None
            out_15m_spread = None
            idx_match_exact = None
            bar_dt_matched = None
            if not df_xau_5m.empty and bar_iso and entry_v > 0 and sl_d > 0:
                b_ts = pd.Timestamp(bar_iso)
                b_utc = b_ts.tz_convert("UTC") if b_ts.tzinfo is not None else b_ts.tz_localize("UTC")
                idx_b = int(df_xau_5m["datetime"].searchsorted(b_utc))
                if 0 <= idx_b < len(df_xau_5m) - 2:
                    bar_dt_matched = df_xau_5m["datetime"].iloc[idx_b].isoformat()
                    idx_match_exact = (df_xau_5m["datetime"].iloc[idx_b] == b_utc)
                    sim5 = simulate_trade(
                        df_xau_5m["high"].to_numpy(float),
                        df_xau_5m["low"].to_numpy(float),
                        df_xau_5m["close"].to_numpy(float),
                        idx_b,
                        side_v,
                        entry_v,
                        sl_d,
                        PRIMARY_RR,
                        "XAUUSDc",
                        max_hold=max(24, int(16 * 60 / 5)),
                        trig_min=5,
                    )
                    r_5m = round(float(sim5["r"]), 3)
                    out_5m = sim5["outcome"]
            df_flow = df_xau_15m if fl in ("X5", "L2") else df_xau_5m
            tf_m = 15 if fl in ("X5", "L2") else 5
            if not df_flow.empty and bar_iso and entry_v > 0 and sl_d > 0:
                b_ts = pd.Timestamp(bar_iso)
                b_utc = b_ts.tz_convert("UTC") if b_ts.tzinfo is not None else b_ts.tz_localize("UTC")
                idx_f = int(df_flow["datetime"].searchsorted(b_utc))
                if 0 <= idx_f < len(df_flow) - 2:
                    hold_h = 16 if tf_m <= 5 else 36
                    sim_sp = simulate_trade(
                        df_flow["high"].to_numpy(float),
                        df_flow["low"].to_numpy(float),
                        df_flow["close"].to_numpy(float),
                        idx_f,
                        side_v,
                        entry_v,
                        sl_d,
                        PRIMARY_RR,
                        "XAUUSDc",
                        max_hold=max(24, int(hold_h * 60 / tf_m)),
                        trig_min=tf_m,
                        spread=0.25,
                    )
                    r_15m_spread = round(float(sim_sp["r"]), 3)
                    out_15m_spread = sim_sp["outcome"]

            is_real = tcode != "TRAP_TEST"
            if is_real and r_5m is not None:
                if r_5m < -0.15:
                    real_saved += 1
                elif r_5m > 0.15:
                    real_missed += 1
                real_only_net_r = round(real_only_net_r - r_5m, 2)
                dkey = (fl, tcode, str(bar_iso), side_v)
                if dkey not in dedup_seen:
                    dedup_seen.add(dkey)
                    dedup_real_n += 1
                    r_use = r_15m_spread if r_15m_spread is not None else r_5m
                    if r_use < -0.15:
                        dedup_real_saved += 1
                    elif r_use > 0.15:
                        dedup_real_missed += 1
                    dedup_real_net_r = round(dedup_real_net_r - r_use, 2)

            details.append({
                "logged_at": e.get("logged_at"),
                "flow": fl,
                "trap_code": tcode,
                "reason": e.get("reason"),
                "bar_time": bar_iso,
                "matched_bar_5m": bar_dt_matched,
                "exact_bar_match": idx_match_exact,
                "side": side_v,
                "entry": entry_v,
                "sl_dist": sl_d,
                "cf_5m_r": r_5m,
                "cf_5m_out": out_5m,
                "cf_flowtf_spread_r": r_15m_spread,
                "cf_flowtf_spread_out": out_15m_spread,
            })

        return {
            "total_events": len(ev_list),
            "by_trap": dict(trap_counter),
            "by_flow_and_trap": dict(flow_trap_counter),
            "real_non_test_summary_5m": {
                "real_events": sum(v for k, v in trap_counter.items() if k != "TRAP_TEST"),
                "saved_sl": real_saved,
                "missed_win": real_missed,
                "net_r": real_only_net_r,
            },
            "real_dedup_flowtf_with_spread": {
                "unique_signals": dedup_real_n,
                "saved_sl": dedup_real_saved,
                "missed_win": dedup_real_missed,
                "net_r": dedup_real_net_r,
            },
            "sample_trap_test_events": [d for d in details if d["trap_code"] == "TRAP_TEST"][:10],
            "all_real_events": [d for d in details if d["trap_code"] != "TRAP_TEST"],
        }

    x1_xray = []
    for pid, t_obj in sorted(x1_merged_trades.items(), key=lambda kv: kv[1]["opened_at"]):
        r = x1_db_by_id.get(pid, {})
        o_dt = t_obj["opened_at"]
        c_dt = t_obj["closed_at"]
        entry_p = float(r.get("entry_price") or r.get("open_price") or t_obj.get("entry_price") or 0.0)
        sl_p = float(r.get("sl") or r.get("stop_loss") or r.get("initial_sl") or 0.0)
        init_sl_p = float(r.get("initial_sl") or r.get("initial_stop_loss") or sl_p or 0.0)
        tp_p = float(r.get("tp") or r.get("take_profit") or 0.0)
        exit_p = float(r.get("close_price") or r.get("exit_price") or t_obj.get("exit_price") or 0.0)
        side = str(t_obj.get("side") or r.get("side") or "").lower()
        direction = 1.0 if side == "buy" else -1.0
        sl_d = abs(entry_p - init_sl_p) if (entry_p > 0 and init_sl_p > 0) else 0.0
        mfe_r = None
        mae_r = None
        post_12h_fav_r = None
        post_12h_adv_beyond_sl_r = None
        pathology = None
        if o_dt and c_dt and not df_xau_5m.empty:
            sub_hold = df_xau_5m[(df_xau_5m["datetime"] >= pd.Timestamp(o_dt) - pd.Timedelta(minutes=5)) & (df_xau_5m["datetime"] <= pd.Timestamp(c_dt) + pd.Timedelta(minutes=5))]
            if entry_p <= 0 and not sub_hold.empty:
                entry_p = float(sub_hold["open"].iloc[0])
            if sl_d <= 0 and entry_p > 0 and exit_p > 0 and str(t_obj.get("outcome")).upper() == "SL":
                sl_d = max(abs(entry_p - exit_p), 8.0)
            elif sl_d <= 0:
                sl_d = 12.0
            if not sub_hold.empty and sl_d > 0 and entry_p > 0:
                hi_max = float(sub_hold["high"].max())
                lo_min = float(sub_hold["low"].min())
                fav = (hi_max - entry_p) if direction > 0 else (entry_p - lo_min)
                adv = (entry_p - lo_min) if direction > 0 else (hi_max - entry_p)
                mfe_r = round(fav / sl_d, 2)
                mae_r = round(adv / sl_d, 2)
            sub_post = df_xau_5m[(df_xau_5m["datetime"] > pd.Timestamp(c_dt)) & (df_xau_5m["datetime"] <= pd.Timestamp(c_dt) + pd.Timedelta(hours=12))]
            if not sub_post.empty and sl_d > 0 and entry_p > 0:
                hi_p = float(sub_post["high"].max())
                lo_p = float(sub_post["low"].min())
                fav_p = (hi_p - entry_p) if direction > 0 else (entry_p - lo_p)
                adv_p = (entry_p - lo_p) if direction > 0 else (hi_p - entry_p)
                post_12h_fav_r = round(fav_p / sl_d, 2)
                post_12h_adv_beyond_sl_r = round(max(0.0, (adv_p / sl_d) - 1.0), 2)
                pnl_v = float(t_obj.get("pnl_usd") or 0.0)
                if pnl_v < 0:
                    if (mfe_r or 0.0) >= 0.65:
                        pathology = "GIVEBACK_OPPOSING_BARRIER"
                    elif (post_12h_fav_r or 0.0) >= 1.0:
                        if (post_12h_adv_beyond_sl_r or 0.0) <= 0.75:
                            pathology = "STOP_HUNT_INDUCEMENT"
                        else:
                            pathology = "DEEP_EARLY_ENTRY"
                    else:
                        pathology = "WRONG_BIAS_OR_CHASE"
        x1_xray.append({
            "id": pid,
            "opened_at": o_dt.isoformat() if o_dt else None,
            "closed_at": c_dt.isoformat() if c_dt else None,
            "side": side,
            "outcome": t_obj.get("outcome"),
            "session": t_obj.get("session"),
            "entry_price": entry_p,
            "sl": sl_p,
            "initial_sl": init_sl_p,
            "tp": tp_p,
            "exit_price": exit_p,
            "sl_dist_est": round(sl_d, 2),
            "pnl_usc": round(float(t_obj.get("pnl_usd") or 0.0) * 100.0, 2),
            "origin": t_obj.get("origin"),
            "note": r.get("note") or r.get("comment") or t_obj.get("note"),
            "mfe_r_5m_est": mfe_r,
            "mae_r_5m_est": mae_r,
            "post_12h_fav_r_from_entry": post_12h_fav_r,
            "post_12h_overshoot_beyond_sl_r": post_12h_adv_beyond_sl_r,
            "diagnosed_pathology": pathology,
        })

    return {
        "btc_monthly_audit_window_1123_1223": group_by_flow(btc_23),
        "btc_rolling_30d_as_of_1228": group_by_flow(btc_28),
        "x1_trades_count_1123_1223": len(x1_23),
        "x1_trades_count_1128_1228": len(x1_28),
        "x1_db_xray": x1_xray,
        "shield_xau_1123_1223": audit_shield_list(xau_at_23),
        "shield_xau_1128_1228": audit_shield_list(xau_at_28),
    }


def summarize_manifest_file(p: Path) -> dict[str, Any]:
    data = read_json(p)
    if not isinstance(data, dict):
        return {}
    trades = data.get("trades") or []
    by_flow: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for t in trades:
        fl = str(t.get("flow") or t.get("flow_id") or "").upper()
        if fl:
            by_flow[fl].append(t)

    flow_stats: dict[str, Any] = {}
    for fl in ALL_FLOWS:
        tlist = sorted(by_flow.get(fl, []), key=lambda x: str(x.get("entry_time") or x.get("opened_at") or ""))
        if not tlist:
            flow_stats[fl] = {"n": 0, "net_r": 0.0, "pf": 0.0, "wr_pct": 0.0, "mdd_r": 0.0, "sl_pct": 0.0, "tick_pct": 0.0}
            continue
        rs = [float(x.get("r_multiple") if x.get("r_multiple") is not None else (x.get("r") or 0.0)) for x in tlist]
        wins = [r for r in rs if r > 0.05]
        losses = [r for r in rs if r < -0.05]
        gp = sum(r for r in rs if r > 0)
        gl = abs(sum(r for r in rs if r < 0))
        pf = round(gp / gl, 2) if gl > 1e-9 else (99.0 if gp > 0 else 0.0)
        eq = 0.0
        pk = 0.0
        mdd = 0.0
        for r in rs:
            eq += r
            if eq > pk:
                pk = eq
            if pk - eq > mdd:
                mdd = pk - eq
        sl_n = sum(1 for x, r in zip(tlist, rs) if str(x.get("outcome") or "").upper() in ("SL", "LOSS", "DIRECT_SL") or r <= -0.85)
        tick_n = sum(1 for x in tlist if bool(x.get("tick_exact") or x.get("used_ticks") or str(x.get("sim_mode") or "").lower().startswith("tick")))
        flow_stats[fl] = {
            "n": len(tlist),
            "net_r": round(sum(rs), 2),
            "pf": pf,
            "wr_pct": round(100.0 * len(wins) / max(len(wins) + len(losses), 1), 1),
            "mdd_r": round(mdd, 2),
            "sl_n": sl_n,
            "sl_pct": round(100.0 * sl_n / len(tlist), 1),
            "exp_r": round(sum(rs) / len(tlist), 3),
            "tick_n": tick_n,
            "tick_pct": round(100.0 * tick_n / len(tlist), 1),
        }
    return {
        "path": str(p.relative_to(ROOT)),
        "run_id": data.get("run_id"),
        "config_hash": data.get("config_hash"),
        "start_utc": data.get("start_utc"),
        "end_utc": data.get("end_utc"),
        "total_trades": len(trades),
        "flows": flow_stats,
    }


def collect_manifests() -> dict[str, Any]:
    p_97_all = ROOT / "scratch" / "tournaments" / "plateau_97d_all34" / "baseline" / "run_20261227T085504Z_504335f4.json"
    p_45_all = ROOT / "scratch" / "tournaments" / "plateau_45d_all34" / "baseline" / "run_baseline_45d.json"
    p_45_g0 = ROOT / "scratch" / "group1_sl_rnd" / "g0_ssot_baseline_45d" / "run_20261228T094612Z_7152dfb3.json"
    p_90_g0 = ROOT / "scratch" / "group1_sl_rnd" / "g0_ssot_baseline_90d" / "run_20261228T100141Z_54f3c645.json"
    p_28_btc = ROOT / "scratch" / "tournaments" / "btc_sl_tp_28d" / "baseline"

    btc_28_files = sorted(p_28_btc.glob("run_*.json")) if p_28_btc.exists() else []

    scout_97 = read_json(ROOT / "scratch" / "tournaments" / "plateau_97d_all34" / "scout_briefs.json") or {}
    scout_pathologies = {}
    for item in scout_97.get("selected_flows", []):
        fid = item.get("flow_id")
        if fid:
            scout_pathologies[fid] = {
                "metrics_97d": item.get("metrics"),
                "sl_pathology_97d": item.get("sl_pathology"),
                "manifest_sl_drift_97d": item.get("manifest_sl_drift"),
                "priority_score": item.get("priority_score"),
                "priority_reasons": item.get("priority_reasons"),
            }

    master_45 = read_json(ROOT / "scratch" / "tournaments" / "plateau_45d_all34" / "master_plateau_summary.json") or {}
    plateau_45_summary = {}
    for fid, fobj in (master_45.get("flows") or {}).items():
        plateau_45_summary[fid] = {
            "baseline": fobj.get("baseline"),
            "baseline_sl_drift": fobj.get("baseline_sl_drift"),
            "axis_a_param": (fobj.get("axis_a") or {}).get("param_name"),
            "axis_a_cur": (fobj.get("axis_a") or {}).get("current_value"),
            "axis_a_tested": (fobj.get("axis_a") or {}).get("tested_values"),
            "axis_a_winner": (fobj.get("axis_a") or {}).get("winner"),
            "axis_b_param": (fobj.get("axis_b") or {}).get("param_name"),
            "axis_b_cur": (fobj.get("axis_b") or {}).get("current_value"),
            "axis_b_tested": (fobj.get("axis_b") or {}).get("tested_values"),
            "axis_b_winner": (fobj.get("axis_b") or {}).get("winner"),
        }

    master_97_sub = read_json(ROOT / "scratch" / "tournaments" / "plateau_97d_sub10" / "master_plateau_summary.json") or {}
    plateau_97_sub_summary = {}
    for fid, fobj in (master_97_sub.get("flows") or {}).items():
        plateau_97_sub_summary[fid] = {
            "baseline": fobj.get("baseline"),
            "axis_a_param": (fobj.get("axis_a") or {}).get("param_name"),
            "axis_a_winner": (fobj.get("axis_a") or {}).get("winner"),
            "axis_b_param": (fobj.get("axis_b") or {}).get("param_name"),
            "axis_b_winner": (fobj.get("axis_b") or {}).get("winner"),
        }

    bt_runs_dir = ROOT / "data" / "backtest_runs"
    bt_runs_meta = []
    if bt_runs_dir.exists():
        for fp in sorted(bt_runs_dir.glob("run_*.json"))[-5:]:
            d = read_json(fp) or {}
            bt_runs_meta.append({
                "file": fp.name,
                "run_id": d.get("run_id"),
                "start_utc": d.get("start_utc"),
                "end_utc": d.get("end_utc"),
                "symbols": d.get("symbols"),
                "flows": d.get("flows"),
                "trades": len(d.get("trades") or []),
            })

    return {
        "m_97d_all34_20261227": summarize_manifest_file(p_97_all) if p_97_all.exists() else None,
        "m_45d_all34_20261227": summarize_manifest_file(p_45_all) if p_45_all.exists() else None,
        "m_45d_xau_btc_post_dol_20261228": summarize_manifest_file(p_45_g0) if p_45_g0.exists() else None,
        "m_90d_xau_btc_post_dol_20261228": summarize_manifest_file(p_90_g0) if p_90_g0.exists() else None,
        "m_28d_btc_20261228": summarize_manifest_file(btc_28_files[-1]) if btc_28_files else None,
        "scout_97d_pathologies": scout_pathologies,
        "plateau_45d_axes": plateau_45_summary,
        "plateau_97d_sub10_axes": plateau_97_sub_summary,
        "recent_data_backtest_runs": bt_runs_meta,
    }


def main() -> None:
    from tools import agent_bus
    from tools.radartrading_ops import evaluate_graduation_gates, get_flows_roster_ssot

    roster_ssot = get_flows_roster_ssot(root_dir=ROOT)
    (OUT_DIR / "roster_ssot.json").write_text(json.dumps(roster_ssot, ensure_ascii=False, indent=2), encoding="utf-8")

    flow_cards = agent_bus.load_cards(ROOT, ALL_FLOWS, allow_stale=True)
    (OUT_DIR / "all_flow_cards.json").write_text(json.dumps(flow_cards, ensure_ascii=False, indent=2), encoding="utf-8")

    p_97_all = ROOT / "scratch" / "tournaments" / "plateau_97d_all34" / "baseline" / "run_20261227T085504Z_504335f4.json"
    p_45_all = ROOT / "scratch" / "tournaments" / "plateau_45d_all34" / "baseline" / "run_baseline_45d.json"
    p_90_g0 = ROOT / "scratch" / "group1_sl_rnd" / "g0_ssot_baseline_90d" / "run_20261228T100141Z_54f3c645.json"

    grad_97 = evaluate_graduation_gates(manifest_path=p_97_all, root_dir=ROOT) if p_97_all.exists() else None
    grad_45 = evaluate_graduation_gates(manifest_path=p_45_all, root_dir=ROOT) if p_45_all.exists() else None
    grad_90_g0 = evaluate_graduation_gates(manifest_path=p_90_g0, root_dir=ROOT) if p_90_g0.exists() else None

    if grad_97:
        (OUT_DIR / "graduation_gates_97d.json").write_text(json.dumps(grad_97, ensure_ascii=False, indent=2), encoding="utf-8")
    if grad_45:
        (OUT_DIR / "graduation_gates_45d.json").write_text(json.dumps(grad_45, ensure_ascii=False, indent=2), encoding="utf-8")

    payload = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "data_coverage": {
            "live_ohlcv": survey_ohlcv_dir(ROOT / "data" / "ohlcv"),
            "tuning_ohlcv": survey_ohlcv_dir(ROOT / "data" / "tuning" / "ohlcv"),
            "parquet_ticks": survey_ticks(ROOT / "data" / "parquet_ticks"),
        },
        "roster_ssot_summary": {
            "live_count": roster_ssot.get("live_count"),
            "paper_count": roster_ssot.get("paper_count"),
            "total_open_positions": roster_ssot.get("total_open_positions"),
            "creeping_sl_flows": roster_ssot.get("creeping_sl_flows"),
            "watch_sl_flows": roster_ssot.get("watch_sl_flows"),
            "effective_config": roster_ssot.get("effective_config"),
        },
        "graduation_gates": {
            "bt_97d_all34": grad_97,
            "bt_45d_all34": grad_45,
            "bt_90d_xau_btc_post_dol": grad_90_g0,
        },
        "research_journal": analyze_research_journal(),
        "alerts_forensics": analyze_three_alerts(),
        "manifests": collect_manifests(),
    }
    out_p = OUT_DIR / "raw_intel.json"
    out_p.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"WROTE {out_p} ({out_p.stat().st_size} bytes)")


if __name__ == "__main__":
    main()

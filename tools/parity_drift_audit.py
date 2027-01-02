from __future__ import annotations

import argparse
from dataclasses import asdict, is_dataclass
from datetime import datetime, timezone
from decimal import Decimal
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import threading
import time
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

WORKSPACE_ROOT = Path(__file__).resolve().parents[1]
if str(WORKSPACE_ROOT) not in sys.path:
    sys.path.insert(0, str(WORKSPACE_ROOT))

from app.configs import (
    BTC_SAME_SIDE_SL_COOLDOWN_HOURS,
    FLOW_DAILY_STOP_R,
    FLOW_PAPER_INITIAL_BALANCE,
    LIVE_SYMBOLS,
    TRADE_RISK_FRACTION,
    core_slot_flow_id,
    normalize_closed_trade_pnl,
    resolve_symbol_currencies,
)
from app.effective_config import resolve_effective_config_snapshot
from app.experimental_flows import TIMEFRAMES
from app.flow_storage_identity import find_storage_collisions, resolve_flow_storage_identity
from app.smc_risk import classify_close_outcome
from app.vector_core import DailyCumulativeRLedger, IntervalIndex
from tools.radartrading_ops.roster_ssot import (
    DEFAULT_WORKSPACE_ROOT,
    get_flow_catalog_descriptors,
    resolve_root_dir,
)
from tools.radartrading_ops.file_io import _replace_with_retry, sqlite_readonly_uri

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

DRIFT_CATEGORIES: tuple[str, ...] = (
    "MATCHED_CLEAN",
    "EXECUTION_COST_DRIFT",
    "LIFECYCLE_DRIFT",
    "BT_ONLY_DATA_OR_GATE",
    "LOGIC_PARITY_ALERT",
)

DAILY_STOP_SYMBOL_KEYWORDS: tuple[str, ...] = (
    "XAU",
    "GOLD",
    "BTC",
    "USTEC",
    "NAS100",
    "USOIL",
    "WTI",
)

R_DRIFT_TOLERANCE = 0.15
ENTRY_PRICE_DRIFT_R_TOLERANCE = 0.10
DB_COVERAGE_MIN_GAP_MS = 7 * 86_400_000
TICK_GAP_THRESHOLD_SEC = 120.0
MIN_MATCH_TOLERANCE_SEC = 600.0
CENT_CURRENCIES: frozenset[str] = frozenset({"USC", "CENT", "CENTS", "EUC"})


def _parse_utc_timestamp(val: datetime | pd.Timestamp | str | None) -> pd.Timestamp | None:
    if val is None:
        return None
    if isinstance(val, pd.Timestamp):
        if pd.isna(val):
            return None
        return val.tz_localize("UTC") if val.tzinfo is None else val.tz_convert("UTC")
    if isinstance(val, datetime):
        ts = pd.Timestamp(val)
        if pd.isna(ts):
            return None
        return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
    txt = str(val).strip()
    if not txt:
        return None
    try:
        ts = pd.Timestamp(txt)
    except (ValueError, TypeError):
        return None
    if pd.isna(ts):
        return None
    return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def _resolve_root_and_data_dir(
    root_dir: Path | str | None = None,
    data_dir: Path | str | None = None,
) -> tuple[Path, Path]:
    if root_dir is not None:
        base_root = Path(root_dir).resolve()
    elif os.getenv("RADARTRADING_ROOT") or os.getenv("RADAR_WORKSPACE_DIR"):
        base_root = resolve_root_dir(None)
    elif data_dir is not None and Path(data_dir).resolve().name.lower() == "data":
        base_root = Path(data_dir).resolve().parent
    else:
        base_root = DEFAULT_WORKSPACE_ROOT

    if data_dir is not None:
        p = Path(data_dir)
        eff_data_dir = p.resolve() if p.is_absolute() else (base_root / p).resolve()
    else:
        eff_data_dir = (base_root / "data").resolve()

    return base_root, eff_data_dir


def _connect_readonly(db_path: Path) -> sqlite3.Connection | None:
    if not db_path.exists() or not db_path.is_file():
        return None
    uri = sqlite_readonly_uri(db_path)
    try:
        conn = sqlite3.connect(uri, uri=True, timeout=3.0)
        conn.row_factory = sqlite3.Row
        return conn
    except sqlite3.Error:
        return None


def _table_names(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    return {str(r["name"]) for r in rows}


def _read_origins_map(conn: sqlite3.Connection, tables: set[str]) -> dict[str, str]:
    origins: dict[str, str] = {}
    for tbl in ("paper_position_owners", "paper_position_origins", "position_origins"):
        if tbl not in tables:
            continue
        cols = {str(r["name"]) for r in conn.execute(f"PRAGMA table_info({tbl})").fetchall()}
        if not {"position_id", "origin"}.issubset(cols):
            continue
        for row in conn.execute(f"SELECT position_id, origin FROM {tbl}").fetchall():
            pid = str(row["position_id"] or "").strip()
            orig = str(row["origin"] or "").strip()
            if pid and orig and pid not in origins:
                origins[pid] = orig
    return origins


def _read_reference_one_r_usd(
    conn: sqlite3.Connection,
    tables: set[str],
    *,
    is_shared_db: bool,
    fallback_balance: float,
) -> float:
    risk_frac = float(TRADE_RISK_FRACTION)
    if is_shared_db and "live_session_checkpoints" in tables:
        cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(live_session_checkpoints)").fetchall()}
        select_ccy = ", account_currency" if "account_currency" in cols else ""
        order_clause = "ORDER BY boundary_msc DESC"
        if "recorded_at_msc" in cols:
            order_clause += ", recorded_at_msc DESC"
        row = conn.execute(
            f"SELECT equity, balance{select_ccy} FROM live_session_checkpoints {order_clause} LIMIT 1"
        ).fetchone()
        if row is not None:
            row_keys = set(row.keys())
            ccy = str(row["account_currency"] or "USD").strip().upper() if "account_currency" in row_keys else "USD"
            scale = 100.0 if ccy in CENT_CURRENCIES else 1.0
            for col in ("equity", "balance"):
                if col in row_keys and row[col] is not None:
                    try:
                        val = float(row[col]) / scale
                        if math.isfinite(val) and val > 0:
                            return max(val * risk_frac, 1e-9)
                    except (TypeError, ValueError):
                        continue

    if "paper_account" in tables:
        pa_cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(paper_account)").fetchall()}
        sel_ccy = ", currency" if "currency" in pa_cols else ""
        row = conn.execute(f"SELECT balance{sel_ccy} FROM paper_account WHERE id = 1").fetchone()
        if row is not None and row["balance"] is not None:
            try:
                bal = float(row["balance"])
                pa_ccy = str(row["currency"] or "").strip().upper() if "currency" in pa_cols else ""
                if math.isfinite(bal) and bal > 0:
                    if (
                        pa_ccy in CENT_CURRENCIES
                        or (is_shared_db and bal >= 10_000.0)
                        or (not is_shared_db and bal >= 500.0)
                    ):
                        bal = bal / 100.0
                    return max(bal * risk_frac, 1e-9)
            except (TypeError, ValueError):
                pass

    eff_fallback = (
        (float(fallback_balance) / 100.0)
        if ((is_shared_db and fallback_balance >= 1000.0) or (not is_shared_db and fallback_balance >= 500.0))
        else float(fallback_balance)
    )
    return max(eff_fallback * risk_frac, 1e-9)


def _normalize_outcome_label(raw_outcome: str) -> str:
    up = str(raw_outcome or "").strip().upper()
    if up in ("TP", "TAKE_PROFIT"):
        return "TP"
    if up in ("TRAIL", "TRAILING_PROFIT", "TRAILING_STOP"):
        return "TRAIL"
    if up in ("BE", "BREAK_EVEN", "BREAKEVEN"):
        return "BE"
    if up in ("SL", "STOP_LOSS"):
        return "SL"
    if up == "OPEN":
        return "OPEN"
    if up == "MANUAL":
        return "MANUAL"
    return up or "UNKNOWN"


def _is_protective_sl(side: str, entry_px: float, sl_px: float) -> bool:
    if entry_px <= 0.0 or sl_px <= 0.0:
        return False
    if side == "buy":
        return sl_px < entry_px
    if side == "sell":
        return sl_px > entry_px
    return False


def _read_lifecycle_map(conn: sqlite3.Connection, tables: set[str]) -> dict[str, dict[str, Any]]:
    if "paper_position_lifecycle" not in tables:
        return {}
    cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(paper_position_lifecycle)").fetchall()}
    if "position_id" not in cols:
        return {}
    out: dict[str, dict[str, Any]] = {}
    for r in conn.execute("SELECT * FROM paper_position_lifecycle").fetchall():
        rk = set(r.keys())
        pid = str(r["position_id"] or "").strip()
        if not pid:
            continue
        init_risk: float | None = None
        if "initial_risk" in rk and r["initial_risk"] is not None:
            try:
                cand = float(r["initial_risk"])
                if math.isfinite(cand) and cand > 0.0:
                    init_risk = cand
            except (TypeError, ValueError):
                init_risk = None
        partial_done = False
        if "partial_tp_done" in rk and r["partial_tp_done"] is not None:
            try:
                partial_done = bool(int(r["partial_tp_done"]))
            except (TypeError, ValueError):
                partial_done = bool(r["partial_tp_done"])
        if not partial_done and "partial_volume" in rk and r["partial_volume"] is not None:
            try:
                partial_done = float(r["partial_volume"]) > 0.0
            except (TypeError, ValueError):
                pass
        tp_ext = 0
        if "tp_extensions" in rk and r["tp_extensions"] is not None:
            try:
                tp_ext = int(r["tp_extensions"])
            except (TypeError, ValueError):
                tp_ext = 0
        def_locked = False
        if "defensive_locked" in rk and r["defensive_locked"] is not None:
            try:
                def_locked = bool(int(r["defensive_locked"]))
            except (TypeError, ValueError):
                def_locked = bool(r["defensive_locked"])
        out[pid] = {
            "initial_risk": init_risk,
            "partial_tp_done": partial_done,
            "tp_extensions": tp_ext,
            "defensive_locked": def_locked,
        }
    return out


def _read_journal_initial_risk_map(eff_data_dir: Path) -> dict[str, float]:
    j_path = eff_data_dir / "tuning" / "live_journal.jsonl"
    if not j_path.exists() or not j_path.is_file():
        return {}
    out: dict[str, float] = {}
    try:
        with j_path.open("r", encoding="utf-8") as fh:
            for raw_line in fh:
                line = raw_line.strip()
                if not line or '"filled"' not in line:
                    continue
                try:
                    ev = json.loads(line)
                except Exception:
                    continue
                if not isinstance(ev, dict) or ev.get("event") != "filled":
                    continue
                pid = str(ev.get("position_id") or "").strip()
                if not pid:
                    continue
                try:
                    side = str(ev.get("side") or "").strip().lower()
                    ep = float(ev.get("entry_price") if ev.get("entry_price") is not None else ev.get("entry", 0.0))
                    sl = float(ev.get("stop_loss") if ev.get("stop_loss") is not None else ev.get("sl", 0.0))
                    if math.isfinite(ep) and math.isfinite(sl) and _is_protective_sl(side, ep, sl):
                        risk = abs(ep - sl)
                        if risk > 1e-12:
                            out[pid] = risk
                except (TypeError, ValueError):
                    continue
    except Exception:
        return out
    return out


def _estimate_closed_r_mult(
    *,
    row_keys: set[str],
    row: sqlite3.Row,
    side: str,
    entry_px: float,
    sl_px: float,
    tp_px: float,
    exit_px: float,
    realized_pnl: float | None,
    one_r_unit: float,
    primary_rr: float,
    lifecycle_initial_risk: float | None = None,
) -> float:
    if "r_mult" in row_keys and row["r_mult"] is not None:
        try:
            r_inline = float(row["r_mult"])
            if math.isfinite(r_inline):
                return round(r_inline, 4)
        except (TypeError, ValueError):
            pass

    init_risk: float | None = None
    if "initial_risk" in row_keys and row["initial_risk"] is not None:
        try:
            cand = float(row["initial_risk"])
            if math.isfinite(cand) and cand > 0.0:
                init_risk = cand
        except (TypeError, ValueError):
            pass
    if init_risk is None and lifecycle_initial_risk is not None:
        if math.isfinite(float(lifecycle_initial_risk)) and float(lifecycle_initial_risk) > 0.0:
            init_risk = float(lifecycle_initial_risk)
    if init_risk is None and "initial_stop_loss" in row_keys and row["initial_stop_loss"] is not None:
        try:
            isl = float(row["initial_stop_loss"])
            if math.isfinite(isl) and _is_protective_sl(side, entry_px, isl):
                init_risk = abs(entry_px - isl)
        except (TypeError, ValueError):
            pass

    if init_risk is None and _is_protective_sl(side, entry_px, sl_px):
        init_risk = abs(entry_px - sl_px)

    if init_risk is not None and init_risk > 1e-12 and entry_px > 0.0 and exit_px > 0.0:
        signed_move = (exit_px - entry_px) if side == "buy" else (entry_px - exit_px)
        return round(signed_move / init_risk, 4)

    if entry_px > 0.0 and exit_px > 0.0 and tp_px > 0.0 and primary_rr > 0.0:
        tp_on_profit_side = (side == "buy" and tp_px > entry_px) or (side == "sell" and tp_px < entry_px)
        if tp_on_profit_side:
            est_risk = abs(tp_px - entry_px) / float(primary_rr)
            if est_risk > 1e-12:
                signed_move = (exit_px - entry_px) if side == "buy" else (entry_px - exit_px)
                return round(signed_move / est_risk, 4)

    if realized_pnl is not None and one_r_unit > 1e-12:
        return round(float(realized_pnl) / one_r_unit, 4)

    return 0.0


def _parse_row_msc(row: sqlite3.Row, row_keys: set[str], msc_col: str, utc_col: str) -> int | None:
    if msc_col in row_keys and row[msc_col] is not None:
        try:
            return int(row[msc_col])
        except (TypeError, ValueError):
            pass
    if utc_col in row_keys and row[utc_col] is not None:
        ts = _parse_utc_timestamp(str(row[utc_col]))
        if ts is not None:
            return int(ts.timestamp() * 1000)
    return None


def _format_rel_label(path: Path, base_root: Path) -> str:
    resolved = path.resolve()
    try:
        return resolved.relative_to(base_root).as_posix()
    except ValueError:
        return resolved.as_posix()


def _cast_bool_flag(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    if isinstance(val, int):
        return bool(val)
    if isinstance(val, float):
        return math.isfinite(val) and val != 0.0
    if isinstance(val, str):
        s = val.strip().lower()
        if s in ("1", "true", "yes", "on", "live"):
            return True
        if s in ("0", "false", "no", "off", "paper", ""):
            return False
    return bool(val)


def _resolve_flow_mode_and_params(
    desc: dict[str, Any],
    sym_auto_states: dict[str, dict[str, Any]],
    exp_db_overrides: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    engine = desc["engine"]
    fid = desc["flow_id"]
    ov = exp_db_overrides.get(fid) or {}
    json_ov = desc.get("json_override") or {}
    if engine == "core_slot_1":
        prof = desc["profile"]
        row = sym_auto_states.get(desc["symbol"].upper())
        def_en = bool(prof.enable_luong_1)
        if "live_mode" in ov and ov["live_mode"] is not None:
            eff_live = _cast_bool_flag(ov["live_mode"])
        elif row and row.get("l1_live_mode") is not None:
            eff_live = _cast_bool_flag(row["l1_live_mode"]) and def_en
        elif "live_mode" in json_ov and json_ov["live_mode"] is not None:
            eff_live = _cast_bool_flag(json_ov["live_mode"])
        else:
            eff_live = bool(prof.l1_live_mode) and def_en

        if ov.get("trigger_tf"):
            trig_tf = str(ov["trigger_tf"])
        elif row and row.get("trigger_tf"):
            trig_tf = str(row["trigger_tf"])
        elif json_ov.get("trigger_tf"):
            trig_tf = str(json_ov["trigger_tf"])
        else:
            trig_tf = str(prof.trigger_tf)

        if ov.get("primary_rr") is not None:
            prim_rr = float(ov["primary_rr"])
        elif row and row.get("primary_rr") is not None:
            prim_rr = float(row["primary_rr"])
        elif json_ov.get("primary_rr") is not None:
            prim_rr = float(json_ov["primary_rr"])
        else:
            prim_rr = float(prof.default_primary_rr or 1.5)
        return {
            "requested_mode": "LIVE" if eff_live else "PAPER",
            "trigger_tf": trig_tf,
            "primary_rr": prim_rr,
            "fallback_balance": float(FLOW_PAPER_INITIAL_BALANCE),
        }

    if engine == "core_slot_2":
        prof = desc["profile"]
        row = sym_auto_states.get(desc["symbol"].upper())
        def_en = bool(prof.enable_luong_2)
        if "live_mode" in ov and ov["live_mode"] is not None:
            eff_live = _cast_bool_flag(ov["live_mode"])
        elif row and row.get("l2_live_mode") is not None:
            eff_live = _cast_bool_flag(row["l2_live_mode"]) and def_en
        elif "live_mode" in json_ov and json_ov["live_mode"] is not None:
            eff_live = _cast_bool_flag(json_ov["live_mode"])
        else:
            eff_live = bool(prof.l2_live_mode) and def_en

        if ov.get("trigger_tf"):
            trig_tf = str(ov["trigger_tf"])
        elif row and row.get("l2_trigger_tf"):
            trig_tf = str(row["l2_trigger_tf"])
        elif json_ov.get("trigger_tf"):
            trig_tf = str(json_ov["trigger_tf"])
        else:
            trig_tf = str(prof.l2_trigger_tf or prof.trigger_tf)

        if ov.get("primary_rr") is not None:
            prim_rr = float(ov["primary_rr"])
        elif row and row.get("l2_primary_rr") is not None:
            prim_rr = float(row["l2_primary_rr"])
        elif json_ov.get("primary_rr") is not None:
            prim_rr = float(json_ov["primary_rr"])
        else:
            prim_rr = float(prof.l2_default_primary_rr or 1.6)
        return {
            "requested_mode": "LIVE" if eff_live else "PAPER",
            "trigger_tf": trig_tf,
            "primary_rr": prim_rr,
            "fallback_balance": float(FLOW_PAPER_INITIAL_BALANCE),
        }

    eff_cfg = desc["effective_config"]
    live_val = _cast_bool_flag(ov["live_mode"]) if ("live_mode" in ov and ov["live_mode"] is not None) else bool(eff_cfg.live_mode)
    trig_val = str(ov["trigger_tf"]) if ov.get("trigger_tf") else str(eff_cfg.trigger_tf)
    rr_val = float(ov["primary_rr"]) if ov.get("primary_rr") is not None else float(eff_cfg.primary_rr)
    return {
        "requested_mode": "LIVE" if live_val else "PAPER",
        "trigger_tf": trig_val,
        "primary_rr": rr_val,
        "fallback_balance": float(eff_cfg.initial_balance),
    }


def _read_symbol_states_and_exp_overrides(main_db: Path) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    conn = _connect_readonly(main_db)
    if conn is None:
        return {}, {}
    try:
        tables = _table_names(conn)
        sym_states: dict[str, dict[str, Any]] = {}
        if "paper_symbol_auto_state" in tables:
            for r in conn.execute("SELECT * FROM paper_symbol_auto_state").fetchall():
                sym = str(r["symbol"] or "").strip().upper()
                if sym:
                    sym_states[sym] = {k: r[k] for k in r.keys()}

        exp_ov: dict[str, dict[str, Any]] = {}
        if "experimental_flow_configs" in tables:
            cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(experimental_flow_configs)").fetchall()}
            json_col = "config_json" if "config_json" in cols else ("payload_json" if "payload_json" in cols else None)
            if "flow_id" in cols and json_col is not None:
                for r in conn.execute(f"SELECT flow_id, {json_col} FROM experimental_flow_configs").fetchall():
                    fid = str(r["flow_id"] or "").strip().upper()
                    raw_j = r[json_col]
                    if fid and raw_j:
                        try:
                            parsed = json.loads(str(raw_j))
                            if isinstance(parsed, dict):
                                exp_ov[fid] = parsed
                        except Exception:
                            continue
        return sym_states, exp_ov
    finally:
        conn.close()


def _resolve_isolated_db_paths_in_data_dir(
    base_root: Path,
    eff_data_dir: Path,
    desc: dict[str, Any],
) -> list[Path]:
    candidates: list[Path] = []
    seen: set[Path] = set()
    for key in ("paper_db_relpath", "default_paper_db_relpath", "legacy_paper_db_relpath"):
        rel = desc.get(key)
        if not rel:
            continue
        p = Path(str(rel))
        in_data = (eff_data_dir / p.name).resolve()
        if in_data not in seen:
            seen.add(in_data)
            candidates.append(in_data)
        if eff_data_dir == (base_root / "data").resolve():
            full = p.resolve() if p.is_absolute() else (base_root / p).resolve()
            if full not in seen:
                seen.add(full)
                candidates.append(full)
    return candidates


def _preload_single_db_raw_snapshot(
    db_path: Path,
    *,
    is_shared_db: bool,
    fallback_balance: float,
) -> dict[str, Any] | None:
    conn = _connect_readonly(db_path)
    if conn is None:
        return None
    try:
        tables = _table_names(conn)
        origins_map = _read_origins_map(conn, tables)
        lifecycle_map = _read_lifecycle_map(conn, tables)
        close_notes_map: dict[str, str] = {}
        if "paper_trade_close_notes" in tables:
            cn_cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(paper_trade_close_notes)").fetchall()}
            if {"position_id", "close_note"}.issubset(cn_cols):
                for cn_row in conn.execute("SELECT position_id, close_note FROM paper_trade_close_notes").fetchall():
                    cn_pid = str(cn_row["position_id"] or "").strip()
                    cn_val = str(cn_row["close_note"] or "").strip()
                    if cn_pid and cn_val:
                        close_notes_map[cn_pid] = cn_val
        acct_ccy_hint: str | None = None
        if "paper_account" in tables:
            pa_cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(paper_account)").fetchall()}
            sel_pa = "SELECT balance" + (", currency" if "currency" in pa_cols else "") + " FROM paper_account WHERE id = 1"
            pa_row = conn.execute(sel_pa).fetchone()
            if pa_row is not None:
                pa_bal_val = 0.0
                if pa_row["balance"] is not None:
                    try:
                        pa_bal_val = float(pa_row["balance"])
                    except (TypeError, ValueError):
                        pa_bal_val = 0.0
                if "currency" in pa_cols and pa_row["currency"] and str(pa_row["currency"]).strip().upper() in CENT_CURRENCIES:
                    acct_ccy_hint = str(pa_row["currency"]).strip().upper()
                elif not is_shared_db and pa_bal_val >= 500.0:
                    acct_ccy_hint = "USC"
                elif "currency" in pa_cols and pa_row["currency"]:
                    acct_ccy_hint = str(pa_row["currency"]).strip().upper()
        one_r_unit = _read_reference_one_r_usd(
            conn,
            tables,
            is_shared_db=is_shared_db,
            fallback_balance=fallback_balance,
        )
        closed_by_tbl: dict[str, list[dict[str, Any]]] = {}
        for hist_tbl in ("closed_trades", "paper_trade_history"):
            if hist_tbl not in tables:
                continue
            cols = {str(r["name"]) for r in conn.execute(f"PRAGMA table_info({hist_tbl})").fetchall()}
            order_col = "closed_at_msc" if "closed_at_msc" in cols else ("opened_at_msc" if "opened_at_msc" in cols else None)
            sql = f"SELECT * FROM {hist_tbl}" + (f" ORDER BY {order_col} ASC" if order_col else "")
            closed_by_tbl[hist_tbl] = [dict(r) for r in conn.execute(sql).fetchall()]
        open_by_tbl: dict[str, list[dict[str, Any]]] = {}
        for pos_tbl in ("open_positions", "paper_positions"):
            if pos_tbl not in tables:
                continue
            open_by_tbl[pos_tbl] = [dict(r) for r in conn.execute(f"SELECT * FROM {pos_tbl}").fetchall()]
        return {
            "tables": tables,
            "origins_map": origins_map,
            "lifecycle_map": lifecycle_map,
            "close_notes_map": close_notes_map,
            "acct_ccy_hint": acct_ccy_hint,
            "one_r_unit": one_r_unit,
            "closed_by_tbl": closed_by_tbl,
            "open_by_tbl": open_by_tbl,
        }
    finally:
        conn.close()


def _read_flow_trades_from_single_db(
    db_path: Path,
    *,
    base_root: Path,
    is_shared_db: bool,
    from_secondary_store: bool,
    flow_id: str,
    flow_symbol: str,
    flow_requested_mode: str,
    matching_origins: set[str],
    primary_rr: float,
    fallback_balance: float,
    min_relevant_msc: int | None,
    journal_risk_map: dict[str, float] | None = None,
    preloaded_snapshot: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    snap = preloaded_snapshot
    if snap is None:
        snap = _preload_single_db_raw_snapshot(
            db_path,
            is_shared_db=is_shared_db,
            fallback_balance=fallback_balance,
        )
    if snap is None:
        return []
    tables = snap["tables"]
    origins_map = snap["origins_map"]
    lifecycle_map = snap["lifecycle_map"]
    close_notes_map: dict[str, str] = snap.get("close_notes_map") or {}
    acct_ccy_hint: str | None = snap.get("acct_ccy_hint")
    one_r_unit = snap["one_r_unit"]
    db_label = _format_rel_label(db_path, base_root)
    store_kind = "live_shared" if is_shared_db else "paper_isolated"
    default_iso_origin = f"auto_{flow_id.lower()}"
    out: list[dict[str, Any]] = []
    seen_closed_ids: set[str] = set()
    seen_open_ids: set[str] = set()

    for hist_tbl in ("closed_trades", "paper_trade_history"):
        if hist_tbl not in tables:
            continue
        for r in snap["closed_by_tbl"].get(hist_tbl, ()):
            rk = set(r.keys())
            pid = str(r["position_id"] if "position_id" in rk and r["position_id"] is not None else "").strip()
            if pid and pid in seen_closed_ids:
                continue
            sym = str(r["symbol"] if "symbol" in rk and r["symbol"] is not None else flow_symbol).strip()
            if sym and sym.upper() != flow_symbol.upper():
                continue

            inline_orig = str(r["origin"]).strip() if ("origin" in rk and r["origin"] is not None) else ""
            orig = inline_orig or origins_map.get(pid, "" if is_shared_db else default_iso_origin)
            orig_low = orig.lower()
            if is_shared_db:
                if orig_low not in matching_origins:
                    continue
            else:
                if orig_low == "manual":
                    continue

            opened_msc = _parse_row_msc(r, rk, "opened_at_msc", "entry_utc")
            closed_msc = _parse_row_msc(r, rk, "closed_at_msc", "exit_utc")
            if closed_msc is None and opened_msc is not None:
                closed_msc = opened_msc
            if opened_msc is None and closed_msc is not None:
                opened_msc = closed_msc
            if opened_msc is None or closed_msc is None:
                continue

            if min_relevant_msc is not None and closed_msc < min_relevant_msc and opened_msc < min_relevant_msc:
                continue

            if pid:
                seen_closed_ids.add(pid)

            side = str(r["side"] if "side" in rk and r["side"] is not None else "").strip().lower()
            entry_px = float(r["entry_price"]) if ("entry_price" in rk and r["entry_price"] is not None) else (
                float(r["entry"]) if ("entry" in rk and r["entry"] is not None) else 0.0
            )
            sl_px = float(r["stop_loss"]) if ("stop_loss" in rk and r["stop_loss"] is not None) else (
                float(r["sl"]) if ("sl" in rk and r["sl"] is not None) else 0.0
            )
            tp_px = float(r["take_profit"]) if ("take_profit" in rk and r["take_profit"] is not None) else (
                float(r["tp"]) if ("tp" in rk and r["tp"] is not None) else 0.0
            )
            exit_px = float(r["exit_price"]) if ("exit_price" in rk and r["exit_price"] is not None) else (
                float(r["exit_px"]) if ("exit_px" in rk and r["exit_px"] is not None) else entry_px
            )
            vol = float(r["volume"]) if ("volume" in rk and r["volume"] is not None) else 0.0
            reason = str(r["reason"] if "reason" in rk and r["reason"] is not None else "manual").strip().lower()
            pnl_val: float | None = None
            if "realized_pnl" in rk and r["realized_pnl"] is not None:
                try:
                    raw_pnl_val = float(r["realized_pnl"])
                    row_pnl_ccy = (
                        str(r["pnl_currency"]).strip()
                        if ("pnl_currency" in rk and r["pnl_currency"] is not None)
                        else None
                    )
                    pnl_usd_dec, _, _ = normalize_closed_trade_pnl(
                        raw_pnl_val,
                        pnl_currency=row_pnl_ccy,
                        symbol=sym or flow_symbol,
                        entry_price=entry_px,
                        exit_price=exit_px,
                        volume=vol,
                        is_isolated_paper=not is_shared_db,
                        account_currency_hint=acct_ccy_hint,
                    )
                    pnl_val = float(pnl_usd_dec)
                except (TypeError, ValueError):
                    pnl_val = None

            lc_info = lifecycle_map.get(pid) if pid else None
            lc_init_risk = lc_info.get("initial_risk") if lc_info else None
            if lc_init_risk is None and pid and journal_risk_map:
                lc_init_risk = journal_risk_map.get(pid)
            partial_done = bool(lc_info and lc_info.get("partial_tp_done"))
            row_close_note = (
                str(r["close_note"]).strip()
                if ("close_note" in rk and r["close_note"] is not None and str(r["close_note"]).strip())
                else close_notes_map.get(pid)
            )

            r_mult = _estimate_closed_r_mult(
                row_keys=rk,
                row=r,
                side=side,
                entry_px=entry_px,
                sl_px=sl_px,
                tp_px=tp_px,
                exit_px=exit_px,
                realized_pnl=pnl_val,
                one_r_unit=one_r_unit,
                primary_rr=primary_rr,
                lifecycle_initial_risk=lc_init_risk,
            )

            if "outcome" in rk and r["outcome"] is not None and str(r["outcome"]).strip():
                outcome = _normalize_outcome_label(str(r["outcome"]))
            else:
                sem = classify_close_outcome(
                    reason,
                    Decimal(str(pnl_val if pnl_val is not None else 0.0)),
                    side=side,
                    entry_price=entry_px,
                    stop_loss=sl_px,
                    exit_price=exit_px,
                    symbol=sym or flow_symbol,
                    close_note=row_close_note,
                    partial_tp_done=partial_done,
                )
                outcome = _normalize_outcome_label(sem)
                if (
                    reason == "stop_loss"
                    and outcome == "BE"
                    and lc_info is not None
                    and (
                        partial_done
                        or int(lc_info.get("tp_extensions") or 0) > 0
                        or bool(lc_info.get("defensive_locked"))
                    )
                    and r_mult > 0.0
                ):
                    outcome = "TRAIL"

            entry_dt = datetime.fromtimestamp(opened_msc / 1000.0, tz=timezone.utc)
            exit_dt = datetime.fromtimestamp(closed_msc / 1000.0, tz=timezone.utc)
            out.append(
                {
                    "position_id": pid or f"{flow_id}_closed_{opened_msc}",
                    "flow_id": flow_id,
                    "symbol": sym or flow_symbol,
                    "side": side,
                    "entry_utc": entry_dt.isoformat(),
                    "exit_utc": exit_dt.isoformat(),
                    "opened_at_msc": opened_msc,
                    "closed_at_msc": closed_msc,
                    "entry": entry_px,
                    "sl": sl_px,
                    "tp": tp_px,
                    "exit_px": exit_px,
                    "volume": vol,
                    "outcome": outcome,
                    "reason": reason,
                    "realized_pnl": round(float(pnl_val or 0.0), 4),
                    "r_mult": r_mult,
                    "origin": orig or default_iso_origin,
                    "db_file": db_label,
                    "store_kind": store_kind,
                    "flow_requested_mode": flow_requested_mode,
                    "from_secondary_store": from_secondary_store,
                }
            )

    for pos_tbl in ("open_positions", "paper_positions"):
        if pos_tbl not in tables:
            continue
        for r in snap["open_by_tbl"].get(pos_tbl, ()):
            rk = set(r.keys())
            pid = str(r["position_id"] if "position_id" in rk and r["position_id"] is not None else "").strip()
            if (pid and pid in seen_open_ids) or (pid and pid in seen_closed_ids):
                continue
            sym = str(r["symbol"] if "symbol" in rk and r["symbol"] is not None else flow_symbol).strip()
            if sym and sym.upper() != flow_symbol.upper():
                continue

            inline_orig = str(r["origin"]).strip() if ("origin" in rk and r["origin"] is not None) else ""
            orig = inline_orig or origins_map.get(pid, "" if is_shared_db else default_iso_origin)
            orig_low = orig.lower()
            if is_shared_db:
                if orig_low not in matching_origins:
                    continue
            else:
                if orig_low == "manual":
                    continue

            opened_msc = _parse_row_msc(r, rk, "opened_at_msc", "entry_utc")
            if opened_msc is None:
                continue
            if pid:
                seen_open_ids.add(pid)

            side = str(r["side"] if "side" in rk and r["side"] is not None else "").strip().lower()
            entry_px = float(r["entry_price"]) if ("entry_price" in rk and r["entry_price"] is not None) else (
                float(r["entry"]) if ("entry" in rk and r["entry"] is not None) else 0.0
            )
            sl_px = float(r["stop_loss"]) if ("stop_loss" in rk and r["stop_loss"] is not None) else (
                float(r["sl"]) if ("sl" in rk and r["sl"] is not None) else 0.0
            )
            tp_px = float(r["take_profit"]) if ("take_profit" in rk and r["take_profit"] is not None) else (
                float(r["tp"]) if ("tp" in rk and r["tp"] is not None) else 0.0
            )
            vol = float(r["volume"]) if ("volume" in rk and r["volume"] is not None) else 0.0
            r_val = 0.0
            if "r_mult" in rk and r["r_mult"] is not None:
                try:
                    r_val = round(float(r["r_mult"]), 4)
                except (TypeError, ValueError):
                    r_val = 0.0

            entry_dt = datetime.fromtimestamp(opened_msc / 1000.0, tz=timezone.utc)
            out.append(
                {
                    "position_id": pid or f"{flow_id}_open_{opened_msc}",
                    "flow_id": flow_id,
                    "symbol": sym or flow_symbol,
                    "side": side,
                    "entry_utc": entry_dt.isoformat(),
                    "exit_utc": None,
                    "opened_at_msc": opened_msc,
                    "closed_at_msc": None,
                    "entry": entry_px,
                    "sl": sl_px,
                    "tp": tp_px,
                    "exit_px": None,
                    "volume": vol,
                    "outcome": "OPEN",
                    "reason": "open",
                    "realized_pnl": 0.0,
                    "r_mult": r_val,
                    "origin": orig or default_iso_origin,
                    "db_file": db_label,
                    "store_kind": store_kind,
                    "flow_requested_mode": flow_requested_mode,
                    "from_secondary_store": from_secondary_store,
                }
            )
    return out


def _flow_match_tolerance_ms(trigger_tf: str) -> int:
    tf_delta = TIMEFRAMES.get(str(trigger_tf or "").strip(), pd.Timedelta(minutes=5))
    tol_sec = max(MIN_MATCH_TOLERANCE_SEC, 2.0 * float(tf_delta.total_seconds()))
    return int(round(tol_sec * 1000.0))


def load_closed_and_open_db_trades(
    *,
    root_dir: Path | str | None = None,
    data_dir: Path | str | None = None,
    start_utc: datetime | pd.Timestamp | str | None = None,
    end_utc: datetime | pd.Timestamp | str | None = None,
    flows: set[str] | None = None,
) -> dict[str, Any]:
    base_root, eff_data_dir = _resolve_root_and_data_dir(root_dir=root_dir, data_dir=data_dir)
    start_ts = _parse_utc_timestamp(start_utc)
    end_ts = _parse_utc_timestamp(end_utc)
    start_msc = int(start_ts.timestamp() * 1000) if start_ts is not None else None
    end_msc = int(end_ts.timestamp() * 1000) if end_ts is not None else None
    min_relevant_msc = (start_msc - 3 * 86_400_000) if start_msc is not None else None

    catalog = get_flow_catalog_descriptors(base_root)
    wanted_flows = {str(f).strip().upper() for f in flows if str(f).strip()} if flows else None

    main_db = (eff_data_dir / "paper_trading.sqlite3").resolve()
    sym_states, exp_db_ov = _read_symbol_states_and_exp_overrides(main_db)
    journal_risk_map = _read_journal_initial_risk_map(eff_data_dir)

    window_trades: list[dict[str, Any]] = []
    carry_over_trades: list[dict[str, Any]] = []
    all_flow_trades: list[dict[str, Any]] = []
    per_flow_meta: dict[str, dict[str, Any]] = {}
    db_snapshot_cache: dict[tuple[Path, bool, float], dict[str, Any] | None] = {}

    for fid, desc in catalog.items():
        if wanted_flows is not None and fid not in wanted_flows:
            continue
        meta = _resolve_flow_mode_and_params(desc, sym_states, exp_db_ov)
        req_mode = meta["requested_mode"]
        tol_ms = _flow_match_tolerance_ms(meta["trigger_tf"])
        iso_paths = [p for p in _resolve_isolated_db_paths_in_data_dir(base_root, eff_data_dir, desc) if p != main_db]

        store_plan: list[tuple[Path, bool, bool]] = []
        if req_mode == "LIVE":
            store_plan.append((main_db, True, False))
            for ip in iso_paths:
                store_plan.append((ip, False, True))
        else:
            for ip in iso_paths:
                store_plan.append((ip, False, False))
            store_plan.append((main_db, True, True))

        flow_records: list[dict[str, Any]] = []
        seen_flow_keys: set[str] = set()
        for db_p, is_shared, is_secondary in store_plan:
            cache_key = (db_p, is_shared, float(meta["fallback_balance"]))
            if cache_key not in db_snapshot_cache:
                db_snapshot_cache[cache_key] = _preload_single_db_raw_snapshot(
                    db_p,
                    is_shared_db=is_shared,
                    fallback_balance=meta["fallback_balance"],
                )
            items = _read_flow_trades_from_single_db(
                db_p,
                base_root=base_root,
                is_shared_db=is_shared,
                from_secondary_store=is_secondary,
                flow_id=fid,
                flow_symbol=desc["symbol"],
                flow_requested_mode=req_mode,
                matching_origins=desc["matching_origins"],
                primary_rr=meta["primary_rr"],
                fallback_balance=meta["fallback_balance"],
                min_relevant_msc=min_relevant_msc,
                journal_risk_map=journal_risk_map,
                preloaded_snapshot=db_snapshot_cache[cache_key],
            )
            for item in items:
                store_pid_key = f"{item['db_file']}|{item['position_id']}"
                dedup_key = f"{item['position_id']}|{item['opened_at_msc']}|{item['side']}"
                if store_pid_key in seen_flow_keys or dedup_key in seen_flow_keys:
                    continue
                seen_flow_keys.add(store_pid_key)
                seen_flow_keys.add(dedup_key)
                flow_records.append(item)

        flow_records.sort(key=lambda x: (int(x["opened_at_msc"]), str(x["position_id"])))
        win_cnt = 0
        carry_cnt = 0
        for rec in flow_records:
            all_flow_trades.append(rec)
            op_ms = int(rec["opened_at_msc"])
            cl_ms = rec["closed_at_msc"]
            if end_msc is not None and op_ms > end_msc + tol_ms:
                continue
            if start_msc is not None and op_ms < start_msc - tol_ms:
                if cl_ms is None or int(cl_ms) >= start_msc:
                    carry_over_trades.append(rec)
                    carry_cnt += 1
                continue
            window_trades.append(rec)
            win_cnt += 1

        per_flow_meta[fid] = {
            "flow_id": fid,
            "symbol": desc["symbol"],
            "requested_mode": req_mode,
            "trigger_tf": meta["trigger_tf"],
            "match_tolerance_sec": round(tol_ms / 1000.0, 1),
            "window_db_count": win_cnt,
            "carry_over_count": carry_cnt,
        }

    window_trades.sort(key=lambda x: (int(x["opened_at_msc"]), str(x["flow_id"]), str(x["position_id"])))
    carry_over_trades.sort(key=lambda x: (int(x["opened_at_msc"]), str(x["flow_id"]), str(x["position_id"])))
    all_flow_trades.sort(key=lambda x: (int(x["opened_at_msc"]), str(x["flow_id"]), str(x["position_id"])))

    return {
        "data_dir": str(eff_data_dir),
        "start_utc": start_ts.isoformat() if start_ts is not None else None,
        "end_utc": end_ts.isoformat() if end_ts is not None else None,
        "window_trades": window_trades,
        "carry_over_trades": carry_over_trades,
        "all_flow_trades": all_flow_trades,
        "flows_meta": per_flow_meta,
    }


def _optimal_pair_sequence(
    bt_items: list[dict[str, Any]],
    db_items: list[dict[str, Any]],
    tol_ms: int,
) -> tuple[list[tuple[dict[str, Any], dict[str, Any]]], list[dict[str, Any]], list[dict[str, Any]]]:
    m = len(bt_items)
    n = len(db_items)
    if m == 0 or n == 0:
        return [], list(bt_items), list(db_items)

    dp: list[list[tuple[int, int, float]]] = [[(0, 0, 0.0) for _ in range(n + 1)] for _ in range(m + 1)]
    move: list[list[int]] = [[0 for _ in range(n + 1)] for _ in range(m + 1)]

    for i in range(1, m + 1):
        bt_it = bt_items[i - 1]
        bt_ms = int(bt_it["entry_msc"])
        bt_px = float(bt_it["entry"])
        for j in range(1, n + 1):
            best = dp[i - 1][j]
            act = 1
            if dp[i][j - 1] > best:
                best = dp[i][j - 1]
                act = 2

            db_it = db_items[j - 1]
            dt_ms = abs(bt_ms - int(db_it["opened_at_msc"]))
            if dt_ms <= tol_ms:
                dpx = abs(bt_px - float(db_it["entry"]))
                prev = dp[i - 1][j - 1]
                cand = (prev[0] + 1, prev[1] - dt_ms, round(prev[2] - dpx, 8))
                if cand > best:
                    best = cand
                    act = 3

            dp[i][j] = best
            move[i][j] = act

    matched_rev: list[tuple[dict[str, Any], dict[str, Any]]] = []
    used_bt: set[int] = set()
    used_db: set[int] = set()
    i, j = m, n
    while i > 0 and j > 0:
        act = move[i][j]
        if act == 3:
            matched_rev.append((bt_items[i - 1], db_items[j - 1]))
            used_bt.add(i - 1)
            used_db.add(j - 1)
            i -= 1
            j -= 1
        elif act == 2:
            j -= 1
        else:
            i -= 1

    matched_rev.reverse()
    unmatched_bt = [bt_items[idx] for idx in range(m) if idx not in used_bt]
    unmatched_db = [db_items[idx] for idx in range(n) if idx not in used_db]
    return matched_rev, unmatched_bt, unmatched_db


def _load_tick_gap_intervals_by_symbol(
    symbols: set[str],
    eff_data_dir: Path,
    manifest_payload: dict[str, Any],
    start_msc: int | None,
    end_bound_msc: int | None = None,
) -> dict[str, list[tuple[int, int, float]]]:
    gaps_by_sym: dict[str, list[tuple[int, int, float]]] = {}
    dq_map = manifest_payload.get("data_quality_by_symbol")
    if isinstance(dq_map, dict):
        for raw_sym, dq in dq_map.items():
            if not isinstance(dq, dict):
                continue
            sym_up = str(raw_sym).strip().upper()
            for win_key in ("tick_gap_windows", "gap_windows", "tick_gaps", "gaps_gt_120s"):
                raw_wins = dq.get(win_key)
                if not isinstance(raw_wins, list):
                    continue
                for w in raw_wins:
                    if not isinstance(w, dict):
                        continue
                    st_ts = _parse_utc_timestamp(w.get("start_utc") or w.get("start"))
                    en_ts = _parse_utc_timestamp(w.get("end_utc") or w.get("end"))
                    if st_ts is None or en_ts is None or en_ts <= st_ts:
                        continue
                    st_ms = int(st_ts.timestamp() * 1000)
                    en_ms = int(en_ts.timestamp() * 1000)
                    gap_sec = float(w.get("gap_sec") or ((en_ms - st_ms) / 1000.0))
                    if gap_sec > TICK_GAP_THRESHOLD_SEC:
                        gaps_by_sym.setdefault(sym_up, []).append((st_ms, en_ms, round(gap_sec, 1)))

    ticks_root = eff_data_dir / "parquet_ticks"
    if not ticks_root.exists() or not ticks_root.is_dir():
        return gaps_by_sym

    min_date_str = None
    if start_msc is not None:
        dt_cut = datetime.fromtimestamp(max(0, start_msc - 2 * 86_400_000) / 1000.0, tz=timezone.utc)
        min_date_str = dt_cut.strftime("%Y%m%d")

    for sym in sorted({s.strip().upper() for s in symbols if s.strip()}):
        sym_dir = None
        for child in ticks_root.iterdir():
            if child.is_dir() and child.name.upper() == sym:
                sym_dir = child
                break
        if sym_dir is None:
            continue

        parts: list[np.ndarray] = []
        for fp in sorted(sym_dir.glob("*.parquet")):
            stem = fp.stem[:8]
            if min_date_str and stem.isdigit() and stem < min_date_str:
                continue
            try:
                df = pd.read_parquet(fp, columns=["time_msc"])
                if not df.empty and "time_msc" in df.columns:
                    parts.append(df["time_msc"].to_numpy(dtype=np.int64))
            except Exception:
                continue

        if not parts:
            continue
        all_t = np.sort(np.concatenate(parts))
        if len(all_t) >= 2:
            diffs_ms = np.diff(all_t)
            gap_idxs = np.nonzero(diffs_ms > int(TICK_GAP_THRESHOLD_SEC * 1000))[0]
            for idx in gap_idxs.tolist():
                t0 = int(all_t[idx])
                t1 = int(all_t[idx + 1])
                gap_s = round((t1 - t0) / 1000.0, 1)
                gaps_by_sym.setdefault(sym, []).append((t0, t1, gap_s))

        if len(all_t) >= 1:
            last_t = int(all_t[-1])
            tail_start = last_t + int(TICK_GAP_THRESHOLD_SEC * 1000)
            if end_bound_msc is not None:
                if end_bound_msc > tail_start:
                    gaps_by_sym.setdefault(sym, []).append((tail_start, end_bound_msc, -1.0))
            else:
                gaps_by_sym.setdefault(sym, []).append((tail_start, last_t + 6 * 3_600_000, -1.0))

    return gaps_by_sym


_INGESTION_LAG_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})(?:,\d+)?\s+\[WARNING\]\s+app\.ingestion:\s+Mốc tick\s+(\S+)\s+trễ\s+([0-9.]+)s"
)
_OPERATIONAL_JOURNAL_GATES: frozenset[str] = frozenset(
    {
        "risk_budget",
        "quote_freshness",
        "daily_loss",
        "news_blackout",
        "recovery",
        "spread_floor",
        "data_quality",
    }
)


def _augment_tick_gaps_from_app_log(
    base_root: Path,
    gaps_by_sym: dict[str, list[tuple[int, int, float]]],
    start_msc: int | None,
) -> None:
    log_file = base_root / "logs" / "app.log"
    if not log_file.exists() or not log_file.is_file():
        return
    try:
        with log_file.open("r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                if "app.ingestion:" not in line:
                    continue
                m = _INGESTION_LAG_RE.match(line)
                if not m:
                    continue
                dt_local = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=VN_TZ)
                logged_msc = int(dt_local.astimezone(timezone.utc).timestamp() * 1000)
                if start_msc is not None and logged_msc < start_msc - 3_600_000:
                    continue
                sym_up = m.group(2).strip().upper()
                lag_sec = float(m.group(3))
                if lag_sec > TICK_GAP_THRESHOLD_SEC:
                    st_ms = logged_msc - int(lag_sec * 1000) - 60_000
                    gaps_by_sym.setdefault(sym_up, []).append((st_ms, logged_msc, round(lag_sec, 1)))
    except OSError:
        return


_LEGACY_JOURNAL_FLOW_MAP: dict[str, str] = {
    "L8": "X6",
    "L9": "X7",
    "L10": "X8",
    "U1": "O1",
    "U2": "O2",
}
_TF_MIGRATION_LOOKBACK_MS = 48 * 3_600_000
_MAX_REALTIME_JOURNAL_BAR_LAG_SEC = 8 * 3_600.0


def _is_synthetic_journal_event(raw_line: str, ev: dict[str, Any]) -> bool:
    if "MagicMock" in raw_line or str(ev.get("trap_code") or "").strip().upper() == "TRAP_TEST":
        return True
    log_raw = ev.get("logged_at")
    bar_raw = ev.get("bar_time")
    if log_raw and bar_raw:
        ts_log = _parse_utc_timestamp(log_raw)
        ts_bar = _parse_utc_timestamp(bar_raw)
        if ts_log is not None and ts_bar is not None:
            lag_sec = (ts_log - ts_bar).total_seconds()
            if lag_sec < -5.0 or lag_sec > _MAX_REALTIME_JOURNAL_BAR_LAG_SEC:
                return True
    return False


def _load_live_journal_operational_blocks(
    eff_data_dir: Path,
    start_msc: int | None,
) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    j_path = eff_data_dir / "tuning" / "live_journal.jsonl"
    if not j_path.exists() or not j_path.is_file():
        return out
    try:
        with j_path.open("r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                if '"blocked"' not in line:
                    continue
                try:
                    ev = json.loads(line)
                except Exception:
                    continue
                if not isinstance(ev, dict) or str(ev.get("event") or "").lower() != "blocked":
                    continue
                if _is_synthetic_journal_event(line, ev):
                    continue
                gate = str(ev.get("gate") or "").strip().lower()
                if gate not in _OPERATIONAL_JOURNAL_GATES:
                    continue
                fid_raw = str(ev.get("flow") or "").strip().upper()
                fid = _LEGACY_JOURNAL_FLOW_MAP.get(fid_raw, fid_raw)
                ts_ev = _parse_utc_timestamp(ev.get("logged_at") or ev.get("bar_time"))
                if not fid or ts_ev is None:
                    continue
                ev_msc = int(ts_ev.timestamp() * 1000)
                if start_msc is not None and ev_msc < start_msc - 3_600_000:
                    continue
                out.setdefault(fid, []).append(
                    {
                        "time_msc": ev_msc,
                        "side": str(ev.get("side") or "").strip().lower(),
                        "gate": gate,
                        "reason": str(ev.get("reason") or gate).strip(),
                    }
                )
    except OSError:
        return out
    return out


def _infer_unique_trigger_tf_from_bar_cadence(bar_epoch_sec: int, lag_sec: float) -> str | None:
    hits: list[str] = []
    for tf_name, tf_delta in TIMEFRAMES.items():
        d_sec = int(round(float(tf_delta.total_seconds())))
        if d_sec <= 0:
            continue
        if d_sec < 86_400 and (bar_epoch_sec % d_sec) != 0:
            continue
        if (d_sec - 5.0) <= lag_sec <= (d_sec + 45.0):
            hits.append(tf_name)
    if len(hits) == 1:
        return hits[0]
    return None


def _load_provable_timeframe_evidence(
    eff_data_dir: Path,
    catalog: dict[str, dict[str, Any]],
    start_msc: int | None,
) -> dict[str, dict[str, list[dict[str, Any]]]]:
    param_changes_by_flow: dict[str, list[dict[str, Any]]] = {}
    journal_tf_by_flow: dict[str, list[dict[str, Any]]] = {}
    mode_migrations_by_flow: dict[str, list[dict[str, Any]]] = {}
    ledger_rows_by_flow: dict[str, list[dict[str, Any]]] = {}
    min_msc = (start_msc - _TF_MIGRATION_LOOKBACK_MS) if start_msc is not None else None

    p_path = eff_data_dir / "tuning" / "param_changes.jsonl"
    pending_param_strat_migs: list[tuple[str, int, str, str, Any, Any]] = []
    if p_path.exists() and p_path.is_file():
        param_role_map = {
            "trigger_tf": ("trigger_tf", 1),
            "setup_tf": ("setup_tf", 1),
            "macro_tf": ("macro_tf", 1),
            "l2_trigger_tf": ("trigger_tf", 2),
            "l2_setup_tf": ("setup_tf", 2),
            "l2_macro_tf": ("macro_tf", 2),
        }
        mode_param_slots = {
            "live_mode": 1,
            "l1_live_mode": 1,
            "l2_live_mode": 2,
        }
        non_strategy_param_keys = {
            "flow_id",
            "name",
            "db_path",
            "initial_balance",
            "enabled",
            "live_mode",
            "l1_live_mode",
            "l2_live_mode",
            "l2_enabled",
            "timeframe_preset",
            "l2_timeframe_preset",
        }
        l2_param_norm_map = {
            "l2_buffer_atr_mult": ("buffer_atr_mult", 2),
            "l2_swing_left": ("swing_left", 2),
            "l2_min_penetration_atr": ("min_penetration_atr", 2),
            "l2_primary_rr": ("primary_rr", 2),
            "l2_min_opposing_rr": ("min_opposing_rr", 2),
            "l2_max_opposing_rr": ("max_opposing_rr", 2),
            "l2_min_pool_score": ("min_pool_score", 2),
            "l2_allow_counter_setup": ("allow_counter_setup", 2),
            "max_penetration_atr": ("max_penetration_atr", 2),
            "min_wick_body_ratio": ("min_wick_body_ratio", 2),
            "eqh_tolerance_atr": ("eqh_tolerance_atr", 2),
        }
        try:
            with p_path.open("r", encoding="utf-8", errors="ignore") as f:
                for line in f:
                    if not line.strip():
                        continue
                    try:
                        ev = json.loads(line)
                    except Exception:
                        continue
                    if not isinstance(ev, dict):
                        continue
                    raw_param = str(ev.get("param") or "").strip()
                    if not raw_param:
                        continue
                    ts_log = _parse_utc_timestamp(ev.get("logged_at"))
                    if ts_log is None:
                        continue
                    t_ms_ev = int(ts_log.timestamp() * 1000)
                    if raw_param in mode_param_slots:
                        fid_raw_m = str(ev.get("flow") or ev.get("flow_id") or "").strip().upper()
                        if fid_raw_m:
                            fid_m = _LEGACY_JOURNAL_FLOW_MAP.get(fid_raw_m, fid_raw_m)
                        else:
                            sym_raw_m = str(ev.get("symbol") or "").strip()
                            if not sym_raw_m:
                                continue
                            cand_m = core_slot_flow_id(sym_raw_m, mode_param_slots[raw_param]).upper()
                            fid_m = cand_m if cand_m in catalog else ""
                        if fid_m and isinstance(ev.get("old"), bool) and isinstance(ev.get("new"), bool):
                            mode_migrations_by_flow.setdefault(fid_m, []).append(
                                {
                                    "time_msc": t_ms_ev,
                                    "logged_at": ts_log.isoformat(),
                                    "old_live": bool(ev["old"]),
                                    "new_live": bool(ev["new"]),
                                }
                            )
                        continue
                    if raw_param in param_role_map:
                        role, default_slot = param_role_map[raw_param]
                        fid_raw = str(ev.get("flow") or ev.get("flow_id") or "").strip().upper()
                        if fid_raw:
                            fid = _LEGACY_JOURNAL_FLOW_MAP.get(fid_raw, fid_raw)
                        else:
                            sym_raw = str(ev.get("symbol") or "").strip()
                            if not sym_raw:
                                continue
                            cand_fid = core_slot_flow_id(sym_raw, default_slot).upper()
                            fid = cand_fid if cand_fid in catalog else ""
                        if not fid:
                            continue
                        old_tf = str(ev.get("old") or "").strip()
                        new_tf = str(ev.get("new") or "").strip()
                        if not old_tf and not new_tf:
                            continue
                        param_changes_by_flow.setdefault(fid, []).append(
                            {
                                "time_msc": t_ms_ev,
                                "logged_at": ts_log.isoformat(),
                                "role": role,
                                "old_tf": old_tf,
                                "new_tf": new_tf,
                            }
                        )
                        continue
                    if raw_param in non_strategy_param_keys:
                        continue
                    old_v = ev.get("old")
                    new_v = ev.get("new")
                    if ("old" not in ev and "new" not in ev) or old_v == new_v:
                        continue
                    norm_param, def_slot_s = l2_param_norm_map.get(raw_param, (raw_param, 1))
                    fid_raw_s = str(ev.get("flow") or ev.get("flow_id") or "").strip().upper()
                    if fid_raw_s:
                        fid_s = _LEGACY_JOURNAL_FLOW_MAP.get(fid_raw_s, fid_raw_s)
                    else:
                        sym_raw_s = str(ev.get("symbol") or "").strip()
                        if not sym_raw_s:
                            continue
                        cand_s = core_slot_flow_id(sym_raw_s, def_slot_s).upper()
                        fid_s = cand_s if cand_s in catalog else ""
                    if not fid_s:
                        continue
                    pending_param_strat_migs.append(
                        (fid_s, t_ms_ev, ts_log.isoformat(), norm_param, old_v, new_v)
                    )
        except OSError:
            pass

    for lst in param_changes_by_flow.values():
        lst.sort(key=lambda x: int(x["time_msc"]))

    config_migrations_by_flow: dict[str, list[dict[str, Any]]] = {}
    l_path = eff_data_dir / "tuning" / "config_ledger.jsonl"
    if l_path.exists() and l_path.is_file():
        try:
            with l_path.open("r", encoding="utf-8", errors="ignore") as f:
                for line in f:
                    raw_l = line.strip()
                    if not raw_l:
                        continue
                    try:
                        lev = json.loads(raw_l)
                    except Exception:
                        continue
                    if not isinstance(lev, dict):
                        continue
                    fid_l = str(lev.get("flow") or "").strip().upper()
                    if not fid_l:
                        continue
                    fid_l = _LEGACY_JOURNAL_FLOW_MAP.get(fid_l, fid_l)
                    t_ms = lev.get("time_msc")
                    ts_l = _parse_utc_timestamp(lev.get("logged_at_utc") or lev.get("logged_at"))
                    if t_ms is None and ts_l is not None:
                        t_ms = int(ts_l.timestamp() * 1000)
                    if t_ms is None:
                        continue
                    t_ms_int = int(t_ms)
                    logged_iso = ts_l.isoformat() if ts_l is not None else str(lev.get("logged_at_utc") or "")
                    changes_map = lev.get("changes") if isinstance(lev.get("changes"), dict) else {}
                    ledger_rows_by_flow.setdefault(fid_l, []).append({**lev, "flow": fid_l, "time_msc": t_ms_int})
                    lm_ch = changes_map.get("live_mode")
                    if isinstance(lm_ch, dict) and isinstance(lm_ch.get("old"), bool) and isinstance(lm_ch.get("new"), bool):
                        mode_migrations_by_flow.setdefault(fid_l, []).append(
                            {
                                "time_msc": t_ms_int,
                                "logged_at": logged_iso,
                                "old_live": bool(lm_ch["old"]),
                                "new_live": bool(lm_ch["new"]),
                            }
                        )
                    for role in ("trigger_tf", "setup_tf", "macro_tf"):
                        ch = changes_map.get(role)
                        if isinstance(ch, dict):
                            old_tf = str(ch.get("old") or "").strip()
                            new_tf = str(ch.get("new") or "").strip()
                            if old_tf or new_tf:
                                param_changes_by_flow.setdefault(fid_l, []).append(
                                    {
                                        "time_msc": t_ms_int,
                                        "logged_at": logged_iso,
                                        "role": role,
                                        "old_tf": old_tf,
                                        "new_tf": new_tf,
                                    }
                                )
                    if bool(lev.get("strategy_changed")) and str(lev.get("old_hash") or "") != str(lev.get("new_hash") or ""):
                        strat_keys = [
                            k
                            for k in (lev.get("changed_keys") or list(changes_map.keys()))
                            if str(k) not in ("flow_id", "name", "db_path", "initial_balance", "enabled", "live_mode")
                        ]
                        if strat_keys:
                            config_migrations_by_flow.setdefault(fid_l, []).append(
                                {
                                    "time_msc": t_ms_int,
                                    "logged_at": logged_iso,
                                    "actor": str(lev.get("actor") or "ledger"),
                                    "old_hash": str(lev.get("old_hash") or ""),
                                    "new_hash": str(lev.get("new_hash") or ""),
                                    "changed_keys": strat_keys,
                                    "changes": {k: changes_map.get(k) for k in strat_keys if k in changes_map},
                                }
                            )
        except OSError:
            pass

    for fid_s, t_ms_s, iso_s, param_s, old_s, new_s in pending_param_strat_migs:
        dup_in_ledger = False
        for lr in ledger_rows_by_flow.get(fid_s, ()):
            lr_changes = lr.get("changes") if isinstance(lr.get("changes"), dict) else {}
            if param_s in lr_changes and abs(int(lr["time_msc"]) - t_ms_s) <= 10_000:
                dup_in_ledger = True
                break
        if dup_in_ledger:
            continue
        diff_obj = {param_s: {"old": old_s, "new": new_s}}
        config_migrations_by_flow.setdefault(fid_s, []).append(
            {
                "time_msc": t_ms_s,
                "logged_at": iso_s,
                "actor": "param_changes",
                "old_hash": "",
                "new_hash": "",
                "changed_keys": [param_s],
                "changes": diff_obj,
            }
        )
        ledger_rows_by_flow.setdefault(fid_s, []).append(
            {
                "flow": fid_s,
                "time_msc": t_ms_s,
                "logged_at_utc": iso_s,
                "actor": "param_changes",
                "strategy_changed": True,
                "changed_keys": [param_s],
                "changes": diff_obj,
            }
        )

    for lst in param_changes_by_flow.values():
        lst.sort(key=lambda x: int(x["time_msc"]))
    for lst in config_migrations_by_flow.values():
        lst.sort(key=lambda x: int(x["time_msc"]))
    for lst in mode_migrations_by_flow.values():
        lst.sort(key=lambda x: int(x["time_msc"]))
    for lst in ledger_rows_by_flow.values():
        lst.sort(key=lambda x: int(x["time_msc"]))

    j_path = eff_data_dir / "tuning" / "live_journal.jsonl"
    if j_path.exists() and j_path.is_file():
        try:
            with j_path.open("r", encoding="utf-8", errors="ignore") as f:
                for line in f:
                    try:
                        ev = json.loads(line)
                    except Exception:
                        continue
                    if not isinstance(ev, dict):
                        continue
                    ev_kind = str(ev.get("event") or "").strip().lower()
                    if ev_kind not in ("signal", "blocked"):
                        continue
                    if _is_synthetic_journal_event(line, ev):
                        continue
                    fid_raw = str(ev.get("flow") or "").strip().upper()
                    fid = _LEGACY_JOURNAL_FLOW_MAP.get(fid_raw, fid_raw)
                    if not fid:
                        continue
                    ts_log = _parse_utc_timestamp(ev.get("logged_at"))
                    if ts_log is None:
                        continue
                    log_msc = int(ts_log.timestamp() * 1000)
                    if min_msc is not None and log_msc < min_msc:
                        continue

                    explicit_tfs: dict[str, str] = {}
                    params_obj = ev.get("params")
                    if isinstance(params_obj, dict):
                        for role in ("trigger_tf", "setup_tf", "macro_tf"):
                            v = str(params_obj.get(role) or "").strip()
                            if v in TIMEFRAMES:
                                explicit_tfs[role] = v
                    for role in ("trigger_tf", "setup_tf", "macro_tf"):
                        if role not in explicit_tfs:
                            v_top = str(ev.get(role) or "").strip()
                            if v_top in TIMEFRAMES:
                                explicit_tfs[role] = v_top

                    bar_epoch_sec: int | None = None
                    lag_sec: float | None = None
                    ts_bar = _parse_utc_timestamp(ev.get("bar_time"))
                    if ts_bar is not None:
                        bar_epoch_sec = int(ts_bar.timestamp())
                        lag_sec = (ts_log - ts_bar).total_seconds()

                    if not explicit_tfs and bar_epoch_sec is None:
                        continue

                    journal_tf_by_flow.setdefault(fid, []).append(
                        {
                            "time_msc": log_msc,
                            "logged_at": ts_log.isoformat(),
                            "explicit_tfs": explicit_tfs,
                            "bar_epoch_sec": bar_epoch_sec,
                            "lag_sec": lag_sec,
                        }
                    )
        except OSError:
            pass

    for lst in journal_tf_by_flow.values():
        lst.sort(key=lambda x: int(x["time_msc"]))

    return {
        "param_changes": param_changes_by_flow,
        "journal_events": journal_tf_by_flow,
        "config_migrations": config_migrations_by_flow,
        "mode_migrations": mode_migrations_by_flow,
        "ledger_rows": ledger_rows_by_flow,
    }


def _extract_manifest_flow_config_dict(
    flow_id: str,
    manifest_payload: dict[str, Any] | None,
) -> dict[str, Any] | None:
    if not isinstance(manifest_payload, dict):
        return None
    fid = flow_id.strip().upper()
    eff_cfg = manifest_payload.get("effective_config")
    if isinstance(eff_cfg, dict) and isinstance(eff_cfg.get("flows"), dict):
        for k, v in eff_cfg["flows"].items():
            if str(k).strip().upper() == fid and isinstance(v, dict):
                return dict(v)
    snap = manifest_payload.get("config_snapshot")
    if isinstance(snap, dict):
        exp_map = snap.get("experimental_flows")
        if isinstance(exp_map, dict):
            for k, v in exp_map.items():
                if str(k).strip().upper() == fid and isinstance(v, dict):
                    return dict(v)
        sym_map = snap.get("symbols")
        if isinstance(sym_map, dict):
            for sym_slots in sym_map.values():
                if isinstance(sym_slots, dict):
                    for k, v in sym_slots.items():
                        if str(k).strip().upper() == fid and isinstance(v, dict):
                            return dict(v)
    return None


def _extract_manifest_flow_strategy_hash(
    flow_id: str,
    manifest_payload: dict[str, Any] | None,
) -> str | None:
    flow_cfg = _extract_manifest_flow_config_dict(flow_id, manifest_payload)
    if not isinstance(flow_cfg, dict):
        return None
    try:
        from app.config_ledger import strategy_hash_for_dict

        return strategy_hash_for_dict(flow_cfg)
    except Exception:
        return None


def _check_provable_config_ledger_migration_at_msc(
    flow_id: str,
    signal_msc: int,
    tf_evidence: dict[str, dict[str, list[dict[str, Any]]]] | None,
    *,
    manifest_gen_msc: int | None = None,
    manifest_payload: dict[str, Any] | None = None,
    require_manifest_hash: bool = False,
) -> str | None:
    if not tf_evidence:
        return None
    fid = flow_id.strip().upper()
    manifest_flow_cfg = _extract_manifest_flow_config_dict(fid, manifest_payload)
    manifest_flow_hash = _extract_manifest_flow_strategy_hash(fid, manifest_payload)
    if require_manifest_hash and not manifest_flow_hash:
        return None
    migrations = (tf_evidence.get("config_migrations") or {}).get(fid) or []
    after_migs = [
        m
        for m in migrations
        if int(m["time_msc"]) > signal_msc
        and (manifest_gen_msc is None or int(m["time_msc"]) <= manifest_gen_msc + 5_000)
    ]
    if not after_migs:
        return None
    first_m = after_migs[0]
    last_m = after_migs[-1]
    pit_hash = str(first_m.get("old_hash") or "").strip()
    end_hash = str(last_m.get("new_hash") or "").strip()
    if pit_hash and end_hash and pit_hash == end_hash:
        return None
    if pit_hash and manifest_flow_hash and pit_hash == manifest_flow_hash:
        return None
    raw_ledger_rows = [
        r
        for r in ((tf_evidence.get("ledger_rows") or {}).get(fid) or [])
        if manifest_gen_msc is None or int(r["time_msc"]) <= manifest_gen_msc + 5_000
    ]
    if manifest_flow_cfg is not None and manifest_flow_hash and raw_ledger_rows:
        try:
            from app.config_ledger import reconstruct_pit_config_at_msc, strategy_hash_for_dict

            pit_cfg = reconstruct_pit_config_at_msc(
                manifest_flow_cfg,
                raw_ledger_rows,
                at_msc=signal_msc,
                flow_id=fid,
            )
            recon_hash = strategy_hash_for_dict(pit_cfg)
            if recon_hash == manifest_flow_hash:
                return None
        except Exception:
            pass
    keys_txt = ",".join(str(k) for k in (first_m.get("changed_keys") or [])[:4])
    src_actor = str(first_m.get("actor") or "config_ledger")
    if src_actor == "param_changes" and not first_m.get("old_hash"):
        return (
            f"config_migrated_after_signal "
            f"(param_changes {keys_txt} at {first_m['logged_at']})"
        )
    return (
        f"config_migrated_after_signal "
        f"(config_ledger {keys_txt} {first_m.get('old_hash')}->{last_m.get('new_hash')} at {first_m['logged_at']})"
    )


def _resolve_pit_enforces_news_blackout_at_msc(
    flow_id: str,
    entry_msc: int,
    base_enforces_news: bool,
    tf_evidence: dict[str, dict[str, list[dict[str, Any]]]] | None,
    *,
    manifest_gen_msc: int | None = None,
) -> bool:
    if base_enforces_news or not tf_evidence:
        return base_enforces_news
    fid = flow_id.strip().upper()
    mode_migs = [
        m
        for m in ((tf_evidence.get("mode_migrations") or {}).get(fid) or [])
        if int(m["time_msc"]) > entry_msc
        and (manifest_gen_msc is None or int(m["time_msc"]) <= manifest_gen_msc + 5_000)
    ]
    if mode_migs:
        return bool(mode_migs[0].get("old_live"))
    return base_enforces_news


def _check_provable_db_only_migration_at_msc(
    flow_id: str,
    opened_at_msc: int,
    manifest_tfs: dict[str, str],
    tf_evidence: dict[str, dict[str, list[dict[str, Any]]]] | None,
    *,
    match_tol_ms: int = 600_000,
    matched_flow_bt_trades: list[dict[str, Any]] | None = None,
    manifest_gen_msc: int | None = None,
    manifest_payload: dict[str, Any] | None = None,
) -> str | None:
    if not tf_evidence:
        return None
    fid = flow_id.strip().upper()
    tf_reason = _check_provable_timeframe_migration_at_msc(
        fid,
        opened_at_msc,
        manifest_tfs,
        tf_evidence,
        matched_flow_bt_trades=matched_flow_bt_trades,
        manifest_gen_msc=manifest_gen_msc,
    )
    if tf_reason:
        return tf_reason

    cfg_reason = _check_provable_config_ledger_migration_at_msc(
        fid,
        opened_at_msc,
        tf_evidence,
        manifest_gen_msc=manifest_gen_msc,
        manifest_payload=manifest_payload,
    )
    if cfg_reason:
        return cfg_reason

    j_events = (tf_evidence.get("journal_events") or {}).get(fid) or []
    if j_events:
        man_trig = str(manifest_tfs.get("trigger_tf") or "").strip()
        man_trig_sec = int(round(float(TIMEFRAMES[man_trig].total_seconds()))) if man_trig in TIMEFRAMES else 0
        for jev in j_events:
            if abs(int(jev["time_msc"]) - opened_at_msc) > max(match_tol_ms, 900_000):
                continue
            exp_tfs: dict[str, str] = jev["explicit_tfs"]
            if exp_tfs:
                mismatches = [
                    f"{r}={v} vs manifest={manifest_tfs.get(r)}"
                    for r, v in exp_tfs.items()
                    if manifest_tfs.get(r) and v != manifest_tfs.get(r)
                ]
                if mismatches:
                    return f"timeframe_migrated_after_signal (live_journal proved {', '.join(mismatches)} at {jev['logged_at']})"
            b_sec = jev.get("bar_epoch_sec")
            lag_s = jev.get("lag_sec")
            if b_sec is not None and lag_s is not None and man_trig_sec > 0:
                man_grid_ok = man_trig_sec >= 86_400 or (int(b_sec) % man_trig_sec) == 0
                man_lag_ok = (man_trig_sec - 5.0) <= float(lag_s) <= (man_trig_sec + 45.0)
                if not (man_grid_ok and man_lag_ok):
                    inferred_tf = _infer_unique_trigger_tf_from_bar_cadence(int(b_sec), float(lag_s))
                    if inferred_tf is not None and inferred_tf != man_trig:
                        return f"timeframe_migrated_after_signal (live_journal proved trigger_tf={inferred_tf} vs manifest={man_trig} at {jev['logged_at']})"
    return None


def _check_provable_timeframe_migration_at_msc(
    flow_id: str,
    entry_msc: int,
    manifest_tfs: dict[str, str],
    tf_evidence: dict[str, dict[str, list[dict[str, Any]]]] | None,
    matched_flow_bt_trades: list[dict[str, Any]] | None = None,
    *,
    manifest_gen_msc: int | None = None,
) -> str | None:
    if not tf_evidence:
        return None
    fid = flow_id.strip().upper()
    p_changes = [
        c
        for c in ((tf_evidence.get("param_changes") or {}).get(fid) or [])
        if manifest_gen_msc is None or int(c["time_msc"]) <= manifest_gen_msc + 5_000
    ]
    migrated_to_manifest_at_msc: int | None = None

    for role in ("trigger_tf", "setup_tf", "macro_tf"):
        man_tf = str(manifest_tfs.get(role) or "").strip()
        if not man_tf:
            continue
        role_changes = [c for c in p_changes if c["role"] == role]
        if not role_changes:
            continue
        after_changes = [c for c in role_changes if int(c["time_msc"]) > entry_msc]
        if after_changes:
            first_after = after_changes[0]
            old_tf = str(first_after.get("old_tf") or "").strip()
            new_tf = str(first_after.get("new_tf") or "").strip()
            if old_tf and old_tf != man_tf:
                return (
                    f"timeframe_migrated_after_signal "
                    f"(param_changes {role}:{old_tf}->{new_tf or '?'} at {first_after['logged_at']})"
                )
        before_changes = [c for c in role_changes if int(c["time_msc"]) <= entry_msc]
        if before_changes:
            last_before = before_changes[-1]
            if str(last_before.get("new_tf") or "").strip() == man_tf:
                t_m = int(last_before["time_msc"])
                migrated_to_manifest_at_msc = (
                    t_m if migrated_to_manifest_at_msc is None else max(migrated_to_manifest_at_msc, t_m)
                )

    j_events = (tf_evidence.get("journal_events") or {}).get(fid) or []
    if not j_events:
        return None

    man_trig = str(manifest_tfs.get("trigger_tf") or "").strip()
    man_trig_sec = (
        int(round(float(TIMEFRAMES[man_trig].total_seconds())))
        if man_trig in TIMEFRAMES
        else 0
    )

    classified: list[tuple[int, str, str, str]] = []
    for jev in j_events:
        t_ms = int(jev["time_msc"])
        if migrated_to_manifest_at_msc is not None and t_ms < migrated_to_manifest_at_msc:
            continue
        exp_tfs: dict[str, str] = jev["explicit_tfs"]
        if exp_tfs:
            mismatches = [
                f"{r}={v} vs manifest={manifest_tfs.get(r)}"
                for r, v in exp_tfs.items()
                if manifest_tfs.get(r) and v != manifest_tfs.get(r)
            ]
            if mismatches:
                classified.append((t_ms, "CONFLICT", ", ".join(mismatches), str(jev["logged_at"])))
            else:
                classified.append((t_ms, "MATCH", "", str(jev["logged_at"])))
            continue

        b_sec = jev.get("bar_epoch_sec")
        lag_s = jev.get("lag_sec")
        if b_sec is None or lag_s is None or man_trig_sec <= 0:
            continue
        man_grid_ok = man_trig_sec >= 86_400 or (int(b_sec) % man_trig_sec) == 0
        man_lag_ok = (man_trig_sec - 5.0) <= float(lag_s) <= (man_trig_sec + 45.0)
        if man_grid_ok and man_lag_ok:
            classified.append((t_ms, "MATCH", "", str(jev["logged_at"])))
            continue
        inferred_tf = _infer_unique_trigger_tf_from_bar_cadence(int(b_sec), float(lag_s))
        if inferred_tf is not None and inferred_tf != man_trig:
            classified.append(
                (
                    t_ms,
                    "CONFLICT",
                    f"trigger_tf={inferred_tf} vs manifest={man_trig}",
                    str(jev["logged_at"]),
                )
            )

    if not classified:
        return None

    matched_entry_times = [int(m["entry_msc"]) for m in (matched_flow_bt_trades or ())]

    after_ev = [c for c in classified if c[0] >= entry_msc]
    if after_ev and after_ev[0][1] == "CONFLICT":
        _, _, desc_txt, logged_iso = after_ev[0]
        return f"timeframe_migrated_after_signal (live_journal proved {desc_txt} at {logged_iso})"

    before_ev = [c for c in classified if c[0] <= entry_msc]
    if before_ev and before_ev[-1][1] == "CONFLICT":
        conf_ms, _, desc_txt, logged_iso = before_ev[-1]
        if (entry_msc - conf_ms) <= _TF_MIGRATION_LOOKBACK_MS:
            has_matched_since_conflict = any(conf_ms < m_ms <= entry_msc for m_ms in matched_entry_times)
            if not has_matched_since_conflict:
                return f"timeframe_migrated_after_signal (live_journal proved {desc_txt} at {logged_iso})"

    return None


def _coerce_upper_tag_set(raw_val: Any) -> set[str]:
    if raw_val is None:
        return set()
    if isinstance(raw_val, str):
        items = [p for p in raw_val.split(",")]
    elif isinstance(raw_val, (list, tuple, set, frozenset)):
        items = list(raw_val)
    else:
        return set()
    return {str(x).strip().upper() for x in items if str(x).strip()}


def _load_news_windows_for_audit(
    eff_data_dir: Path,
    manifest_payload: dict[str, Any],
) -> list[dict[str, Any]]:
    windows: list[dict[str, Any]] = []
    sources: list[Any] = []
    map_file = eff_data_dir / "daily_liquidity_map.json"
    if map_file.exists() and map_file.is_file():
        try:
            data = json.loads(map_file.read_text(encoding="utf-8"))
            if isinstance(data, dict) and isinstance(data.get("news_blackout_windows"), list):
                sources.extend(data["news_blackout_windows"])
        except Exception:
            pass

    news_parquet = eff_data_dir / "map_plan_history" / "news_windows.parquet"
    if news_parquet.exists() and news_parquet.is_file():
        try:
            ndf = pd.read_parquet(news_parquet)
            if ndf is not None and not ndf.empty:
                for row in ndf.to_dict(orient="records"):
                    if row.get("enabled") is not None and not bool(row.get("enabled")):
                        continue
                    w_type = str(row.get("window_type") or "news").strip().lower()
                    if w_type in ("thin", "thin_liquidity"):
                        continue
                    sources.append(row)
        except Exception:
            pass

    archive_dir = eff_data_dir / "liquidity_maps_archive"
    if archive_dir.exists() and archive_dir.is_dir():
        for fp in sorted(archive_dir.glob("*.json"))[-30:]:
            try:
                adata = json.loads(fp.read_text(encoding="utf-8"))
                if isinstance(adata, dict) and isinstance(adata.get("news_blackout_windows"), list):
                    sources.extend(adata["news_blackout_windows"])
            except Exception:
                continue

    if isinstance(manifest_payload.get("news_blackout_windows"), list):
        sources.extend(manifest_payload["news_blackout_windows"])

    for raw in sources:
        if not isinstance(raw, dict) or raw.get("enabled", True) is False:
            continue
        st_ts = _parse_utc_timestamp(raw.get("start_utc") or raw.get("start"))
        en_ts = _parse_utc_timestamp(raw.get("end_utc") or raw.get("end"))
        if st_ts is None or en_ts is None or en_ts < st_ts:
            continue
        raw_ccys_field = raw.get("currencies")
        raw_ccy_field = raw.get("currency")
        raw_syms_field = raw.get("symbols")
        is_unscoped_global = (
            raw_ccys_field is None and raw_ccy_field is None and raw_syms_field is None
        )
        ccys = _coerce_upper_tag_set(raw_ccys_field)
        single_ccy = str(raw_ccy_field or "").strip().upper()
        if single_ccy:
            ccys.add(single_ccy)
        syms = _coerce_upper_tag_set(raw_syms_field)
        if is_unscoped_global:
            ccys.add("ALL")
        elif not ccys and not syms:
            continue
        title = str(raw.get("title") or raw.get("label") or "High-Impact Macro Event").strip()
        windows.append(
            {
                "start_msc": int(st_ts.timestamp() * 1000),
                "end_msc": int(en_ts.timestamp() * 1000),
                "currencies": ccys,
                "symbols": syms,
                "title": title,
            }
        )
    return windows


def _check_news_blackout_at_msc(
    symbol: str,
    entry_msc: int,
    news_windows: list[dict[str, Any]],
    news_index: IntervalIndex | None = None,
) -> str | None:
    if not news_windows:
        return None
    sym_up = symbol.strip().upper()
    sym_ccys = {c.upper() for c in resolve_symbol_currencies(symbol)}
    candidates = news_index.all_covering(entry_msc) if news_index is not None else news_windows
    for win in candidates:
        if news_index is None and not (int(win["start_msc"]) <= entry_msc <= int(win["end_msc"])):
            continue
        ccys: set[str] = win["currencies"]
        syms: set[str] = win["symbols"]
        if "ALL" in ccys or "ALL" in syms or sym_up in syms or bool(sym_ccys & ccys):
            return f"news_blackout ({win['title']})"
    return None


def _check_tick_gap_at_msc(
    symbol: str,
    entry_msc: int,
    tick_gaps_by_sym: dict[str, list[tuple[int, int, float]]],
    tick_gap_indices: dict[str, IntervalIndex] | None = None,
) -> str | None:
    sym_up = symbol.strip().upper()
    if tick_gap_indices is not None and sym_up in tick_gap_indices:
        hit = tick_gap_indices[sym_up].first_covering(entry_msc)
        if hit is None:
            return None
        st_ms, _, gap_sec = hit
        if gap_sec < 0.0:
            tail_sec = round((entry_msc - (st_ms - int(TICK_GAP_THRESHOLD_SEC * 1000))) / 1000.0, 1)
            return f"tick_gap_gt_120s (tail_outage={tail_sec}s)"
        return f"tick_gap_gt_120s ({gap_sec}s)"
    intervals = tick_gaps_by_sym.get(sym_up) or []
    for st_ms, en_ms, gap_sec in intervals:
        if gap_sec < 0.0:
            if st_ms <= entry_msc <= en_ms:
                tail_sec = round((entry_msc - (st_ms - int(TICK_GAP_THRESHOLD_SEC * 1000))) / 1000.0, 1)
                return f"tick_gap_gt_120s (tail_outage={tail_sec}s)"
        else:
            if (st_ms - 5_000) <= entry_msc <= (en_ms + 15_000):
                return f"tick_gap_gt_120s ({gap_sec}s)"
    return None


def _is_daily_stop_symbol(symbol: str) -> bool:
    up = symbol.strip().upper()
    return any(k in up for k in DAILY_STOP_SYMBOL_KEYWORDS)


def _extract_manifest_carry_busy_map(manifest_payload: dict[str, Any]) -> dict[str, int]:
    out: dict[str, int] = {}
    notes = manifest_payload.get("db_comparison_notes")
    if not isinstance(notes, list):
        return out
    for item in notes:
        if not isinstance(item, dict):
            continue
        fid = str(item.get("flow_id") or "").strip().upper()
        ts = _parse_utc_timestamp(item.get("carry_busy_until_utc"))
        if fid and ts is not None:
            ms = int(ts.timestamp() * 1000)
            out[fid] = max(out.get(fid, 0), ms)
    return out


def _detect_bt_only_gate_reasons(
    bt_trade: dict[str, Any],
    *,
    flow_db_history: list[dict[str, Any]],
    flow_prior_bt_trades: list[dict[str, Any]],
    carry_busy_map: dict[str, int],
    news_windows: list[dict[str, Any]],
    tick_gaps_by_sym: dict[str, list[tuple[int, int, float]]],
    journal_blocks_by_flow: dict[str, list[dict[str, Any]]] | None = None,
    match_tol_ms: int = 600_000,
    news_index: IntervalIndex | None = None,
    tick_gap_indices: dict[str, IntervalIndex] | None = None,
    db_cum_r_ledger: DailyCumulativeRLedger | None = None,
    manifest_flow_tfs: dict[str, str] | None = None,
    tf_evidence: dict[str, dict[str, list[dict[str, Any]]]] | None = None,
    matched_flow_bt_trades: list[dict[str, Any]] | None = None,
    enforces_news_blackout: bool = True,
    manifest_gen_msc: int | None = None,
    manifest_payload: dict[str, Any] | None = None,
    start_msc: int | None = None,
    catalog: dict[str, dict[str, Any]] | None = None,
) -> list[str]:
    reasons: list[str] = []
    fid = str(bt_trade["flow_id"]).upper()
    sym = str(bt_trade["symbol"])
    side = str(bt_trade["side"]).lower()
    entry_msc = int(bt_trade["entry_msc"])
    entry_dt = datetime.fromtimestamp(entry_msc / 1000.0, tz=timezone.utc)
    entry_day = entry_dt.date()

    if manifest_flow_tfs and tf_evidence:
        tf_mig_reason = _check_provable_timeframe_migration_at_msc(
            fid,
            entry_msc,
            manifest_flow_tfs,
            tf_evidence,
            matched_flow_bt_trades=matched_flow_bt_trades,
            manifest_gen_msc=manifest_gen_msc,
        )
        if tf_mig_reason:
            reasons.append(tf_mig_reason)
    if tf_evidence:
        cfg_mig_reason = _check_provable_config_ledger_migration_at_msc(
            fid,
            entry_msc,
            tf_evidence,
            manifest_gen_msc=manifest_gen_msc,
            manifest_payload=manifest_payload,
            require_manifest_hash=True,
        )
        if cfg_mig_reason:
            reasons.append(cfg_mig_reason)

    gap_reason = _check_tick_gap_at_msc(sym, entry_msc, tick_gaps_by_sym, tick_gap_indices=tick_gap_indices)
    if gap_reason:
        reasons.append(gap_reason)

    if journal_blocks_by_flow:
        for blk in journal_blocks_by_flow.get(fid, ()):
            blk_side = blk["side"]
            if blk_side and blk_side != side:
                continue
            if abs(int(blk["time_msc"]) - entry_msc) <= match_tol_ms:
                reasons.append(f"live_journal_blocked:{blk['gate']} ({blk['reason']})")
                break

    eff_enforces_news = _resolve_pit_enforces_news_blackout_at_msc(
        fid,
        entry_msc,
        enforces_news_blackout,
        tf_evidence,
        manifest_gen_msc=manifest_gen_msc,
    )
    if eff_enforces_news:
        news_reason = _check_news_blackout_at_msc(sym, entry_msc, news_windows, news_index=news_index)
        if news_reason:
            reasons.append(news_reason)

    manifest_carry_ms = carry_busy_map.get(fid)
    if manifest_carry_ms is not None and entry_msc < manifest_carry_ms:
        reasons.append("carry_over_position_busy (manifest_carry_until)")

    for db_rec in flow_db_history:
        op_ms = int(db_rec["opened_at_msc"])
        cl_ms = db_rec["closed_at_msc"]
        if op_ms <= entry_msc and (cl_ms is None or int(cl_ms) > entry_msc):
            tag = "carry_over_position_busy" if db_rec.get("_is_pre_window") else "flow_position_busy"
            reasons.append(f"{tag} (position_id={db_rec['position_id']})")
            break

    if _is_daily_stop_symbol(sym):
        daily_limit_r = float(FLOW_DAILY_STOP_R)
        if db_cum_r_ledger is not None:
            day_db_r = db_cum_r_ledger.realized_r_at(entry_msc)
        else:
            day_db_r = 0.0
            for db_rec in flow_db_history:
                cl_ms = db_rec["closed_at_msc"]
                if cl_ms is None or int(cl_ms) > entry_msc:
                    continue
                cl_day = datetime.fromtimestamp(int(cl_ms) / 1000.0, tz=timezone.utc).date()
                if cl_day == entry_day:
                    day_db_r += float(db_rec.get("r_mult", 0.0))

        if day_db_r <= daily_limit_r:
            reasons.append(f"flow_daily_stop_{daily_limit_r:.1f}R (db_day_r={day_db_r:+.2f}R)")
        else:
            day_bt_r = 0.0
            for prev_bt in flow_prior_bt_trades:
                ex_ms = prev_bt.get("exit_msc")
                if ex_ms is None or int(ex_ms) > entry_msc:
                    continue
                ex_day = datetime.fromtimestamp(int(ex_ms) / 1000.0, tz=timezone.utc).date()
                if ex_day == entry_day:
                    day_bt_r += float(prev_bt.get("r_mult", 0.0))
            if day_bt_r <= daily_limit_r:
                reasons.append(f"flow_daily_stop_{daily_limit_r:.1f}R (bt_day_r={day_bt_r:+.2f}R)")

    flow_cfg_dict = _extract_manifest_flow_config_dict(fid, manifest_payload)
    if flow_cfg_dict is None and catalog is not None and fid in catalog:
        desc_cd = catalog[fid]
        eff_obj = desc_cd.get("effective_config") or desc_cd.get("effective_exp_config")
        if isinstance(eff_obj, dict):
            flow_cfg_dict = dict(eff_obj)
        elif eff_obj is not None and is_dataclass(eff_obj):
            flow_cfg_dict = asdict(eff_obj)

    same_side_cd_h = max(
        float(BTC_SAME_SIDE_SL_COOLDOWN_HOURS) if "BTC" in sym.upper() else 0.0,
        float((flow_cfg_dict or {}).get("same_side_sl_cooldown_hours") or 0.0),
    )
    if same_side_cd_h > 0.0:
        cd_ms = int(round(same_side_cd_h * 3_600_000))
        matched_sl_cd = False
        for db_rec in flow_db_history:
            cl_ms = db_rec["closed_at_msc"]
            if cl_ms is None:
                continue
            if str(db_rec.get("side") or "").lower() != side:
                continue
            if _normalize_outcome_label(str(db_rec.get("outcome") or "")) != "SL":
                continue
            if int(cl_ms) <= entry_msc < int(cl_ms) + cd_ms:
                lbl_pfx = "btc_same_side_sl_cooldown" if float(BTC_SAME_SIDE_SL_COOLDOWN_HOURS) >= same_side_cd_h and "BTC" in sym.upper() else "same_side_sl_cooldown"
                reasons.append(f"{lbl_pfx}_{same_side_cd_h:g}h (position_id={db_rec['position_id']})")
                matched_sl_cd = True
                break
        if not matched_sl_cd and start_msc is not None and start_msc <= entry_msc <= start_msc + cd_ms:
            reasons.append(f"window_start_same_side_sl_cooldown_boundary_{same_side_cd_h:g}h")

    failed_pool_cd_h = float((flow_cfg_dict or {}).get("failed_pool_cooldown_hours") or 0.0)
    if failed_pool_cd_h > 0.0:
        fp_ms = int(round(failed_pool_cd_h * 3_600_000))
        matched_fp_cd = False
        for db_rec in flow_db_history:
            cl_ms = db_rec["closed_at_msc"]
            if cl_ms is None:
                continue
            if str(db_rec.get("side") or "").lower() != side:
                continue
            if _normalize_outcome_label(str(db_rec.get("outcome") or "")) != "SL":
                continue
            if int(cl_ms) <= entry_msc < int(cl_ms) + fp_ms:
                reasons.append(f"failed_pool_cooldown_{failed_pool_cd_h:g}h (position_id={db_rec['position_id']})")
                matched_fp_cd = True
                break
        if not matched_fp_cd and start_msc is not None and start_msc <= entry_msc <= start_msc + fp_ms:
            reasons.append(f"window_start_failed_pool_cooldown_boundary_{failed_pool_cd_h:g}h")

    for prev_bt in flow_prior_bt_trades:
        op_ms = int(prev_bt["entry_msc"])
        ex_ms = prev_bt.get("exit_msc")
        if op_ms < entry_msc and (ex_ms is None or int(ex_ms) > entry_msc):
            reasons.append("bt_intra_flow_busy")
            break

    return reasons


def _resolve_manifest_flow_timeframes(
    flow_id: str,
    manifest_payload: dict[str, Any],
    catalog: dict[str, dict[str, Any]],
    flows_meta: dict[str, dict[str, Any]],
) -> dict[str, str]:
    out: dict[str, str] = {}
    snap = manifest_payload.get("config_snapshot")
    if isinstance(snap, dict):
        exp_map = snap.get("experimental_flows")
        if isinstance(exp_map, dict) and isinstance(exp_map.get(flow_id), dict):
            f_cfg = exp_map[flow_id]
            for role in ("trigger_tf", "setup_tf", "macro_tf"):
                if f_cfg.get(role):
                    out[role] = str(f_cfg[role])
        if len(out) < 3:
            sym_map = snap.get("symbols")
            if isinstance(sym_map, dict):
                for sym_slots in sym_map.values():
                    if isinstance(sym_slots, dict) and isinstance(sym_slots.get(flow_id), dict):
                        s_cfg = sym_slots[flow_id]
                        for role in ("trigger_tf", "setup_tf", "macro_tf"):
                            if role not in out and s_cfg.get(role):
                                out[role] = str(s_cfg[role])

    if "trigger_tf" not in out and flow_id in flows_meta and flows_meta[flow_id].get("trigger_tf"):
        out["trigger_tf"] = str(flows_meta[flow_id]["trigger_tf"])

    desc = catalog.get(flow_id)
    if desc and len(out) < 3:
        if desc["engine"] == "experimental":
            eff_c = desc["effective_config"]
            out.setdefault("trigger_tf", str(eff_c.trigger_tf))
            out.setdefault("setup_tf", str(eff_c.setup_tf))
            out.setdefault("macro_tf", str(eff_c.macro_tf))
        else:
            eff_exp = desc.get("effective_exp_config")
            prof = desc["profile"]
            if eff_exp is not None:
                out.setdefault("trigger_tf", str(eff_exp.trigger_tf))
                out.setdefault("setup_tf", str(eff_exp.setup_tf))
                out.setdefault("macro_tf", str(eff_exp.macro_tf))
            elif desc["slot"] == 2:
                out.setdefault("trigger_tf", str(prof.l2_trigger_tf or prof.trigger_tf))
                out.setdefault("setup_tf", str(prof.l2_setup_tf or prof.setup_tf))
                out.setdefault("macro_tf", str(prof.l2_macro_tf or prof.macro_tf))
            else:
                out.setdefault("trigger_tf", str(prof.trigger_tf))
                out.setdefault("setup_tf", str(prof.setup_tf))
                out.setdefault("macro_tf", str(prof.macro_tf))

    out.setdefault("trigger_tf", "5min")
    return out


def _resolve_manifest_flow_enforces_news_blackout(
    flow_id: str,
    manifest_payload: dict[str, Any],
    catalog: dict[str, dict[str, Any]],
    flows_meta: dict[str, dict[str, Any]],
) -> bool:
    desc = catalog.get(flow_id)
    is_non_delegated_core_s1 = bool(
        desc is not None and desc.get("engine") == "core_slot_1" and desc.get("base_exp_config") is None
    )

    snap = manifest_payload.get("config_snapshot")
    if isinstance(snap, dict):
        exp_map = snap.get("experimental_flows")
        if isinstance(exp_map, dict) and isinstance(exp_map.get(flow_id), dict):
            f_cfg = exp_map[flow_id]
            if "live_mode" in f_cfg and f_cfg["live_mode"] is not None:
                return _cast_bool_flag(f_cfg["live_mode"]) or is_non_delegated_core_s1
        sym_map = snap.get("symbols")
        if isinstance(sym_map, dict):
            for sym_slots in sym_map.values():
                if isinstance(sym_slots, dict) and isinstance(sym_slots.get(flow_id), dict):
                    s_cfg = sym_slots[flow_id]
                    if "live_mode" in s_cfg and s_cfg["live_mode"] is not None:
                        return _cast_bool_flag(s_cfg["live_mode"]) or is_non_delegated_core_s1

    meta_entry = flows_meta.get(flow_id) if isinstance(flows_meta, dict) else None
    if isinstance(meta_entry, dict) and meta_entry.get("requested_mode"):
        req_mode = str(meta_entry["requested_mode"]).strip().upper()
        if req_mode == "LIVE":
            return True
        if req_mode == "PAPER":
            return is_non_delegated_core_s1

    if desc is None:
        return False
    db_ov = desc.get("db_override")
    resolved = _resolve_flow_mode_and_params(
        desc,
        {},
        {flow_id: db_ov} if isinstance(db_ov, dict) else {},
    )
    if resolved["requested_mode"] == "LIVE":
        return True
    return is_non_delegated_core_s1


def _resolve_manifest_flow_trigger_tf(
    flow_id: str,
    manifest_payload: dict[str, Any],
    catalog: dict[str, dict[str, Any]],
    flows_meta: dict[str, dict[str, Any]],
) -> str:
    return _resolve_manifest_flow_timeframes(flow_id, manifest_payload, catalog, flows_meta)["trigger_tf"]


def _safe_finite_float_opt(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        out = float(val)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def _normalize_bt_trade(raw: dict[str, Any]) -> dict[str, Any] | None:
    fid = str(raw.get("flow_id") or "").strip().upper()
    sym = str(raw.get("symbol") or "").strip()
    side = str(raw.get("side") or "").strip().lower()
    en_ts = _parse_utc_timestamp(raw.get("entry_utc"))
    if not fid or not sym or side not in ("buy", "sell") or en_ts is None:
        return None
    outcome = _normalize_outcome_label(str(raw.get("outcome") or ""))
    ex_ts = _parse_utc_timestamp(raw.get("exit_utc")) if outcome != "OPEN" else None
    entry_raw = raw.get("entry") if raw.get("entry") is not None else raw.get("entry_price", 0.0)
    entry_px = _safe_finite_float_opt(entry_raw)
    if entry_px is None:
        return None
    sl_raw = raw.get("sl") if raw.get("sl") is not None else raw.get("stop_loss", 0.0)
    sl_px = _safe_finite_float_opt(sl_raw)
    if sl_px is None:
        sl_px = 0.0
    tp_raw = raw.get("tp") if raw.get("tp") is not None else raw.get("take_profit", entry_px)
    tp_px = _safe_finite_float_opt(tp_raw)
    if tp_px is None:
        tp_px = entry_px
    exit_px = _safe_finite_float_opt(raw.get("exit_px"))
    risk_cand = _safe_finite_float_opt(raw.get("risk"))
    risk_val = risk_cand if (risk_cand is not None and risk_cand > 0.0) else abs(entry_px - sl_px)
    r_cand = _safe_finite_float_opt(raw.get("r_mult"))
    if r_cand is None and raw.get("r_mult") is not None:
        return None
    r_mult = round(r_cand if r_cand is not None else 0.0, 4)
    return {
        "flow_id": fid,
        "symbol": sym,
        "side": side,
        "entry_utc": en_ts.isoformat(),
        "exit_utc": ex_ts.isoformat() if ex_ts is not None else None,
        "entry_msc": int(en_ts.timestamp() * 1000),
        "exit_msc": int(ex_ts.timestamp() * 1000) if ex_ts is not None else None,
        "entry": entry_px,
        "sl": sl_px,
        "tp": tp_px,
        "exit_px": exit_px,
        "risk": risk_val,
        "outcome": outcome,
        "r_mult": r_mult,
        "tick_exact": bool(raw.get("tick_exact", False)),
        "note": str(raw.get("note") or ""),
        "lifecycle_note": str(raw.get("lifecycle_note") or ""),
    }


def _normalize_loose_db_item(raw: dict[str, Any]) -> dict[str, Any] | None:
    fid = str(raw.get("flow_id") or "").strip().upper()
    sym = str(raw.get("symbol") or "").strip()
    side = str(raw.get("side") or "").strip().lower()
    op_ms = raw.get("opened_at_msc")
    en_ts = _parse_utc_timestamp(raw.get("entry_utc"))
    if op_ms is None and en_ts is not None:
        op_ms = int(en_ts.timestamp() * 1000)
    elif op_ms is not None and en_ts is None:
        en_ts = pd.Timestamp(int(op_ms), unit="ms", tz="UTC")
    if not fid or side not in ("buy", "sell") or op_ms is None or en_ts is None:
        return None

    outcome = _normalize_outcome_label(str(raw.get("outcome") or "OPEN"))
    cl_ms = raw.get("closed_at_msc")
    ex_ts = _parse_utc_timestamp(raw.get("exit_utc"))
    if outcome == "OPEN":
        cl_ms = None
        ex_ts = None
    else:
        if cl_ms is None and ex_ts is not None:
            cl_ms = int(ex_ts.timestamp() * 1000)
        elif cl_ms is not None and ex_ts is None:
            ex_ts = pd.Timestamp(int(cl_ms), unit="ms", tz="UTC")

    entry_raw = raw.get("entry") if raw.get("entry") is not None else raw.get("entry_price", 0.0)
    entry_px = _safe_finite_float_opt(entry_raw)
    if entry_px is None:
        return None
    sl_raw = raw.get("sl") if raw.get("sl") is not None else raw.get("stop_loss", 0.0)
    sl_px = _safe_finite_float_opt(sl_raw)
    if sl_px is None:
        sl_px = 0.0
    tp_raw = raw.get("tp") if raw.get("tp") is not None else raw.get("take_profit", 0.0)
    tp_px = _safe_finite_float_opt(tp_raw)
    if tp_px is None:
        tp_px = 0.0
    exit_px_raw = raw.get("exit_px") if raw.get("exit_px") is not None else raw.get("exit_price")
    exit_px = _safe_finite_float_opt(exit_px_raw)
    r_cand = _safe_finite_float_opt(raw.get("r_mult"))
    if r_cand is None and raw.get("r_mult") is not None:
        return None
    r_mult = round(r_cand if r_cand is not None else 0.0, 4)
    vol_val = _safe_finite_float_opt(raw.get("volume"))
    pnl_val = _safe_finite_float_opt(raw.get("realized_pnl"))

    return {
        "position_id": str(raw.get("position_id") or f"{fid}_{int(op_ms)}"),
        "flow_id": fid,
        "symbol": sym,
        "side": side,
        "entry_utc": en_ts.isoformat(),
        "exit_utc": ex_ts.isoformat() if ex_ts is not None else None,
        "opened_at_msc": int(op_ms),
        "closed_at_msc": int(cl_ms) if cl_ms is not None else None,
        "entry": entry_px,
        "sl": sl_px,
        "tp": tp_px,
        "exit_px": exit_px,
        "volume": vol_val if vol_val is not None else 0.0,
        "outcome": outcome,
        "reason": str(raw.get("reason") or outcome.lower()),
        "realized_pnl": pnl_val if pnl_val is not None else 0.0,
        "r_mult": r_mult,
        "origin": str(raw.get("origin") or f"auto_{fid.lower()}"),
        "db_file": str(raw.get("db_file") or ""),
        "store_kind": str(raw.get("store_kind") or "unknown"),
        "flow_requested_mode": str(raw.get("flow_requested_mode") or "PAPER"),
        "from_secondary_store": bool(raw.get("from_secondary_store", False)),
    }


def classify_parity_drift(
    manifest_payload: dict[str, Any],
    db_bundle: dict[str, Any] | list[dict[str, Any]],
    *,
    root_dir: Path | str | None = None,
    data_dir: Path | str | None = None,
    flows: set[str] | None = None,
) -> dict[str, Any]:
    base_root, eff_data_dir = _resolve_root_and_data_dir(root_dir=root_dir, data_dir=data_dir)
    catalog = get_flow_catalog_descriptors(base_root)
    wanted_flows = {str(f).strip().upper() for f in flows if str(f).strip()} if flows else None

    start_ts = _parse_utc_timestamp(manifest_payload.get("start_utc"))
    start_msc = int(start_ts.timestamp() * 1000) if start_ts is not None else None

    raw_bt_list = manifest_payload.get("trades") or []
    bt_trades: list[dict[str, Any]] = []
    for raw_bt in raw_bt_list:
        if not isinstance(raw_bt, dict):
            continue
        norm_bt = _normalize_bt_trade(raw_bt)
        if norm_bt is None:
            continue
        if wanted_flows is not None and norm_bt["flow_id"] not in wanted_flows:
            continue
        bt_trades.append(norm_bt)

    if isinstance(db_bundle, dict):
        raw_win_db = db_bundle.get("window_trades") or []
        raw_all_db = db_bundle.get("all_flow_trades") or raw_win_db
        raw_carry_db = db_bundle.get("carry_over_trades") or []
        flows_meta = db_bundle.get("flows_meta") if isinstance(db_bundle.get("flows_meta"), dict) else {}
    else:
        raw_win_db = list(db_bundle)
        raw_all_db = list(db_bundle)
        raw_carry_db = []
        flows_meta = {}

    win_db_trades: list[dict[str, Any]] = []
    for item in raw_win_db:
        if isinstance(item, dict):
            norm_db = _normalize_loose_db_item(item)
            if norm_db is not None and (wanted_flows is None or norm_db["flow_id"] in wanted_flows):
                win_db_trades.append(norm_db)

    all_db_trades: list[dict[str, Any]] = []
    seen_all_keys: set[str] = set()
    for item in list(raw_all_db) + list(raw_carry_db):
        if not isinstance(item, dict):
            continue
        norm_db = _normalize_loose_db_item(item)
        if norm_db is None or (wanted_flows is not None and norm_db["flow_id"] not in wanted_flows):
            continue
        k = f"{norm_db['flow_id']}|{norm_db['position_id']}|{norm_db['opened_at_msc']}"
        if k not in seen_all_keys:
            seen_all_keys.add(k)
            if start_msc is not None and int(norm_db["opened_at_msc"]) < start_msc:
                norm_db = {**norm_db, "_is_pre_window": True}
            all_db_trades.append(norm_db)

    end_bound_msc: int | None = None
    manifest_gen_ts = _parse_utc_timestamp(manifest_payload.get("generated_at_utc"))
    manifest_gen_msc = int(manifest_gen_ts.timestamp() * 1000) if manifest_gen_ts is not None else None
    explicit_end_ts = _parse_utc_timestamp(
        manifest_payload.get("end_utc")
        or (db_bundle.get("end_utc") if isinstance(db_bundle, dict) else None)
    )
    if explicit_end_ts is not None:
        end_bound_msc = int(explicit_end_ts.timestamp() * 1000)
    elif manifest_gen_msc is not None:
        max_bt_ms = max(
            ([int(t["entry_msc"]) for t in bt_trades] + [int(t["exit_msc"]) for t in bt_trades if t["exit_msc"] is not None])
            or [0]
        )
        if manifest_gen_msc >= max_bt_ms:
            end_bound_msc = manifest_gen_msc

    symbols_involved = {str(t["symbol"]) for t in bt_trades} | {str(t["symbol"]) for t in win_db_trades}
    for fid_k, desc_v in catalog.items():
        if wanted_flows is None or fid_k in wanted_flows:
            symbols_involved.add(str(desc_v["symbol"]))

    tick_gaps_by_sym = _load_tick_gap_intervals_by_symbol(symbols_involved, eff_data_dir, manifest_payload, start_msc, end_bound_msc=end_bound_msc)
    _augment_tick_gaps_from_app_log(base_root, tick_gaps_by_sym, start_msc)
    journal_blocks_by_flow = _load_live_journal_operational_blocks(eff_data_dir, start_msc)
    tf_evidence = _load_provable_timeframe_evidence(eff_data_dir, catalog, start_msc)
    news_windows = _load_news_windows_for_audit(eff_data_dir, manifest_payload)
    carry_busy_map = _extract_manifest_carry_busy_map(manifest_payload)

    bt_by_group: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for t in bt_trades:
        bt_by_group.setdefault((t["flow_id"], t["side"]), []).append(t)
    for lst in bt_by_group.values():
        lst.sort(key=lambda x: int(x["entry_msc"]))

    db_by_group: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for t in win_db_trades:
        db_by_group.setdefault((t["flow_id"], t["side"]), []).append(t)
    for lst in db_by_group.values():
        lst.sort(key=lambda x: (int(x["opened_at_msc"]), str(x["position_id"])))

    all_db_by_flow: dict[str, list[dict[str, Any]]] = {}
    for t in all_db_trades:
        all_db_by_flow.setdefault(t["flow_id"], []).append(t)
    for lst in all_db_by_flow.values():
        lst.sort(key=lambda x: int(x["opened_at_msc"]))

    db_coverage_start_msc = min(
        (int(t["opened_at_msc"]) for t in all_db_trades),
        default=None,
    )

    all_group_keys = sorted(set(bt_by_group.keys()) | set(db_by_group.keys()))

    matched_pairs_all: list[tuple[dict[str, Any], dict[str, Any]]] = []
    unmatched_bt_by_flow: dict[str, list[dict[str, Any]]] = {}
    unmatched_db_all: list[dict[str, Any]] = []
    matched_bt_by_flow: dict[str, list[dict[str, Any]]] = {}

    for fid, side in all_group_keys:
        trig_tf = _resolve_manifest_flow_trigger_tf(fid, manifest_payload, catalog, flows_meta)
        tol_ms = _flow_match_tolerance_ms(trig_tf)
        pairs, un_bt, un_db = _optimal_pair_sequence(
            bt_by_group.get((fid, side), []),
            db_by_group.get((fid, side), []),
            tol_ms,
        )
        matched_pairs_all.extend(pairs)
        for bt_item, _ in pairs:
            matched_bt_by_flow.setdefault(fid, []).append(bt_item)
        if un_bt:
            unmatched_bt_by_flow.setdefault(fid, []).extend(un_bt)
        for db_item in un_db:
            op_ms = int(db_item["opened_at_msc"])
            if start_msc is not None and op_ms < start_msc:
                continue
            if end_bound_msc is not None and op_ms > end_bound_msc:
                continue
            unmatched_db_all.append(db_item)

    items: list[dict[str, Any]] = []
    counts: dict[str, int] = {cat: 0 for cat in DRIFT_CATEGORIES}

    for bt_it, db_it in matched_pairs_all:
        fid = bt_it["flow_id"]
        sym = bt_it["symbol"]
        side = bt_it["side"]
        dt_sec = round((int(db_it["opened_at_msc"]) - int(bt_it["entry_msc"])) / 1000.0, 1)
        r_bt = float(bt_it["r_mult"])
        r_db = float(db_it["r_mult"])
        r_diff = round(r_db - r_bt, 4)
        abs_r_diff = abs(r_diff)

        entry_bt = float(bt_it["entry"])
        entry_db = float(db_it["entry"])
        entry_diff_px = round(entry_db - entry_bt, 6)
        ref_risk = max(
            float(bt_it.get("risk") or 0.0),
            abs(entry_bt - float(bt_it.get("sl") or entry_bt)),
            abs(entry_db - float(db_it.get("sl") or entry_db)) if _is_protective_sl(side, entry_db, float(db_it.get("sl") or 0.0)) else 0.0,
            1e-9,
        )
        entry_drift_r = round(abs(entry_db - entry_bt) / ref_risk, 4)

        oc_bt = bt_it["outcome"]
        oc_db = db_it["outcome"]
        db_exit_px_eff = db_it.get("exit_px")
        if (
            oc_bt == "OPEN"
            and oc_db != "OPEN"
            and end_bound_msc is not None
            and db_it.get("closed_at_msc") is not None
            and int(db_it["closed_at_msc"]) > end_bound_msc
        ):
            oc_db = "OPEN"
            db_exit_px_eff = None
            r_db = 0.0
            r_diff = round(r_db - r_bt, 4)
            abs_r_diff = abs(r_diff)

        if (
            oc_db == "OPEN"
            and oc_bt == "OPEN"
            and db_exit_px_eff is None
            and abs(r_db) <= 1e-9
            and bt_it.get("exit_px") is not None
        ):
            mark_px = float(bt_it["exit_px"])
            bt_risk_only = max(
                float(bt_it.get("risk") or 0.0),
                abs(entry_bt - float(bt_it.get("sl") or entry_bt)),
            )
            if bt_risk_only > 1e-9:
                bt_implied_r = ((mark_px - entry_bt) / bt_risk_only) if side == "buy" else ((entry_bt - mark_px) / bt_risk_only)
                if abs(bt_implied_r - r_bt) <= 0.05:
                    db_sl_val = float(db_it.get("sl") or 0.0)
                    db_open_risk = (
                        abs(entry_db - db_sl_val)
                        if _is_protective_sl(side, entry_db, db_sl_val)
                        else ref_risk
                    )
                    if db_open_risk > 1e-9:
                        r_db = round(
                            ((mark_px - entry_db) / db_open_risk)
                            if side == "buy"
                            else ((entry_db - mark_px) / db_open_risk),
                            4,
                        )
                        r_diff = round(r_db - r_bt, 4)
                        abs_r_diff = abs(r_diff)

        if oc_db != oc_bt:
            cat = "LIFECYCLE_DRIFT"
            detail = f"exit_outcome_mismatch: db={oc_db} ({r_db:+.2f}R) vs bt={oc_bt} ({r_bt:+.2f}R)"
            sub_cat = f"{oc_db}_VS_{oc_bt}"
        elif abs_r_diff > R_DRIFT_TOLERANCE or entry_drift_r > ENTRY_PRICE_DRIFT_R_TOLERANCE:
            cat = "EXECUTION_COST_DRIFT"
            reasons_ec: list[str] = []
            if entry_drift_r > ENTRY_PRICE_DRIFT_R_TOLERANCE:
                reasons_ec.append(f"entry_slip={entry_drift_r:.2f}R ({entry_diff_px:+g})")
            if abs_r_diff > R_DRIFT_TOLERANCE:
                reasons_ec.append(f"|r_db-r_bt|={abs_r_diff:.2f}R > {R_DRIFT_TOLERANCE:.2f}R")
            detail = "; ".join(reasons_ec)
            sub_cat = "SPREAD_OR_SLIPPAGE"
        else:
            cat = "MATCHED_CLEAN"
            detail = f"outcome={oc_db}, dR={r_diff:+.2f}R, dt={dt_sec:+.1f}s"
            sub_cat = "EXACT_OR_WITHIN_TOLERANCE"

        counts[cat] += 1
        items.append(
            {
                "category": cat,
                "sub_category": sub_cat,
                "flow_id": fid,
                "symbol": sym,
                "side": side,
                "entry_time_diff_sec": dt_sec,
                "entry_price_diff": entry_diff_px,
                "entry_drift_r": entry_drift_r,
                "r_db": r_db,
                "r_bt": r_bt,
                "r_diff": r_diff,
                "outcome_db": oc_db,
                "outcome_bt": oc_bt,
                "detail": detail,
                "db_trade": {
                    "position_id": db_it["position_id"],
                    "entry_utc": db_it["entry_utc"],
                    "exit_utc": db_it["exit_utc"],
                    "entry": entry_db,
                    "sl": db_it["sl"],
                    "tp": db_it["tp"],
                    "exit_px": db_it["exit_px"],
                    "outcome": oc_db,
                    "r_mult": r_db,
                    "db_file": db_it["db_file"],
                    "from_secondary_store": db_it["from_secondary_store"],
                },
                "bt_trade": {
                    "entry_utc": bt_it["entry_utc"],
                    "exit_utc": bt_it["exit_utc"],
                    "entry": entry_bt,
                    "sl": bt_it["sl"],
                    "tp": bt_it["tp"],
                    "exit_px": bt_it["exit_px"],
                    "outcome": oc_bt,
                    "r_mult": r_bt,
                    "tick_exact": bt_it["tick_exact"],
                    "note": bt_it["note"],
                    "lifecycle_note": bt_it["lifecycle_note"],
                },
            }
        )

    news_index = IntervalIndex([(int(w["start_msc"]), int(w["end_msc"]), w) for w in news_windows])
    tick_gap_indices: dict[str, IntervalIndex] = {}
    for sym_key, raw_intervals in tick_gaps_by_sym.items():
        idx_rows = [
            (
                int(st_ms) if float(g_sec) < 0.0 else int(st_ms) - 5_000,
                int(en_ms) if float(g_sec) < 0.0 else int(en_ms) + 15_000,
                (int(st_ms), int(en_ms), float(g_sec)),
            )
            for st_ms, en_ms, g_sec in raw_intervals
        ]
        tick_gap_indices[str(sym_key).strip().upper()] = IntervalIndex(idx_rows)

    for fid, un_bts in sorted(unmatched_bt_by_flow.items()):
        un_bts_sorted = sorted(un_bts, key=lambda x: int(x["entry_msc"]))
        accepted_prior_bt = sorted(matched_bt_by_flow.get(fid, []), key=lambda x: int(x["entry_msc"]))
        flow_hist_db = all_db_by_flow.get(fid, [])
        flow_coverage_start_msc = min(
            (int(t["opened_at_msc"]) for t in flow_hist_db),
            default=db_coverage_start_msc,
        )
        db_closed_msc = [int(r["closed_at_msc"]) for r in flow_hist_db if r["closed_at_msc"] is not None]
        db_closed_r = [float(r.get("r_mult", 0.0)) for r in flow_hist_db if r["closed_at_msc"] is not None]
        db_cum_r_ledger = DailyCumulativeRLedger.from_events(db_closed_msc, db_closed_r)

        flow_tfs = _resolve_manifest_flow_timeframes(fid, manifest_payload, catalog, flows_meta)
        flow_trig_tf = flow_tfs["trigger_tf"]
        flow_tol_ms = _flow_match_tolerance_ms(flow_trig_tf)
        matched_for_fid = matched_bt_by_flow.get(fid, [])
        flow_enforces_news = _resolve_manifest_flow_enforces_news_blackout(
            fid,
            manifest_payload,
            catalog,
            flows_meta,
        )
        for bt_it in un_bts_sorted:
            gate_reasons = _detect_bt_only_gate_reasons(
                bt_it,
                flow_db_history=flow_hist_db,
                flow_prior_bt_trades=accepted_prior_bt,
                carry_busy_map=carry_busy_map,
                news_windows=news_windows,
                tick_gaps_by_sym=tick_gaps_by_sym,
                journal_blocks_by_flow=journal_blocks_by_flow,
                match_tol_ms=flow_tol_ms,
                news_index=news_index,
                tick_gap_indices=tick_gap_indices,
                db_cum_r_ledger=db_cum_r_ledger,
                manifest_flow_tfs=flow_tfs,
                tf_evidence=tf_evidence,
                matched_flow_bt_trades=matched_for_fid,
                enforces_news_blackout=flow_enforces_news,
                manifest_gen_msc=manifest_gen_msc,
                manifest_payload=manifest_payload,
                start_msc=start_msc,
                catalog=catalog,
            )
            bt_entry_msc = int(bt_it["entry_msc"])
            if (
                not gate_reasons
                and flow_coverage_start_msc is not None
                and bt_entry_msc < flow_coverage_start_msc - flow_tol_ms
                and (flow_coverage_start_msc - bt_entry_msc) > DB_COVERAGE_MIN_GAP_MS
            ):
                gate_reasons = [
                    "DB_WINDOW_OUT_OF_SCOPE: backtest entry predates the earliest retained DB trade by more than the retention gap"
                ]
            if gate_reasons:
                cat = "BT_ONLY_DATA_OR_GATE"
                sub_cat = gate_reasons[0].split(" ", 1)[0]
                detail = "; ".join(gate_reasons)
            else:
                cat = "LOGIC_PARITY_ALERT"
                sub_cat = "BT_ONLY_UNEXPLAINED"
                detail = "Unmatched backtest signal without tick_gap > 120s, news_blackout, -3.0R daily stop, or busy carry position."
                accepted_prior_bt.append(bt_it)

            counts[cat] += 1
            items.append(
                {
                    "category": cat,
                    "sub_category": sub_cat,
                    "flow_id": fid,
                    "symbol": bt_it["symbol"],
                    "side": bt_it["side"],
                    "entry_time_diff_sec": None,
                    "entry_price_diff": None,
                    "entry_drift_r": None,
                    "r_db": None,
                    "r_bt": bt_it["r_mult"],
                    "r_diff": None,
                    "outcome_db": None,
                    "outcome_bt": bt_it["outcome"],
                    "detail": detail,
                    "gate_reasons": gate_reasons,
                    "db_trade": None,
                    "bt_trade": {
                        "entry_utc": bt_it["entry_utc"],
                        "exit_utc": bt_it["exit_utc"],
                        "entry": bt_it["entry"],
                        "sl": bt_it["sl"],
                        "tp": bt_it["tp"],
                        "exit_px": bt_it["exit_px"],
                        "outcome": bt_it["outcome"],
                        "r_mult": bt_it["r_mult"],
                        "tick_exact": bt_it["tick_exact"],
                        "note": bt_it["note"],
                        "lifecycle_note": bt_it["lifecycle_note"],
                    },
                }
            )

    for db_it in sorted(unmatched_db_all, key=lambda x: (int(x["opened_at_msc"]), str(x["flow_id"]))):
        db_fid = str(db_it["flow_id"]).upper()
        db_flow_tfs = _resolve_manifest_flow_timeframes(db_fid, manifest_payload, catalog, flows_meta)
        db_tol_ms = _flow_match_tolerance_ms(db_flow_tfs["trigger_tf"])
        db_mig_reason = _check_provable_db_only_migration_at_msc(
            db_fid,
            int(db_it["opened_at_msc"]),
            db_flow_tfs,
            tf_evidence,
            match_tol_ms=db_tol_ms,
            matched_flow_bt_trades=matched_bt_by_flow.get(db_fid, []),
            manifest_gen_msc=manifest_gen_msc,
            manifest_payload=manifest_payload,
        )
        if db_mig_reason:
            db_cat = "BT_ONLY_DATA_OR_GATE"
            db_sub_cat = "DB_ONLY_CONFIG_MIGRATED"
            db_detail = (
                f"Trade in {db_it['db_file'] or db_it['store_kind']} (position_id={db_it['position_id']}) "
                f"opened before config/timeframe migration: {db_mig_reason}"
            )
            db_gate_reasons = [db_mig_reason]
        else:
            db_cat = "LOGIC_PARITY_ALERT"
            db_sub_cat = "DB_ONLY_UNEXPLAINED"
            db_detail = (
                f"Trade present in {db_it['db_file'] or db_it['store_kind']} (position_id={db_it['position_id']}) "
                f"but missing in backtest manifest."
            )
            db_gate_reasons = []
        counts[db_cat] += 1
        items.append(
            {
                "category": db_cat,
                "sub_category": db_sub_cat,
                "flow_id": db_it["flow_id"],
                "symbol": db_it["symbol"],
                "side": db_it["side"],
                "entry_time_diff_sec": None,
                "entry_price_diff": None,
                "entry_drift_r": None,
                "r_db": db_it["r_mult"],
                "r_bt": None,
                "r_diff": None,
                "outcome_db": db_it["outcome"],
                "outcome_bt": None,
                "detail": db_detail,
                "gate_reasons": db_gate_reasons,
                "db_trade": {
                    "position_id": db_it["position_id"],
                    "entry_utc": db_it["entry_utc"],
                    "exit_utc": db_it["exit_utc"],
                    "entry": db_it["entry"],
                    "sl": db_it["sl"],
                    "tp": db_it["tp"],
                    "exit_px": db_it["exit_px"],
                    "outcome": db_it["outcome"],
                    "r_mult": db_it["r_mult"],
                    "db_file": db_it["db_file"],
                    "from_secondary_store": db_it["from_secondary_store"],
                },
                "bt_trade": None,
            }
        )

    def _item_sort_ts(it: dict[str, Any]) -> str:
        if it["db_trade"] is not None:
            return str(it["db_trade"]["entry_utc"])
        if it["bt_trade"] is not None:
            return str(it["bt_trade"]["entry_utc"])
        return ""

    items.sort(key=lambda it: (_item_sort_ts(it), str(it["flow_id"])))

    per_flow_summary: dict[str, dict[str, Any]] = {}
    for it in items:
        fid = it["flow_id"]
        f_row = per_flow_summary.setdefault(
            fid,
            {
                "flow_id": fid,
                "symbol": it["symbol"],
                "total_events": 0,
                **{c: 0 for c in DRIFT_CATEGORIES},
            },
        )
        f_row["total_events"] += 1
        f_row[it["category"]] += 1

    alerts = [it for it in items if it["category"] == "LOGIC_PARITY_ALERT"]
    bt_unexplained_cnt = sum(1 for it in alerts if it["sub_category"] == "BT_ONLY_UNEXPLAINED")
    db_unexplained_cnt = sum(1 for it in alerts if it["sub_category"] == "DB_ONLY_UNEXPLAINED")

    return {
        "generated_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        "run_id": manifest_payload.get("run_id"),
        "manifest_config_sha256": manifest_payload.get("config_sha256"),
        "start_utc": start_ts.isoformat() if start_ts is not None else None,
        "end_utc": datetime.fromtimestamp(end_bound_msc / 1000.0, tz=timezone.utc).isoformat() if end_bound_msc is not None else None,
        "status": "PASS" if counts["LOGIC_PARITY_ALERT"] == 0 else "ALERT",
        "has_logic_parity_alert": counts["LOGIC_PARITY_ALERT"] > 0,
        "summary": {
            "total_bt_trades": len(bt_trades),
            "total_db_window_trades": len(matched_pairs_all) + len(unmatched_db_all),
            "matched_pairs": len(matched_pairs_all),
            "total_classified_events": len(items),
            "counts": counts,
            "logic_alert_breakdown": {
                "BT_ONLY_UNEXPLAINED": bt_unexplained_cnt,
                "DB_ONLY_UNEXPLAINED": db_unexplained_cnt,
            },
        },
        "audited_flows": (
            sorted(wanted_flows & set(catalog.keys()))
            if wanted_flows is not None
            else sorted(catalog.keys())
        ),
        "per_flow": dict(sorted(per_flow_summary.items())),
        "logic_parity_alerts": alerts,
        "items": items,
    }


def render_parity_drift_markdown(report: dict[str, Any]) -> str:
    summary = report["summary"]
    counts = summary["counts"]
    status = report["status"]
    lines: list[str] = [
        f"# Báo cáo Kiểm toán Trượt Khớp Lệnh Live ↔ Backtest (`{status}`)",
        "",
        f"- **Thời điểm kiểm toán (UTC):** `{report.get('generated_at_utc')}`",
        f"- **Manifest Run ID:** `{report.get('run_id') or 'N/A'}`",
        f"- **Config SHA-256:** `{report.get('manifest_config_sha256') or 'N/A'}`",
        f"- **Manifest Path:** `{report.get('manifest_path') or 'in-memory'}`",
        f"- **Cửa sổ đối chiếu (UTC):** `{report.get('start_utc') or 'N/A'}` -> `{report.get('end_utc') or 'open'}`",
        f"- **Tổng lệnh Backtest / DB:** `{summary['total_bt_trades']}` BT | `{summary['total_db_window_trades']}` DB | `{summary['matched_pairs']}` cặp khớp",
        "",
        "## 1. Tổng hợp 5 Nhóm Phân loại Sai lệch",
        "",
        "| Nhóm phân loại | Số lượng | Ý nghĩa vận hành |",
        "| :--- | :---: | :--- |",
        f"| `MATCHED_CLEAN` | **{counts['MATCHED_CLEAN']}** | Khớp tín hiệu, cùng outcome, `|r_db - r_bt| <= 0.15` |",
        f"| `EXECUTION_COST_DRIFT` | **{counts['EXECUTION_COST_DRIFT']}** | Khớp thời điểm mở lệnh nhưng trượt giá khớp hoặc `|r_db - r_bt| > 0.15` |",
        f"| `LIFECYCLE_DRIFT` | **{counts['LIFECYCLE_DRIFT']}** | Khớp điểm vào lệnh nhưng khác chuỗi thoát (`BE/SL`, `TRAIL/TP`...) |",
        f"| `BT_ONLY_DATA_OR_GATE` | **{counts['BT_ONLY_DATA_OR_GATE']}** | Chỉ có ở BT nhưng giải thích được bởi `tick_gap > 120s`, `news_blackout`, `-3.0R` hoặc bận lệnh |",
        f"| `LOGIC_PARITY_ALERT` | **{counts['LOGIC_PARITY_ALERT']}** | Cảnh báo lệch logic chưa giải thích được (`BT_ONLY={summary['logic_alert_breakdown']['BT_ONLY_UNEXPLAINED']}`, `DB_ONLY={summary['logic_alert_breakdown']['DB_ONLY_UNEXPLAINED']}`) |",
        "",
        "## 2. Ma trận theo từng Luồng",
        "",
    ]

    per_flow = report.get("per_flow") or {}
    if not per_flow:
        lines.append("_Không có sự kiện giao dịch nào trong cửa sổ kiểm toán._")
    else:
        lines.extend(
            [
                "| Flow | Symbol | Tổng | Clean | Cost Drift | Lifecycle | Data/Gate | Logic Alert |",
                "| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
            ]
        )
        for fid, row in per_flow.items():
            lines.append(
                f"| `{fid}` | `{row['symbol']}` | {row['total_events']} | {row['MATCHED_CLEAN']} | "
                f"{row['EXECUTION_COST_DRIFT']} | {row['LIFECYCLE_DRIFT']} | "
                f"{row['BT_ONLY_DATA_OR_GATE']} | **{row['LOGIC_PARITY_ALERT']}** |"
            )

    lines.extend(["", "## 3. Chi tiết Cảnh báo `LOGIC_PARITY_ALERT`", ""])
    alerts = report.get("logic_parity_alerts") or []
    if not alerts:
        lines.append("_0 cảnh báo lệch logic (`100% Parity Clean / Explained`)._")
    else:
        lines.extend(
            [
                "| Flow | Loại | Side | Thời điểm (UTC) | Giá Entry | Outcome | R | Chi tiết |",
                "| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |",
            ]
        )
        for al in alerts:
            ref = al["db_trade"] if al["db_trade"] is not None else al["bt_trade"]
            ts_txt = ref["entry_utc"] if ref else "-"
            px_txt = f"{ref['entry']:g}" if ref else "-"
            oc_txt = al["outcome_db"] or al["outcome_bt"] or "-"
            r_val = al["r_db"] if al["r_db"] is not None else al["r_bt"]
            r_txt = f"{float(r_val):+.2f}R" if r_val is not None else "-"
            lines.append(
                f"| `{al['flow_id']}` | `{al['sub_category']}` | `{al['side'].upper()}` | `{ts_txt}` | "
                f"`{px_txt}` | `{oc_txt}` | `{r_txt}` | {al['detail']} |"
            )

    drifts = [
        it
        for it in (report.get("items") or [])
        if it["category"] in ("EXECUTION_COST_DRIFT", "LIFECYCLE_DRIFT", "BT_ONLY_DATA_OR_GATE")
    ]
    lines.extend(["", "## 4. Chi tiết Trượt Khớp / Vòng Đời / Cổng Dữ Liệu", ""])
    if not drifts:
        lines.append("_Không phát sinh trượt giá, lệch vòng đời hay chặn cổng dữ liệu._")
    else:
        lines.extend(
            [
                "| Flow | Nhóm | Side | Entry UTC (BT/DB) | Outcome (DB vs BT) | R (DB vs BT) | Ghi chú nhân quả |",
                "| :---: | :---: | :---: | :---: | :---: | :---: | :--- |",
            ]
        )
        for d in drifts:
            ts_txt = (
                d["db_trade"]["entry_utc"]
                if d["db_trade"] is not None
                else (d["bt_trade"]["entry_utc"] if d["bt_trade"] is not None else "-")
            )
            oc_txt = f"{d['outcome_db'] or '-'} vs {d['outcome_bt'] or '-'}"
            r_db_s = f"{d['r_db']:+.2f}R" if d["r_db"] is not None else "-"
            r_bt_s = f"{d['r_bt']:+.2f}R" if d["r_bt"] is not None else "-"
            lines.append(
                f"| `{d['flow_id']}` | `{d['category']}` | `{d['side'].upper()}` | `{ts_txt}` | "
                f"`{oc_txt}` | `{r_db_s} vs {r_bt_s}` | {d['detail']} |"
            )

    return "\n".join(lines) + "\n"


def run_backtest_for_parity_audit(
    *,
    root_dir: Path | str | None = None,
    days: float = 7.0,
    since_vn: str | None = None,
    symbols: str | None = None,
    flows: str | None = None,
) -> Path:
    base_root, _ = _resolve_root_and_data_dir(root_dir=root_dir)
    out_dir = (base_root / "scratch" / "parity_audits").resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    before = {p.resolve() for p in out_dir.glob("run_*.json")}

    script_path = (base_root / "scripts" / "backtest_live_parity.py").resolve()
    if not script_path.exists():
        script_path = (DEFAULT_WORKSPACE_ROOT / "scripts" / "backtest_live_parity.py").resolve()

    cmd = [
        sys.executable,
        str(script_path),
        "--seed-carry-from-db",
        "--manifest-dir",
        str(out_dir),
    ]
    if symbols:
        cmd.extend(["--symbols", symbols])
    if flows:
        cmd.extend(["--flows", flows])
    if since_vn:
        cmd.extend(["--since-vn", since_vn])
    else:
        cmd.extend(["--days", str(days)])

    env = dict(os.environ)
    env["RADARTRADING_ROOT"] = str(base_root)
    env["RADAR_WORKSPACE_DIR"] = str(base_root)

    proc = subprocess.run(cmd, cwd=str(base_root), env=env, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"backtest_live_parity.py failed with exit code {proc.returncode}")

    after = [p for p in out_dir.glob("run_*.json") if p.resolve() not in before]
    if not after:
        after = list(out_dir.glob("run_*.json"))
    dated_after: list[tuple[float, Path]] = []
    for p in after:
        try:
            dated_after.append((p.stat().st_mtime, p))
        except OSError:
            continue
    if not dated_after:
        raise FileNotFoundError(f"Backtest finished without creating a manifest in {out_dir}")
    return max(dated_after, key=lambda item: item[0])[1].resolve()


def _audit_config_and_storage_parity(
    manifest_payload: dict[str, Any],
    base_root: Path,
    eff_data_dir: Path,
) -> dict[str, Any]:
    main_db = eff_data_dir / "paper_trading.sqlite3"
    eff_snapshot = resolve_effective_config_snapshot(db_path=main_db, root_dir=base_root)
    manifest_eff = manifest_payload.get("effective_config")
    manifest_hash = (
        str(manifest_eff.get("config_hash") or "").strip()
        if isinstance(manifest_eff, dict)
        else ""
    ) or None
    runtime_hash = eff_snapshot.config_hash
    hash_match = (manifest_hash == runtime_hash) if manifest_hash is not None else None

    ignored_by_flow = {
        f.flow_id: list(f.ignored_override_keys)
        for f in eff_snapshot.flows
        if f.ignored_override_keys
    }

    catalog = get_flow_catalog_descriptors(base_root)
    identities = []
    for desc in catalog.values():
        ident = resolve_flow_storage_identity(
            str(desc["symbol"]),
            str(desc["flow_id"]),
            eff_data_dir,
            effective_configs=eff_snapshot.configs,
        )
        if ident is not None:
            identities.append(ident)
    raw_collisions = find_storage_collisions(identities)
    collisions = {k: [list(item) for item in v] for k, v in raw_collisions.items()}

    return {
        "runtime_config_hash": runtime_hash,
        "manifest_config_hash": manifest_hash,
        "config_hash_match": hash_match,
        "degraded": eff_snapshot.degraded,
        "degraded_reasons": list(eff_snapshot.degraded_reasons),
        "ignored_override_keys": ignored_by_flow,
        "storage_collisions": collisions,
        "has_storage_collisions": bool(collisions),
    }


def _atomic_write_text(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f"{target.name}.tmp.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}")
    try:
        tmp.write_text(content, encoding="utf-8")
        _replace_with_retry(tmp, target)
    finally:
        if tmp.exists():
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass


def run_parity_drift_audit(
    *,
    manifest_path: Path | str,
    root_dir: Path | str | None = None,
    data_dir: Path | str | None = None,
    flows: set[str] | None = None,
    out_json: Path | str | None = None,
    out_md: Path | str | None = None,
    write_reports: bool = False,
) -> dict[str, Any]:
    base_root, eff_data_dir = _resolve_root_and_data_dir(root_dir=root_dir, data_dir=data_dir)
    mp = Path(manifest_path)
    if not mp.is_absolute():
        cand_in_root = (base_root / mp).resolve()
        mp = cand_in_root if cand_in_root.exists() else mp.resolve()
    else:
        mp = mp.resolve()

    if not mp.exists() or not mp.is_file():
        raise FileNotFoundError(f"Manifest not found: {mp}")

    manifest_payload = json.loads(mp.read_text(encoding="utf-8"))
    if not isinstance(manifest_payload, dict):
        raise ValueError(f"Manifest JSON must be an object: {mp}")
    start_utc = manifest_payload.get("start_utc")
    end_utc = manifest_payload.get("end_utc")

    db_bundle = load_closed_and_open_db_trades(
        root_dir=base_root,
        data_dir=eff_data_dir,
        start_utc=start_utc,
        end_utc=end_utc,
        flows=flows,
    )
    report = classify_parity_drift(
        manifest_payload,
        db_bundle,
        root_dir=base_root,
        data_dir=eff_data_dir,
        flows=flows,
    )
    report["manifest_path"] = str(mp)
    report["data_dir"] = str(eff_data_dir)
    report["config_and_storage_audit"] = _audit_config_and_storage_parity(
        manifest_payload,
        base_root,
        eff_data_dir,
    )

    should_write_json = write_reports or (out_json is not None)
    should_write_md = write_reports or (out_md is not None)

    if should_write_json:
        raw_j = Path(out_json) if out_json is not None else Path("scratch/parity_audits/latest_drift.json")
        json_target = raw_j.resolve() if raw_j.is_absolute() else (base_root / raw_j).resolve()
        _atomic_write_text(json_target, json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        report["out_json_path"] = str(json_target)

    if should_write_md:
        raw_m = Path(out_md) if out_md is not None else Path("reports/parity_drift_latest.md")
        md_target = raw_m.resolve() if raw_m.is_absolute() else (base_root / raw_m).resolve()
        _atomic_write_text(md_target, render_parity_drift_markdown(report))
        report["out_md_path"] = str(md_target)

    return report


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="parity_drift_audit.py")
    p.add_argument("--manifest", default=None)
    p.add_argument("--run-backtest", action="store_true")
    p.add_argument("--days", type=float, default=7.0)
    p.add_argument("--since-vn", default=None)
    p.add_argument("--symbols", default=",".join(LIVE_SYMBOLS))
    p.add_argument("--flows", default=None)
    p.add_argument("--root-dir", default=None)
    p.add_argument("--data-dir", default=None)
    p.add_argument("--out-json", default=None)
    p.add_argument("--out-md", default=None)
    p.add_argument("--no-write-reports", action="store_true")
    p.add_argument("--strict", action="store_true")
    return p


def main(argv: list[str] | None = None) -> int:
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    args = build_arg_parser().parse_args(argv)
    if args.run_backtest and not args.since_vn:
        days_val = float(args.days)
        if not math.isfinite(days_val) or days_val <= 0.0:
            raise ValueError(f"--days must be > 0 (got {args.days}).")
    base_root, eff_data_dir = _resolve_root_and_data_dir(root_dir=args.root_dir, data_dir=args.data_dir)
    flows_set = (
        {f.strip().upper() for f in str(args.flows).split(",") if f.strip()}
        if args.flows
        else None
    )

    if args.run_backtest:
        manifest_p = run_backtest_for_parity_audit(
            root_dir=base_root,
            days=float(args.days),
            since_vn=args.since_vn,
            symbols=args.symbols,
            flows=args.flows,
        )
    elif args.manifest:
        manifest_p = Path(args.manifest)
    else:
        default_runs = base_root / "data" / "backtest_runs"
        dated_runs: list[tuple[float, Path]] = []
        if default_runs.exists():
            for x in default_runs.glob("run_*.json"):
                try:
                    dated_runs.append((x.stat().st_mtime, x))
                except OSError:
                    continue
        if not dated_runs:
            raise FileNotFoundError("Pass --manifest <path> or --run-backtest.")
        manifest_p = max(dated_runs, key=lambda item: item[0])[1]

    report = run_parity_drift_audit(
        manifest_path=manifest_p,
        root_dir=base_root,
        data_dir=eff_data_dir,
        flows=flows_set,
        out_json=args.out_json,
        out_md=args.out_md,
        write_reports=not bool(args.no_write_reports),
    )

    counts = report["summary"]["counts"]
    print(
        f"=== PARITY DRIFT AUDIT [{report['status']}] | "
        f"CLEAN={counts['MATCHED_CLEAN']} | COST={counts['EXECUTION_COST_DRIFT']} | "
        f"LIFECYCLE={counts['LIFECYCLE_DRIFT']} | DATA_GATE={counts['BT_ONLY_DATA_OR_GATE']} | "
        f"LOGIC_ALERT={counts['LOGIC_PARITY_ALERT']} ==="
    )
    if args.strict and int(counts["LOGIC_PARITY_ALERT"]) > 0:
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

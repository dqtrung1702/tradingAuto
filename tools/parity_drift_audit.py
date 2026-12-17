from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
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
    resolve_symbol_currencies,
)
from app.experimental_flows import TIMEFRAMES
from app.smc_risk import classify_close_outcome
from tools.radartrading_ops.roster_ssot import (
    DEFAULT_WORKSPACE_ROOT,
    get_flow_catalog_descriptors,
    resolve_root_dir,
)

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
TICK_GAP_THRESHOLD_SEC = 120.0
MIN_MATCH_TOLERANCE_SEC = 600.0
CENT_CURRENCIES: frozenset[str] = frozenset({"USC", "CENT", "CENTS", "EUC"})


def _parse_utc_timestamp(val: datetime | pd.Timestamp | str | None) -> pd.Timestamp | None:
    if val is None:
        return None
    if isinstance(val, pd.Timestamp):
        return val.tz_localize("UTC") if val.tzinfo is None else val.tz_convert("UTC")
    if isinstance(val, datetime):
        ts = pd.Timestamp(val)
        return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
    txt = str(val).strip()
    if not txt:
        return None
    ts = pd.Timestamp(txt)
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
    uri = f"file:{db_path.resolve().as_posix()}?mode=ro"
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
                        if val > 0:
                            return max(val * risk_frac, 1e-9)
                    except (TypeError, ValueError):
                        continue

    if "paper_account" in tables:
        row = conn.execute("SELECT balance FROM paper_account WHERE id = 1").fetchone()
        if row is not None and row["balance"] is not None:
            try:
                bal = float(row["balance"])
                if bal > 0:
                    if is_shared_db and bal >= 10_000.0:
                        bal = bal / 100.0
                    return max(bal * risk_frac, 1e-9)
            except (TypeError, ValueError):
                pass

    eff_fallback = (float(fallback_balance) / 100.0) if (is_shared_db and fallback_balance >= 1000.0) else float(fallback_balance)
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
) -> float:
    if "r_mult" in row_keys and row["r_mult"] is not None:
        try:
            return round(float(row["r_mult"]), 4)
        except (TypeError, ValueError):
            pass

    init_risk: float | None = None
    if "initial_risk" in row_keys and row["initial_risk"] is not None:
        try:
            cand = float(row["initial_risk"])
            if cand > 0:
                init_risk = cand
        except (TypeError, ValueError):
            pass
    if init_risk is None and "initial_stop_loss" in row_keys and row["initial_stop_loss"] is not None:
        try:
            isl = float(row["initial_stop_loss"])
            if _is_protective_sl(side, entry_px, isl):
                init_risk = abs(entry_px - isl)
        except (TypeError, ValueError):
            pass

    if init_risk is None and _is_protective_sl(side, entry_px, sl_px):
        init_risk = abs(entry_px - sl_px)

    if init_risk is not None and init_risk > 1e-12 and entry_px > 0.0 and exit_px > 0.0:
        signed_move = (exit_px - entry_px) if side == "buy" else (entry_px - exit_px)
        return round(signed_move / init_risk, 4)

    if realized_pnl is not None and one_r_unit > 1e-12:
        return round(float(realized_pnl) / one_r_unit, 4)

    if entry_px > 0.0 and exit_px > 0.0 and tp_px > 0.0 and primary_rr > 0.0:
        tp_on_profit_side = (side == "buy" and tp_px > entry_px) or (side == "sell" and tp_px < entry_px)
        if tp_on_profit_side:
            est_risk = abs(tp_px - entry_px) / float(primary_rr)
            if est_risk > 1e-12:
                signed_move = (exit_px - entry_px) if side == "buy" else (entry_px - exit_px)
                return round(signed_move / est_risk, 4)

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


def _resolve_flow_mode_and_params(
    desc: dict[str, Any],
    sym_auto_states: dict[str, dict[str, Any]],
    exp_db_overrides: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    engine = desc["engine"]
    if engine == "core_slot_1":
        prof = desc["profile"]
        row = sym_auto_states.get(desc["symbol"].upper())
        def_en = bool(prof.enable_luong_1)
        eff_live = (
            bool(int(row["l1_live_mode"]))
            if (row and row.get("l1_live_mode") is not None)
            else bool(prof.l1_live_mode)
        ) and def_en
        trig_tf = str(row["trigger_tf"]) if (row and row.get("trigger_tf")) else str(prof.trigger_tf)
        prim_rr = (
            float(row["primary_rr"])
            if (row and row.get("primary_rr") is not None)
            else float(prof.default_primary_rr or 1.5)
        )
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
        eff_live = (
            bool(int(row["l2_live_mode"]))
            if (row and row.get("l2_live_mode") is not None)
            else bool(prof.l2_live_mode)
        ) and def_en
        trig_tf = (
            str(row["l2_trigger_tf"])
            if (row and row.get("l2_trigger_tf"))
            else str(prof.l2_trigger_tf or prof.trigger_tf)
        )
        prim_rr = (
            float(row["l2_primary_rr"])
            if (row and row.get("l2_primary_rr") is not None)
            else float(prof.l2_default_primary_rr or 1.6)
        )
        return {
            "requested_mode": "LIVE" if eff_live else "PAPER",
            "trigger_tf": trig_tf,
            "primary_rr": prim_rr,
            "fallback_balance": float(FLOW_PAPER_INITIAL_BALANCE),
        }

    eff_cfg = desc["effective_config"]
    fid = desc["flow_id"]
    ov = exp_db_overrides.get(fid) or {}
    live_val = bool(ov["live_mode"]) if "live_mode" in ov else bool(eff_cfg.live_mode)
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
) -> list[dict[str, Any]]:
    conn = _connect_readonly(db_path)
    if conn is None:
        return []
    try:
        tables = _table_names(conn)
        origins_map = _read_origins_map(conn, tables)
        one_r_unit = _read_reference_one_r_usd(
            conn,
            tables,
            is_shared_db=is_shared_db,
            fallback_balance=fallback_balance,
        )
        db_label = _format_rel_label(db_path, base_root)
        store_kind = "live_shared" if is_shared_db else "paper_isolated"
        default_iso_origin = f"auto_{flow_id.lower()}"
        out: list[dict[str, Any]] = []
        seen_closed_ids: set[str] = set()
        seen_open_ids: set[str] = set()

        for hist_tbl in ("closed_trades", "paper_trade_history"):
            if hist_tbl not in tables:
                continue
            cols = {str(r["name"]) for r in conn.execute(f"PRAGMA table_info({hist_tbl})").fetchall()}
            order_col = "closed_at_msc" if "closed_at_msc" in cols else ("opened_at_msc" if "opened_at_msc" in cols else None)
            sql = f"SELECT * FROM {hist_tbl}" + (f" ORDER BY {order_col} ASC" if order_col else "")
            for r in conn.execute(sql).fetchall():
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
                        pnl_val = float(r["realized_pnl"])
                    except (TypeError, ValueError):
                        pnl_val = None

                if "outcome" in rk and r["outcome"] is not None and str(r["outcome"]).strip():
                    outcome = _normalize_outcome_label(str(r["outcome"]))
                else:
                    sem = classify_close_outcome(
                        reason,
                        Decimal(str(pnl_val if pnl_val is not None else 0.0)),
                        side=side,
                        entry_price=entry_px,
                        stop_loss=sl_px,
                        symbol=sym or flow_symbol,
                    )
                    outcome = _normalize_outcome_label(sem)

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
                )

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
            for r in conn.execute(f"SELECT * FROM {pos_tbl}").fetchall():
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
    finally:
        conn.close()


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

    window_trades: list[dict[str, Any]] = []
    carry_over_trades: list[dict[str, Any]] = []
    all_flow_trades: list[dict[str, Any]] = []
    per_flow_meta: dict[str, dict[str, Any]] = {}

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
        seen_flow_pids: set[str] = set()
        for db_p, is_shared, is_secondary in store_plan:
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
            )
            for item in items:
                dedup_key = f"{item['position_id']}|{item['opened_at_msc']}|{item['side']}"
                if item["position_id"] in seen_flow_pids or dedup_key in seen_flow_pids:
                    continue
                seen_flow_pids.add(item["position_id"])
                seen_flow_pids.add(dedup_key)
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
            gaps_by_sym.setdefault(sym, []).append((last_t + int(TICK_GAP_THRESHOLD_SEC * 1000), last_t + 6 * 3_600_000, -1.0))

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


def _load_live_journal_operational_blocks(
    eff_data_dir: Path,
    start_msc: int | None,
) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    j_path = eff_data_dir / "tuning" / "live_journal.jsonl"
    if not j_path.exists() or not j_path.is_file():
        return out
    legacy_flow_map = {"L8": "X6", "L9": "X7", "L10": "X8", "U1": "O1", "U2": "O2"}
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
                gate = str(ev.get("gate") or "").strip().lower()
                if gate not in _OPERATIONAL_JOURNAL_GATES:
                    continue
                fid_raw = str(ev.get("flow") or "").strip().upper()
                fid = legacy_flow_map.get(fid_raw, fid_raw)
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
        ccys = {str(c).strip().upper() for c in (raw.get("currencies") or []) if str(c).strip()}
        single_ccy = str(raw.get("currency") or "").strip().upper()
        if single_ccy:
            ccys.add(single_ccy)
        syms = {str(s).strip().upper() for s in (raw.get("symbols") or []) if str(s).strip()}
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


def _check_news_blackout_at_msc(symbol: str, entry_msc: int, news_windows: list[dict[str, Any]]) -> str | None:
    if not news_windows:
        return None
    sym_up = symbol.strip().upper()
    sym_ccys = {c.upper() for c in resolve_symbol_currencies(symbol)}
    for win in news_windows:
        if not (int(win["start_msc"]) <= entry_msc <= int(win["end_msc"])):
            continue
        ccys: set[str] = win["currencies"]
        syms: set[str] = win["symbols"]
        if "ALL" in ccys or sym_up in syms or bool(sym_ccys & ccys):
            return f"news_blackout ({win['title']})"
    return None


def _check_tick_gap_at_msc(
    symbol: str,
    entry_msc: int,
    tick_gaps_by_sym: dict[str, list[tuple[int, int, float]]],
) -> str | None:
    sym_up = symbol.strip().upper()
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
) -> list[str]:
    reasons: list[str] = []
    fid = str(bt_trade["flow_id"]).upper()
    sym = str(bt_trade["symbol"])
    side = str(bt_trade["side"]).lower()
    entry_msc = int(bt_trade["entry_msc"])
    entry_dt = datetime.fromtimestamp(entry_msc / 1000.0, tz=timezone.utc)
    entry_day = entry_dt.date()

    gap_reason = _check_tick_gap_at_msc(sym, entry_msc, tick_gaps_by_sym)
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

    news_reason = _check_news_blackout_at_msc(sym, entry_msc, news_windows)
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

    daily_limit_r = float(FLOW_DAILY_STOP_R)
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
    elif _is_daily_stop_symbol(sym):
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

    cd_hours = float(BTC_SAME_SIDE_SL_COOLDOWN_HOURS)
    if cd_hours > 0.0 and "BTC" in sym.upper():
        cd_ms = int(cd_hours * 3_600_000)
        for db_rec in flow_db_history:
            cl_ms = db_rec["closed_at_msc"]
            if cl_ms is None:
                continue
            if str(db_rec.get("side") or "").lower() != side:
                continue
            if _normalize_outcome_label(str(db_rec.get("outcome") or "")) != "SL":
                continue
            if int(cl_ms) <= entry_msc < int(cl_ms) + cd_ms:
                reasons.append(f"btc_same_side_sl_cooldown_{cd_hours:g}h (position_id={db_rec['position_id']})")
                break

    for prev_bt in flow_prior_bt_trades:
        op_ms = int(prev_bt["entry_msc"])
        ex_ms = prev_bt.get("exit_msc")
        if op_ms < entry_msc and (ex_ms is None or int(ex_ms) > entry_msc):
            reasons.append("bt_intra_flow_busy")
            break

    return reasons


def _resolve_manifest_flow_trigger_tf(
    flow_id: str,
    manifest_payload: dict[str, Any],
    catalog: dict[str, dict[str, Any]],
    flows_meta: dict[str, dict[str, Any]],
) -> str:
    if flow_id in flows_meta and flows_meta[flow_id].get("trigger_tf"):
        return str(flows_meta[flow_id]["trigger_tf"])

    snap = manifest_payload.get("config_snapshot")
    if isinstance(snap, dict):
        exp_map = snap.get("experimental_flows")
        if isinstance(exp_map, dict) and isinstance(exp_map.get(flow_id), dict):
            tf = exp_map[flow_id].get("trigger_tf")
            if tf:
                return str(tf)
        sym_map = snap.get("symbols")
        if isinstance(sym_map, dict):
            for sym_slots in sym_map.values():
                if isinstance(sym_slots, dict) and isinstance(sym_slots.get(flow_id), dict):
                    tf = sym_slots[flow_id].get("trigger_tf")
                    if tf:
                        return str(tf)

    desc = catalog.get(flow_id)
    if desc:
        if desc["engine"] == "experimental":
            return str(desc["effective_config"].trigger_tf)
        prof = desc["profile"]
        if desc["slot"] == 2 and prof.l2_trigger_tf:
            return str(prof.l2_trigger_tf)
        return str(prof.trigger_tf)

    return "5min"


def _normalize_bt_trade(raw: dict[str, Any]) -> dict[str, Any] | None:
    fid = str(raw.get("flow_id") or "").strip().upper()
    sym = str(raw.get("symbol") or "").strip()
    side = str(raw.get("side") or "").strip().lower()
    en_ts = _parse_utc_timestamp(raw.get("entry_utc"))
    if not fid or not sym or side not in ("buy", "sell") or en_ts is None:
        return None
    outcome = _normalize_outcome_label(str(raw.get("outcome") or ""))
    ex_ts = _parse_utc_timestamp(raw.get("exit_utc")) if outcome != "OPEN" else None
    entry_px = float(raw.get("entry") if raw.get("entry") is not None else raw.get("entry_price", 0.0))
    sl_px = float(raw.get("sl") if raw.get("sl") is not None else raw.get("stop_loss", 0.0))
    tp_px = float(raw.get("tp") if raw.get("tp") is not None else raw.get("take_profit", entry_px))
    exit_px = float(raw["exit_px"]) if raw.get("exit_px") is not None else None
    risk_val = float(raw.get("risk") or abs(entry_px - sl_px))
    r_mult = round(float(raw.get("r_mult", 0.0)), 4)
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

    entry_px = float(raw.get("entry") if raw.get("entry") is not None else raw.get("entry_price", 0.0))
    sl_px = float(raw.get("sl") if raw.get("sl") is not None else raw.get("stop_loss", 0.0))
    tp_px = float(raw.get("tp") if raw.get("tp") is not None else raw.get("take_profit", 0.0))
    exit_px_raw = raw.get("exit_px") if raw.get("exit_px") is not None else raw.get("exit_price")
    exit_px = float(exit_px_raw) if exit_px_raw is not None else None
    r_mult = round(float(raw.get("r_mult", 0.0)), 4)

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
        "volume": float(raw.get("volume", 0.0) or 0.0),
        "outcome": outcome,
        "reason": str(raw.get("reason") or outcome.lower()),
        "realized_pnl": float(raw.get("realized_pnl", 0.0) or 0.0),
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
    explicit_end_ts = _parse_utc_timestamp(
        manifest_payload.get("end_utc")
        or (db_bundle.get("end_utc") if isinstance(db_bundle, dict) else None)
    )
    if explicit_end_ts is not None:
        end_bound_msc = int(explicit_end_ts.timestamp() * 1000)
    else:
        gen_ts = _parse_utc_timestamp(manifest_payload.get("generated_at_utc"))
        if gen_ts is not None:
            gen_ms = int(gen_ts.timestamp() * 1000)
            max_bt_ms = max(
                ([int(t["entry_msc"]) for t in bt_trades] + [int(t["exit_msc"]) for t in bt_trades if t["exit_msc"] is not None])
                or [0]
            )
            if gen_ms >= max_bt_ms:
                end_bound_msc = gen_ms

    symbols_involved = {str(t["symbol"]) for t in bt_trades} | {str(t["symbol"]) for t in win_db_trades}
    for fid_k, desc_v in catalog.items():
        if wanted_flows is None or fid_k in wanted_flows:
            symbols_involved.add(str(desc_v["symbol"]))

    tick_gaps_by_sym = _load_tick_gap_intervals_by_symbol(symbols_involved, eff_data_dir, manifest_payload, start_msc)
    _augment_tick_gaps_from_app_log(base_root, tick_gaps_by_sym, start_msc)
    journal_blocks_by_flow = _load_live_journal_operational_blocks(eff_data_dir, start_msc)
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

        if (
            oc_db == "OPEN"
            and oc_bt == "OPEN"
            and db_it.get("exit_px") is None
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

    for fid, un_bts in sorted(unmatched_bt_by_flow.items()):
        un_bts_sorted = sorted(un_bts, key=lambda x: int(x["entry_msc"]))
        accepted_prior_bt = sorted(matched_bt_by_flow.get(fid, []), key=lambda x: int(x["entry_msc"]))
        flow_hist_db = all_db_by_flow.get(fid, [])

        flow_trig_tf = _resolve_manifest_flow_trigger_tf(fid, manifest_payload, catalog, flows_meta)
        flow_tol_ms = _flow_match_tolerance_ms(flow_trig_tf)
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
            )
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
        counts["LOGIC_PARITY_ALERT"] += 1
        items.append(
            {
                "category": "LOGIC_PARITY_ALERT",
                "sub_category": "DB_ONLY_UNEXPLAINED",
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
                "detail": f"Trade present in {db_it['db_file'] or db_it['store_kind']} (position_id={db_it['position_id']}) but missing in backtest manifest.",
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
    if not after:
        raise FileNotFoundError(f"Backtest finished without creating a manifest in {out_dir}")
    return sorted(after, key=lambda p: p.stat().st_mtime)[-1].resolve()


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

    should_write_json = write_reports or (out_json is not None)
    should_write_md = write_reports or (out_md is not None)

    if should_write_json:
        raw_j = Path(out_json) if out_json is not None else Path("scratch/parity_audits/latest_drift.json")
        json_target = raw_j.resolve() if raw_j.is_absolute() else (base_root / raw_j).resolve()
        json_target.parent.mkdir(parents=True, exist_ok=True)
        json_target.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        report["out_json_path"] = str(json_target)

    if should_write_md:
        raw_m = Path(out_md) if out_md is not None else Path("reports/parity_drift_latest.md")
        md_target = raw_m.resolve() if raw_m.is_absolute() else (base_root / raw_m).resolve()
        md_target.parent.mkdir(parents=True, exist_ok=True)
        md_target.write_text(render_parity_drift_markdown(report), encoding="utf-8")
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
    args = build_arg_parser().parse_args(argv)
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
        candidates = sorted(default_runs.glob("run_*.json"), key=lambda x: x.stat().st_mtime) if default_runs.exists() else []
        if not candidates:
            raise FileNotFoundError("Pass --manifest <path> or --run-backtest.")
        manifest_p = candidates[-1]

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

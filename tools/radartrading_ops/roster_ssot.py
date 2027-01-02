from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timedelta, timezone
import math
import os
from pathlib import Path
import sqlite3
from typing import Any

from app.configs import (
    FLOW_PAPER_INITIAL_BALANCE,
    L1_MAX_CHASE_ATR,
    LIVE_SYMBOLS,
    PRIMARY_RR,
    TRADE_RISK_FRACTION,
    core_slot_flow_id,
    core_slot_matching_origins,
    core_slot_paper_db_relpath,
    get_symbol_profile,
    is_forex_l2_only_symbol,
    normalize_closed_trade_pnl,
)
from app.effective_config import resolve_effective_config_snapshot
from app.experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    ExperimentalFlowConfig,
    _load_legacy_json_flow_overrides,
    _merge_flow_config,
    read_db_flow_overrides_readonly,
)
from app.flow_storage_identity import find_storage_collisions, resolve_flow_storage_identity
from app.sl_drift import compute_rolling_sl_drift, format_sl_drift_badge
from app.smc_risk import classify_close_outcome
from tools.radartrading_ops.file_io import sqlite_readonly_uri

DEFAULT_WORKSPACE_ROOT = Path(__file__).resolve().parents[2]
SL_DRIFT_LOOKBACK_DAYS = 30
_CENT_CURRENCIES: frozenset[str] = frozenset({"USC", "CENT", "CENTS", "EUC"})

LEGACY_EXPERIMENTAL_ORIGIN_ALIASES: dict[str, tuple[str, ...]] = {
    "X6": ("auto_x6", "auto_l8"),
    "X7": ("auto_x7", "auto_l9"),
    "X8": ("auto_x8", "auto_l10"),
    "O1": ("auto_o1", "auto_u1"),
    "O2": ("auto_o2", "auto_u2"),
}


def resolve_root_dir(root_dir: Path | str | None = None) -> Path:
    if root_dir is not None:
        return Path(root_dir).resolve()
    env_root = os.getenv("RADARTRADING_ROOT") or os.getenv("RADAR_WORKSPACE_DIR")
    if env_root:
        return Path(env_root).resolve()
    return DEFAULT_WORKSPACE_ROOT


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


def _core_flow_descriptors() -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for sym in LIVE_SYMBOLS:
        prof = get_symbol_profile(sym)
        if prof is None:
            continue
        if bool(prof.enable_luong_1) and not is_forex_l2_only_symbol(sym):
            fid1 = core_slot_flow_id(sym, 1).upper()
            out[fid1] = {
                "flow_id": fid1,
                "symbol": sym,
                "slot": 1,
                "engine": "core_slot_1",
                "profile": prof,
                "matching_origins": {o.lower() for o in core_slot_matching_origins(sym, 1)},
                "paper_db_relpath": core_slot_paper_db_relpath(sym, 1),
                "legacy_paper_db_relpath": f"data/l1_{sym.lower()}_paper_trading.sqlite3",
            }
        if bool(prof.enable_luong_2):
            fid2 = core_slot_flow_id(sym, 2).upper()
            out[fid2] = {
                "flow_id": fid2,
                "symbol": sym,
                "slot": 2,
                "engine": "core_slot_2",
                "profile": prof,
                "matching_origins": {o.lower() for o in core_slot_matching_origins(sym, 2)},
                "paper_db_relpath": core_slot_paper_db_relpath(sym, 2),
                "legacy_paper_db_relpath": f"data/l2_{sym.lower()}_paper_trading.sqlite3",
            }
    return out


def get_flow_catalog_descriptors(root_dir: Path | str | None = None) -> dict[str, dict[str, Any]]:
    base_root = resolve_root_dir(root_dir)
    main_db = base_root / "data" / "paper_trading.sqlite3"
    json_ov = _load_legacy_json_flow_overrides(base_root)
    db_ov = read_db_flow_overrides_readonly(main_db)
    merged_ov: dict[str, dict[str, Any]] = {}
    for fid_k in set(json_ov) | set(db_ov):
        j_sub = json_ov.get(fid_k)
        d_sub = db_ov.get(fid_k)
        merged_ov[fid_k] = {
            **(j_sub if isinstance(j_sub, dict) else {}),
            **(d_sub if isinstance(d_sub, dict) else {}),
        }

    catalog = _core_flow_descriptors()
    for base_cfg in DEFAULT_EXPERIMENTAL_FLOWS:
        fid = base_cfg.flow_id.upper()
        eff_cfg = _merge_flow_config(base_cfg, merged_ov.get(fid))
        if fid in catalog:
            catalog[fid]["base_exp_config"] = base_cfg
            catalog[fid]["effective_exp_config"] = eff_cfg
            catalog[fid]["json_override"] = json_ov.get(fid)
            catalog[fid]["db_override"] = db_ov.get(fid)
            continue
        origins = set(LEGACY_EXPERIMENTAL_ORIGIN_ALIASES.get(fid, (f"auto_{fid.lower()}",)))
        origins.add(f"auto_{fid.lower()}")
        catalog[fid] = {
            "flow_id": fid,
            "symbol": eff_cfg.symbol,
            "slot": None,
            "engine": "experimental",
            "base_config": base_cfg,
            "effective_config": eff_cfg,
            "json_override": json_ov.get(fid),
            "db_override": db_ov.get(fid),
            "matching_origins": {o.lower() for o in origins},
            "paper_db_relpath": eff_cfg.db_path,
            "default_paper_db_relpath": base_cfg.db_path,
        }
    return catalog


def _format_db_label(db_path: Path, base_root: Path) -> str:
    resolved = db_path.resolve()
    try:
        return resolved.relative_to(base_root).as_posix()
    except ValueError:
        return resolved.as_posix()


def _preload_shared_db_snapshot_readonly(
    main_db: Path,
    base_root: Path,
    *,
    eff_cutoff_msc: int,
) -> dict[str, Any] | None:
    conn = _connect_readonly(main_db)
    if conn is None:
        return None
    try:
        tables = _table_names(conn)
        origins_map = _read_origins_map(conn, tables)
        partial_done_map, close_notes_map, acct_ccy_hint = _read_close_outcome_aux_maps(
            conn, tables, is_shared_db=True
        )
        sym_states: dict[str, dict[str, Any]] = {}
        if "paper_symbol_auto_state" in tables:
            for r in conn.execute("SELECT * FROM paper_symbol_auto_state").fetchall():
                sym = str(r["symbol"] or "").strip().upper()
                if sym:
                    sym_states[sym] = {k: r[k] for k in r.keys()}
        shared_balance = _read_account_balance_readonly(conn, tables, -1.0, is_shared_db=True)
        open_tables: list[list[dict[str, Any]]] = []
        for pos_tbl in ("open_positions", "paper_positions"):
            if pos_tbl not in tables:
                continue
            cols = {str(r["name"]) for r in conn.execute(f"PRAGMA table_info({pos_tbl})").fetchall()}
            if "position_id" not in cols:
                continue
            open_tables.append([{k: r[k] for k in r.keys()} for r in conn.execute(f"SELECT * FROM {pos_tbl}").fetchall()])
        hist_tables: list[list[dict[str, Any]]] = []
        for hist_tbl in ("closed_trades", "paper_trade_history"):
            if hist_tbl not in tables:
                continue
            cols = {str(r["name"]) for r in conn.execute(f"PRAGMA table_info({hist_tbl})").fetchall()}
            if "closed_at_msc" not in cols:
                continue
            rows = conn.execute(
                f"SELECT * FROM {hist_tbl} WHERE closed_at_msc >= ? ORDER BY closed_at_msc ASC",
                (eff_cutoff_msc,),
            ).fetchall()
            hist_tables.append([{k: r[k] for k in r.keys()} for r in rows])
        return {
            "db_label": _format_db_label(main_db, base_root),
            "origins_map": origins_map,
            "partial_done_map": partial_done_map,
            "close_notes_map": close_notes_map,
            "acct_ccy_hint": acct_ccy_hint,
            "sym_states": sym_states,
            "shared_balance": shared_balance if shared_balance > 0 else None,
            "open_tables": open_tables,
            "hist_tables": hist_tables,
        }
    finally:
        conn.close()


def _filter_open_positions_from_rows(
    open_tables: list[list[dict[str, Any]]],
    *,
    db_label: str,
    origins_map: dict[str, str],
    is_shared_db: bool,
    flow_id: str,
    flow_symbol: str,
    matching_origins: set[str],
) -> list[dict[str, Any]]:
    seen_ids: set[str] = set()
    results: list[dict[str, Any]] = []
    default_iso_origin = f"auto_{flow_id.lower()}"
    for rows in open_tables:
        for r in rows:
            pid = str(r.get("position_id") or "").strip()
            if not pid or pid in seen_ids:
                continue
            sym = str(r["symbol"] if ("symbol" in r and r["symbol"] is not None) else flow_symbol).strip()
            inline_orig = str(r["origin"]).strip() if ("origin" in r and r["origin"] is not None) else ""
            orig = inline_orig or origins_map.get(pid, "" if is_shared_db else default_iso_origin)
            orig_low = orig.lower()
            if is_shared_db:
                if orig_low not in matching_origins:
                    continue
                if sym and sym.upper() != flow_symbol.upper():
                    continue
            else:
                if orig_low == "manual":
                    continue
                if sym and sym.upper() != flow_symbol.upper():
                    continue
            seen_ids.add(pid)
            results.append(
                {
                    "db_file": db_label,
                    "position_id": pid,
                    "symbol": sym,
                    "side": str(r["side"] if ("side" in r and r["side"] is not None) else "").lower(),
                    "volume": float(r["volume"]) if ("volume" in r and r["volume"] is not None) else 0.0,
                    "entry_price": float(r["entry_price"]) if ("entry_price" in r and r["entry_price"] is not None) else 0.0,
                    "stop_loss": float(r["stop_loss"]) if ("stop_loss" in r and r["stop_loss"] is not None) else 0.0,
                    "take_profit": float(r["take_profit"]) if ("take_profit" in r and r["take_profit"] is not None) else 0.0,
                    "origin": orig or default_iso_origin,
                }
            )
    return results


def _read_open_positions_from_db(
    db_path: Path,
    base_root: Path,
    *,
    is_shared_db: bool,
    flow_id: str,
    flow_symbol: str,
    matching_origins: set[str],
    shared_snapshot: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    if is_shared_db and shared_snapshot is not None:
        return _filter_open_positions_from_rows(
            shared_snapshot["open_tables"],
            db_label=shared_snapshot["db_label"],
            origins_map=shared_snapshot["origins_map"],
            is_shared_db=True,
            flow_id=flow_id,
            flow_symbol=flow_symbol,
            matching_origins=matching_origins,
        )
    conn = _connect_readonly(db_path)
    if conn is None:
        return []
    try:
        tables = _table_names(conn)
        origins_map = _read_origins_map(conn, tables)
        db_label = _format_db_label(db_path, base_root)
        open_tables: list[list[dict[str, Any]]] = []
        for pos_tbl in ("open_positions", "paper_positions"):
            if pos_tbl not in tables:
                continue
            cols = {str(r["name"]) for r in conn.execute(f"PRAGMA table_info({pos_tbl})").fetchall()}
            if "position_id" not in cols:
                continue
            open_tables.append([{k: r[k] for k in r.keys()} for r in conn.execute(f"SELECT * FROM {pos_tbl}").fetchall()])
        return _filter_open_positions_from_rows(
            open_tables,
            db_label=db_label,
            origins_map=origins_map,
            is_shared_db=is_shared_db,
            flow_id=flow_id,
            flow_symbol=flow_symbol,
            matching_origins=matching_origins,
        )
    finally:
        conn.close()


def _resolve_isolated_db_candidates(base_root: Path, desc: dict[str, Any]) -> list[Path]:
    candidates: list[Path] = []
    seen: set[Path] = set()
    for key in ("paper_db_relpath", "default_paper_db_relpath", "legacy_paper_db_relpath"):
        rel = desc.get(key)
        if not rel:
            continue
        p = Path(str(rel))
        full = p.resolve() if p.is_absolute() else (base_root / p).resolve()
        if full not in seen:
            seen.add(full)
            candidates.append(full)
        in_data = (base_root / "data" / p.name).resolve()
        if in_data not in seen:
            seen.add(in_data)
            candidates.append(in_data)
    return candidates


def check_open_positions_for_flow(
    flow_id: str,
    *,
    root_dir: Path | None = None,
    catalog: dict[str, dict[str, Any]] | None = None,
    shared_snapshot: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    fid = str(flow_id or "").strip().upper()
    base_root = resolve_root_dir(root_dir)
    eff_catalog = catalog if catalog is not None else get_flow_catalog_descriptors(base_root)
    if fid not in eff_catalog:
        raise ValueError(f"Unknown flow_id: {fid!r}")

    desc = eff_catalog[fid]
    main_db = (base_root / "data" / "paper_trading.sqlite3").resolve()
    positions: list[dict[str, Any]] = []
    seen_pairs: set[tuple[str, str]] = set()

    for item in _read_open_positions_from_db(
        main_db,
        base_root,
        is_shared_db=True,
        flow_id=fid,
        flow_symbol=desc["symbol"],
        matching_origins=desc["matching_origins"],
        shared_snapshot=shared_snapshot,
    ):
        pair = (item["db_file"], item["position_id"])
        if pair not in seen_pairs:
            seen_pairs.add(pair)
            positions.append(item)

    for iso_db in _resolve_isolated_db_candidates(base_root, desc):
        if iso_db == main_db:
            continue
        for item in _read_open_positions_from_db(
            iso_db,
            base_root,
            is_shared_db=False,
            flow_id=fid,
            flow_symbol=desc["symbol"],
            matching_origins=desc["matching_origins"],
        ):
            pair = (item["db_file"], item["position_id"])
            if pair not in seen_pairs:
                seen_pairs.add(pair)
                positions.append(item)

    return positions


def _read_symbol_auto_states_readonly(main_db: Path) -> dict[str, dict[str, Any]]:
    conn = _connect_readonly(main_db)
    if conn is None:
        return {}
    try:
        tables = _table_names(conn)
        if "paper_symbol_auto_state" not in tables:
            return {}
        out: dict[str, dict[str, Any]] = {}
        for r in conn.execute("SELECT * FROM paper_symbol_auto_state").fetchall():
            sym = str(r["symbol"] or "").strip().upper()
            if sym:
                out[sym] = {k: r[k] for k in r.keys()}
        return out
    finally:
        conn.close()


def _read_account_balance_readonly(
    conn: sqlite3.Connection,
    tables: set[str],
    fallback_balance: float,
    *,
    is_shared_db: bool = False,
) -> float:
    if "live_session_checkpoints" in tables:
        cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(live_session_checkpoints)").fetchall()}
        ccy_col = "account_currency" if "account_currency" in cols else ("currency" if "currency" in cols else None)
        select_ccy = f", {ccy_col}" if ccy_col is not None else ""
        order_clause = "ORDER BY boundary_msc DESC"
        if "recorded_at_msc" in cols:
            order_clause += ", recorded_at_msc DESC"
        row = conn.execute(
            f"SELECT equity, balance{select_ccy} FROM live_session_checkpoints {order_clause} LIMIT 1"
        ).fetchone()
        if row is not None:
            row_keys = set(row.keys())
            ccy = str(row[ccy_col] or "USD").strip().upper() if (ccy_col and ccy_col in row_keys) else "USD"
            scale = 100.0 if ccy in _CENT_CURRENCIES else 1.0
            for col in ("equity", "balance"):
                if col in row_keys and row[col] is not None:
                    try:
                        val = float(row[col]) / scale
                        if math.isfinite(val) and val > 0:
                            return val
                    except (TypeError, ValueError):
                        continue
    if "paper_account" in tables:
        pa_cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(paper_account)").fetchall()}
        sel_ccy = ", currency" if "currency" in pa_cols else ""
        row = conn.execute(f"SELECT balance{sel_ccy} FROM paper_account WHERE id = 1").fetchone()
        if row is not None and row["balance"] is not None:
            try:
                val = float(row["balance"])
                pa_ccy = str(row["currency"] or "").strip().upper() if "currency" in pa_cols else ""
                if math.isfinite(val) and val > 0:
                    if (
                        pa_ccy in _CENT_CURRENCIES
                        or (is_shared_db and val >= 10_000.0)
                        or (not is_shared_db and val >= 500.0)
                    ):
                        val = val / 100.0
                    return val
            except (TypeError, ValueError):
                pass
    return float(fallback_balance)


def _read_close_outcome_aux_maps(
    conn: sqlite3.Connection,
    tables: set[str],
    *,
    is_shared_db: bool,
) -> tuple[dict[str, bool], dict[str, str], str | None]:
    partial_done_map: dict[str, bool] = {}
    if "paper_position_lifecycle" in tables:
        lc_cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(paper_position_lifecycle)").fetchall()}
        if {"position_id", "partial_tp_done"}.issubset(lc_cols):
            for r in conn.execute("SELECT position_id, partial_tp_done FROM paper_position_lifecycle").fetchall():
                if r["partial_tp_done"]:
                    partial_done_map[str(r["position_id"])] = True
    close_notes_map: dict[str, str] = {}
    if "paper_trade_close_notes" in tables:
        cn_cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(paper_trade_close_notes)").fetchall()}
        if {"position_id", "close_note"}.issubset(cn_cols):
            for r in conn.execute("SELECT position_id, close_note FROM paper_trade_close_notes").fetchall():
                if r["close_note"]:
                    close_notes_map[str(r["position_id"])] = str(r["close_note"])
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
            if "currency" in pa_cols and pa_row["currency"] and str(pa_row["currency"]).strip().upper() in _CENT_CURRENCIES:
                acct_ccy_hint = str(pa_row["currency"]).strip().upper()
            elif not is_shared_db and pa_bal_val >= 500.0:
                acct_ccy_hint = "USC"
            elif "currency" in pa_cols and pa_row["currency"]:
                acct_ccy_hint = str(pa_row["currency"]).strip().upper()
    return partial_done_map, close_notes_map, acct_ccy_hint


def _empty_sl_drift_with_badge() -> dict[str, Any]:
    d = compute_rolling_sl_drift([], include_daily_series=False)
    d["badge"] = format_sl_drift_badge(d)
    return d


def _compute_today_stats_from_hist_tables(
    hist_tables: list[list[dict[str, Any]]],
    *,
    origins_map: dict[str, str],
    ref_balance: float,
    is_shared_db: bool,
    flow_symbol: str,
    matching_origins: set[str],
    day_start_msc: int,
    drift_cutoff_msc: int | None,
    partial_done_map: dict[str, bool] | None = None,
    close_notes_map: dict[str, str] | None = None,
    acct_ccy_hint: str | None = None,
) -> tuple[float, int, dict[str, Any]]:
    one_r = max(ref_balance * float(TRADE_RISK_FRACTION), 1e-9)
    seen_ids: set[str] = set()
    total_r = 0.0
    closed_cnt = 0
    drift_records: list[dict[str, Any]] = []
    p_map = partial_done_map or {}
    cn_map = close_notes_map or {}

    for rows in hist_tables:
        for r in rows:
            pid = str(r["position_id"] if ("position_id" in r and r["position_id"] is not None) else "").strip()
            if pid and pid in seen_ids:
                continue
            sym = str(r["symbol"] if ("symbol" in r and r["symbol"] is not None) else flow_symbol).strip()
            if sym and sym.upper() != flow_symbol.upper():
                continue
            inline_orig = str(r["origin"]).strip() if ("origin" in r and r["origin"] is not None) else ""
            orig = (inline_orig or origins_map.get(pid, "")).lower()
            if is_shared_db:
                if orig not in matching_origins:
                    continue
            else:
                if orig == "manual":
                    continue

            if pid:
                seen_ids.add(pid)
            cl_msc = int(r["closed_at_msc"])
            entry_px = (
                float(r["entry_price"])
                if ("entry_price" in r and r["entry_price"] is not None)
                else (float(r["entry"]) if ("entry" in r and r["entry"] is not None) else 0.0)
            )
            sl_px = (
                float(r["stop_loss"])
                if ("stop_loss" in r and r["stop_loss"] is not None)
                else (float(r["sl"]) if ("sl" in r and r["sl"] is not None) else 0.0)
            )
            exit_px = (
                float(r["exit_price"])
                if ("exit_price" in r and r["exit_price"] is not None)
                else (float(r["exit_px"]) if ("exit_px" in r and r["exit_px"] is not None) else entry_px)
            )
            vol_val = float(r["volume"]) if ("volume" in r and r["volume"] is not None) else 0.0
            raw_pnl_val = float(r["realized_pnl"]) if ("realized_pnl" in r and r["realized_pnl"] is not None) else 0.0
            row_pnl_ccy = (
                str(r["pnl_currency"]).strip()
                if ("pnl_currency" in r and r["pnl_currency"] is not None)
                else None
            )
            pnl_usd_dec, _, _ = normalize_closed_trade_pnl(
                raw_pnl_val,
                pnl_currency=row_pnl_ccy,
                symbol=sym or flow_symbol,
                entry_price=entry_px,
                exit_price=exit_px,
                volume=vol_val,
                is_isolated_paper=not is_shared_db,
                account_currency_hint=acct_ccy_hint,
            )
            pnl_val = float(pnl_usd_dec)

            if "outcome" in r and r["outcome"] is not None and str(r["outcome"]).strip():
                sem_outcome = str(r["outcome"]).strip().upper()
            else:
                side_s = str(r["side"] if ("side" in r and r["side"] is not None) else "").strip().lower()
                reason_s = str(r["reason"] if ("reason" in r and r["reason"] is not None) else "manual").strip().lower()
                row_cn = (
                    str(r["close_note"]).strip()
                    if ("close_note" in r and r["close_note"] is not None and str(r["close_note"]).strip())
                    else cn_map.get(pid)
                )
                sem_outcome = classify_close_outcome(
                    reason_s,
                    pnl_usd_dec,
                    side=side_s,
                    entry_price=entry_px,
                    stop_loss=sl_px,
                    exit_price=exit_px,
                    symbol=sym or flow_symbol,
                    close_note=row_cn,
                    partial_tp_done=bool(p_map.get(pid)),
                ).upper()

            if drift_cutoff_msc is None or cl_msc >= drift_cutoff_msc:
                drift_records.append({"closed_at_msc": cl_msc, "outcome": sem_outcome})

            if cl_msc >= day_start_msc:
                closed_cnt += 1
                if "r_mult" in r and r["r_mult"] is not None:
                    try:
                        rv = float(r["r_mult"])
                        if math.isfinite(rv):
                            total_r += rv
                    except (TypeError, ValueError):
                        pass
                elif "realized_pnl" in r and r["realized_pnl"] is not None:
                    if math.isfinite(pnl_val):
                        total_r += pnl_val / one_r

    sl_drift = compute_rolling_sl_drift(
        drift_records,
        time_key="closed_at_msc",
        outcome_key="outcome",
        include_daily_series=False,
    )
    sl_drift["badge"] = format_sl_drift_badge(sl_drift)
    return round(total_r, 3), closed_cnt, sl_drift


def _compute_today_stats_for_flow(
    *,
    db_path: Path,
    is_shared_db: bool,
    flow_symbol: str,
    matching_origins: set[str],
    fallback_balance: float,
    day_start_msc: int,
    drift_cutoff_msc: int | None = None,
    shared_snapshot: dict[str, Any] | None = None,
) -> tuple[float, int, dict[str, Any]]:
    if is_shared_db and shared_snapshot is not None:
        sb = shared_snapshot["shared_balance"]
        eff_bal = float(sb) if sb is not None else float(fallback_balance)
        return _compute_today_stats_from_hist_tables(
            shared_snapshot["hist_tables"],
            origins_map=shared_snapshot["origins_map"],
            ref_balance=eff_bal,
            is_shared_db=True,
            flow_symbol=flow_symbol,
            matching_origins=matching_origins,
            day_start_msc=day_start_msc,
            drift_cutoff_msc=drift_cutoff_msc,
            partial_done_map=shared_snapshot.get("partial_done_map"),
            close_notes_map=shared_snapshot.get("close_notes_map"),
            acct_ccy_hint=shared_snapshot.get("acct_ccy_hint"),
        )
    conn = _connect_readonly(db_path)
    if conn is None:
        return 0.0, 0, _empty_sl_drift_with_badge()
    try:
        tables = _table_names(conn)
        origins_map = _read_origins_map(conn, tables)
        partial_done_map, close_notes_map, acct_ccy_hint = _read_close_outcome_aux_maps(
            conn, tables, is_shared_db=is_shared_db
        )
        ref_balance = _read_account_balance_readonly(conn, tables, fallback_balance, is_shared_db=is_shared_db)
        eff_cutoff_msc = min(day_start_msc, drift_cutoff_msc) if drift_cutoff_msc is not None else day_start_msc
        hist_tables: list[list[dict[str, Any]]] = []
        for hist_tbl in ("closed_trades", "paper_trade_history"):
            if hist_tbl not in tables:
                continue
            cols = {str(r["name"]) for r in conn.execute(f"PRAGMA table_info({hist_tbl})").fetchall()}
            if "closed_at_msc" not in cols:
                continue
            rows = conn.execute(
                f"SELECT * FROM {hist_tbl} WHERE closed_at_msc >= ? ORDER BY closed_at_msc ASC",
                (eff_cutoff_msc,),
            ).fetchall()
            hist_tables.append([{k: r[k] for k in r.keys()} for r in rows])
        return _compute_today_stats_from_hist_tables(
            hist_tables,
            origins_map=origins_map,
            ref_balance=ref_balance,
            is_shared_db=is_shared_db,
            flow_symbol=flow_symbol,
            matching_origins=matching_origins,
            day_start_msc=day_start_msc,
            drift_cutoff_msc=drift_cutoff_msc,
            partial_done_map=partial_done_map,
            close_notes_map=close_notes_map,
            acct_ccy_hint=acct_ccy_hint,
        )
    finally:
        conn.close()


def _values_equal(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return a is b
    if isinstance(a, bool) or isinstance(b, bool):
        return bool(a) == bool(b)
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return abs(float(a) - float(b)) <= 1e-9
    return str(a).strip() == str(b).strip()


def _resolve_exp_param_source(
    raw_key: str,
    default_val: Any,
    json_ov: dict[str, Any] | None,
    db_ov: dict[str, Any] | None,
) -> str:
    if isinstance(db_ov, dict) and raw_key in db_ov:
        db_val = db_ov[raw_key]
        has_json = isinstance(json_ov, dict) and raw_key in json_ov
        lower_val = json_ov[raw_key] if has_json else default_val
        if not _values_equal(db_val, default_val) or not _values_equal(db_val, lower_val):
            return "sqlite_override"
        return "code_default"
    if isinstance(json_ov, dict) and raw_key in json_ov:
        if not _values_equal(json_ov[raw_key], default_val):
            return "json_seed"
    return "code_default"


def _cast_bool(val: Any) -> bool:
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


def _resolve_unified_core_value(
    *,
    exp_key: str,
    default_val: Any,
    cast_fn: Any,
    json_ov: dict[str, Any] | None,
    db_ov: dict[str, Any] | None,
    row: dict[str, Any] | None,
    row_col: str | None = None,
    row_transform: Any = None,
) -> tuple[Any, str]:
    if isinstance(db_ov, dict) and exp_key in db_ov and db_ov[exp_key] is not None:
        val = cast_fn(db_ov[exp_key])
        return val, _resolve_exp_param_source(exp_key, default_val, json_ov, db_ov)
    if row is not None and row_col is not None and row_col in row and row[row_col] is not None:
        raw_row_val = row[row_col]
        if not (isinstance(raw_row_val, str) and not raw_row_val.strip()):
            val = row_transform(raw_row_val) if row_transform is not None else cast_fn(raw_row_val)
            src = "sqlite_override" if not _values_equal(val, default_val) else "code_default"
            return val, src
    if isinstance(json_ov, dict) and exp_key in json_ov and json_ov[exp_key] is not None:
        val = cast_fn(json_ov[exp_key])
        src = "json_seed" if not _values_equal(val, default_val) else "code_default"
        return val, src
    return default_val, "code_default"


def _build_core_flow_entry(
    desc: dict[str, Any],
    row: dict[str, Any] | None,
    base_root: Path,
    main_db: Path,
    day_start_msc: int,
    drift_cutoff_msc: int,
    *,
    catalog: dict[str, dict[str, Any]] | None = None,
    shared_snapshot: dict[str, Any] | None = None,
) -> dict[str, Any]:
    fid = desc["flow_id"]
    sym = desc["symbol"]
    slot = desc["slot"]
    prof = desc["profile"]
    base_exp: ExperimentalFlowConfig | None = desc.get("base_exp_config")
    eff_exp: ExperimentalFlowConfig | None = desc.get("effective_exp_config")
    json_ov: dict[str, Any] | None = desc.get("json_override")
    db_ov: dict[str, Any] | None = desc.get("db_override")

    if slot == 1:
        def_enabled = bool(prof.enable_luong_1)
        is_paused = bool(row and str(row.get("strategy_mode") or "").strip().lower() == "paused")
        eff_enabled, src_enabled = _resolve_unified_core_value(
            exp_key="enabled",
            default_val=def_enabled,
            cast_fn=_cast_bool,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="enabled",
            row_transform=lambda v: _cast_bool(v) and def_enabled and not is_paused,
        )

        def_live = bool(prof.l1_live_mode) and def_enabled
        eff_live, src_live = _resolve_unified_core_value(
            exp_key="live_mode",
            default_val=def_live,
            cast_fn=_cast_bool,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="l1_live_mode",
            row_transform=lambda v: _cast_bool(v) and def_enabled,
        )

        l1_comp = bool(getattr(prof, "l1_composite_poi", False))
        def_ob_only = bool(prof.l1_ob_only)
        eff_comp, _ = _resolve_unified_core_value(
            exp_key="composite_poi",
            default_val=l1_comp,
            cast_fn=_cast_bool,
            json_ov=json_ov,
            db_ov=db_ov,
            row=None,
        )
        eff_ob_only, _ = _resolve_unified_core_value(
            exp_key="ob_only",
            default_val=def_ob_only,
            cast_fn=_cast_bool,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="l1_ob_only",
        )
        poi_kind = "composite_poi" if eff_comp else ("ob_only" if eff_ob_only else "ob_and_fvg")

        def_trig, def_setup, def_macro = str(prof.trigger_tf), str(prof.setup_tf), str(prof.macro_tf)
        eff_trig, src_trig = _resolve_unified_core_value(
            exp_key="trigger_tf",
            default_val=def_trig,
            cast_fn=str,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="trigger_tf",
        )
        eff_setup, src_setup = _resolve_unified_core_value(
            exp_key="setup_tf",
            default_val=def_setup,
            cast_fn=str,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="setup_tf",
        )
        eff_macro, src_macro = _resolve_unified_core_value(
            exp_key="macro_tf",
            default_val=def_macro,
            cast_fn=str,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="macro_tf",
        )

        def_sw = int(prof.default_swing_left)
        eff_sw, src_sw = _resolve_unified_core_value(
            exp_key="swing_left",
            default_val=def_sw,
            cast_fn=int,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="swing_left",
        )

        def_disp = float(prof.default_displacement_mult)
        eff_disp, src_disp = _resolve_unified_core_value(
            exp_key="displacement_mult",
            default_val=def_disp,
            cast_fn=float,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="displacement_mult",
        )

        def_buf = float(prof.default_buffer_atr_mult)
        eff_buf, src_buf = _resolve_unified_core_value(
            exp_key="buffer_atr_mult",
            default_val=def_buf,
            cast_fn=float,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="buffer_atr_mult",
        )

        def_rr = float(prof.default_primary_rr or PRIMARY_RR)
        eff_rr, src_rr = _resolve_unified_core_value(
            exp_key="primary_rr",
            default_val=def_rr,
            cast_fn=float,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="primary_rr",
        )

        def_chase = float(prof.l1_default_max_chase_atr if prof.l1_default_max_chase_atr is not None else L1_MAX_CHASE_ATR)
        eff_chase, src_chase = _resolve_unified_core_value(
            exp_key="max_chase_atr",
            default_val=def_chase,
            cast_fn=float,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="max_chase_atr",
        )

        def_align = bool(prof.l1_align_setup)
        eff_align, src_align = _resolve_unified_core_value(
            exp_key="align_setup_bias",
            default_val=def_align,
            cast_fn=_cast_bool,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="l1_align_setup",
        )

        def_lon_ny = bool(prof.l1_london_ny_only)
        eff_lon_ny, src_lon_ny = _resolve_unified_core_value(
            exp_key="london_ny_only",
            default_val=def_lon_ny,
            cast_fn=_cast_bool,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="l1_london_ny_only",
        )

        sources = {
            "enabled": src_enabled,
            "requested_mode": src_live,
            "trigger_tf": src_trig,
            "setup_tf": src_setup,
            "macro_tf": src_macro,
            "htf_bias_tf": "code_default",
            "swing_left": src_sw,
            "displacement_mult": src_disp,
            "buffer_atr_mult": src_buf,
            "primary_rr": src_rr,
            "max_chase_atr": src_chase,
            "align_setup_bias": src_align,
            "london_ny_only": src_lon_ny,
        }
    else:
        def_enabled = bool(prof.enable_luong_2)
        eff_enabled, src_enabled = _resolve_unified_core_value(
            exp_key="enabled",
            default_val=def_enabled,
            cast_fn=_cast_bool,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="l2_enabled",
            row_transform=lambda v: _cast_bool(v) and def_enabled,
        )

        def_live = bool(prof.l2_live_mode) and def_enabled
        eff_live, src_live = _resolve_unified_core_value(
            exp_key="live_mode",
            default_val=def_live,
            cast_fn=_cast_bool,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="l2_live_mode",
            row_transform=lambda v: _cast_bool(v) and def_enabled,
        )

        poi_kind = "sfp_sweep"

        def_trig = str(prof.l2_trigger_tf or prof.trigger_tf)
        def_setup = str(prof.l2_setup_tf or prof.setup_tf)
        def_macro = str(prof.l2_macro_tf or prof.macro_tf)
        eff_trig, src_trig = _resolve_unified_core_value(
            exp_key="trigger_tf",
            default_val=def_trig,
            cast_fn=str,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="l2_trigger_tf",
        )
        eff_setup, src_setup = _resolve_unified_core_value(
            exp_key="setup_tf",
            default_val=def_setup,
            cast_fn=str,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="l2_setup_tf",
        )
        eff_macro, src_macro = _resolve_unified_core_value(
            exp_key="macro_tf",
            default_val=def_macro,
            cast_fn=str,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="l2_macro_tf",
        )

        def_sw = int(prof.l2_default_swing_left or prof.default_swing_left)
        eff_sw, src_sw = _resolve_unified_core_value(
            exp_key="swing_left",
            default_val=def_sw,
            cast_fn=int,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="l2_swing_left",
        )

        def_disp = float(prof.default_displacement_mult)
        eff_disp, src_disp = _resolve_unified_core_value(
            exp_key="displacement_mult",
            default_val=def_disp,
            cast_fn=float,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="displacement_mult",
        )

        def_buf = float(prof.l2_default_buffer_atr_mult or prof.default_buffer_atr_mult)
        eff_buf, src_buf = _resolve_unified_core_value(
            exp_key="buffer_atr_mult",
            default_val=def_buf,
            cast_fn=float,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="l2_buffer_atr_mult",
        )

        def_rr = float(prof.l2_default_primary_rr or PRIMARY_RR)
        eff_rr, src_rr = _resolve_unified_core_value(
            exp_key="primary_rr",
            default_val=def_rr,
            cast_fn=float,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="l2_primary_rr",
        )

        if base_exp is not None:
            def_chase_l2 = float(base_exp.max_chase_atr)
            eff_chase, src_chase = _resolve_unified_core_value(
                exp_key="max_chase_atr",
                default_val=def_chase_l2,
                cast_fn=float,
                json_ov=json_ov,
                db_ov=db_ov,
                row=None,
            )
        else:
            eff_chase, src_chase = None, "code_default"

        def_align = not bool(prof.allow_l2_counter_setup)
        eff_align, src_align = _resolve_unified_core_value(
            exp_key="align_setup_bias",
            default_val=def_align,
            cast_fn=_cast_bool,
            json_ov=json_ov,
            db_ov=db_ov,
            row=row,
            row_col="l2_allow_counter_setup",
            row_transform=lambda v: not _cast_bool(v),
        )

        def_lon_ny = bool(prof.l2_london_ny_only)
        eff_lon_ny, src_lon_ny = _resolve_unified_core_value(
            exp_key="london_ny_only",
            default_val=def_lon_ny,
            cast_fn=_cast_bool,
            json_ov=json_ov,
            db_ov=db_ov,
            row=None,
        )

        sources = {
            "enabled": src_enabled,
            "requested_mode": src_live,
            "trigger_tf": src_trig,
            "setup_tf": src_setup,
            "macro_tf": src_macro,
            "htf_bias_tf": "code_default",
            "swing_left": src_sw,
            "displacement_mult": src_disp,
            "buffer_atr_mult": src_buf,
            "primary_rr": src_rr,
            "max_chase_atr": src_chase,
            "align_setup_bias": src_align,
            "london_ny_only": src_lon_ny,
        }

    eff_htf_bias = eff_exp.htf_bias_tf if eff_exp is not None else None
    htf_bias_src = (
        _resolve_exp_param_source(
            "htf_bias_tf",
            base_exp.htf_bias_tf,
            json_ov,
            db_ov,
        )
        if base_exp is not None
        else "code_default"
    )
    sources["htf_bias_tf"] = htf_bias_src

    req_mode = "LIVE" if eff_live else "PAPER"
    open_pos = check_open_positions_for_flow(
        fid,
        root_dir=base_root,
        catalog=catalog,
        shared_snapshot=shared_snapshot,
    )

    if req_mode == "LIVE":
        today_r, today_cnt, sl_drift_30d = _compute_today_stats_for_flow(
            db_path=main_db,
            is_shared_db=True,
            flow_symbol=sym,
            matching_origins=desc["matching_origins"],
            fallback_balance=float(FLOW_PAPER_INITIAL_BALANCE),
            day_start_msc=day_start_msc,
            drift_cutoff_msc=drift_cutoff_msc,
            shared_snapshot=shared_snapshot,
        )
    else:
        iso_candidates = _resolve_isolated_db_candidates(base_root, desc)
        if iso_candidates:
            iso_db = next((p for p in iso_candidates if p.exists() and p != main_db), iso_candidates[0])
            today_r, today_cnt, sl_drift_30d = _compute_today_stats_for_flow(
                db_path=iso_db,
                is_shared_db=False,
                flow_symbol=sym,
                matching_origins=desc["matching_origins"],
                fallback_balance=float(FLOW_PAPER_INITIAL_BALANCE),
                day_start_msc=day_start_msc,
                drift_cutoff_msc=drift_cutoff_msc,
            )
        else:
            today_r, today_cnt, sl_drift_30d = 0.0, 0, _empty_sl_drift_with_badge()

    return {
        "flow_id": fid,
        "symbol": sym,
        "engine": desc["engine"],
        "poi_kind": poi_kind,
        "enabled": eff_enabled,
        "requested_mode": req_mode,
        "timeframes": {
            "trigger_tf": eff_trig,
            "setup_tf": eff_setup,
            "macro_tf": eff_macro,
            "htf_bias_tf": eff_htf_bias,
        },
        "key_params": {
            "swing_left": eff_sw,
            "displacement_mult": eff_disp,
            "buffer_atr_mult": eff_buf,
            "primary_rr": eff_rr,
            "max_chase_atr": eff_chase,
            "align_setup_bias": eff_align,
            "london_ny_only": eff_lon_ny,
        },
        "config_sources": sources,
        "open_positions": open_pos,
        "today_realized_r_est": today_r,
        "today_closed_count": today_cnt,
        "sl_drift_30d": sl_drift_30d,
    }


def _build_experimental_flow_entry(
    desc: dict[str, Any],
    base_root: Path,
    main_db: Path,
    day_start_msc: int,
    drift_cutoff_msc: int,
    *,
    catalog: dict[str, dict[str, Any]] | None = None,
    shared_snapshot: dict[str, Any] | None = None,
) -> dict[str, Any]:
    fid = desc["flow_id"]
    base_cfg: ExperimentalFlowConfig = desc["base_config"]
    eff_cfg: ExperimentalFlowConfig = desc["effective_config"]
    json_ov: dict[str, Any] | None = desc["json_override"]
    db_ov: dict[str, Any] | None = desc["db_override"]
    base_d = asdict(base_cfg)

    sources = {
        "enabled": _resolve_exp_param_source("enabled", base_d["enabled"], json_ov, db_ov),
        "requested_mode": _resolve_exp_param_source("live_mode", base_d["live_mode"], json_ov, db_ov),
        "trigger_tf": _resolve_exp_param_source("trigger_tf", base_d["trigger_tf"], json_ov, db_ov),
        "setup_tf": _resolve_exp_param_source("setup_tf", base_d["setup_tf"], json_ov, db_ov),
        "macro_tf": _resolve_exp_param_source("macro_tf", base_d["macro_tf"], json_ov, db_ov),
        "htf_bias_tf": _resolve_exp_param_source("htf_bias_tf", base_d["htf_bias_tf"], json_ov, db_ov),
        "swing_left": _resolve_exp_param_source("swing_left", base_d["swing_left"], json_ov, db_ov),
        "displacement_mult": _resolve_exp_param_source("displacement_mult", base_d["displacement_mult"], json_ov, db_ov),
        "buffer_atr_mult": _resolve_exp_param_source("buffer_atr_mult", base_d["buffer_atr_mult"], json_ov, db_ov),
        "primary_rr": _resolve_exp_param_source("primary_rr", base_d["primary_rr"], json_ov, db_ov),
        "max_chase_atr": _resolve_exp_param_source("max_chase_atr", base_d["max_chase_atr"], json_ov, db_ov),
        "align_setup_bias": _resolve_exp_param_source("align_setup_bias", base_d["align_setup_bias"], json_ov, db_ov),
        "london_ny_only": _resolve_exp_param_source("london_ny_only", base_d["london_ny_only"], json_ov, db_ov),
    }

    req_mode = "LIVE" if bool(eff_cfg.live_mode) else "PAPER"
    open_pos = check_open_positions_for_flow(
        fid,
        root_dir=base_root,
        catalog=catalog,
        shared_snapshot=shared_snapshot,
    )

    if req_mode == "LIVE":
        today_r, today_cnt, sl_drift_30d = _compute_today_stats_for_flow(
            db_path=main_db,
            is_shared_db=True,
            flow_symbol=eff_cfg.symbol,
            matching_origins=desc["matching_origins"],
            fallback_balance=float(eff_cfg.initial_balance),
            day_start_msc=day_start_msc,
            drift_cutoff_msc=drift_cutoff_msc,
            shared_snapshot=shared_snapshot,
        )
    else:
        iso_candidates = _resolve_isolated_db_candidates(base_root, desc)
        if iso_candidates:
            iso_db = next((p for p in iso_candidates if p.exists() and p != main_db), iso_candidates[0])
            today_r, today_cnt, sl_drift_30d = _compute_today_stats_for_flow(
                db_path=iso_db,
                is_shared_db=False,
                flow_symbol=eff_cfg.symbol,
                matching_origins=desc["matching_origins"],
                fallback_balance=float(eff_cfg.initial_balance),
                day_start_msc=day_start_msc,
                drift_cutoff_msc=drift_cutoff_msc,
            )
        else:
            today_r, today_cnt, sl_drift_30d = 0.0, 0, _empty_sl_drift_with_badge()

    return {
        "flow_id": fid,
        "symbol": eff_cfg.symbol,
        "engine": "experimental",
        "poi_kind": eff_cfg.poi_kind,
        "enabled": bool(eff_cfg.enabled),
        "requested_mode": req_mode,
        "timeframes": {
            "trigger_tf": eff_cfg.trigger_tf,
            "setup_tf": eff_cfg.setup_tf,
            "macro_tf": eff_cfg.macro_tf,
            "htf_bias_tf": eff_cfg.htf_bias_tf,
        },
        "key_params": {
            "swing_left": int(eff_cfg.swing_left),
            "displacement_mult": float(eff_cfg.displacement_mult),
            "buffer_atr_mult": float(eff_cfg.buffer_atr_mult),
            "primary_rr": float(eff_cfg.primary_rr),
            "max_chase_atr": float(eff_cfg.max_chase_atr),
            "align_setup_bias": bool(eff_cfg.align_setup_bias),
            "london_ny_only": bool(eff_cfg.london_ny_only),
        },
        "config_sources": sources,
        "open_positions": open_pos,
        "today_realized_r_est": today_r,
        "today_closed_count": today_cnt,
        "sl_drift_30d": sl_drift_30d,
    }


def get_flows_roster_ssot(*, root_dir: Path | None = None) -> dict[str, Any]:
    base_root = resolve_root_dir(root_dir)
    main_db = (base_root / "data" / "paper_trading.sqlite3").resolve()
    now_utc = datetime.now(timezone.utc)
    day_start_utc = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)
    day_start_msc = int(day_start_utc.timestamp() * 1000)
    drift_cutoff_msc = int((now_utc - timedelta(days=SL_DRIFT_LOOKBACK_DAYS)).timestamp() * 1000)

    catalog = get_flow_catalog_descriptors(base_root)
    eff_cutoff_msc = min(day_start_msc, drift_cutoff_msc)
    shared_snapshot = _preload_shared_db_snapshot_readonly(main_db, base_root, eff_cutoff_msc=eff_cutoff_msc)
    sym_states = shared_snapshot["sym_states"] if shared_snapshot is not None else _read_symbol_auto_states_readonly(main_db)
    eff_snapshot = resolve_effective_config_snapshot(db_path=main_db, root_dir=base_root)
    eff_configs = eff_snapshot.configs
    data_dir = (base_root / "data").resolve()
    storage_identities = []
    for desc in catalog.values():
        ident = resolve_flow_storage_identity(
            str(desc["symbol"]),
            str(desc["flow_id"]),
            data_dir,
            effective_configs=eff_configs,
        )
        if ident is not None:
            storage_identities.append(ident)
    raw_collisions = find_storage_collisions(storage_identities)
    storage_collisions = {
        k: [list(item) for item in v] for k, v in raw_collisions.items()
    }

    flows_out: dict[str, dict[str, Any]] = {}
    live_count = 0
    paper_count = 0
    unique_open_keys: set[tuple[str, str]] = set()
    creeping_sl_flows: list[str] = []
    watch_sl_flows: list[str] = []

    for fid, desc in catalog.items():
        if desc["engine"] in ("core_slot_1", "core_slot_2"):
            entry = _build_core_flow_entry(
                desc,
                sym_states.get(desc["symbol"].upper()),
                base_root,
                main_db,
                day_start_msc,
                drift_cutoff_msc,
                catalog=catalog,
                shared_snapshot=shared_snapshot,
            )
            eff_flow = eff_snapshot.get(fid)
            if eff_flow is not None:
                entry["ignored_override_keys"] = list(eff_flow.ignored_override_keys)
        else:
            entry = _build_experimental_flow_entry(
                desc,
                base_root,
                main_db,
                day_start_msc,
                drift_cutoff_msc,
                catalog=catalog,
                shared_snapshot=shared_snapshot,
            )
            eff_flow = eff_snapshot.get(fid)
            if eff_flow is not None:
                entry["ignored_override_keys"] = list(eff_flow.ignored_override_keys)

        flows_out[fid] = entry
        if entry["requested_mode"] == "LIVE":
            live_count += 1
        else:
            paper_count += 1
        for pos in entry["open_positions"]:
            unique_open_keys.add((str(pos["db_file"]), str(pos["position_id"])))
        if entry["enabled"]:
            d_st = entry["sl_drift_30d"]
            if bool(d_st.get("alert")):
                creeping_sl_flows.append(fid)
            elif d_st.get("drift_status") == "WATCH":
                watch_sl_flows.append(fid)

    return {
        "generated_at_utc": now_utc.replace(microsecond=0).isoformat(),
        "live_count": live_count,
        "paper_count": paper_count,
        "total_open_positions": len(unique_open_keys),
        "creeping_sl_flows": creeping_sl_flows,
        "watch_sl_flows": watch_sl_flows,
        "effective_config": {
            "schema_version": eff_snapshot.schema_version,
            "config_hash": eff_snapshot.config_hash,
            "degraded": eff_snapshot.degraded,
            "degraded_reasons": list(eff_snapshot.degraded_reasons),
        },
        "storage_collisions": storage_collisions,
        "flows": flows_out,
    }

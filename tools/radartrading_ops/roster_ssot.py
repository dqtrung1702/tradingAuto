from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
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
)
from app.experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    ExperimentalFlowConfig,
    _load_legacy_json_flow_overrides,
    _merge_flow_config,
    read_db_flow_overrides_readonly,
)
from app.sl_drift import compute_rolling_sl_drift, format_sl_drift_badge
from app.smc_risk import classify_close_outcome

DEFAULT_WORKSPACE_ROOT = Path(__file__).resolve().parents[2]
SL_DRIFT_LOOKBACK_DAYS = 30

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
    merged_ov = {**json_ov, **db_ov}

    catalog = _core_flow_descriptors()
    for base_cfg in DEFAULT_EXPERIMENTAL_FLOWS:
        fid = base_cfg.flow_id.upper()
        eff_cfg = _merge_flow_config(base_cfg, merged_ov.get(fid))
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


def _read_open_positions_from_db(
    db_path: Path,
    base_root: Path,
    *,
    is_shared_db: bool,
    flow_id: str,
    flow_symbol: str,
    matching_origins: set[str],
) -> list[dict[str, Any]]:
    conn = _connect_readonly(db_path)
    if conn is None:
        return []
    try:
        tables = _table_names(conn)
        origins_map = _read_origins_map(conn, tables)
        seen_ids: set[str] = set()
        results: list[dict[str, Any]] = []
        db_label = _format_db_label(db_path, base_root)
        default_iso_origin = f"auto_{flow_id.lower()}"

        for pos_tbl in ("open_positions", "paper_positions"):
            if pos_tbl not in tables:
                continue
            cols = {str(r["name"]) for r in conn.execute(f"PRAGMA table_info({pos_tbl})").fetchall()}
            if "position_id" not in cols:
                continue
            rows = conn.execute(f"SELECT * FROM {pos_tbl}").fetchall()
            for r in rows:
                pid = str(r["position_id"] or "").strip()
                if not pid or pid in seen_ids:
                    continue
                row_keys = set(r.keys())
                sym = str(r["symbol"] if "symbol" in row_keys and r["symbol"] is not None else flow_symbol).strip()
                inline_orig = str(r["origin"]).strip() if ("origin" in row_keys and r["origin"] is not None) else ""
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
                        "side": str(r["side"] if "side" in row_keys and r["side"] is not None else "").lower(),
                        "volume": float(r["volume"]) if ("volume" in row_keys and r["volume"] is not None) else 0.0,
                        "entry_price": float(r["entry_price"]) if ("entry_price" in row_keys and r["entry_price"] is not None) else 0.0,
                        "stop_loss": float(r["stop_loss"]) if ("stop_loss" in row_keys and r["stop_loss"] is not None) else 0.0,
                        "take_profit": float(r["take_profit"]) if ("take_profit" in row_keys and r["take_profit"] is not None) else 0.0,
                        "origin": orig or default_iso_origin,
                    }
                )
        return results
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
) -> list[dict[str, Any]]:
    fid = str(flow_id or "").strip().upper()
    base_root = resolve_root_dir(root_dir)
    catalog = get_flow_catalog_descriptors(base_root)
    if fid not in catalog:
        raise ValueError(f"Unknown flow_id: {fid!r}")

    desc = catalog[fid]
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


def _read_account_balance_readonly(conn: sqlite3.Connection, tables: set[str], fallback_balance: float) -> float:
    if "live_session_checkpoints" in tables:
        row = conn.execute(
            "SELECT equity, balance FROM live_session_checkpoints ORDER BY boundary_msc DESC, recorded_at_msc DESC LIMIT 1"
        ).fetchone()
        if row is not None:
            for col in ("equity", "balance"):
                try:
                    val = float(row[col])
                    if val > 0:
                        return val
                except (TypeError, ValueError):
                    continue
    if "paper_account" in tables:
        row = conn.execute("SELECT balance FROM paper_account WHERE id = 1").fetchone()
        if row is not None:
            try:
                val = float(row["balance"])
                if val > 0:
                    return val
            except (TypeError, ValueError):
                pass
    return float(fallback_balance)


def _empty_sl_drift_with_badge() -> dict[str, Any]:
    d = compute_rolling_sl_drift([], include_daily_series=False)
    d["badge"] = format_sl_drift_badge(d)
    return d


def _compute_today_stats_for_flow(
    *,
    db_path: Path,
    is_shared_db: bool,
    flow_symbol: str,
    matching_origins: set[str],
    fallback_balance: float,
    day_start_msc: int,
    drift_cutoff_msc: int | None = None,
) -> tuple[float, int, dict[str, Any]]:
    conn = _connect_readonly(db_path)
    if conn is None:
        return 0.0, 0, _empty_sl_drift_with_badge()
    try:
        tables = _table_names(conn)
        origins_map = _read_origins_map(conn, tables)
        ref_balance = _read_account_balance_readonly(conn, tables, fallback_balance)
        one_r = max(ref_balance * float(TRADE_RISK_FRACTION), 1e-9)

        eff_cutoff_msc = min(day_start_msc, drift_cutoff_msc) if drift_cutoff_msc is not None else day_start_msc
        seen_ids: set[str] = set()
        total_r = 0.0
        closed_cnt = 0
        drift_records: list[dict[str, Any]] = []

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
            for r in rows:
                row_keys = set(r.keys())
                pid = str(r["position_id"] if "position_id" in row_keys and r["position_id"] is not None else "").strip()
                if pid and pid in seen_ids:
                    continue
                sym = str(r["symbol"] if "symbol" in row_keys and r["symbol"] is not None else flow_symbol).strip()
                if sym and sym.upper() != flow_symbol.upper():
                    continue
                inline_orig = str(r["origin"]).strip() if ("origin" in row_keys and r["origin"] is not None) else ""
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
                pnl_val = float(r["realized_pnl"]) if ("realized_pnl" in row_keys and r["realized_pnl"] is not None) else 0.0

                if "outcome" in row_keys and r["outcome"] is not None and str(r["outcome"]).strip():
                    sem_outcome = str(r["outcome"]).strip().upper()
                else:
                    side_s = str(r["side"] if "side" in row_keys and r["side"] is not None else "").strip().lower()
                    entry_px = (
                        float(r["entry_price"])
                        if ("entry_price" in row_keys and r["entry_price"] is not None)
                        else (float(r["entry"]) if ("entry" in row_keys and r["entry"] is not None) else 0.0)
                    )
                    sl_px = (
                        float(r["stop_loss"])
                        if ("stop_loss" in row_keys and r["stop_loss"] is not None)
                        else (float(r["sl"]) if ("sl" in row_keys and r["sl"] is not None) else 0.0)
                    )
                    reason_s = str(r["reason"] if "reason" in row_keys and r["reason"] is not None else "manual").strip().lower()
                    sem_outcome = classify_close_outcome(
                        reason_s,
                        Decimal(str(pnl_val)),
                        side=side_s,
                        entry_price=entry_px,
                        stop_loss=sl_px,
                        symbol=sym or flow_symbol,
                    ).upper()

                if drift_cutoff_msc is None or cl_msc >= drift_cutoff_msc:
                    drift_records.append({"closed_at_msc": cl_msc, "outcome": sem_outcome})

                if cl_msc >= day_start_msc:
                    closed_cnt += 1
                    if "r_mult" in row_keys and r["r_mult"] is not None:
                        total_r += float(r["r_mult"])
                    elif "realized_pnl" in row_keys and r["realized_pnl"] is not None:
                        total_r += pnl_val / one_r

        sl_drift = compute_rolling_sl_drift(
            drift_records,
            time_key="closed_at_msc",
            outcome_key="outcome",
            include_daily_series=False,
        )
        sl_drift["badge"] = format_sl_drift_badge(sl_drift)
        return round(total_r, 3), closed_cnt, sl_drift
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
    if not isinstance(db_ov, dict) and isinstance(json_ov, dict) and raw_key in json_ov:
        if not _values_equal(json_ov[raw_key], default_val):
            return "json_seed"
    return "code_default"


def _resolve_core_param_source(row: dict[str, Any] | None, col_name: str | None, eff_val: Any, default_val: Any) -> str:
    if row is None or col_name is None or col_name not in row or row[col_name] is None:
        return "code_default"
    if not _values_equal(eff_val, default_val):
        return "sqlite_override"
    return "code_default"


def _build_core_flow_entry(
    desc: dict[str, Any],
    row: dict[str, Any] | None,
    base_root: Path,
    main_db: Path,
    day_start_msc: int,
    drift_cutoff_msc: int,
) -> dict[str, Any]:
    fid = desc["flow_id"]
    sym = desc["symbol"]
    slot = desc["slot"]
    prof = desc["profile"]

    if slot == 1:
        def_enabled = bool(prof.enable_luong_1)
        raw_en = bool(int(row["enabled"])) if (row and row.get("enabled") is not None) else def_enabled
        eff_enabled = raw_en and def_enabled

        def_live = bool(prof.l1_live_mode) and def_enabled
        raw_live = bool(int(row["l1_live_mode"])) if (row and row.get("l1_live_mode") is not None) else bool(prof.l1_live_mode)
        eff_live = raw_live and def_enabled

        l1_comp = bool(getattr(prof, "l1_composite_poi", False))
        def_ob_only = bool(prof.l1_ob_only)
        eff_ob_only = bool(int(row["l1_ob_only"])) if (row and row.get("l1_ob_only") is not None) else def_ob_only
        poi_kind = "composite_poi" if l1_comp else ("ob_only" if eff_ob_only else "ob_and_fvg")

        def_trig, def_setup, def_macro = prof.trigger_tf, prof.setup_tf, prof.macro_tf
        eff_trig = str(row["trigger_tf"]) if (row and row.get("trigger_tf")) else def_trig
        eff_setup = str(row["setup_tf"]) if (row and row.get("setup_tf")) else def_setup
        eff_macro = str(row["macro_tf"]) if (row and row.get("macro_tf")) else def_macro

        def_sw = int(prof.default_swing_left)
        eff_sw = int(row["swing_left"]) if (row and row.get("swing_left") is not None) else def_sw

        def_disp = float(prof.default_displacement_mult)
        eff_disp = float(row["displacement_mult"]) if (row and row.get("displacement_mult") is not None) else def_disp

        def_buf = float(prof.default_buffer_atr_mult)
        eff_buf = float(row["buffer_atr_mult"]) if (row and row.get("buffer_atr_mult") is not None) else def_buf

        def_rr = float(prof.default_primary_rr or PRIMARY_RR)
        eff_rr = float(row["primary_rr"]) if (row and row.get("primary_rr") is not None) else def_rr

        def_chase = float(prof.l1_default_max_chase_atr if prof.l1_default_max_chase_atr is not None else L1_MAX_CHASE_ATR)
        eff_chase = float(row["max_chase_atr"]) if (row and row.get("max_chase_atr") is not None) else def_chase

        def_align = bool(prof.l1_align_setup)
        eff_align = bool(int(row["l1_align_setup"])) if (row and row.get("l1_align_setup") is not None) else def_align

        def_lon_ny = bool(prof.l1_london_ny_only)
        eff_lon_ny = bool(int(row["l1_london_ny_only"])) if (row and row.get("l1_london_ny_only") is not None) else def_lon_ny

        sources = {
            "enabled": _resolve_core_param_source(row, "enabled", eff_enabled, def_enabled),
            "requested_mode": _resolve_core_param_source(row, "l1_live_mode", eff_live, def_live),
            "trigger_tf": _resolve_core_param_source(row, "trigger_tf", eff_trig, def_trig),
            "setup_tf": _resolve_core_param_source(row, "setup_tf", eff_setup, def_setup),
            "macro_tf": _resolve_core_param_source(row, "macro_tf", eff_macro, def_macro),
            "htf_bias_tf": "code_default",
            "swing_left": _resolve_core_param_source(row, "swing_left", eff_sw, def_sw),
            "displacement_mult": _resolve_core_param_source(row, "displacement_mult", eff_disp, def_disp),
            "buffer_atr_mult": _resolve_core_param_source(row, "buffer_atr_mult", eff_buf, def_buf),
            "primary_rr": _resolve_core_param_source(row, "primary_rr", eff_rr, def_rr),
            "max_chase_atr": _resolve_core_param_source(row, "max_chase_atr", eff_chase, def_chase),
            "align_setup_bias": _resolve_core_param_source(row, "l1_align_setup", eff_align, def_align),
            "london_ny_only": _resolve_core_param_source(row, "l1_london_ny_only", eff_lon_ny, def_lon_ny),
        }
    else:
        def_enabled = bool(prof.enable_luong_2)
        raw_en = bool(int(row["l2_enabled"])) if (row and row.get("l2_enabled") is not None) else def_enabled
        eff_enabled = raw_en and def_enabled

        def_live = bool(prof.l2_live_mode) and def_enabled
        raw_live = bool(int(row["l2_live_mode"])) if (row and row.get("l2_live_mode") is not None) else bool(prof.l2_live_mode)
        eff_live = raw_live and def_enabled

        poi_kind = "sfp_sweep"

        def_trig = str(prof.l2_trigger_tf or prof.trigger_tf)
        def_setup = str(prof.l2_setup_tf or prof.setup_tf)
        def_macro = str(prof.l2_macro_tf or prof.macro_tf)
        eff_trig = str(row["l2_trigger_tf"]) if (row and row.get("l2_trigger_tf")) else def_trig
        eff_setup = str(row["l2_setup_tf"]) if (row and row.get("l2_setup_tf")) else def_setup
        eff_macro = str(row["l2_macro_tf"]) if (row and row.get("l2_macro_tf")) else def_macro

        def_sw = int(prof.l2_default_swing_left or prof.default_swing_left)
        eff_sw = int(row["l2_swing_left"]) if (row and row.get("l2_swing_left") is not None) else def_sw

        def_disp = float(prof.default_displacement_mult)
        eff_disp = float(row["displacement_mult"]) if (row and row.get("displacement_mult") is not None) else def_disp

        def_buf = float(prof.l2_default_buffer_atr_mult or prof.default_buffer_atr_mult)
        eff_buf = float(row["l2_buffer_atr_mult"]) if (row and row.get("l2_buffer_atr_mult") is not None) else def_buf

        def_rr = float(prof.l2_default_primary_rr or PRIMARY_RR)
        eff_rr = float(row["l2_primary_rr"]) if (row and row.get("l2_primary_rr") is not None) else def_rr

        eff_chase = None

        def_align = not bool(prof.allow_l2_counter_setup)
        eff_align = (not bool(int(row["l2_allow_counter_setup"]))) if (row and row.get("l2_allow_counter_setup") is not None) else def_align

        def_lon_ny = bool(prof.l2_london_ny_only)
        eff_lon_ny = def_lon_ny

        sources = {
            "enabled": _resolve_core_param_source(row, "l2_enabled", eff_enabled, def_enabled),
            "requested_mode": _resolve_core_param_source(row, "l2_live_mode", eff_live, def_live),
            "trigger_tf": _resolve_core_param_source(row, "l2_trigger_tf", eff_trig, def_trig),
            "setup_tf": _resolve_core_param_source(row, "l2_setup_tf", eff_setup, def_setup),
            "macro_tf": _resolve_core_param_source(row, "l2_macro_tf", eff_macro, def_macro),
            "htf_bias_tf": "code_default",
            "swing_left": _resolve_core_param_source(row, "l2_swing_left", eff_sw, def_sw),
            "displacement_mult": _resolve_core_param_source(row, "displacement_mult", eff_disp, def_disp),
            "buffer_atr_mult": _resolve_core_param_source(row, "l2_buffer_atr_mult", eff_buf, def_buf),
            "primary_rr": _resolve_core_param_source(row, "l2_primary_rr", eff_rr, def_rr),
            "max_chase_atr": "code_default",
            "align_setup_bias": _resolve_core_param_source(row, "l2_allow_counter_setup", eff_align, def_align),
            "london_ny_only": "code_default",
        }

    req_mode = "LIVE" if eff_live else "PAPER"
    open_pos = check_open_positions_for_flow(fid, root_dir=base_root)

    if req_mode == "LIVE":
        today_r, today_cnt, sl_drift_30d = _compute_today_stats_for_flow(
            db_path=main_db,
            is_shared_db=True,
            flow_symbol=sym,
            matching_origins=desc["matching_origins"],
            fallback_balance=float(FLOW_PAPER_INITIAL_BALANCE),
            day_start_msc=day_start_msc,
            drift_cutoff_msc=drift_cutoff_msc,
        )
    else:
        iso_candidates = _resolve_isolated_db_candidates(base_root, desc)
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
            "htf_bias_tf": None,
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
    open_pos = check_open_positions_for_flow(fid, root_dir=base_root)

    if req_mode == "LIVE":
        today_r, today_cnt, sl_drift_30d = _compute_today_stats_for_flow(
            db_path=main_db,
            is_shared_db=True,
            flow_symbol=eff_cfg.symbol,
            matching_origins=desc["matching_origins"],
            fallback_balance=float(eff_cfg.initial_balance),
            day_start_msc=day_start_msc,
            drift_cutoff_msc=drift_cutoff_msc,
        )
    else:
        iso_candidates = _resolve_isolated_db_candidates(base_root, desc)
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
    sym_states = _read_symbol_auto_states_readonly(main_db)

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
            )
        else:
            entry = _build_experimental_flow_entry(
                desc,
                base_root,
                main_db,
                day_start_msc,
                drift_cutoff_msc,
            )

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
        "flows": flows_out,
    }

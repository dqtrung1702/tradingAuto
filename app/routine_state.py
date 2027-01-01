from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

from .configs import (
    CENT_ACCOUNT_CURRENCIES,
    FLOW_PAPER_INITIAL_BALANCE,
    core_slot_flow_id,
    core_slot_matching_origins,
    get_symbol_profile,
    normalize_closed_trade_pnl,
)
from .experimental_flows import (
    load_all_flow_overrides,
    resolve_effective_flow_configs,
)
from .smc_risk import classify_close_outcome
from .sl_drift import compute_rolling_sl_drift, format_sl_drift_badge
from . import tuning_journal

HCM = ZoneInfo("Asia/Ho_Chi_Minh")
ROOT_DIR = (
    Path(os.getenv("RADAR_WORKSPACE_DIR")).resolve()
    if os.getenv("RADAR_WORKSPACE_DIR")
    else Path(__file__).resolve().parent.parent
)
DEFAULT_ROUTINE_STATE_PATH = ROOT_DIR / "data" / "routine_context_state.json"
NON_STRATEGY_HASH_KEYS: frozenset[str] = frozenset(
    {"flow_id", "name", "db_path", "initial_balance", "enabled", "live_mode"}
)
NON_STRATEGY_EPOCH_PARAMS: frozenset[str] = frozenset(
    {
        "flow_id",
        "name",
        "db_path",
        "initial_balance",
        "enabled",
        "l2_enabled",
        "live_mode",
        "l1_live_mode",
        "l2_live_mode",
        "execution_mode",
        "requested_mode",
        "timeframe_preset",
        "l2_timeframe_preset",
    }
)


def _flow_strategy_hash(config_dict: dict[str, Any]) -> str:
    norm = json.loads(json.dumps(config_dict, ensure_ascii=False, sort_keys=True, default=str))
    view = {k: norm[k] for k in sorted(norm) if k not in NON_STRATEGY_HASH_KEYS}
    payload = json.dumps(view, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def _resolve_param_change_target_flows(row: dict[str, Any]) -> list[str]:
    raw_flow = str(row.get("flow") or "").strip().upper()
    sym = str(row.get("symbol") or "").strip().upper()
    param = str(row.get("param") or "").strip()
    if raw_flow:
        if raw_flow == "L1" and sym:
            return [core_slot_flow_id(sym, 1)]
        if raw_flow == "L2" and sym:
            return [core_slot_flow_id(sym, 2)]
        return [raw_flow]
    if not sym:
        return []
    try:
        sprof = get_symbol_profile(sym)
    except Exception:
        return []
    if sprof is None:
        return []
    if param.startswith("l2_"):
        return [core_slot_flow_id(sym, 2)] if sprof.enable_luong_2 else []
    if param in ("max_penetration_atr", "min_wick_body_ratio", "eqh_tolerance_atr"):
        out: list[str] = []
        if sprof.enable_luong_1:
            out.append(core_slot_flow_id(sym, 1))
        if sprof.enable_luong_2:
            out.append(core_slot_flow_id(sym, 2))
        return out
    if sprof.enable_luong_1:
        return [core_slot_flow_id(sym, 1)]
    if sprof.enable_luong_2:
        return [core_slot_flow_id(sym, 2)]
    return []


def resolve_flow_strategy_epochs_readonly(
    root_dir: Path | None = None,
    *,
    cutoff_utc: datetime | None = None,
) -> dict[str, dict[str, Any]]:
    root = Path(root_dir).resolve() if root_dir is not None else ROOT_DIR
    eff_cutoff = _coerce_utc_dt(cutoff_utc) if cutoff_utc is not None else None
    epochs: dict[str, dict[str, Any]] = {}

    def _record(fid: str, ts: datetime | None, source: str) -> None:
        if not fid or fid == "ALL" or ts is None:
            return
        if eff_cutoff is not None and ts < eff_cutoff:
            return
        cur = epochs.get(fid)
        if cur is None or ts > cur["epoch_utc"]:
            epochs[fid] = {"epoch_utc": ts, "source": source}

    for row in _read_jsonl(root / "data" / "tuning" / "param_changes.jsonl"):
        param = str(row.get("param") or "").strip()
        if not param or param in NON_STRATEGY_EPOCH_PARAMS:
            continue
        if "old" in row and "new" in row and row.get("old") == row.get("new"):
            continue
        ts = _parse_iso_utc(row.get("logged_at"))
        for fid in _resolve_param_change_target_flows(row):
            _record(fid, ts, f"param_change:{param}")

    for entry in _read_jsonl(root / "data" / "research" / "research_journal.jsonl"):
        if str(entry.get("verdict") or "").upper() != "ADOPTED" or not bool(entry.get("applied")):
            continue
        if str(entry.get("kind") or "").lower() == "parity_investigation":
            continue
        raw_flows = [str(f).strip().upper() for f in (entry.get("flows") or []) if str(f).strip()]
        if not raw_flows or "ALL" in raw_flows:
            continue
        ts = _parse_iso_utc(entry.get("logged_at_utc"))
        has_ck_field = "config_changed_keys" in entry and isinstance(entry.get("config_changed_keys"), dict)
        ck_map = entry.get("config_changed_keys") if has_ck_field else {}
        hashes_map = entry.get("config_hash") if isinstance(entry.get("config_hash"), dict) else {}
        before_map = entry.get("config_before") if isinstance(entry.get("config_before"), dict) else {}
        for fid in raw_flows:
            if has_ck_field:
                changed_keys = [
                    k for k in (ck_map.get(fid) or []) if str(k) not in NON_STRATEGY_EPOCH_PARAMS
                ]
                if not changed_keys:
                    b_cfg = before_map.get(fid)
                    e_hash = hashes_map.get(fid)
                    if not (isinstance(b_cfg, dict) and e_hash and _flow_strategy_hash(b_cfg) != str(e_hash)):
                        continue
            _record(fid, ts, f"journal:{entry.get('id') or 'adopted'}")

    for row in _read_jsonl(root / "data" / "tuning" / "config_ledger.jsonl"):
        fid = str(row.get("flow_id") or row.get("flow") or "").strip().upper()
        if not fid or not bool(row.get("strategy_changed")):
            continue
        old_h = str(row.get("old_hash") or "").strip()
        new_h = str(row.get("new_hash") or "").strip()
        if old_h and new_h and old_h == new_h:
            continue
        raw_ck = row.get("changed_keys")
        if isinstance(raw_ck, dict):
            ck_names = [str(k) for k in raw_ck.keys()]
        elif isinstance(raw_ck, list):
            ck_names = [str(k) for k in raw_ck]
        else:
            ck_names = []
        epoch_keys = [k for k in ck_names if k and k not in NON_STRATEGY_EPOCH_PARAMS]
        if ck_names and not epoch_keys:
            continue
        ts = _parse_iso_utc(row.get("logged_at_utc") or row.get("logged_at"))
        raw_ms = row.get("time_msc")
        if ts is None and raw_ms is not None and not isinstance(raw_ms, bool):
            try:
                t_ms = int(float(raw_ms))
                if t_ms > 0:
                    ts = datetime.fromtimestamp(t_ms / 1000.0, tz=timezone.utc)
            except (TypeError, ValueError, OverflowError, OSError):
                ts = None
        label = epoch_keys[0] if epoch_keys else str(row.get("actor") or "update")
        _record(fid, ts, f"config_ledger:{label}")

    return epochs


def session_vn(dt_utc: datetime) -> str:
    vn_hour = dt_utc.astimezone(HCM).hour
    if 7 <= vn_hour < 14:
        return "Phiên Á (07-14h)"
    if 14 <= vn_hour < 19:
        return "Phiên Âu (14-19h)"
    return "Phiên Mỹ (19-07h)"


def _coerce_utc_dt(dt: datetime | None) -> datetime:
    if dt is None:
        return datetime.now(timezone.utc)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _atomic_write_text(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.parent / f".{target.name}.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}.tmp"
    try:
        tmp_path.write_text(content, encoding="utf-8")
        last_err: OSError | None = None
        for attempt in range(6):
            try:
                os.replace(tmp_path, target)
                last_err = None
                break
            except PermissionError as exc:
                last_err = exc
                time.sleep(0.015 * (attempt + 1))
        if last_err is not None:
            raise last_err
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def _parse_iso_utc(raw: Any) -> datetime | None:
    if not raw:
        return None
    try:
        s = str(raw).strip()
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    except Exception:
        return None


def _connect_readonly(db_path: Path) -> sqlite3.Connection | None:
    if not db_path.exists():
        return None
    uri = f"file:{quote(db_path.resolve().as_posix(), safe='/:')}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    return conn


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    try:
        with path.open("r", encoding="utf-8") as fh:
            for raw in fh:
                line = raw.strip()
                if not line:
                    continue
                try:
                    item = json.loads(line)
                    if isinstance(item, dict):
                        rows.append(item)
                except json.JSONDecodeError:
                    continue
    except Exception:
        return []
    return rows


def load_live_params_readonly(db_path: Path, symbol: str) -> dict[str, Any]:
    sprof = get_symbol_profile(symbol)
    out: dict[str, Any] = {
        "enabled": bool(sprof.enable_luong_1),
        "trigger_tf": sprof.trigger_tf,
        "setup_tf": sprof.setup_tf,
        "macro_tf": sprof.macro_tf,
        "displacement_mult": float(sprof.default_displacement_mult),
        "buffer_atr_mult": float(sprof.default_buffer_atr_mult),
        "swing_left": int(sprof.default_swing_left),
        "max_penetration_atr": float(sprof.default_max_penetration_atr),
        "min_wick_body_ratio": float(sprof.default_min_wick_body_ratio),
        "eqh_tolerance_atr": float(sprof.default_eqh_tolerance_atr),
        "l1_live_mode": bool(sprof.l1_live_mode) and bool(sprof.enable_luong_1),
        "l2_enabled": bool(sprof.enable_luong_2),
        "l2_trigger_tf": str(sprof.l2_trigger_tf or sprof.trigger_tf),
        "l2_setup_tf": str(sprof.l2_setup_tf or sprof.setup_tf),
        "l2_macro_tf": str(sprof.l2_macro_tf or sprof.macro_tf),
        "l2_buffer_atr_mult": float(sprof.l2_default_buffer_atr_mult),
        "l2_swing_left": int(sprof.l2_default_swing_left),
        "l2_live_mode": bool(sprof.l2_live_mode) and bool(sprof.enable_luong_2),
    }
    conn = _connect_readonly(db_path)
    if conn is None:
        return out
    try:
        tables = {
            r["name"]
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        row = None
        if "paper_symbol_auto_state" in tables:
            row = conn.execute(
                "SELECT * FROM paper_symbol_auto_state WHERE UPPER(symbol) = UPPER(?)",
                (symbol.strip(),),
            ).fetchone()
        if row is None:
            return out
        out["_has_db_row"] = True
        keys = set(row.keys())
        for fld in (
            "trigger_tf",
            "setup_tf",
            "macro_tf",
            "l2_trigger_tf",
            "l2_setup_tf",
            "l2_macro_tf",
        ):
            if fld in keys and row[fld]:
                out[fld] = str(row[fld])
        for fld in (
            "displacement_mult",
            "buffer_atr_mult",
            "max_penetration_atr",
            "min_wick_body_ratio",
            "eqh_tolerance_atr",
            "l2_buffer_atr_mult",
        ):
            if fld in keys and row[fld] is not None:
                out[fld] = float(row[fld])
        for fld in ("swing_left", "l2_swing_left"):
            if fld in keys and row[fld] is not None:
                out[fld] = int(row[fld])
        if "enabled" in keys and row["enabled"] is not None:
            out["enabled"] = bool(int(row["enabled"]))
        if "l2_enabled" in keys and row["l2_enabled"] is not None:
            out["l2_enabled"] = bool(int(row["l2_enabled"]))
        if "l1_live_mode" in keys and row["l1_live_mode"] is not None:
            out["l1_live_mode"] = bool(int(row["l1_live_mode"]))
        if "l2_live_mode" in keys and row["l2_live_mode"] is not None:
            out["l2_live_mode"] = bool(int(row["l2_live_mode"]))
        if not bool(sprof.enable_luong_1):
            out["enabled"] = False
            out["l1_live_mode"] = False
        if not bool(sprof.enable_luong_2):
            out["l2_enabled"] = False
            out["l2_live_mode"] = False
        return out
    except Exception:
        return out
    finally:
        conn.close()


def load_closed_trades_readonly(
    db_path: Path,
    cutoff_msc: int,
    *,
    origins_filter: set[str] | None = None,
    default_origin: str = "legacy",
) -> list[dict[str, Any]]:
    conn = _connect_readonly(db_path)
    if conn is None:
        return []
    try:
        tables = {
            r["name"]
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        if "closed_trades" not in tables:
            return []
        is_isolated_paper = db_path.name.strip().lower() != "paper_trading.sqlite3"
        acct_ccy_hint: str | None = None
        if "paper_account" in tables:
            pa_cols = {
                str(c[1])
                for c in conn.execute("PRAGMA table_info(paper_account)").fetchall()
            }
            sel_pa = "SELECT balance" + (", currency" if "currency" in pa_cols else "") + " FROM paper_account WHERE id = 1"
            pa_row = conn.execute(sel_pa).fetchone()
            if pa_row is not None:
                if "currency" in pa_cols and pa_row["currency"]:
                    acct_ccy_hint = str(pa_row["currency"]).strip().upper()
                elif is_isolated_paper and pa_row["balance"] is not None:
                    try:
                        if Decimal(str(pa_row["balance"])) >= Decimal("500"):
                            acct_ccy_hint = "USC"
                    except Exception:
                        pass
        partial_done_map: dict[str, bool] = {}
        if "paper_position_lifecycle" in tables:
            lc_cols = {
                str(c[1])
                for c in conn.execute("PRAGMA table_info(paper_position_lifecycle)").fetchall()
            }
            if "partial_tp_done" in lc_cols:
                for r in conn.execute("SELECT position_id, partial_tp_done FROM paper_position_lifecycle").fetchall():
                    if r["partial_tp_done"]:
                        partial_done_map[str(r["position_id"])] = True
        close_notes_map: dict[str, str] = {}
        if "paper_trade_close_notes" in tables:
            for r in conn.execute("SELECT position_id, close_note FROM paper_trade_close_notes").fetchall():
                if r["close_note"]:
                    close_notes_map[str(r["position_id"])] = str(r["close_note"])
        origins: dict[str, str] = {}
        for owner_tbl in ("paper_position_owners", "position_origins"):
            if owner_tbl in tables:
                for r in conn.execute(f"SELECT position_id, origin FROM {owner_tbl}").fetchall():
                    origins[str(r["position_id"])] = str(r["origin"])
                break
        ct_cols = {
            str(c[1])
            for c in conn.execute("PRAGMA table_info(closed_trades)").fetchall()
        }
        pnl_ccy_col = ", pnl_currency" if "pnl_currency" in ct_cols else ""
        rows = conn.execute(
            f"SELECT position_id, symbol, side, volume, entry_price, stop_loss, take_profit, "
            f"opened_at_msc, exit_price, closed_at_msc, reason, realized_pnl{pnl_ccy_col} "
            f"FROM closed_trades WHERE closed_at_msc >= ? ORDER BY closed_at_msc ASC",
            (cutoff_msc,),
        ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            pid = str(r["position_id"])
            origin_val = origins.get(pid, default_origin)
            if origins_filter is not None and origin_val not in origins_filter:
                continue
            rk = set(r.keys())
            try:
                entry_dec = Decimal(str(r["entry_price"]))
                sl_dec = Decimal(str(r["stop_loss"]))
                tp_dec = Decimal(str(r["take_profit"]))
                exit_dec = Decimal(str(r["exit_price"]))
                vol_dec = Decimal(str(r["volume"]))
                if not all(d.is_finite() for d in (entry_dec, sl_dec, tp_dec, exit_dec, vol_dec)):
                    raise ValueError("non-finite decimal field")
                sym_str = str(r["symbol"]).strip()
                raw_pnl_ccy = r["pnl_currency"] if "pnl_currency" in rk else None
                pnl_usd_dec, pnl_usc_dec, eff_ccy = normalize_closed_trade_pnl(
                    r["realized_pnl"],
                    pnl_currency=raw_pnl_ccy,
                    symbol=sym_str,
                    entry_price=entry_dec,
                    exit_price=exit_dec,
                    volume=vol_dec,
                    is_isolated_paper=is_isolated_paper,
                    account_currency_hint=acct_ccy_hint if acct_ccy_hint in CENT_ACCOUNT_CURRENCIES else None,
                )
                side = str(r["side"])
                reason = str(r["reason"])
                outcome = classify_close_outcome(
                    reason,
                    pnl_usd_dec,
                    side=side,
                    entry_price=entry_dec,
                    stop_loss=sl_dec,
                    symbol=sym_str,
                    exit_price=exit_dec,
                    partial_tp_done=partial_done_map.get(pid, False),
                    close_note=close_notes_map.get(pid),
                )
                opened_msc = int(r["opened_at_msc"])
                closed_msc = int(r["closed_at_msc"])
                open_dt = datetime.fromtimestamp(opened_msc / 1000.0, tz=timezone.utc)
                close_dt = datetime.fromtimestamp(closed_msc / 1000.0, tz=timezone.utc)
            except (ValueError, ArithmeticError, TypeError, OverflowError, OSError) as exc:
                logger.warning("Bỏ qua closed_trade lỗi dữ liệu (%s) trong %s: %s", pid, db_path, exc)
                continue
            out.append(
                {
                    "position_id": pid,
                    "symbol": sym_str,
                    "side": side,
                    "volume": float(vol_dec),
                    "entry_price": float(entry_dec),
                    "stop_loss": float(sl_dec),
                    "take_profit": float(tp_dec),
                    "exit_price": float(exit_dec),
                    "opened_at": open_dt,
                    "closed_at": close_dt,
                    "hold_min": max(0.0, (closed_msc - opened_msc) / 60000.0),
                    "reason": reason,
                    "outcome": outcome,
                    "origin": origin_val,
                    "pnl_usd": float(pnl_usd_dec),
                    "pnl_usc": float(pnl_usc_dec),
                    "pnl_currency": eff_ccy,
                    "session": session_vn(open_dt),
                    "weekday": open_dt.astimezone(HCM).strftime("%a"),
                }
            )
        return out
    finally:
        conn.close()


def compute_group_stats(trades: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(trades)
    if n == 0:
        return {
            "n": 0,
            "wins": 0,
            "losses": 0,
            "be": 0,
            "wr": None,
            "pf": None,
            "payoff": None,
            "net_usd": 0.0,
            "net_usc": 0.0,
            "max_dd_usd": 0.0,
            "hold_med_min": None,
            "tp_cnt": 0,
            "trail_cnt": 0,
            "be_cnt": 0,
            "sl_cnt": 0,
            "trail_saved_usd": 0.0,
        }
    pnls = [t["pnl_usd"] for t in trades]
    pos = [x for x in pnls if x > 0.05]
    neg = [-x for x in pnls if x < -0.05]
    be_cnt = sum(1 for t in trades if t["outcome"] == "break_even" or abs(t["pnl_usd"]) <= 0.05)
    wins, losses = len(pos), len(neg)
    wr = (wins / (wins + losses) * 100.0) if (wins + losses) > 0 else None
    gain_sum, loss_sum = sum(pos), sum(neg)
    pf = (gain_sum / loss_sum) if loss_sum > 0 else (99.0 if gain_sum > 0 else 0.0)
    avg_win = (gain_sum / wins) if wins > 0 else None
    avg_loss = (loss_sum / losses) if losses > 0 else None
    payoff = (avg_win / avg_loss) if (avg_win and avg_loss and avg_loss > 0) else None

    cum = 0.0
    peak = 0.0
    max_dd = 0.0
    for x in pnls:
        cum += x
        if cum > peak:
            peak = cum
        if peak - cum > max_dd:
            max_dd = peak - cum

    holds = sorted(t["hold_min"] for t in trades)
    hold_med = holds[len(holds) // 2]
    trail_trades = [t for t in trades if t["outcome"] == "trailing_profit"]
    return {
        "n": n,
        "wins": wins,
        "losses": losses,
        "be": be_cnt,
        "wr": round(wr, 1) if wr is not None else None,
        "pf": round(pf, 2),
        "payoff": round(payoff, 2) if payoff is not None else None,
        "net_usd": round(sum(pnls), 2),
        "net_usc": round(sum(pnls) * 100.0, 1),
        "max_dd_usd": round(max_dd, 2),
        "hold_med_min": round(hold_med, 1),
        "tp_cnt": sum(1 for t in trades if t["outcome"] == "take_profit"),
        "trail_cnt": len(trail_trades),
        "be_cnt": sum(1 for t in trades if t["outcome"] == "break_even"),
        "sl_cnt": sum(1 for t in trades if t["outcome"] == "stop_loss"),
        "trail_saved_usd": round(sum(t["pnl_usd"] for t in trail_trades), 2),
    }


def _load_flow_overrides_from_root(
    root: Path,
    live_db_path: Path | None = None,
) -> dict[str, dict[str, Any]]:
    main_db = Path(live_db_path) if live_db_path is not None else (root / "data" / "paper_trading.sqlite3")
    return load_all_flow_overrides(db_path=main_db, root_dir=root)


def discover_peer_flows_readonly(
    root_dir: Path | None = None,
    live_db_path: Path | None = None,
    *,
    include_boss: bool = False,
) -> list[dict[str, Any]]:
    root = Path(root_dir).resolve() if root_dir is not None else ROOT_DIR
    main_db = Path(live_db_path) if live_db_path is not None else (root / "data" / "paper_trading.sqlite3")
    from .flow_storage_identity import resolve_flow_storage_identity

    from .experimental_flows import read_db_flow_overrides_readonly
    effective_configs = resolve_effective_flow_configs(db_path=main_db, root_dir=root)
    db_overrides = read_db_flow_overrides_readonly(main_db) if main_db.exists() else {}
    flows: list[dict[str, Any]] = []
    seen_fids: set[str] = set()

    for cfg in effective_configs:
        fid_up = cfg.flow_id.strip().upper()
        if fid_up in seen_fids:
            continue
        seen_fids.add(fid_up)
        identity = resolve_flow_storage_identity(
            cfg.symbol,
            cfg.flow_id,
            root / "data",
            effective_configs=effective_configs,
        )
        if identity is None:
            continue
        live_origins = {f"auto_{cfg.flow_id.lower()}"}
        if cfg.poi_kind == "smc_poi_stack":
            live_origins.update(core_slot_matching_origins(cfg.symbol, 1))
        elif cfg.poi_kind == "key_liquidity_sfp":
            live_origins.update(core_slot_matching_origins(cfg.symbol, 2))
        role_str = f"{cfg.poi_kind} ({cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf})"
        configured_mode = "OFF" if not cfg.enabled else ("LIVE" if cfg.live_mode else "PAPER")
        if fid_up not in db_overrides and cfg.poi_kind in ("smc_poi_stack", "key_liquidity_sfp") and main_db.exists():
            st = load_live_params_readonly(main_db, cfg.symbol)
            if st.get("_has_db_row"):
                if cfg.poi_kind == "smc_poi_stack":
                    configured_mode = "OFF" if not st["enabled"] else ("LIVE" if st["l1_live_mode"] else "PAPER")
                    t_tf = st.get("trigger_tf") or cfg.trigger_tf
                    s_tf = st.get("setup_tf") or cfg.setup_tf
                    m_tf = st.get("macro_tf") or cfg.macro_tf
                    role_str = f"{cfg.poi_kind} ({t_tf}/{s_tf}/{m_tf})"
                else:
                    configured_mode = "OFF" if not st["l2_enabled"] else ("LIVE" if st["l2_live_mode"] else "PAPER")
                    t_tf = st.get("l2_trigger_tf") or cfg.trigger_tf
                    s_tf = st.get("l2_setup_tf") or cfg.setup_tf
                    m_tf = st.get("l2_macro_tf") or cfg.macro_tf
                    role_str = f"{cfg.poi_kind} ({t_tf}/{s_tf}/{m_tf})"
        raw_ib = float(cfg.initial_balance)
        ib_usd = (raw_ib / 100.0) if (math.isfinite(raw_ib) and raw_ib >= 500.0) else raw_ib
        flows.append(
            {
                "flow_key": f"{cfg.symbol}:{cfg.flow_id}",
                "flow_id": cfg.flow_id,
                "symbol": cfg.symbol,
                "role": role_str,
                "configured_mode": configured_mode,
                "config_hash": _flow_strategy_hash(asdict(cfg)),
                "paper_db_path": identity.db_path,
                "initial_balance_usc": ib_usd * 100.0,
                "live_origins": live_origins,
            }
        )

    boss_settings_path = root / "data" / "boss_settings.json"
    boss_db_path = root / "data" / "boss_paper.db"
    if include_boss and (
        root.resolve() == ROOT_DIR.resolve()
        or boss_settings_path.exists()
        or boss_db_path.exists()
    ):
        boss_enabled = True
        boss_live = False
        boss_model = "gemini-4-neon"
        if boss_settings_path.exists():
            try:
                b_raw = json.loads(boss_settings_path.read_text(encoding="utf-8"))
                if isinstance(b_raw, dict):
                    if "enabled" in b_raw:
                        boss_enabled = bool(b_raw["enabled"])
                    if "live_mode" in b_raw:
                        boss_live = bool(b_raw["live_mode"])
                    if b_raw.get("model"):
                        boss_model = str(b_raw["model"]).strip()
            except Exception:
                pass
        boss_mode = "OFF" if not boss_enabled else ("LIVE" if boss_live else "PAPER")
        flows.append(
            {
                "flow_key": "BOSS",
                "flow_id": "BOSS",
                "symbol": "MULTI",
                "role": f"boss_ai_review ({boss_model})",
                "configured_mode": boss_mode,
                "config_hash": _flow_strategy_hash({"flow_id": "BOSS", "model": boss_model}),
                "paper_db_path": boss_db_path,
                "initial_balance_usc": float(FLOW_PAPER_INITIAL_BALANCE) * 100.0,
                "live_origins": {"flow_BOSS", "flow_boss"},
            }
        )
    return flows


def evaluate_promotion_gate(
    configured_mode: str,
    live_stats: dict[str, Any],
    paper_stats: dict[str, Any],
    initial_balance_usc: float = 4000.0,
) -> dict[str, str]:
    mode = str(configured_mode).strip().upper()
    if mode == "OFF":
        return {"verdict": "OFF", "badge": "⏸️ Đang tắt", "note": "Luồng đang tắt chủ đích."}

    if mode == "PAPER":
        p_n = int(paper_stats.get("n") or 0)
        p_pf = paper_stats.get("pf")
        p_net = float(paper_stats.get("net_usc") or 0.0)
        p_dd_usc = float(paper_stats.get("max_dd_usd") or 0.0) * 100.0
        p_sl_rate = float(paper_stats.get("sl_cnt") or 0) / max(p_n, 1)
        dd_cap = 0.12 * max(float(initial_balance_usc), 100.0)
        if p_n < 15:
            return {
                "verdict": "ACCUMULATING_PAPER",
                "badge": f"⏳ Tích lũy mẫu ({p_n}/15)",
                "note": f"Cần tối thiểu 15 lệnh Paper đóng để xét bật Live (hiện có {p_n}).",
            }
        if (p_pf is not None and p_pf >= 1.30) and p_net > 0.0 and p_dd_usc <= dd_cap and p_sl_rate < 0.60:
            return {
                "verdict": "PROMOTE_TO_LIVE",
                "badge": "🟢 Đủ chuẩn bật LIVE",
                "note": (
                    f"Paper đạt chuẩn (n={p_n}, PF={p_pf:.2f}, Net={p_net:+.0f} USC, "
                    f"MaxDD={p_dd_usc:.0f}/{dd_cap:.0f} USC)."
                ),
            }
        return {
            "verdict": "KEEP_IN_PAPER",
            "badge": "🧪 Giữ Paper theo dõi",
            "note": (
                f"Chưa vượt ngưỡng nâng cấp (n={p_n}, PF={p_pf if p_pf is not None else '-'}, "
                f"Net={p_net:+.0f} USC, SL%={p_sl_rate*100:.0f}%)."
            ),
        }

    l_n = int(live_stats.get("n") or 0)
    l_pf = live_stats.get("pf")
    l_net = float(live_stats.get("net_usc") or 0.0)
    l_sl_rate = float(live_stats.get("sl_cnt") or 0) / max(l_n, 1)
    if l_n < 8:
        return {
            "verdict": "LIVE_WARMING_UP",
            "badge": f"🟡 Live mẫu nhỏ (n={l_n})",
            "note": f"Đang tích lũy mẫu Live ({l_n}/8 lệnh).",
        }
    if l_n >= 10 and (
        (l_pf is not None and l_pf < 0.85) or (l_net < 0.0 and l_sl_rate >= 0.65)
    ):
        return {
            "verdict": "DEMOTE_TO_PAPER",
            "badge": "🔴 Gợi ý hạ về PAPER",
            "note": (
                f"Suy thoái Live (n={l_n}, PF={l_pf if l_pf is not None else '-'}, "
                f"Net={l_net:+.0f} USC, SL%={l_sl_rate*100:.0f}%)."
            ),
        }
    return {
        "verdict": "KEEP_LIVE",
        "badge": "✅ Giữ LIVE ổn định",
        "note": f"Live ổn định (n={l_n}, PF={l_pf if l_pf is not None else '-'}, Net={l_net:+.0f} USC).",
    }


_LEGACY_ORIGIN_FLOW_ALIASES: dict[str, str] = {
    "auto_l8": "X6",
    "auto_l9": "X7",
    "auto_l10": "X8",
    "auto_u1": "O1",
    "auto_u2": "O2",
    "auto_b2_legacy": "B2_LEGACY",
    "flow_boss": "BOSS",
}


def resolve_trade_flow_id(
    origin: str,
    symbol: str,
    position_id: str,
    fill_flow_map: dict[str, str],
) -> str:
    orig_raw = str(origin or "").strip().lower()
    sym_up = str(symbol or "").strip().upper()
    if orig_raw in _LEGACY_ORIGIN_FLOW_ALIASES:
        return _LEGACY_ORIGIN_FLOW_ALIASES[orig_raw]
    if orig_raw in ("auto_smc", "auto_l1"):
        return core_slot_flow_id(sym_up, 1)
    if orig_raw == "auto_l2":
        return core_slot_flow_id(sym_up, 2)
    if (
        orig_raw.startswith("auto_")
        and len(orig_raw) >= 7
        and orig_raw[5] in ("x", "b", "j", "g", "e", "t", "o")
        and orig_raw[6:].isdigit()
    ):
        return orig_raw[5:].upper()
    if orig_raw.startswith("auto_l") and orig_raw[6:].isdigit():
        return f"L{orig_raw[6:]}"
    raw_fl = fill_flow_map.get(
        str(position_id),
        "L1" if orig_raw == "auto_smc" else "UNKNOWN",
    ).upper()
    if raw_fl == "L1":
        return core_slot_flow_id(sym_up, 1)
    if raw_fl == "L2":
        return core_slot_flow_id(sym_up, 2)
    return raw_fl


def evaluate_all_flows_promotion(
    days: int = 30,
    *,
    root_dir: Path | None = None,
    live_db_path: Path | None = None,
    journal_path: Path | None = None,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    root = Path(root_dir).resolve() if root_dir is not None else ROOT_DIR
    main_db = Path(live_db_path) if live_db_path is not None else (root / "data" / "paper_trading.sqlite3")
    j_path = Path(journal_path) if journal_path is not None else (root / "data" / "tuning" / "live_journal.jsonl")
    now_dt = _coerce_utc_dt(now_utc)
    now_vn = now_dt.astimezone(HCM)
    cutoff_dt = now_dt - timedelta(days=max(int(days), 1))
    cutoff_msc = int(cutoff_dt.timestamp() * 1000)

    all_trades = load_closed_trades_readonly(main_db, cutoff_msc, default_origin="legacy")
    fill_flow_map: dict[str, str] = {}
    for ev in _read_jsonl(j_path):
        if ev.get("event") == "filled" and ev.get("position_id") is not None:
            dt_ev = _parse_iso_utc(ev.get("logged_at"))
            if dt_ev is None or dt_ev >= cutoff_dt:
                fill_flow_map[str(ev["position_id"])] = str(ev.get("flow") or "UNKNOWN")

    auto_trades: list[dict[str, Any]] = []
    for t in all_trades:
        if t["origin"] == "manual":
            continue
        if t["origin"] in ("legacy", "unknown") and t["position_id"] not in fill_flow_map:
            continue
        item = dict(t)
        item["flow"] = resolve_trade_flow_id(t["origin"], t["symbol"], t["position_id"], fill_flow_map)
        auto_trades.append(item)

    peer_flows = discover_peer_flows_readonly(root_dir=root, live_db_path=main_db)
    epochs = resolve_flow_strategy_epochs_readonly(root, cutoff_utc=cutoff_dt)
    scorecard: list[dict[str, Any]] = []
    promote_candidates: list[dict[str, Any]] = []
    demote_alerts: list[dict[str, Any]] = []
    creeping_sl_alerts: list[dict[str, Any]] = []
    summary_counts: dict[str, int] = {}

    for pf in peer_flows:
        sym = pf["symbol"]
        sym_up = sym.strip().upper()
        fid = pf["flow_id"]
        fid_up = fid.strip().upper()
        raw_live = [
            t for t in auto_trades
            if (sym_up == "MULTI" or t["symbol"].upper() == sym_up) and t.get("flow") == fid
        ]
        raw_paper = [
            t for t in load_closed_trades_readonly(pf["paper_db_path"], cutoff_msc)
            if t["origin"] != "manual" and (sym_up == "MULTI" or t["symbol"].upper() == sym_up)
        ]
        ep = epochs.get(fid_up)
        ep_dt = ep["epoch_utc"] if ep is not None else None
        if ep_dt is not None:
            sub_live = [t for t in raw_live if t["opened_at"] >= ep_dt]
            sub_paper = [t for t in raw_paper if t["opened_at"] >= ep_dt]
        else:
            sub_live = raw_live
            sub_paper = raw_paper
        prior_live_n = len(raw_live) - len(sub_live)
        prior_paper_n = len(raw_paper) - len(sub_paper)
        st_live = compute_group_stats(sub_live)
        st_paper = compute_group_stats(sub_paper)
        gate_res = evaluate_promotion_gate(
            pf["configured_mode"],
            st_live,
            st_paper,
            initial_balance_usc=float(pf["initial_balance_usc"]),
        )
        mode_up = str(pf["configured_mode"]).strip().upper()
        active_stream = sub_live if (mode_up == "LIVE" and len(sub_live) > 0) else (sub_paper if len(sub_paper) > 0 else sub_live)
        sl_drift = compute_rolling_sl_drift(
            active_stream,
            time_key="closed_at",
            outcome_key="outcome",
            include_daily_series=False,
        )
        verdict = gate_res["verdict"]
        note_txt = gate_res["note"]
        prior_mode_n = prior_live_n if mode_up == "LIVE" else prior_paper_n
        if ep_dt is not None and prior_mode_n > 0:
            note_txt = (
                f"{note_txt} (Kỳ cấu hình mới từ {ep_dt.strftime('%Y-%m-%d %H:%M')} UTC; "
                f"bỏ qua {prior_mode_n} lệnh cấu hình cũ)."
            )
        summary_counts[verdict] = summary_counts.get(verdict, 0) + 1
        card = {
            "flow_key": pf["flow_key"],
            "symbol": sym,
            "flow_id": fid,
            "role": pf["role"],
            "configured_mode": pf["configured_mode"],
            "config_hash": pf.get("config_hash"),
            "epoch_since_utc": ep_dt.isoformat() if ep_dt is not None else None,
            "epoch_source": ep["source"] if ep is not None else None,
            "prior_epoch_live_n": prior_live_n,
            "prior_epoch_paper_n": prior_paper_n,
            "live_stats": st_live,
            "paper_stats": st_paper,
            "sl_drift": sl_drift,
            "sl_drift_badge": format_sl_drift_badge(sl_drift),
            "verdict": verdict,
            "badge": gate_res["badge"],
            "note": note_txt,
        }
        scorecard.append(card)
        if verdict == "PROMOTE_TO_LIVE":
            promote_candidates.append(card)
        elif verdict == "DEMOTE_TO_PAPER":
            demote_alerts.append(card)
        if mode_up != "OFF" and sl_drift.get("alert"):
            creeping_sl_alerts.append(card)

    return {
        "window_days": max(int(days), 1),
        "generated_at_utc": now_dt.isoformat(),
        "generated_at_vn": now_vn.strftime("%Y-%m-%d %H:%M GMT+7"),
        "total_flows": len(scorecard),
        "scorecard": scorecard,
        "promote_candidates": promote_candidates,
        "demote_alerts": demote_alerts,
        "creeping_sl_alerts": creeping_sl_alerts,
        "summary_counts": summary_counts,
    }


def _trailing_losing_streak(trades: list[dict[str, Any]]) -> tuple[int, str | None]:
    if not trades:
        return 0, None
    ordered = sorted(trades, key=lambda t: t["closed_at"])
    streak = 0
    for t in reversed(ordered):
        if t["outcome"] != "break_even" and float(t["pnl_usd"]) < -0.05:
            streak += 1
        else:
            break
    last_dt = ordered[-1]["closed_at"].isoformat() if streak > 0 else None
    return streak, last_dt


def _compact_stats(st: dict[str, Any]) -> dict[str, Any]:
    return {
        "n": st["n"],
        "wins": st["wins"],
        "losses": st["losses"],
        "wr": st["wr"],
        "pf": st["pf"],
        "net_usd": st["net_usd"],
        "net_usc": st["net_usc"],
    }


def _merge_completed_blackouts(
    existing_completed: list[dict[str, Any]],
    previous_windows: list[dict[str, Any]],
    now_utc: datetime,
) -> list[dict[str, Any]]:
    cutoff = now_utc - timedelta(hours=24)
    seen: dict[tuple[str, str], dict[str, Any]] = {}
    for item in [*existing_completed, *previous_windows]:
        if not isinstance(item, dict):
            continue
        title = str(item.get("title") or "").strip()
        start_s = str(item.get("start_utc") or "").strip()
        end_dt = _parse_iso_utc(item.get("end_utc"))
        if not title or not start_s or end_dt is None:
            continue
        if cutoff <= end_dt <= now_utc:
            seen[(title, start_s)] = {
                "title": title,
                "currencies": list(item.get("currencies") or []),
                "start_utc": start_s,
                "end_utc": end_dt.isoformat(),
            }
    merged = sorted(seen.values(), key=lambda x: x["end_utc"], reverse=True)
    return merged[:10]


def update_routine_context_state(
    *,
    updated_by: str,
    state_path: Path | None = None,
    root_dir: Path | None = None,
    live_db_path: Path | None = None,
    extra_liquidity: dict[str, Any] | None = None,
    extra_tuning: dict[str, Any] | None = None,
    extra_audit: dict[str, Any] | None = None,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    try:
        root = Path(root_dir).resolve() if root_dir is not None else ROOT_DIR
        target = Path(state_path) if state_path is not None else (root / "data" / "routine_context_state.json")
        now_dt = _coerce_utc_dt(now_utc)
        now_vn = now_dt.astimezone(HCM)
        cutoff_7d = now_dt - timedelta(days=7)
        cutoff_24h = now_dt - timedelta(hours=24)
        cutoff_7d_msc = int(cutoff_7d.timestamp() * 1000)

        prev: dict[str, Any] = {}
        if target.exists():
            try:
                loaded = json.loads(target.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    prev = loaded
            except Exception:
                prev = {}

        main_db = Path(live_db_path) if live_db_path is not None else (root / "data" / "paper_trading.sqlite3")
        peer_flows = discover_peer_flows_readonly(root_dir=root, live_db_path=main_db)

        journal_path = root / "data" / "tuning" / "live_journal.jsonl"
        journal_events = _read_jsonl(journal_path)
        journal_24h = [
            ev for ev in journal_events
            if (_parse_iso_utc(ev.get("logged_at")) or datetime.min.replace(tzinfo=timezone.utc)) >= cutoff_24h
        ]
        fill_flow_map: dict[str, str] = {}
        for ev in journal_events:
            if ev.get("event") == "filled" and ev.get("position_id") is not None:
                raw_fl = str(ev.get("flow") or "").upper()
                sym_ev = str(ev.get("symbol") or "").upper()
                if raw_fl == "L1":
                    raw_fl = core_slot_flow_id(sym_ev, 1)
                elif raw_fl == "L2":
                    raw_fl = core_slot_flow_id(sym_ev, 2)
                fill_flow_map[str(ev["position_id"])] = raw_fl

        live_raw_7d = load_closed_trades_readonly(main_db, cutoff_7d_msc, default_origin="legacy")
        live_all_7d = []
        legacy_unowned_7d_count = 0
        for t in live_raw_7d:
            orig_t = str(t.get("origin") or "").strip().lower()
            if orig_t == "manual":
                continue
            if orig_t in ("legacy", "unknown") and t["position_id"] not in fill_flow_map:
                legacy_unowned_7d_count += 1
                continue
            live_all_7d.append(t)

        paper_all_7d: list[dict[str, Any]] = []
        losing_streak_flows: list[dict[str, Any]] = []
        epochs_7d = resolve_flow_strategy_epochs_readonly(root, cutoff_utc=cutoff_7d)

        for pf in peer_flows:
            sym = pf["symbol"]
            fid = pf["flow_id"]
            sym_up = sym.upper()
            ep_7d = epochs_7d.get(fid.strip().upper())
            ep_7d_dt = ep_7d["epoch_utc"] if ep_7d is not None else None
            origins_low = {str(o).lower() for o in (set(pf["live_origins"]) - {"auto_smc"})}
            default_smc_fid = core_slot_flow_id(sym_up, 1) if sym_up != "MULTI" else ""
            fl_live_7d = [
                t for t in live_all_7d
                if (sym_up == "MULTI" or t["symbol"].upper() == sym_up)
                and (
                    str(t["origin"]).lower() in origins_low
                    or (
                        t["origin"] in ("auto_smc", "legacy", "unknown")
                        and fill_flow_map.get(t["position_id"], default_smc_fid if t["origin"] == "auto_smc" else "") == fid
                    )
                )
            ]
            fl_live_epoch = [t for t in fl_live_7d if t["opened_at"] >= ep_7d_dt] if ep_7d_dt is not None else fl_live_7d
            st_l, last_l = _trailing_losing_streak(fl_live_epoch)
            if st_l >= 2:
                losing_streak_flows.append(
                    {
                        "symbol": sym,
                        "flow": fid,
                        "mode": "LIVE",
                        "streak": st_l,
                        "last_closed_utc": last_l,
                    }
                )

            p_trades_7d = [
                t
                for t in load_closed_trades_readonly(
                    pf["paper_db_path"],
                    cutoff_7d_msc,
                    default_origin=next(iter(sorted(pf["live_origins"])), "auto_smc"),
                )
                if t["origin"] != "manual" and (sym_up == "MULTI" or t["symbol"].upper() == sym_up)
            ]
            paper_all_7d.extend(p_trades_7d)
            p_trades_epoch = [t for t in p_trades_7d if t["opened_at"] >= ep_7d_dt] if ep_7d_dt is not None else p_trades_7d
            st_p, last_p = _trailing_losing_streak(p_trades_epoch)
            if st_p >= 2:
                losing_streak_flows.append(
                    {
                        "symbol": sym,
                        "flow": fid,
                        "mode": "PAPER",
                        "streak": st_p,
                        "last_closed_utc": last_p,
                    }
                )

        gate_counts: dict[tuple[str, str, str], int] = {}
        for ev in journal_24h:
            if ev.get("event") != "blocked":
                continue
            gk = (
                str(ev.get("symbol") or "?"),
                str(ev.get("flow") or "-"),
                str(ev.get("gate") or "?"),
            )
            gate_counts[gk] = gate_counts.get(gk, 0) + 1
        top_blocked = [
            {"symbol": s, "flow": f, "gate": g, "count": c}
            for (s, f, g), c in sorted(gate_counts.items(), key=lambda x: (-x[1], x[0]))[:8]
        ]

        param_changes_path = root / "data" / "tuning" / "param_changes.jsonl"
        recent_changes = []
        for row in _read_jsonl(param_changes_path):
            dt_c = _parse_iso_utc(row.get("logged_at"))
            if dt_c is not None and dt_c >= cutoff_7d:
                recent_changes.append(
                    {
                        "logged_at": dt_c.isoformat(),
                        "symbol": row.get("symbol"),
                        "flow": row.get("flow"),
                        "param": row.get("param"),
                        "old": row.get("old"),
                        "new": row.get("new"),
                    }
                )
        recent_changes = recent_changes[-10:]

        liq_mem = dict(prev.get("liquidity_and_macro_memory") or {})
        if extra_liquidity is not None:
            completed_24h = _merge_completed_blackouts(
                list(liq_mem.get("recent_completed_blackouts_24h") or []),
                list(extra_liquidity.get("previous_blackouts") or []),
                now_dt,
            )
            liq_mem = {
                "last_map_at_utc": now_dt.isoformat(),
                "last_map_at_vn": now_vn.strftime("%Y-%m-%d %H:%M GMT+7"),
                "macro_summary": str(extra_liquidity.get("macro_summary") or ""),
                "upcoming_blackouts": list(extra_liquidity.get("upcoming_blackouts") or [])[:12],
                "upcoming_thin_liquidity": list(extra_liquidity.get("upcoming_thin_liquidity") or [])[:6],
                "recent_completed_blackouts_24h": completed_24h,
                "symbols_overview": extra_liquidity.get("symbols_overview") or {},
            }

        tune_mem = dict(prev.get("tuning_memory") or {})
        if extra_tuning is not None:
            tune_mem.update(extra_tuning)
            tune_mem["last_tuning_at_utc"] = now_dt.isoformat()

        audit_mem = dict(prev.get("audit_memory") or {})
        if extra_audit is not None:
            audit_mem.update(extra_audit)
            audit_mem["last_audit_at_utc"] = now_dt.isoformat()

        state = {
            "ok": True,
            "schema_version": 1,
            "updated_at_utc": now_dt.isoformat(),
            "updated_at_vn": now_vn.strftime("%Y-%m-%d %H:%M GMT+7"),
            "updated_by": updated_by,
            "flow_modes": {
                pf["flow_key"]: {
                    "mode": pf["configured_mode"],
                    "role": pf["role"],
                }
                for pf in peer_flows
            },
            "rolling_7d_health": {
                "live_7d": _compact_stats(compute_group_stats(live_all_7d)),
                "paper_isolated_7d": _compact_stats(compute_group_stats(paper_all_7d)),
                "legacy_unowned_7d_count": legacy_unowned_7d_count,
                "losing_streak_flows": losing_streak_flows[:8],
                "top_blocked_gates_24h": top_blocked,
            },
            "recent_param_changes_7d": recent_changes,
            "journal_health": tuning_journal.get_journal_health(),
            "liquidity_and_macro_memory": liq_mem,
            "tuning_memory": tune_mem,
            "audit_memory": audit_mem,
        }

        _atomic_write_text(target, json.dumps(state, indent=2, ensure_ascii=False))
        return state
    except Exception as exc:
        logger.warning(
            "[ROUTINE STATE ERROR] Không thể cập nhật %s (updated_by=%s): %s",
            state_path or "data/routine_context_state.json",
            updated_by,
            exc,
            exc_info=True,
        )
        return {
            "ok": False,
            "error": f"{type(exc).__name__}: {exc}",
            "state_path": str(state_path or "data/routine_context_state.json"),
        }

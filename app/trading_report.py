
from __future__ import annotations

import logging
import math
import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from app.configs import CENT_ACCOUNT_CURRENCIES, normalize_closed_trade_pnl
from app.configs.symbol_profiles import (
    LIVE_SYMBOLS,
    SYMBOL_STRATEGY_PROFILES,
    core_slot_flow_id,
    core_slot_paper_db_relpath,
)
from app.experimental_flows import resolve_effective_flow_configs
from app.smc_risk import classify_close_outcome

logger = logging.getLogger(__name__)
VN_TZ = timezone(timedelta(hours=7))
ROOT_DIR = Path(__file__).resolve().parent.parent


def _core_slot_code(symbol: str, slot: int) -> str:
    return core_slot_flow_id(symbol, slot)


def _resolve_live_flow_id(symbol: str, origin: str) -> str:
    org = (origin or "").strip().lower()
    if not org or org == "manual":
        return "MANUAL"
    if org == "flow_boss":
        return "BOSS"
    if org in ("auto_smc", "auto_l1"):
        return _core_slot_code(symbol, 1)
    if org in ("auto_l2", "auto_sfp"):
        return _core_slot_code(symbol, 2)
    if org.startswith("auto_"):
        code = org[5:]
        if code.endswith("_legacy"):
            code = code[:-7]
        code = code.strip().upper()
        if code:
            return code
    return org.upper()


def _classify_outcome(reason: str | None, pnl: float, r_est: float | None) -> str:
    rsn = (reason or "").strip().lower()
    if "take_profit" in rsn or rsn == "tp":
        return "TP"
    if "stop_loss" in rsn or rsn == "sl":
        if pnl > 0.02 or (r_est is not None and r_est > 0.05):
            return "TRAIL"
        if abs(pnl) <= 0.02 or (r_est is not None and abs(r_est) <= 0.05):
            return "BE"
        return "SL"
    if "manual" in rsn:
        return "MANUAL"
    if pnl > 0.02:
        return "WIN"
    if pnl < -0.02:
        return "LOSS"
    return "BE"


def _estimate_r(
    side: str,
    entry: float,
    sl: float,
    exit_px: float,
    *,
    initial_risk: float | None = None,
) -> float | None:
    if not (math.isfinite(entry) and math.isfinite(exit_px)) or entry <= 0 or exit_px <= 0:
        return None
    side_low = side.strip().lower()
    has_auth_ir = initial_risk is not None and math.isfinite(initial_risk) and initial_risk > 1e-9
    if has_auth_ir:
        risk = float(initial_risk)
    else:
        if not math.isfinite(sl) or sl <= 0:
            return None
        if side_low == "buy" and sl >= entry:
            return None
        if side_low == "sell" and sl <= entry:
            return None
        risk = abs(entry - sl)
    if risk <= 1e-9:
        return None
    diff = (exit_px - entry) if side_low == "buy" else (entry - exit_px)
    r_val = diff / risk
    if not math.isfinite(r_val):
        return None
    if has_auth_ir:
        if r_val > 25.0 or r_val < -10.0:
            return None
    else:
        if r_val > 6.0 or r_val < -2.5:
            return None
    return round(r_val, 2)


def _safe_finite_float(raw: Any, default: float = 0.0) -> float:
    if raw is None or isinstance(raw, bool):
        return default
    try:
        val = float(raw)
        return val if math.isfinite(val) else default
    except (TypeError, ValueError):
        return default


def _fmt_vn(msc: int | None) -> str:
    if not msc:
        return "-"
    try:
        return datetime.fromtimestamp(int(msc) / 1000.0, tz=VN_TZ).strftime("%d/%m %H:%M")
    except (TypeError, ValueError, OverflowError, OSError):
        return "-"


def _day_vn(msc: int | None) -> str:
    if not msc:
        return "-"
    try:
        return datetime.fromtimestamp(int(msc) / 1000.0, tz=VN_TZ).strftime("%Y-%m-%d")
    except (TypeError, ValueError, OverflowError, OSError):
        return "-"


def _build_symbol_flow_roster(symbol: str, data_dir: Path) -> list[dict[str, Any]]:
    sym_u = symbol.strip().upper()
    roster: list[dict[str, Any]] = []
    seen_fids: set[str] = set()

    from .flow_storage_identity import resolve_flow_storage_identity

    effective_configs = resolve_effective_flow_configs(db_path=data_dir / "paper_trading.sqlite3")
    for cfg in effective_configs:
        if cfg.symbol.strip().upper() != sym_u:
            continue
        fid_up = cfg.flow_id.strip().upper()
        if not cfg.enabled:
            seen_fids.add(fid_up)
            continue
        identity = resolve_flow_storage_identity(
            cfg.symbol,
            cfg.flow_id,
            data_dir,
            effective_configs=effective_configs,
        )
        if identity is None:
            continue
        if fid_up in seen_fids:
            continue
        seen_fids.add(fid_up)
        roster.append(
            {
                "flow_id": cfg.flow_id,
                "mode": "live" if cfg.live_mode else "paper",
                "strategy": cfg.poi_kind,
                "tf": f"{cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf}",
                "paper_db": identity.db_path,
            }
        )

    prof = SYMBOL_STRATEGY_PROFILES.get(sym_u) or next(
        (v for k, v in SYMBOL_STRATEGY_PROFILES.items() if k.upper() == sym_u),
        None,
    )
    if prof is not None:
        if prof.enable_luong_1:
            code1 = _core_slot_code(prof.symbol, 1)
            if code1.upper() not in seen_fids:
                seen_fids.add(code1.upper())
                poi1 = "composite_poi" if prof.l1_composite_poi else ("ob_only" if prof.l1_ob_only else "ob_and_fvg")
                roster.append(
                    {
                        "flow_id": code1,
                        "mode": "live" if prof.l1_live_mode else "paper",
                        "strategy": poi1,
                        "tf": f"{prof.trigger_tf}/{prof.setup_tf}/{prof.macro_tf}",
                        "paper_db": data_dir.parent / core_slot_paper_db_relpath(prof.symbol, 1),
                    }
                )
        if prof.enable_luong_2:
            code2 = _core_slot_code(prof.symbol, 2)
            if code2.upper() not in seen_fids:
                seen_fids.add(code2.upper())
                t2 = prof.l2_trigger_tf or prof.trigger_tf
                s2 = prof.l2_setup_tf or prof.setup_tf
                m2 = prof.l2_macro_tf or prof.macro_tf
                roster.append(
                    {
                        "flow_id": code2,
                        "mode": "live" if prof.l2_live_mode else "paper",
                        "strategy": "sfp_sweep",
                        "tf": f"{t2}/{s2}/{m2}",
                        "paper_db": data_dir.parent / core_slot_paper_db_relpath(prof.symbol, 2),
                    }
                )

    roster.sort(
        key=lambda item: (
            str(item["flow_id"])[:1],
            int(str(item["flow_id"])[1:]) if str(item["flow_id"])[1:].isdigit() else 999,
            str(item["flow_id"]),
        )
    )
    return roster


def _read_db_trades(
    db_path: Path,
    symbol: str,
    *,
    mode_tag: str,
    forced_flow_id: str | None,
    since_msc: int | None,
    until_msc: int | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    closed_list: list[dict[str, Any]] = []
    open_list: list[dict[str, Any]] = []
    if not db_path.exists():
        return closed_list, open_list

    sym_u = symbol.strip().upper()
    conn: sqlite3.Connection | None = None
    try:
        uri = f"file:{db_path.resolve().as_posix()}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=5.0)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        tables = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        owners: dict[Any, str] = {}
        if "paper_position_owners" in tables:
            for r in cur.execute("SELECT position_id, origin FROM paper_position_owners"):
                owners[r["position_id"]] = str(r["origin"] or "")
        init_risks: dict[str, float] = {}
        partial_done_map: dict[str, bool] = {}
        if "paper_position_lifecycle" in tables:
            lc_cols = {
                str(c[1])
                for c in cur.execute("PRAGMA table_info(paper_position_lifecycle)").fetchall()
            }
            sel_lc = "SELECT position_id, initial_risk" + (
                ", partial_tp_done" if "partial_tp_done" in lc_cols else ""
            ) + " FROM paper_position_lifecycle"
            for r in cur.execute(sel_lc):
                pid_lc = str(r["position_id"])
                if r["initial_risk"]:
                    try:
                        ir_val = float(r["initial_risk"])
                        if ir_val > 0:
                            init_risks[pid_lc] = ir_val
                    except (TypeError, ValueError):
                        pass
                if "partial_tp_done" in lc_cols and r["partial_tp_done"]:
                    partial_done_map[pid_lc] = True
        is_isolated_paper = (mode_tag == "paper") and (db_path.name.strip().lower() != "paper_trading.sqlite3")
        acct_ccy_hint: str | None = None
        if "paper_account" in tables:
            pa_cols = {
                str(c[1])
                for c in cur.execute("PRAGMA table_info(paper_account)").fetchall()
            }
            sel_pa = "SELECT balance" + (", currency" if "currency" in pa_cols else "") + " FROM paper_account WHERE id = 1"
            pa_row = cur.execute(sel_pa).fetchone()
            if pa_row is not None:
                if "currency" in pa_cols and pa_row["currency"]:
                    acct_ccy_hint = str(pa_row["currency"]).strip().upper()
                elif is_isolated_paper and pa_row["balance"] is not None:
                    try:
                        if Decimal(str(pa_row["balance"])) >= Decimal("500"):
                            acct_ccy_hint = "USC"
                    except Exception:
                        pass
        close_notes: dict[str, dict[str, Any]] = {}
        if "paper_trade_close_notes" in tables:
            for r in cur.execute(
                "SELECT position_id, close_source, close_reason_code, close_note, ai_score FROM paper_trade_close_notes"
            ):
                ai_sc_val: float | None = None
                if r["ai_score"] is not None:
                    try:
                        f_sc = float(r["ai_score"])
                        if math.isfinite(f_sc):
                            ai_sc_val = f_sc
                    except (TypeError, ValueError):
                        ai_sc_val = None
                close_notes[str(r["position_id"])] = {
                    "close_source": str(r["close_source"] or "manual"),
                    "close_reason_code": str(r["close_reason_code"]) if r["close_reason_code"] else None,
                    "close_note": str(r["close_note"] or ""),
                    "ai_score": ai_sc_val,
                }

        if "closed_trades" in tables:
            conds = ["UPPER(symbol) = ?"]
            params: list[Any] = [sym_u]
            if since_msc is not None:
                conds.append("closed_at_msc >= ?")
                params.append(int(since_msc))
            if until_msc is not None:
                conds.append("closed_at_msc < ?")
                params.append(int(until_msc))
            sql = f"SELECT * FROM closed_trades WHERE {' AND '.join(conds)} ORDER BY closed_at_msc DESC"
            for r in cur.execute(sql, params):
                try:
                    rk = set(r.keys())
                    pid = r["position_id"]
                    origin = owners.get(pid, "")
                    flow_id = forced_flow_id or _resolve_live_flow_id(symbol, origin)
                    entry = _safe_finite_float(r["entry_price"])
                    sl = _safe_finite_float(r["stop_loss"])
                    tp = _safe_finite_float(r["take_profit"])
                    exit_px = _safe_finite_float(r["exit_price"])
                    vol_val = _safe_finite_float(r["volume"])
                    raw_pnl_ccy = r["pnl_currency"] if "pnl_currency" in rk else None
                    pnl_usd_dec, _, eff_pnl_ccy = normalize_closed_trade_pnl(
                        r["realized_pnl"] or 0.0,
                        pnl_currency=raw_pnl_ccy,
                        symbol=str(r["symbol"] or symbol),
                        entry_price=entry,
                        exit_price=exit_px,
                        volume=vol_val,
                        is_isolated_paper=is_isolated_paper,
                        account_currency_hint=acct_ccy_hint if acct_ccy_hint in CENT_ACCOUNT_CURRENCIES else None,
                    )
                    pnl = _safe_finite_float(pnl_usd_dec)
                    side = str(r["side"] or "").lower()
                    r_est = _estimate_r(side, entry, sl, exit_px, initial_risk=init_risks.get(str(pid)))
                    c_info = close_notes.get(str(pid)) or {}
                    sem_outcome = classify_close_outcome(
                        r["reason"],
                        pnl_usd_dec,
                        side=side,
                        entry_price=entry,
                        stop_loss=sl,
                        symbol=str(r["symbol"] or symbol),
                        exit_price=exit_px,
                        partial_tp_done=partial_done_map.get(str(pid), False),
                        close_note=c_info.get("close_note"),
                    )
                    sem_to_short = {
                        "take_profit": "TP",
                        "trailing_profit": "TRAIL",
                        "break_even": "BE",
                        "stop_loss": "SL",
                        "manual": "MANUAL",
                    }
                    outcome = sem_to_short.get(sem_outcome) or _classify_outcome(r["reason"], pnl, r_est)
                    open_msc = int(r["opened_at_msc"] or 0)
                    close_msc = int(r["closed_at_msc"] or 0)
                    dur_min = round(max(0, close_msc - open_msc) / 60000.0, 1) if (open_msc and close_msc) else 0.0
                    closed_list.append(
                        {
                            "position_id": str(pid),
                            "symbol": r["symbol"],
                            "flow_id": flow_id,
                            "mode": mode_tag,
                            "origin": origin or ("paper" if mode_tag == "paper" else "manual"),
                            "side": side,
                            "volume": vol_val,
                            "entry_price": entry,
                            "stop_loss": sl,
                            "take_profit": tp,
                            "exit_price": exit_px,
                            "opened_at_msc": open_msc,
                            "closed_at_msc": close_msc,
                            "opened_vn": _fmt_vn(open_msc),
                            "closed_vn": _fmt_vn(close_msc),
                            "day_vn": _day_vn(close_msc),
                            "duration_min": dur_min,
                            "reason": str(r["reason"] or ""),
                            "close_note": c_info.get("close_note") or None,
                            "close_source": c_info.get("close_source") or None,
                            "close_reason_code": c_info.get("close_reason_code") or None,
                            "ai_close_score": c_info.get("ai_score"),
                            "outcome": outcome,
                            "realized_pnl": round(pnl, 2),
                            "pnl_currency": eff_pnl_ccy,
                            "r_est": r_est,
                        }
                    )
                except Exception:
                    continue

        if "open_positions" in tables:
            for r in cur.execute("SELECT * FROM open_positions WHERE UPPER(symbol) = ? ORDER BY opened_at_msc DESC", (sym_u,)):
                try:
                    pid = r["position_id"]
                    origin = owners.get(pid, "")
                    flow_id = forced_flow_id or _resolve_live_flow_id(symbol, origin)
                    open_msc = int(r["opened_at_msc"] or 0)
                    open_list.append(
                        {
                            "position_id": str(pid),
                            "symbol": r["symbol"],
                            "flow_id": flow_id,
                            "mode": mode_tag,
                            "origin": origin or mode_tag,
                            "side": str(r["side"] or "").lower(),
                            "volume": _safe_finite_float(r["volume"]),
                            "entry_price": _safe_finite_float(r["entry_price"]),
                            "stop_loss": _safe_finite_float(r["stop_loss"]),
                            "take_profit": _safe_finite_float(r["take_profit"]),
                            "opened_at_msc": open_msc,
                            "opened_vn": _fmt_vn(open_msc),
                        }
                    )
                except Exception:
                    continue
    except Exception as exc:
        logger.warning("Không thể đọc giao dịch từ DB %s: %s", db_path, exc)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    return closed_list, open_list


def _compute_metrics(trades: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(trades)
    if n == 0:
        return {
            "count": 0,
            "wins": 0,
            "losses": 0,
            "be": 0,
            "win_rate": 0.0,
            "profit_factor": 0.0,
            "net_pnl": 0.0,
            "gross_profit": 0.0,
            "gross_loss": 0.0,
            "avg_win": 0.0,
            "avg_loss": 0.0,
            "max_dd_pnl": 0.0,
            "buy_count": 0,
            "buy_wins": 0,
            "buy_pnl": 0.0,
            "sell_count": 0,
            "sell_wins": 0,
            "sell_pnl": 0.0,
            "outcomes": {"TP": 0, "TRAIL": 0, "BE": 0, "SL": 0, "MANUAL": 0},
        }

    ordered = sorted(trades, key=lambda x: x["closed_at_msc"])
    wins = [t for t in ordered if t["realized_pnl"] > 0.01]
    losses = [t for t in ordered if t["realized_pnl"] < -0.01]
    be = n - len(wins) - len(losses)
    gp = sum(t["realized_pnl"] for t in wins)
    gl = abs(sum(t["realized_pnl"] for t in losses))
    net = sum(t["realized_pnl"] for t in ordered)
    pf = round(gp / gl, 2) if gl > 1e-9 else (99.99 if gp > 0 else 0.0)

    eq = peak = max_dd = 0.0
    for t in ordered:
        eq += t["realized_pnl"]
        if eq > peak:
            peak = eq
        if peak - eq > max_dd:
            max_dd = peak - eq

    buys = [t for t in ordered if t["side"] == "buy"]
    sells = [t for t in ordered if t["side"] == "sell"]
    outcomes = {"TP": 0, "TRAIL": 0, "BE": 0, "SL": 0, "MANUAL": 0}
    for t in ordered:
        oc = t["outcome"]
        outcomes[oc if oc in outcomes else "MANUAL"] += 1

    return {
        "count": n,
        "wins": len(wins),
        "losses": len(losses),
        "be": be,
        "win_rate": round(100.0 * len(wins) / n, 1),
        "profit_factor": pf,
        "net_pnl": round(net, 2),
        "gross_profit": round(gp, 2),
        "gross_loss": round(gl, 2),
        "avg_win": round(gp / len(wins), 2) if wins else 0.0,
        "avg_loss": round(-gl / len(losses), 2) if losses else 0.0,
        "max_dd_pnl": round(max_dd, 2),
        "buy_count": len(buys),
        "buy_wins": sum(1 for t in buys if t["realized_pnl"] > 0.01),
        "buy_pnl": round(sum(t["realized_pnl"] for t in buys), 2),
        "sell_count": len(sells),
        "sell_wins": sum(1 for t in sells if t["realized_pnl"] > 0.01),
        "sell_pnl": round(sum(t["realized_pnl"] for t in sells), 2),
        "outcomes": outcomes,
    }


def _is_manual_trade(row: dict[str, Any]) -> bool:
    return (
        str(row.get("flow_id") or "").strip().upper() == "MANUAL"
        or str(row.get("origin") or "").strip().lower() == "manual"
    )


def build_symbol_trading_report(
    symbol: str,
    *,
    period: str = "30d",
    mode_filter: str = "all",
    origin_filter: str = "all",
    data_dir: str | Path = "data",
) -> dict[str, Any]:
    sym_clean = next((s for s in LIVE_SYMBOLS if s.upper() == (symbol or "").strip().upper()), "XAUUSDc")
    data_path = Path(data_dir)
    if not data_path.is_absolute():
        data_path = ROOT_DIR / data_path

    now_vn = datetime.now(tz=VN_TZ)
    today_start = now_vn.replace(hour=0, minute=0, second=0, microsecond=0)
    since_msc: int | None = None
    until_msc: int | None = None
    p_key = (period or "30d").strip().lower()
    if p_key == "today":
        since_msc = int(today_start.timestamp() * 1000)
    elif p_key == "yesterday":
        y_start = today_start - timedelta(days=1)
        since_msc = int(y_start.timestamp() * 1000)
        until_msc = int(today_start.timestamp() * 1000)
    elif p_key == "7d":
        since_msc = int((now_vn - timedelta(days=7)).timestamp() * 1000)
    elif p_key == "30d":
        since_msc = int((now_vn - timedelta(days=30)).timestamp() * 1000)
    elif p_key == "90d":
        since_msc = int((now_vn - timedelta(days=90)).timestamp() * 1000)
    else:
        p_key = "all"

    roster = _build_symbol_flow_roster(sym_clean, data_path)
    roster_by_id = {item["flow_id"]: item for item in roster}
    sym_prefix = _core_slot_code(sym_clean, 1)[:1] or "X"
    legacy_flow_id = f"{sym_prefix}0"

    live_db = data_path / "paper_trading.sqlite3"
    live_closed, live_open = _read_db_trades(
        live_db,
        sym_clean,
        mode_tag="live",
        forced_flow_id=None,
        since_msc=since_msc,
        until_msc=until_msc,
    )

    paper_closed: list[dict[str, Any]] = []
    paper_open: list[dict[str, Any]] = []
    seen_dbs: set[Path] = {live_db.resolve()} if live_db.exists() else set()
    for item in roster:
        pdb: Path = item["paper_db"]
        if not pdb.exists():
            continue
        rp = pdb.resolve()
        if rp in seen_dbs:
            continue
        seen_dbs.add(rp)
        c_rows, o_rows = _read_db_trades(
            pdb,
            sym_clean,
            mode_tag="paper",
            forced_flow_id=item["flow_id"],
            since_msc=since_msc,
            until_msc=until_msc,
        )
        paper_closed.extend(c_rows)
        paper_open.extend(o_rows)

    boss_paper_db = data_path / "boss_paper.db"
    if boss_paper_db.exists():
        boss_rp = boss_paper_db.resolve()
        if boss_rp not in seen_dbs:
            seen_dbs.add(boss_rp)
            bc_rows, bo_rows = _read_db_trades(
                boss_paper_db,
                sym_clean,
                mode_tag="paper",
                forced_flow_id="BOSS",
                since_msc=since_msc,
                until_msc=until_msc,
            )
            paper_closed.extend(bc_rows)
            paper_open.extend(bo_rows)

    of_key = (origin_filter or "all").strip().lower()
    if of_key == "manual":
        live_closed = [t for t in live_closed if _is_manual_trade(t)]
        live_open = [op for op in live_open if _is_manual_trade(op)]
        paper_closed = [t for t in paper_closed if _is_manual_trade(t)]
        paper_open = [op for op in paper_open if _is_manual_trade(op)]
    elif of_key == "auto":
        live_closed = [t for t in live_closed if not _is_manual_trade(t)]
        live_open = [op for op in live_open if not _is_manual_trade(op)]
        paper_closed = [t for t in paper_closed if not _is_manual_trade(t)]
        paper_open = [op for op in paper_open if not _is_manual_trade(op)]
    else:
        of_key = "all"

    mf = (mode_filter or "all").strip().lower()
    if mf == "live":
        filtered_closed = list(live_closed)
        filtered_open = list(live_open)
    elif mf == "paper":
        filtered_closed = list(paper_closed)
        filtered_open = list(paper_open)
    else:
        mf = "all"
        filtered_closed = live_closed + paper_closed
        filtered_open = live_open + paper_open

    filtered_closed.sort(key=lambda x: x["closed_at_msc"], reverse=True)
    filtered_open.sort(key=lambda x: x["opened_at_msc"], reverse=True)

    flow_map: dict[tuple[str, str], dict[str, Any]] = {}
    for item in roster:
        if of_key == "manual":
            continue
        if mf != "all" and item["mode"] != mf:
            continue
        key = (item["flow_id"], item["mode"])
        flow_map[key] = {
            "flow_id": item["flow_id"],
            "mode": item["mode"],
            "strategy": item["strategy"],
            "tf": item["tf"],
            "active_roster": True,
            "trades": [],
            "open_count": 0,
        }

    for t in filtered_closed:
        if t["flow_id"] not in ("MANUAL", "BOSS") and t["flow_id"] not in roster_by_id:
            t["flow_id"] = legacy_flow_id
        key = (t["flow_id"], t["mode"])
        if key not in flow_map:
            r_meta = roster_by_id.get(t["flow_id"])
            strat_lbl = (
                r_meta["strategy"]
                if r_meta
                else ("manual" if t["flow_id"] == "MANUAL" else ("boss_ai_review" if t["flow_id"] == "BOSS" else "legacy"))
            )
            flow_map[key] = {
                "flow_id": t["flow_id"],
                "mode": t["mode"],
                "strategy": strat_lbl,
                "tf": r_meta["tf"] if r_meta else ("23TF" if t["flow_id"] == "BOSS" else "-"),
                "active_roster": bool(r_meta) or t["flow_id"] == "BOSS",
                "trades": [],
                "open_count": 0,
            }
        flow_map[key]["trades"].append(t)

    for op in filtered_open:
        if op["flow_id"] not in ("MANUAL", "BOSS") and op["flow_id"] not in roster_by_id:
            op["flow_id"] = legacy_flow_id
        key = (op["flow_id"], op["mode"])
        if key not in flow_map:
            r_meta = roster_by_id.get(op["flow_id"])
            strat_lbl = (
                r_meta["strategy"]
                if r_meta
                else ("manual" if op["flow_id"] == "MANUAL" else ("boss_ai_review" if op["flow_id"] == "BOSS" else "legacy"))
            )
            flow_map[key] = {
                "flow_id": op["flow_id"],
                "mode": op["mode"],
                "strategy": strat_lbl,
                "tf": r_meta["tf"] if r_meta else ("23TF" if op["flow_id"] == "BOSS" else "-"),
                "active_roster": bool(r_meta) or op["flow_id"] == "BOSS",
                "trades": [],
                "open_count": 0,
            }
        flow_map[key]["open_count"] += 1

    by_flow: list[dict[str, Any]] = []
    for info in flow_map.values():
        m = _compute_metrics(info["trades"])
        by_flow.append(
            {
                "flow_id": info["flow_id"],
                "mode": info["mode"],
                "strategy": info["strategy"],
                "tf": info["tf"],
                "active_roster": info["active_roster"],
                "open_count": info["open_count"],
                **m,
            }
        )
    by_flow.sort(key=lambda x: (0 if x["mode"] == "live" else 1, -x["count"], x["flow_id"]))

    day_buckets: dict[str, dict[str, Any]] = {}
    for t in filtered_closed:
        d_key = t["day_vn"]
        b = day_buckets.setdefault(
            d_key,
            {"day": d_key, "count": 0, "wins": 0, "losses": 0, "live_pnl": 0.0, "paper_pnl": 0.0},
        )
        b["count"] += 1
        if t["realized_pnl"] > 0.01:
            b["wins"] += 1
        elif t["realized_pnl"] < -0.01:
            b["losses"] += 1
        if t["mode"] == "live":
            b["live_pnl"] = round(b["live_pnl"] + t["realized_pnl"], 2)
        else:
            b["paper_pnl"] = round(b["paper_pnl"] + t["realized_pnl"], 2)

    by_day = sorted(day_buckets.values(), key=lambda x: x["day"], reverse=True)[:14]

    ordered_closed = sorted(filtered_closed, key=lambda x: x["closed_at_msc"])
    equity_curve: list[dict[str, Any]] = []
    eq_acc = 0.0
    eq_peak = 0.0
    for t in ordered_closed:
        eq_acc += float(t["realized_pnl"] or 0.0)
        if eq_acc > eq_peak:
            eq_peak = eq_acc
        equity_curve.append(
            {
                "ts": t["closed_at_msc"],
                "time_vn": t["closed_vn"],
                "flow_id": t["flow_id"],
                "mode": t["mode"],
                "pnl": round(float(t["realized_pnl"] or 0.0), 2),
                "eq": round(eq_acc, 2),
                "dd": round(eq_acc - eq_peak, 2),
            }
        )

    return {
        "symbol": sym_clean,
        "period": p_key,
        "mode_filter": mf,
        "origin_filter": of_key,
        "generated_at_vn": now_vn.strftime("%d/%m/%Y %H:%M:%S"),
        "live_summary": _compute_metrics(live_closed),
        "paper_summary": _compute_metrics(paper_closed),
        "filtered_summary": _compute_metrics(filtered_closed),
        "open_positions": filtered_open,
        "by_flow": by_flow,
        "by_day": by_day,
        "equity_curve": equity_curve,
        "recent_trades": filtered_closed[:100],
    }

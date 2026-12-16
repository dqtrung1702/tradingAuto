"""Báo cáo tổng hợp & phân tích hiệu suất giao dịch theo từng mã (Live MT5 + Paper độc lập)."""

from __future__ import annotations

import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from app.configs.symbol_profiles import (
    LIVE_SYMBOLS,
    SYMBOL_STRATEGY_PROFILES,
    core_slot_flow_id,
    core_slot_paper_db_relpath,
)
from app.experimental_flows import resolve_effective_flow_configs

VN_TZ = timezone(timedelta(hours=7))


def _core_slot_code(symbol: str, slot: int) -> str:
    return core_slot_flow_id(symbol, slot)


def _resolve_live_flow_id(symbol: str, origin: str) -> str:
    org = (origin or "").strip().lower()
    if not org or org == "manual":
        return "MANUAL"
    if org in ("auto_smc", "auto_l1"):
        return _core_slot_code(symbol, 1)
    if org in ("auto_l2", "auto_sfp"):
        return _core_slot_code(symbol, 2)
    if org.startswith("auto_"):
        code = org[5:].upper()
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


def _estimate_r(side: str, entry: float, sl: float, exit_px: float) -> float | None:
    if entry <= 0 or sl <= 0 or exit_px <= 0:
        return None
    risk = abs(entry - sl)
    if risk <= 1e-9:
        return None
    diff = (exit_px - entry) if side.strip().lower() == "buy" else (entry - exit_px)
    r_val = diff / risk
    # Khi SL đã dời sát hoặc vượt qua entry (Trailing/BE), khoảng cách |entry - stop_loss| không còn là initial SL;
    # kẹp trần hợp lý [-2.5R .. +6.0R] để tránh phóng đại R ảo khi stop_loss trong bảng closed_trades là final SL.
    if r_val > 6.0 or r_val < -2.5:
        return None
    return round(r_val, 2)


def _fmt_vn(msc: int | None) -> str:
    if not msc:
        return "-"
    return datetime.fromtimestamp(int(msc) / 1000.0, tz=VN_TZ).strftime("%d/%m %H:%M")


def _day_vn(msc: int | None) -> str:
    if not msc:
        return "-"
    return datetime.fromtimestamp(int(msc) / 1000.0, tz=VN_TZ).strftime("%Y-%m-%d")


def _build_symbol_flow_roster(symbol: str, data_dir: Path) -> list[dict[str, Any]]:
    sym_u = symbol.strip().upper()
    roster: list[dict[str, Any]] = []
    prof = SYMBOL_STRATEGY_PROFILES.get(sym_u) or next(
        (v for k, v in SYMBOL_STRATEGY_PROFILES.items() if k.upper() == sym_u),
        None,
    )
    if prof is not None:
        if prof.enable_luong_1:
            code1 = _core_slot_code(prof.symbol, 1)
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

    for cfg in resolve_effective_flow_configs():
        if cfg.symbol.strip().upper() != sym_u or not cfg.enabled:
            continue
        db_p = Path(cfg.db_path)
        if not db_p.is_absolute():
            db_p = data_dir.parent / db_p
        roster.append(
            {
                "flow_id": cfg.flow_id,
                "mode": "live" if cfg.live_mode else "paper",
                "strategy": cfg.poi_kind,
                "tf": f"{cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf}",
                "paper_db": db_p,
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
    try:
        conn = sqlite3.connect(str(db_path))
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        tables = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        owners: dict[Any, str] = {}
        if "paper_position_owners" in tables:
            for r in cur.execute("SELECT position_id, origin FROM paper_position_owners"):
                owners[r["position_id"]] = str(r["origin"] or "")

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
                pid = r["position_id"]
                origin = owners.get(pid, "")
                flow_id = forced_flow_id or _resolve_live_flow_id(symbol, origin)
                entry = float(r["entry_price"] or 0.0)
                sl = float(r["stop_loss"] or 0.0)
                tp = float(r["take_profit"] or 0.0)
                exit_px = float(r["exit_price"] or 0.0)
                pnl = float(r["realized_pnl"] or 0.0)
                side = str(r["side"] or "").lower()
                r_est = _estimate_r(side, entry, sl, exit_px)
                outcome = _classify_outcome(r["reason"], pnl, r_est)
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
                        "volume": float(r["volume"] or 0.0),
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
                        "outcome": outcome,
                        "realized_pnl": round(pnl, 2),
                        "r_est": r_est,
                    }
                )

        if "open_positions" in tables:
            for r in cur.execute("SELECT * FROM open_positions WHERE UPPER(symbol) = ? ORDER BY opened_at_msc DESC", (sym_u,)):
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
                        "volume": float(r["volume"] or 0.0),
                        "entry_price": float(r["entry_price"] or 0.0),
                        "stop_loss": float(r["stop_loss"] or 0.0),
                        "take_profit": float(r["take_profit"] or 0.0),
                        "opened_at_msc": open_msc,
                        "opened_vn": _fmt_vn(open_msc),
                    }
                )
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


def build_symbol_trading_report(
    symbol: str,
    *,
    period: str = "30d",
    mode_filter: str = "all",
    data_dir: str | Path = "data",
) -> dict[str, Any]:
    """Tạo báo cáo giao dịch chi tiết của một mã (tách bạch Live MT5 & Paper độc lập)."""
    sym_clean = next((s for s in LIVE_SYMBOLS if s.upper() == (symbol or "").strip().upper()), "XAUUSDc")
    data_path = Path(data_dir)
    if not data_path.is_absolute():
        data_path = Path(os.getcwd()) / data_path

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

    # 1. Đọc kho Live MT5 chính (data/paper_trading.sqlite3)
    live_db = data_path / "paper_trading.sqlite3"
    live_closed, live_open = _read_db_trades(
        live_db,
        sym_clean,
        mode_tag="live",
        forced_flow_id=None,
        since_msc=since_msc,
        until_msc=until_msc,
    )

    # 2. Đọc toàn bộ kho Paper độc lập của các luồng thuộc mã này (kể cả luồng nay đã nâng lên Live)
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

    # 3. Thống kê theo từng Luồng (bao phủ đủ toàn bộ đội hình active + lệnh cũ/manual nếu có)
    flow_map: dict[tuple[str, str], dict[str, Any]] = {}
    for item in roster:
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
        key = (t["flow_id"], t["mode"])
        if key not in flow_map:
            flow_map[key] = {
                "flow_id": t["flow_id"],
                "mode": t["mode"],
                "strategy": "manual / legacy",
                "tf": "-",
                "active_roster": False,
                "trades": [],
                "open_count": 0,
            }
        flow_map[key]["trades"].append(t)

    for op in filtered_open:
        key = (op["flow_id"], op["mode"])
        if key not in flow_map:
            flow_map[key] = {
                "flow_id": op["flow_id"],
                "mode": op["mode"],
                "strategy": "manual / legacy",
                "tf": "-",
                "active_roster": False,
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

    # 4. Thống kê theo Ngày (14 ngày gần nhất có phát sinh lệnh)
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

    return {
        "symbol": sym_clean,
        "period": p_key,
        "mode_filter": mf,
        "generated_at_vn": now_vn.strftime("%d/%m/%Y %H:%M:%S"),
        "live_summary": _compute_metrics(live_closed),
        "paper_summary": _compute_metrics(paper_closed),
        "filtered_summary": _compute_metrics(filtered_closed),
        "open_positions": filtered_open,
        "by_flow": by_flow,
        "by_day": by_day,
        "recent_trades": filtered_closed[:100],
    }

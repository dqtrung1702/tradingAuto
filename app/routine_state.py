"""Bộ nhớ tóm tắt xuyên phiên (Cross-Session Routine Context State) & kiểm định Read-Only 19 luồng ngang hàng.

Cung cấp các hàm 100% Read-Only đối với SQLite (`?mode=ro`) phục vụ:
  1. `scripts/monthly_strategy_audit.py`: quét đồng thời DB Live MT5 (`data/paper_trading.sqlite3`) và toàn bộ
     các DB Paper cô lập (`data/l1_*`, `data/l2_*`, `data/l4..l10_*`, `data/btc_b3..b7_*`) để chấm điểm cổng
     chuyển đổi `Paper ⇄ Live` (`evaluate_promotion_gate`).
  2. `data/routine_context_state.json`: tệp trạng thái gọn (< 5 KB) đồng bộ bởi 3 Scheduled Automations
     (`build_daily_liquidity_map.py`, `tuning_report.py` / `update_smc_params.py`, `monthly_strategy_audit.py`)
     giúp mọi phiên chạy định kỳ đọc ngay bối cảnh phiên trước mà không bị "mất trí nhớ".
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import logging
import math
import os
from pathlib import Path
import sqlite3
from typing import Any
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

from .configs import (
    FLOW_PAPER_INITIAL_BALANCE,
    LIVE_SYMBOLS,
    core_slot_flow_id,
    core_slot_matching_origins,
    core_slot_paper_db_relpath,
    get_symbol_profile,
    is_forex_l2_only_symbol,
)
from .experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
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


def session_vn(dt_utc: datetime) -> str:
    vn_hour = dt_utc.astimezone(HCM).hour
    if 7 <= vn_hour < 14:
        return "Phiên Á (07-14h)"
    if 14 <= vn_hour < 19:
        return "Phiên Âu (14-19h)"
    return "Phiên Mỹ (19-07h)"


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
    uri = f"file:{db_path.resolve().as_posix()}?mode=ro"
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
    """Đọc tham số SMC của 1 symbol từ SQLite ở chế độ 100% Read-Only (fallback SymbolStrategyProfile)."""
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
    """Đọc các lệnh đã đóng từ `closed_trades` ở chế độ Read-Only (`?mode=ro`)."""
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
        origins: dict[str, str] = {}
        for owner_tbl in ("paper_position_owners", "position_origins"):
            if owner_tbl in tables:
                for r in conn.execute(f"SELECT position_id, origin FROM {owner_tbl}").fetchall():
                    origins[str(r["position_id"])] = str(r["origin"])
                break
        rows = conn.execute(
            """
            SELECT position_id, symbol, side, volume, entry_price, stop_loss, take_profit,
                   opened_at_msc, exit_price, closed_at_msc, reason, realized_pnl
            FROM closed_trades
            WHERE closed_at_msc >= ?
            ORDER BY closed_at_msc ASC
            """,
            (cutoff_msc,),
        ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            pid = str(r["position_id"])
            origin_val = origins.get(pid, default_origin)
            if origins_filter is not None and origin_val not in origins_filter:
                continue
            pnl_dec = Decimal(str(r["realized_pnl"]))
            entry_dec = Decimal(str(r["entry_price"]))
            sl_dec = Decimal(str(r["stop_loss"]))
            side = str(r["side"])
            reason = str(r["reason"])
            outcome = classify_close_outcome(
                reason,
                pnl_dec,
                side=side,
                entry_price=entry_dec,
                stop_loss=sl_dec,
                symbol=str(r["symbol"]).strip(),
            )
            opened_msc = int(r["opened_at_msc"])
            closed_msc = int(r["closed_at_msc"])
            open_dt = datetime.fromtimestamp(opened_msc / 1000.0, tz=timezone.utc)
            close_dt = datetime.fromtimestamp(closed_msc / 1000.0, tz=timezone.utc)
            out.append(
                {
                    "position_id": pid,
                    "symbol": str(r["symbol"]).strip(),
                    "side": side,
                    "volume": float(r["volume"]),
                    "entry_price": float(entry_dec),
                    "stop_loss": float(sl_dec),
                    "take_profit": float(r["take_profit"]),
                    "exit_price": float(r["exit_price"]),
                    "opened_at": open_dt,
                    "closed_at": close_dt,
                    "hold_min": max(0.0, (closed_msc - opened_msc) / 60000.0),
                    "reason": reason,
                    "outcome": outcome,
                    "origin": origin_val,
                    "pnl_usd": float(pnl_dec),
                    "pnl_usc": float(pnl_dec) * 100.0,
                    "session": session_vn(open_dt),
                    "weekday": open_dt.astimezone(HCM).strftime("%a"),
                }
            )
        return out
    finally:
        conn.close()


def compute_group_stats(trades: list[dict[str, Any]]) -> dict[str, Any]:
    """Tính tập chỉ số hiệu suất chuẩn cho 1 danh sách lệnh đóng."""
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
    """Đọc override cấu hình luồng chuyên biệt (100% Read-Only) dùng chung resolver với runtime."""
    main_db = Path(live_db_path) if live_db_path is not None else (root / "data" / "paper_trading.sqlite3")
    return load_all_flow_overrides(db_path=main_db, root_dir=root)


def discover_peer_flows_readonly(
    root_dir: Path | None = None,
    live_db_path: Path | None = None,
) -> list[dict[str, Any]]:
    root = Path(root_dir).resolve() if root_dir is not None else ROOT_DIR
    main_db = Path(live_db_path) if live_db_path is not None else (root / "data" / "paper_trading.sqlite3")
    flows: list[dict[str, Any]] = []

    for sym in LIVE_SYMBOLS:
        sprof = get_symbol_profile(sym)
        st = load_live_params_readonly(main_db, sym)
        is_xau = "XAU" in sym.upper() or "GOLD" in sym.upper()
        if (sprof is None or bool(sprof.enable_luong_1)) and not is_forex_l2_only_symbol(sym):
            fid = core_slot_flow_id(sym, 1)
            mode = "OFF" if not st["enabled"] else ("LIVE" if st["l1_live_mode"] else "PAPER")
            live_origs = set(core_slot_matching_origins(sym, 1))
            role_lbl = (
                f"Strong OB ({st['trigger_tf']}/{st['setup_tf']}/{st['macro_tf']})"
                if (sprof is not None and sprof.l1_ob_only)
                else (
                    f"Composite POI ({st['trigger_tf']}/{st['setup_tf']}/{st['macro_tf']})"
                    if is_xau
                    else f"POI Stack ({st['trigger_tf']}/{st['setup_tf']}/{st['macro_tf']})"
                )
            )
            paper_db1 = root / core_slot_paper_db_relpath(sym, 1)
            if not paper_db1.exists():
                legacy_db1 = root / f"data/l1_{sym.lower()}_paper_trading.sqlite3"
                if legacy_db1.exists():
                    paper_db1 = legacy_db1
            flows.append(
                {
                    "flow_key": f"{sym}:{fid}",
                    "flow_id": fid,
                    "symbol": sym,
                    "role": role_lbl,
                    "configured_mode": mode,
                    "paper_db_path": paper_db1,
                    "initial_balance_usc": float(FLOW_PAPER_INITIAL_BALANCE),
                    "live_origins": live_origs,
                }
            )
        if sprof is None or bool(sprof.enable_luong_2):
            fid2 = core_slot_flow_id(sym, 2)
            mode2 = "OFF" if not st["l2_enabled"] else ("LIVE" if st["l2_live_mode"] else "PAPER")
            paper_db2 = root / core_slot_paper_db_relpath(sym, 2)
            if not paper_db2.exists():
                legacy_db2 = root / f"data/l2_{sym.lower()}_paper_trading.sqlite3"
                if legacy_db2.exists():
                    paper_db2 = legacy_db2
            flows.append(
                {
                    "flow_key": f"{sym}:{fid2}",
                    "flow_id": fid2,
                    "symbol": sym,
                    "role": f"SFP Sweep ({st['l2_trigger_tf']}/{st['l2_setup_tf']}/{st['l2_macro_tf']})",
                    "configured_mode": mode2,
                    "paper_db_path": paper_db2,
                    "initial_balance_usc": float(FLOW_PAPER_INITIAL_BALANCE),
                    "live_origins": set(core_slot_matching_origins(sym, 2)),
                }
            )

    for cfg in resolve_effective_flow_configs(db_path=main_db, root_dir=root):
        db_raw = Path(str(cfg.db_path))
        paper_db = db_raw if db_raw.is_absolute() else (root / db_raw)
        flows.append(
            {
                "flow_key": f"{cfg.symbol}:{cfg.flow_id}",
                "flow_id": cfg.flow_id,
                "symbol": cfg.symbol,
                "role": f"{cfg.poi_kind} ({cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf})",
                "configured_mode": "OFF" if not cfg.enabled else ("LIVE" if cfg.live_mode else "PAPER"),
                "paper_db_path": paper_db,
                "initial_balance_usc": float(cfg.initial_balance),
                "live_origins": {f"auto_{cfg.flow_id.lower()}"},
            }
        )
    return flows


def evaluate_promotion_gate(
    configured_mode: str,
    live_stats: dict[str, Any],
    paper_stats: dict[str, Any],
    initial_balance_usc: float = 4000.0,
) -> dict[str, str]:
    """Cổng đánh giá chuyển đổi `Paper ⇄ Live` chống overfit cho từng cá thể luồng."""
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

    # mode == "LIVE"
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
    """Tổng hợp và ghi nguyên tử `data/routine_context_state.json` (100% an toàn, không làm hỏng luồng chính)."""
    try:
        root = Path(root_dir).resolve() if root_dir is not None else ROOT_DIR
        target = Path(state_path) if state_path is not None else (root / "data" / "routine_context_state.json")
        now_dt = now_utc.astimezone(timezone.utc) if now_utc is not None else datetime.now(timezone.utc)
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

        for pf in peer_flows:
            sym = pf["symbol"]
            fid = pf["flow_id"]
            sym_up = sym.upper()
            origins = set(pf["live_origins"]) - {"auto_smc"}
            default_smc_fid = core_slot_flow_id(sym_up, 1)
            fl_live_7d = [
                t for t in live_all_7d
                if t["symbol"].upper() == sym_up
                and (
                    t["origin"] in origins
                    or (
                        t["origin"] in ("auto_smc", "legacy", "unknown")
                        and fill_flow_map.get(t["position_id"], default_smc_fid if t["origin"] == "auto_smc" else "") == fid
                    )
                )
            ]
            st_l, last_l = _trailing_losing_streak(fl_live_7d)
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
                if t["origin"] != "manual" and t["symbol"].upper() == sym_up
            ]
            paper_all_7d.extend(p_trades_7d)
            st_p, last_p = _trailing_losing_streak(p_trades_7d)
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

        # Preserve & update the 3 memory branches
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

        target.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = target.with_suffix(".tmp")
        tmp_path.write_text(json.dumps(state, indent=2, ensure_ascii=False), encoding="utf-8")
        tmp_path.replace(target)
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

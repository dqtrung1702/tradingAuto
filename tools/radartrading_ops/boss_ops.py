from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3
import statistics
from typing import Any, Callable

import pandas as pd

from app.boss_flow import (
    DEFAULT_BOSS_MODEL,
    _filter_closed_df,
    _frame_matches_tf_step,
    _resolve_tf_delta,
    _to_utc_timestamp,
    build_signal_review_payload,
    fetch_binance_derivatives_positioning,
    refresh_cftc_cot_cache,
    resolve_micro_tf,
    run_signal_review_with_agy,
)
from app.ohlcv_store import ParquetOHLCVStore
from tools import agent_bus
from tools.radartrading_ops.diagnostics import resolve_main_ohlcv_dir
from tools.radartrading_ops.file_io import sqlite_readonly_uri
from tools.radartrading_ops.roster_ssot import get_flows_roster_ssot, resolve_root_dir

PEER_UNIVERSE: tuple[str, ...] = (
    "EURUSDc",
    "GBPUSDc",
    "XAUUSDc",
    "BTCUSDc",
    "USOILc",
    "USTECc",
    "US500c",
    "DXY",
)


def _load_tf_frame_from_store(store: ParquetOHLCVStore, symbol: str, tf: str) -> pd.DataFrame:
    variants: list[str] = []
    raw = str(tf or "").strip()
    if raw:
        low = raw.lower()
        if raw == "1M":
            variants.append("1M")
        elif low in ("1m", "1min"):
            variants.append("1min")
        else:
            if low.endswith("m") and low[:-1].isdigit():
                variants.append(f"{low[:-1]}min")
            if raw not in variants:
                variants.append(raw)
            if low not in variants:
                variants.append(low)
            if low.endswith("min") and low[:-3].isdigit():
                m_short = f"{low[:-3]}m"
                if m_short not in variants:
                    variants.append(m_short)
    target_delta = _resolve_tf_delta(raw) if raw else None
    for cand_tf in variants:
        try:
            df = store.load_frame(cand_tf, symbol)
            if isinstance(df, pd.DataFrame) and not df.empty:
                if target_delta is not None and not _frame_matches_tf_step(df, target_delta):
                    continue
                return df
        except Exception:
            continue
    return pd.DataFrame()


def _resolve_pit_bid_ask(
    *,
    data_dir: Path,
    symbol: str,
    as_of_ts: pd.Timestamp,
    ltf_closed: pd.DataFrame,
    micro_closed: pd.DataFrame,
) -> tuple[float, float, str]:
    as_of_ms = int(as_of_ts.timestamp() * 1000)
    tick_root = data_dir / "parquet_ticks" / symbol.strip().upper()
    if tick_root.is_dir():
        for day_offset in (0, -1):
            day_dt = (as_of_ts + pd.Timedelta(days=day_offset)).date()
            p_file = tick_root / f"{day_dt.strftime('%Y%m%d')}.parquet"
            if not p_file.is_file():
                continue
            try:
                t_df = pd.read_parquet(p_file, columns=["time_msc", "bid", "ask"])
                if t_df.empty:
                    continue
                sub = t_df[(t_df["time_msc"] <= as_of_ms) & (t_df["time_msc"] >= as_of_ms - 900_000)]
                if not sub.empty:
                    row = sub.iloc[-1]
                    b_val = float(row["bid"])
                    a_val = float(row["ask"])
                    if math.isfinite(b_val) and math.isfinite(a_val) and b_val > 0 and a_val >= b_val:
                        return b_val, a_val, "tick_exact"
            except Exception:
                continue

    ref_df = micro_closed if not micro_closed.empty else ltf_closed
    if ref_df.empty:
        raise ValueError(f"Không tìm thấy dữ liệu giá PIT cho {symbol} tại {as_of_ts.isoformat()}.")
    last_close = float(ref_df.iloc[-1]["close"])
    recent_ranges = (ref_df["high"].tail(20).astype(float) - ref_df["low"].tail(20).astype(float)).mean()
    est_spread = max(1e-5, float(recent_ranges) * 0.04) if math.isfinite(recent_ranges) and recent_ranges > 0 else abs(last_close) * 0.0001
    half = est_spread * 0.5
    return round(last_close - half, 6), round(last_close + half, 6), "ohlc_close_spread_estimate"


def _evaluate_context_completeness(payload: dict[str, Any]) -> dict[str, Any]:
    tfs = payload.get("timeframes") or {}
    htf_ok = len((tfs.get("htf") or {}).get("candles") or []) >= 15
    mtf_ok = len((tfs.get("mtf") or {}).get("candles") or []) >= 15
    ltf_ok = len((tfs.get("ltf") or {}).get("candles") or []) >= 15
    has_micro = len((tfs.get("micro") or {}).get("candles") or []) >= 5

    pois = payload.get("poi_zones") or []
    buy_pois = [z for z in pois if z.get("side") == "buy"]
    sell_pois = [z for z in pois if z.get("side") == "sell"]
    in_poi = any(bool(z.get("in_zone")) for z in pois)
    nearest_poi_atr = min((float(z.get("dist_atr", 99.0)) for z in pois), default=None)

    liq = payload.get("liquidity") or {}
    pools = liq.get("pools") or []
    reactions = liq.get("recent_reactions") or []
    dr = payload.get("dealing_range") or {}
    sess = payload.get("session_context") or {}
    inter = payload.get("intermarket") or {}
    smt = inter.get("smt_divergence") or {}
    pos = payload.get("positioning") or {}
    m_sched = payload.get("macro_schedule") or {}
    m_ctx = payload.get("market_context") or {}

    cur = payload.get("current_price") or {}
    ask_px = float(cur.get("ask") or 0.0)
    bid_px = float(cur.get("bid") or 0.0)
    cost = float(cur.get("round_trip_cost") or 0.0)
    ltf_atr = float((tfs.get("ltf") or {}).get("atr") or 0.0)

    max_rr_long: float | None = None
    if buy_pois and pools and ask_px > 0 and ltf_atr > 0:
        best_b = buy_pois[0]
        sl_l = float(best_b["lower"]) - 0.15 * ltf_atr
        if sl_l < ask_px:
            up_targets = [float(p["price"]) for p in pools if float(p["price"]) > ask_px]
            if up_targets:
                tp_l = max(up_targets)
                risk_l = (ask_px - sl_l) + cost
                rew_l = (tp_l - ask_px) - cost
                if risk_l > 0 and rew_l > 0:
                    max_rr_long = round(rew_l / risk_l, 2)

    max_rr_short: float | None = None
    if sell_pois and pools and bid_px > 0 and ltf_atr > 0:
        best_s = sell_pois[0]
        sl_s = float(best_s["upper"]) + 0.15 * ltf_atr
        if sl_s > bid_px:
            dn_targets = [float(p["price"]) for p in pools if float(p["price"]) < bid_px]
            if dn_targets:
                tp_s = min(dn_targets)
                risk_s = (sl_s - bid_px) + cost
                rew_s = (bid_px - tp_s) - cost
                if risk_s > 0 and rew_s > 0:
                    max_rr_short = round(rew_s / risk_s, 2)

    checks = [
        htf_ok and mtf_ok and ltf_ok,
        has_micro,
        len(pois) > 0,
        dr.get("price_zone") not in (None, "unknown"),
        len(pools) > 0,
        sess.get("day_open_utc") is not None,
        int(inter.get("peer_count") or 0) >= 2,
        m_ctx.get("ltf_rvol_20") is not None,
        pos.get("source") is not None or bool(smt.get("detected")) or inter.get("usd_basket_bias") is not None,
    ]
    comp_pct = round((sum(1 for flag in checks if flag) / len(checks)) * 100.0, 1)

    return {
        "core_timeframes_ready": bool(htf_ok and mtf_ok and ltf_ok),
        "has_micro_tf": has_micro,
        "micro_tf": (tfs.get("micro") or {}).get("tf"),
        "micro_body_break": ((tfs.get("micro") or {}).get("structure") or {}).get("last_body_break"),
        "poi_zones_count": len(pois),
        "buy_pois_count": len(buy_pois),
        "sell_pois_count": len(sell_pois),
        "in_poi_zone": in_poi,
        "nearest_poi_dist_atr": nearest_poi_atr,
        "dealing_range_zone": dr.get("price_zone"),
        "liquidity_pools_count": len(pools),
        "recent_reactions_count": len(reactions),
        "active_session": sess.get("active_session"),
        "ltf_rvol_20": m_ctx.get("ltf_rvol_20"),
        "peer_count": int(inter.get("peer_count") or 0),
        "usd_basket_bias": inter.get("usd_basket_bias"),
        "smt_detected": bool(smt.get("detected")),
        "smt_kind": smt.get("kind"),
        "positioning_source": pos.get("source"),
        "upcoming_news_count": len(m_sched.get("upcoming_events") or []),
        "active_thin_liquidity_count": len(m_sched.get("active_thin_liquidity") or []),
        "max_structural_rr_long": max_rr_long,
        "max_structural_rr_short": max_rr_short,
        "completeness_score_pct": comp_pct,
    }


def _resolve_flow_spec(
    base_root: Path,
    *,
    flow_id: str | None = None,
    symbol: str | None = None,
    htf_tf: str | None = None,
    mtf_tf: str | None = None,
    ltf_tf: str | None = None,
    roster_cache: dict[str, Any] | None = None,
) -> dict[str, str]:
    roster = roster_cache if roster_cache is not None else get_flows_roster_ssot(root_dir=base_root)
    flows_map = roster.get("flows") if isinstance(roster, dict) else {}
    if flow_id and str(flow_id).strip():
        fid = str(flow_id).strip().upper()
        if not isinstance(flows_map, dict) or fid not in flows_map:
            raise ValueError(f"Unknown flow_id: {fid!r}")
        desc = flows_map[fid]
        tfs = desc.get("timeframes") if isinstance(desc.get("timeframes"), dict) else {}
        return {
            "flow_id": fid,
            "symbol": str(symbol or desc.get("symbol") or "").strip(),
            "htf_tf": str(htf_tf or tfs.get("macro_tf") or "4h").strip(),
            "mtf_tf": str(mtf_tf or tfs.get("setup_tf") or "1h").strip(),
            "ltf_tf": str(ltf_tf or tfs.get("trigger_tf") or "15m").strip(),
            "mode": "live" if str(desc.get("requested_mode") or "").upper() == "LIVE" else "paper",
        }
    if not symbol or not str(symbol).strip():
        raise ValueError("Phải cung cấp 'flow_id' hoặc 'symbol'.")
    return {
        "flow_id": "BOSS_PIT",
        "symbol": str(symbol).strip(),
        "htf_tf": str(htf_tf or "4h").strip(),
        "mtf_tf": str(mtf_tf or "1h").strip(),
        "ltf_tf": str(ltf_tf or "15m").strip(),
        "mode": "paper",
    }


def build_pit_boss_payload(
    *,
    root_dir: Path | None = None,
    flow_id: str | None = None,
    symbol: str | None = None,
    as_of: Any = None,
    htf_tf: str | None = None,
    mtf_tf: str | None = None,
    ltf_tf: str | None = None,
    bid: float | None = None,
    ask: float | None = None,
    enable_external_positioning: bool = False,
    include_candles: bool = True,
    invoke_agy: bool = False,
    model: str | None = None,
    runner: Callable[..., dict[str, Any]] | None = None,
    roster_cache: dict[str, Any] | None = None,
    frame_cache: dict[tuple[str, str], pd.DataFrame] | None = None,
) -> dict[str, Any]:
    base_root = resolve_root_dir(root_dir)
    data_dir = base_root / "data"
    spec = _resolve_flow_spec(
        base_root,
        flow_id=flow_id,
        symbol=symbol,
        htf_tf=htf_tf,
        mtf_tf=mtf_tf,
        ltf_tf=ltf_tf,
        roster_cache=roster_cache,
    )
    as_of_ts = _to_utc_timestamp(as_of) if as_of is not None else pd.Timestamp.now(tz="UTC")
    ohlcv_dir = resolve_main_ohlcv_dir(base_root)
    store = ParquetOHLCVStore(str(ohlcv_dir))

    def _load_cached(s_name: str, tf_name: str) -> pd.DataFrame:
        if frame_cache is None:
            return _load_tf_frame_from_store(store, s_name, tf_name)
        key = (s_name.upper(), tf_name)
        cached = frame_cache.get(key)
        if cached is None:
            cached = _load_tf_frame_from_store(store, s_name, tf_name)
            frame_cache[key] = cached
        return cached

    sym = spec["symbol"]
    eff_htf = spec["htf_tf"]
    eff_mtf = spec["mtf_tf"]
    eff_ltf = spec["ltf_tf"]
    eff_micro = resolve_micro_tf(eff_ltf)

    htf_df = _load_cached(sym, eff_htf)
    mtf_df = _load_cached(sym, eff_mtf)
    ltf_df = _load_cached(sym, eff_ltf)
    micro_df = _load_cached(sym, eff_micro) if eff_micro else pd.DataFrame()

    ltf_closed = _filter_closed_df(ltf_df, eff_ltf, as_of_ts)
    micro_closed = _filter_closed_df(micro_df, eff_micro, as_of_ts) if eff_micro else pd.DataFrame()

    if bid is not None and ask is not None:
        bid_f, ask_f, quote_source = float(bid), float(ask), "caller_supplied"
    else:
        bid_f, ask_f, quote_source = _resolve_pit_bid_ask(
            data_dir=data_dir,
            symbol=sym,
            as_of_ts=as_of_ts,
            ltf_closed=ltf_closed,
            micro_closed=micro_closed,
        )

    peer_frames: dict[str, pd.DataFrame] = {}
    for p_sym in PEER_UNIVERSE:
        if p_sym.casefold() == sym.casefold():
            continue
        p_df = _load_cached(p_sym, eff_mtf)
        if not p_df.empty:
            peer_frames[p_sym] = p_df

    sig_id = f"PIT:{spec['flow_id']}:{int(as_of_ts.timestamp() * 1000)}"
    payload = build_signal_review_payload(
        signal_id=sig_id,
        mode=spec["mode"],
        as_of=as_of_ts,
        symbol=sym,
        bid=bid_f,
        ask=ask_f,
        htf_tf=eff_htf,
        mtf_tf=eff_mtf,
        ltf_tf=eff_ltf,
        micro_tf=eff_micro,
        htf_df=htf_df,
        mtf_df=mtf_df,
        ltf_df=ltf_df,
        micro_df=micro_df if not micro_df.empty else None,
        peer_frames=peer_frames or None,
        enable_external_positioning=bool(enable_external_positioning),
        data_dir=data_dir,
    )
    completeness = _evaluate_context_completeness(payload)

    agy_review: dict[str, Any] | None = None
    if invoke_agy or runner is not None:
        eff_runner = runner or run_signal_review_with_agy
        eff_model = (model or "").strip() or DEFAULT_BOSS_MODEL
        prompt_p = base_root / "prompts" / "AI_Signal_Review.md"
        agy_review = eff_runner(payload, prompt_path=prompt_p, model=eff_model)

    out_payload = payload
    if not include_candles:
        out_payload = json.loads(json.dumps(payload))
        for tf_obj in (out_payload.get("timeframes") or {}).values():
            if isinstance(tf_obj, dict) and "candles" in tf_obj:
                tf_obj["candle_count"] = len(tf_obj["candles"])
                tf_obj["candles"] = []

    return {
        "ok": True,
        "flow_id": spec["flow_id"],
        "symbol": sym,
        "as_of": as_of_ts.isoformat(),
        "quote_source": quote_source,
        "context_completeness": completeness,
        "payload": out_payload,
        "review": agy_review,
    }


def _strip_boss_flow_wrappers(raw: Any) -> str:
    fid = str(raw or "").strip().upper()
    while fid:
        if fid.startswith("WATCH(") and fid.endswith(")"):
            fid = fid[6:-1].strip()
        elif fid.startswith("MANUAL(") and fid.endswith(")"):
            fid = fid[7:-1].strip()
        elif fid.startswith(("REPLAY:", "PIT:", "WATCH:", "MANUAL:")):
            fid = fid.split(":", 1)[1].strip()
        else:
            break
    return fid


def _normalize_boss_flow_id(rec: dict[str, Any], *, default: str = "") -> str:
    for key in ("origin_flow_id", "flow_id"):
        fid = _strip_boss_flow_wrappers(rec.get(key))
        if fid:
            return fid
    return default


def _safe_finite_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        out = float(val)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def _read_boss_paper_summary_readonly(boss_db: Path, cutoff_msc: int) -> dict[str, Any] | None:
    conn: sqlite3.Connection | None = None
    try:
        uri = sqlite_readonly_uri(boss_db)
        conn = sqlite3.connect(uri, uri=True, timeout=1.5)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only = ON")
        acct_row = conn.execute("SELECT balance FROM paper_account WHERE id = 1").fetchone()
        open_row = conn.execute("SELECT COUNT(*) AS cnt FROM open_positions").fetchone()
        closed_rows = conn.execute(
            "SELECT realized_pnl FROM closed_trades WHERE closed_at_msc >= ? ORDER BY closed_at_msc DESC",
            (int(cutoff_msc),),
        ).fetchall()
        pnls: list[float] = []
        for r in closed_rows:
            p = _safe_finite_float(r["realized_pnl"])
            if p is not None:
                pnls.append(p)
        bal_val = _safe_finite_float(acct_row["balance"]) if acct_row is not None else None
        wins = sum(1 for p in pnls if p > 0)
        losses = sum(1 for p in pnls if p < 0)
        gw = sum(p for p in pnls if p > 0)
        gl = sum(abs(p) for p in pnls if p < 0)
        net = sum(pnls)
        cnt = len(pnls)
        return {
            "db_exists": True,
            "balance": bal_val if bal_val is not None else 0.0,
            "open_count": int(open_row["cnt"]) if open_row is not None else 0,
            "closed_count": cnt,
            "wins": wins,
            "losses": losses,
            "winrate_pct": round((wins / cnt) * 100.0, 1) if cnt > 0 else 0.0,
            "profit_factor": round(gw / gl, 2) if gl > 0 else (round(gw, 2) if gw > 0 else 0.0),
            "net_pnl": round(net, 2),
        }
    except Exception:
        return None
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def audit_boss_operations(
    *,
    root_dir: Path | None = None,
    days: int = 30,
) -> dict[str, Any]:
    base_root = resolve_root_dir(root_dir)
    data_dir = base_root / "data"
    now_utc = datetime.now(timezone.utc)
    cutoff = now_utc - timedelta(days=max(1, int(days)))

    settings_file = data_dir / "boss_settings.json"
    cfg: dict[str, Any] = {
        "enabled": True,
        "model": DEFAULT_BOSS_MODEL,
        "execute_entries": True,
        "live_mode": False,
        "min_score": 75,
        "cooldown_seconds": 300,
        "max_open_per_symbol": 1,
        "enable_break_even": True,
        "watch_wait_bars": 4,
        "enable_external_positioning": True,
    }
    if settings_file.is_file():
        try:
            loaded = json.loads(settings_file.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                cfg.update(loaded)
        except Exception:
            pass

    paper_info: dict[str, Any] = {
        "db_exists": False,
        "balance": None,
        "open_count": 0,
        "closed_count": 0,
        "wins": 0,
        "losses": 0,
        "winrate_pct": 0.0,
        "profit_factor": 0.0,
        "net_pnl": 0.0,
    }
    boss_db = data_dir / "boss_paper.db"
    if boss_db.is_file():
        ro_info = _read_boss_paper_summary_readonly(boss_db, int(cutoff.timestamp() * 1000))
        if ro_info is not None:
            paper_info = ro_info

    reviews_file = data_dir / "boss_reviews.jsonl"
    valid_reviews: list[dict[str, Any]] = []
    error_count = 0
    if reviews_file.is_file():
        for raw_line in reviews_file.read_text(encoding="utf-8", errors="replace").splitlines():
            if not raw_line.strip():
                continue
            try:
                rec = json.loads(raw_line)
            except json.JSONDecodeError:
                continue
            if not isinstance(rec, dict):
                continue
            r_at = rec.get("reviewed_at")
            if r_at:
                try:
                    if _to_utc_timestamp(r_at).to_pydatetime() < cutoff:
                        continue
                except Exception:
                    pass
            if rec.get("status") != "ok":
                error_count += 1
                continue
            rev = rec.get("review")
            if not isinstance(rev, dict) or "MISSING_INPUT_JSON_FROM_STDIN" in (rev.get("gate_failures") or []):
                error_count += 1
                continue
            valid_reviews.append(rec)

    decisions_cnt: Counter[str] = Counter()
    archetypes_cnt: Counter[str] = Counter()
    missing_cnt: Counter[str] = Counter()
    total_scores: list[float] = []
    sub_lists: dict[str, list[float]] = {
        "structure": [],
        "location": [],
        "momentum": [],
        "psychology": [],
        "positioning": [],
        "risk": [],
    }
    watch_plan_cnt = 0

    outcomes = agent_bus._read_closed_trade_outcomes_readonly(data_dir)
    veto_matched = 0
    saved_sl = 0
    missed_win = 0
    be_cnt = 0
    net_saved_r = 0.0
    by_flow: dict[str, dict[str, Any]] = {}
    missed_win_details: list[dict[str, Any]] = []

    for rec in valid_reviews:
        rev = rec["review"]
        dec = str(rev.get("decision") or "UNKNOWN").strip().upper()
        decisions_cnt[dec] += 1
        arch = str(rev.get("archetype") or "LEGACY").strip().upper()
        archetypes_cnt[arch] += 1
        if rec.get("watch_plan") or isinstance(rev.get("watch_plan"), dict):
            watch_plan_cnt += 1

        sc = _safe_finite_float(rev.get("total_score"))
        if sc is not None:
            total_scores.append(sc)

        scores_obj = rev.get("scores")
        if isinstance(scores_obj, dict):
            for grp in ("structure", "location", "momentum", "psychology", "risk"):
                g_obj = scores_obj.get(grp)
                if isinstance(g_obj, dict):
                    sub_v = _safe_finite_float(g_obj.get("subtotal"))
                    if sub_v is not None:
                        sub_lists[grp].append(sub_v)
            psy_obj = scores_obj.get("psychology")
            if isinstance(psy_obj, dict):
                pos_v = _safe_finite_float(psy_obj.get("positioning"))
                if pos_v is not None:
                    sub_lists["positioning"].append(pos_v)

        for m_item in rev.get("missing_data") or []:
            missing_cnt[str(m_item)] += 1

        fid = _normalize_boss_flow_id(rec, default="UNKNOWN")
        sig_id = str(rec.get("signal_id") or "").strip()
        sig_up = sig_id.upper()
        if sig_up.startswith(("WATCH:", "MANUAL:", "REPLAY:", "PIT:")):
            pos_id = ""
        else:
            pos_id = sig_id.split(":", 1)[1].strip() if ":" in sig_id else ""
        f_slot = by_flow.setdefault(
            fid,
            {"reviews": 0, "enter_now": 0, "wait_setup": 0, "no_setup": 0, "saved_sl": 0, "missed_win": 0, "net_saved_r": 0.0},
        )
        f_slot["reviews"] += 1
        if dec == "ENTER_NOW":
            f_slot["enter_now"] += 1
        elif dec == "WAIT_SETUP":
            f_slot["wait_setup"] += 1
        else:
            f_slot["no_setup"] += 1

        p_out = outcomes.get(pos_id) if pos_id else None
        if dec in ("NO_SETUP", "WAIT_SETUP") and p_out is not None:
            veto_matched += 1
            r_mult = float(p_out["r_mult"])
            net_saved_r += -r_mult
            f_slot["net_saved_r"] = round(float(f_slot["net_saved_r"]) - r_mult, 2)
            if p_out["loss"]:
                saved_sl += 1
                f_slot["saved_sl"] += 1
            elif p_out["win"]:
                missed_win += 1
                f_slot["missed_win"] += 1
                missed_win_details.append(
                    {
                        "flow_id": fid,
                        "signal_id": sig_id,
                        "symbol": rec.get("symbol"),
                        "decision": dec,
                        "score": sc,
                        "parent_r": round(r_mult, 3),
                        "reason": str(rev.get("strongest_reason_against") or "")[:180],
                    }
                )
            else:
                be_cnt += 1

    max_caps = {"structure": 30.0, "location": 20.0, "momentum": 15.0, "psychology": 20.0, "positioning": 6.0, "risk": 15.0}
    sub_avg: dict[str, float] = {}
    sub_util_pct: dict[str, float] = {}
    for k, vals in sub_lists.items():
        avg_v = round(sum(vals) / len(vals), 2) if vals else 0.0
        sub_avg[k] = avg_v
        sub_util_pct[k] = round((avg_v / max_caps[k]) * 100.0, 1) if vals else 0.0

    bottlenecks: list[str] = []
    if valid_reviews:
        for k, util in sorted(sub_util_pct.items(), key=lambda kv: kv[1]):
            if util < 40.0:
                bottlenecks.append(f"{k}_starved ({sub_avg[k]}/{int(max_caps[k])}, {util}%)")

    score_stats = {
        "min": round(min(total_scores), 1) if total_scores else None,
        "avg": round(sum(total_scores) / len(total_scores), 1) if total_scores else None,
        "median": round(float(statistics.median(total_scores)), 1) if total_scores else None,
        "max": round(max(total_scores), 1) if total_scores else None,
    }

    return {
        "ok": True,
        "window_days": int(days),
        "generated_at_utc": now_utc.isoformat(),
        "config": cfg,
        "paper_account": paper_info,
        "review_telemetry": {
            "valid_reviews": len(valid_reviews),
            "error_count": error_count,
            "decisions": dict(decisions_cnt),
            "watch_plan_count": watch_plan_cnt,
            "archetypes": dict(archetypes_cnt),
            "score_stats": score_stats,
            "subscore_averages": sub_avg,
            "subscore_utilization_pct": sub_util_pct,
            "missing_data_counts": dict(missing_cnt),
            "bottlenecks": bottlenecks,
        },
        "veto_counterfactual": {
            "matched_count": veto_matched,
            "saved_sl_count": saved_sl,
            "missed_win_count": missed_win,
            "be_count": be_cnt,
            "net_saved_r": round(net_saved_r, 2),
            "missed_wins": missed_win_details[-10:],
            "by_flow": by_flow,
        },
    }


def _simulate_setup_forward_ohlc(
    ohlcv_store: ParquetOHLCVStore,
    *,
    symbol: str,
    as_of_ts: pd.Timestamp,
    setup: dict[str, Any],
    horizon_hours: float = 12.0,
) -> dict[str, Any]:
    side_raw = str(setup.get("side") or "").strip().lower()
    side = "buy" if side_raw in ("long", "buy") else ("sell" if side_raw in ("short", "sell") else None)
    try:
        entry = float(setup["entry"])
        sl = float(setup["stop_loss"])
        tp = float(setup["take_profit"])
    except Exception:
        return {"simulated": False, "reason": "invalid_setup_prices"}
    if side is None or not (math.isfinite(entry) and math.isfinite(sl) and math.isfinite(tp)):
        return {"simulated": False, "reason": "invalid_setup_fields"}
    risk = abs(entry - sl)
    if risk <= 0:
        return {"simulated": False, "reason": "zero_risk"}
    if side == "buy" and not (sl < entry < tp):
        return {"simulated": False, "reason": "invalid_setup_geometry"}
    if side == "sell" and not (tp < entry < sl):
        return {"simulated": False, "reason": "invalid_setup_geometry"}

    sim_tf = "1m"
    try:
        h_val = float(horizon_hours)
    except (TypeError, ValueError):
        return {"simulated": False, "reason": "invalid_horizon_hours"}
    if not math.isfinite(h_val) or h_val <= 0.0:
        return {"simulated": False, "reason": "invalid_horizon_hours"}
    end_ts = as_of_ts + pd.Timedelta(hours=max(0.5, h_val))
    fwd = pd.DataFrame()
    for cand_tf in ("1m", "5m", "15m", "30m", "1h"):
        df_c = _load_tf_frame_from_store(ohlcv_store, symbol, cand_tf)
        if df_c.empty or "datetime" not in df_c.columns:
            continue
        dts = pd.to_datetime(df_c["datetime"], utc=True, errors="coerce")
        cand_fwd = df_c[(dts >= as_of_ts) & (dts < end_ts)].copy()
        if not cand_fwd.empty:
            fwd = cand_fwd
            sim_tf = cand_tf
            break
    if fwd.empty:
        return {"simulated": False, "reason": "horizon_not_elapsed_in_store"}

    mfe_px = 0.0
    mae_px = 0.0
    last_valid_close: float | None = None
    for _, row in fwd.iterrows():
        hi = float(row["high"])
        lo = float(row["low"])
        cl = float(row["close"])
        if math.isfinite(cl):
            last_valid_close = cl
        if not (math.isfinite(hi) and math.isfinite(lo)):
            continue
        if side == "buy":
            mfe_px = max(mfe_px, hi - entry)
            mae_px = max(mae_px, entry - lo)
            hit_sl = lo <= sl
            hit_tp = hi >= tp
        else:
            mfe_px = max(mfe_px, entry - lo)
            mae_px = max(mae_px, hi - entry)
            hit_sl = hi >= sl
            hit_tp = lo <= tp
        if hit_sl and hit_tp:
            return {
                "simulated": True,
                "sim_tf": sim_tf,
                "outcome": "SL_AMBIGUOUS_BAR_FAIL_CLOSED",
                "realized_r": -1.0,
                "mfe_r": round(mfe_px / risk, 2),
                "mae_r": round(mae_px / risk, 2),
            }
        if hit_sl:
            return {
                "simulated": True,
                "sim_tf": sim_tf,
                "outcome": "SL_HIT",
                "realized_r": -1.0,
                "mfe_r": round(mfe_px / risk, 2),
                "mae_r": round(mae_px / risk, 2),
            }
        if hit_tp:
            rr = abs(tp - entry) / risk
            return {
                "simulated": True,
                "sim_tf": sim_tf,
                "outcome": "TP_HIT",
                "realized_r": round(rr, 2),
                "mfe_r": round(mfe_px / risk, 2),
                "mae_r": round(mae_px / risk, 2),
            }

    if last_valid_close is None:
        return {"simulated": False, "reason": "non_finite_forward_ohlc"}
    floating_r = ((last_valid_close - entry) / risk) if side == "buy" else ((entry - last_valid_close) / risk)
    return {
        "simulated": True,
        "sim_tf": sim_tf,
        "outcome": "HORIZON_CLOSE",
        "realized_r": round(floating_r, 2),
        "mfe_r": round(mfe_px / risk, 2),
        "mae_r": round(mae_px / risk, 2),
    }


def run_boss_replay_harness(
    *,
    root_dir: Path | None = None,
    source: str = "boss_reviews",
    manifest_path: Path | None = None,
    flows: set[str] | None = None,
    days: int = 30,
    limit: int = 15,
    horizon_hours: float = 12.0,
    enable_external_positioning: bool = False,
    invoke_agy: bool = False,
    model: str | None = None,
    runner: Callable[..., dict[str, Any]] | None = None,
) -> dict[str, Any]:
    base_root = resolve_root_dir(root_dir)
    data_dir = base_root / "data"
    ohlcv_dir = resolve_main_ohlcv_dir(base_root)
    ohlcv_store = ParquetOHLCVStore(str(ohlcv_dir))
    cutoff = datetime.now(timezone.utc) - timedelta(days=max(1, int(days)))
    src_norm = str(source or "boss_reviews").strip().lower()
    if src_norm not in ("boss_reviews", "manifest"):
        raise ValueError("source must be 'boss_reviews' or 'manifest'.")

    events: list[dict[str, Any]] = []
    if src_norm == "boss_reviews":
        rev_file = data_dir / "boss_reviews.jsonl"
        if rev_file.is_file():
            outcomes = agent_bus._read_closed_trade_outcomes_readonly(data_dir)
            for raw_line in rev_file.read_text(encoding="utf-8", errors="replace").splitlines():
                if not raw_line.strip():
                    continue
                try:
                    rec = json.loads(raw_line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(rec, dict) or rec.get("status") != "ok":
                    continue
                rev = rec.get("review")
                if not isinstance(rev, dict) or "MISSING_INPUT_JSON_FROM_STDIN" in (rev.get("gate_failures") or []):
                    continue
                r_at = rec.get("reviewed_at")
                if not r_at:
                    continue
                try:
                    r_ts = _to_utc_timestamp(r_at)
                except Exception:
                    continue
                if r_ts.to_pydatetime() < cutoff:
                    continue
                clean_fid = _normalize_boss_flow_id(rec)
                if flows and clean_fid not in flows:
                    continue
                sig_id = str(rec.get("signal_id") or "")
                sig_up = sig_id.upper()
                if sig_up.startswith(("WATCH:", "MANUAL:", "REPLAY:", "PIT:")):
                    pos_id = ""
                else:
                    pos_id = sig_id.split(":", 1)[1].strip() if ":" in sig_id else ""
                p_out = outcomes.get(pos_id) if pos_id else None
                events.append(
                    {
                        "flow_id": clean_fid,
                        "symbol": str(rec.get("symbol") or ""),
                        "as_of": r_ts,
                        "prior_decision": rev.get("decision"),
                        "prior_score": rev.get("total_score"),
                        "parent_r": p_out["r_mult"] if p_out is not None else None,
                    }
                )
    else:
        if manifest_path is None or not Path(manifest_path).is_file():
            raise FileNotFoundError(f"Manifest không tồn tại: {manifest_path}")
        mp_obj = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
        for tr in mp_obj.get("trades") or []:
            if not isinstance(tr, dict):
                continue
            fid = str(tr.get("flow_id") or "").strip().upper()
            if flows and fid not in flows:
                continue
            e_utc = tr.get("entry_utc")
            if not e_utc:
                continue
            try:
                e_ts = _to_utc_timestamp(e_utc)
            except Exception:
                continue
            events.append(
                {
                    "flow_id": fid,
                    "symbol": str(tr.get("symbol") or ""),
                    "as_of": e_ts,
                    "prior_decision": None,
                    "prior_score": None,
                    "parent_r": tr.get("r_mult"),
                }
            )

    selected = events[-max(1, int(limit)) :]
    replay_items: list[dict[str, Any]] = []
    comp_scores: list[float] = []
    poi_covered = 0
    micro_covered = 0
    smt_hits = 0
    sim_enter_cnt = 0
    sim_total_r = 0.0

    cached_roster = get_flows_roster_ssot(root_dir=base_root) if selected else None
    shared_frame_cache: dict[tuple[str, str], pd.DataFrame] = {}

    for ev in selected:
        try:
            pit_res = build_pit_boss_payload(
                root_dir=base_root,
                flow_id=ev["flow_id"] or None,
                symbol=ev["symbol"] or None,
                as_of=ev["as_of"],
                enable_external_positioning=enable_external_positioning,
                include_candles=False,
                invoke_agy=invoke_agy,
                model=model,
                runner=runner,
                roster_cache=cached_roster,
                frame_cache=shared_frame_cache,
            )
            comp = pit_res["context_completeness"]
            comp_scores.append(float(comp["completeness_score_pct"]))
            if int(comp["poi_zones_count"]) > 0:
                poi_covered += 1
            if bool(comp["has_micro_tf"]):
                micro_covered += 1
            if bool(comp["smt_detected"]):
                smt_hits += 1

            new_rev = pit_res.get("review")
            forward_sim = None
            if isinstance(new_rev, dict) and str(new_rev.get("decision") or "").upper() == "ENTER_NOW":
                stp = new_rev.get("setup")
                if isinstance(stp, dict):
                    forward_sim = _simulate_setup_forward_ohlc(
                        ohlcv_store,
                        symbol=pit_res["symbol"],
                        as_of_ts=ev["as_of"],
                        setup=stp,
                        horizon_hours=horizon_hours,
                    )
                    if forward_sim.get("simulated"):
                        sim_enter_cnt += 1
                        sim_total_r += float(forward_sim.get("realized_r") or 0.0)

            replay_items.append(
                {
                    "flow_id": ev["flow_id"],
                    "symbol": pit_res["symbol"],
                    "as_of": ev["as_of"].isoformat(),
                    "quote_source": pit_res["quote_source"],
                    "prior_decision": ev["prior_decision"],
                    "prior_score": ev["prior_score"],
                    "parent_r": ev["parent_r"],
                    "context_completeness": comp,
                    "new_decision": new_rev.get("decision") if isinstance(new_rev, dict) else None,
                    "new_score": new_rev.get("total_score") if isinstance(new_rev, dict) else None,
                    "new_archetype": new_rev.get("archetype") if isinstance(new_rev, dict) else None,
                    "has_watch_plan": isinstance(new_rev.get("watch_plan"), dict) if isinstance(new_rev, dict) else False,
                    "forward_simulation": forward_sim,
                }
            )
        except Exception as exc:
            replay_items.append(
                {
                    "flow_id": ev["flow_id"],
                    "symbol": ev["symbol"],
                    "as_of": ev["as_of"].isoformat(),
                    "error": str(exc),
                }
            )

    n_ok = len(comp_scores)
    return {
        "ok": True,
        "source": src_norm,
        "evaluated_count": len(replay_items),
        "valid_payload_count": n_ok,
        "summary": {
            "avg_completeness_pct": round(sum(comp_scores) / n_ok, 1) if n_ok else 0.0,
            "poi_coverage_pct": round((poi_covered / n_ok) * 100.0, 1) if n_ok else 0.0,
            "micro_tf_coverage_pct": round((micro_covered / n_ok) * 100.0, 1) if n_ok else 0.0,
            "smt_divergence_hits": smt_hits,
            "agy_invoked": bool(invoke_agy or runner is not None),
            "simulated_enter_count": sim_enter_cnt,
            "simulated_net_r": round(sim_total_r, 2),
        },
        "items": replay_items,
    }


def refresh_boss_external_feeds(
    *,
    root_dir: Path | None = None,
    symbols: list[str] | None = None,
) -> dict[str, Any]:
    base_root = resolve_root_dir(root_dir)
    data_dir = base_root / "data"
    cot_res = refresh_cftc_cot_cache(data_dir)
    probe_syms = symbols or ["BTCUSDc"]
    now_ts = pd.Timestamp.now(tz="UTC")
    binance_probes: dict[str, Any] = {}
    for sym in probe_syms:
        pos = fetch_binance_derivatives_positioning(sym, now_ts)
        if pos is not None:
            binance_probes[sym] = pos
    return {
        "ok": bool(cot_res.get("ok") or len(binance_probes) > 0),
        "cot_refresh": cot_res,
        "binance_live_probes": binance_probes,
    }

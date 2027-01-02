
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sys
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from app.config import get_settings
from app.configs import (
    L1_DISCOUNT_PULLBACK_CAP,
    L1_MAX_CHASE_ATR,
    core_slot_flow_id,
    get_plan_profile,
    get_risk_profile,
    resolve_dynamic_sl_tp_bounds,
)
from app.indicators import atr
from app.ohlcv_store import ParquetOHLCVStore
from app.routine_state import (
    compute_group_stats,
    compute_rolling_sl_drift,
    discover_peer_flows_readonly,
    evaluate_promotion_gate,
    format_sl_drift_badge,
    load_closed_trades_readonly,
    load_live_params_readonly,
    resolve_flow_strategy_epochs_readonly,
    update_routine_context_state,
)
from tuning_common import (
    JOURNAL_PATH,
    LIVE_SYMBOLS,
    OHLCV_DIR,
    PARAM_CHANGES_PATH,
    PRIMARY_RR,
    REPORTS_DIR,
    TUNING_DIR,
    asset_spec,
    atomic_write_text as _atomic_write_text,
    dataset_path,
    is_forex_l2_only_symbol,
    meta_path,
    read_json,
    read_jsonl,
    simulate_trade,
    timeframe_minutes,
    to_utc,
)

HCM = ZoneInfo("Asia/Ho_Chi_Minh")
MONTHLY_SUMMARY_JSON = TUNING_DIR / "monthly_audit_summary.json"


def _md_table(headers: list[str], rows: list[list[Any]]) -> str:
    if not rows:
        return "_Chưa có dữ liệu trong giai đoạn này._"
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join([":---:"] * len(headers)) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def _fmt(val: float | None, nd: int = 2) -> str:
    if val is None or (isinstance(val, float) and (math.isnan(val) or math.isinf(val))):
        return "-"
    return f"{val:.{nd}f}"


def _role_label(symbol: str, trig_tf: str, setup_tf: str, macro_tf: str) -> str:
    s_up = symbol.strip().upper()
    combo = f"{trig_tf}/{setup_tf}/{macro_tf}"
    if "BTC" in s_up:
        return f"12 Luồng B1–B12 ({combo} + 3m/5m/9m/15m/1h)"
    if "XAU" in s_up:
        return f"11 Luồng X1–X11 (X1 {combo} + 3m/5m/9m/15m/45m)"
    if "EURUSD" in s_up:
        return f"3 Luồng E1–E3 (E1 {combo} + 15m/30m)"
    if "USDJPY" in s_up:
        return "1 Luồng J1 Range Mean-Reversion (30min/1h/4h)"
    if "GBPUSD" in s_up:
        return f"3 Luồng G1, G2, G4 ({combo} + 15m)"
    if "USTEC" in s_up or "NAS100" in s_up:
        return "1 Luồng T1 Swing-Sweep RSI Div (5min/15min/1h)"
    if "USOIL" in s_up or "WTI" in s_up:
        return "3 Luồng O1–O3 (5min/15min/1h)"
    if trig_tf == "5min":
        return f"Smart Scalp ({combo})"
    if trig_tf == "9min":
        return f"Fast Intraday ({combo})"
    return f"Swing Trend ({combo})"


def _parse_audit_ts_utc(raw: Any) -> datetime | None:
    if not raw:
        return None
    s = str(raw).strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def generate_audit_report(
    days: int = 30,
    *,
    root_dir: Path | None = None,
    live_db_path: Path | None = None,
) -> tuple[str, dict[str, Any]]:
    now_utc = datetime.now(timezone.utc)
    now_vn = now_utc.astimezone(HCM)
    cutoff_dt = now_utc - timedelta(days=days)
    cutoff_msc = int(cutoff_dt.timestamp() * 1000)

    settings = get_settings()
    custom_root = root_dir is not None
    root_resolved = Path(root_dir).resolve() if custom_root else ROOT
    if live_db_path is not None:
        db_path = Path(live_db_path)
    elif custom_root:
        db_path = root_resolved / "data" / "paper_trading.sqlite3"
    else:
        db_path = Path(settings.paper_db_path)
        if not db_path.is_absolute():
            db_path = ROOT / db_path

    journal_file = (root_resolved / "data" / "tuning" / "live_journal.jsonl") if custom_root else JOURNAL_PATH
    param_changes_file = (root_resolved / "data" / "tuning" / "param_changes.jsonl") if custom_root else PARAM_CHANGES_PATH
    if custom_root:
        live_ohlcv_dir = str(root_resolved / "data" / "ohlcv")
    else:
        live_ohlcv_p = Path(settings.ohlcv_dir)
        live_ohlcv_dir = str(live_ohlcv_p if live_ohlcv_p.is_absolute() else (ROOT / live_ohlcv_p))
    tune_ohlcv_dir = str(root_resolved / "data" / "tuning" / "ohlcv") if custom_root else str(OHLCV_DIR)

    def _sym_meta_file(sym_name: str) -> Path:
        if custom_root:
            safe = sym_name.strip().upper()
            return root_resolved / "data" / "tuning" / "datasets" / f"{safe}_meta.json"
        return meta_path(sym_name)

    def _sym_dataset_file(sym_name: str) -> Path:
        if custom_root:
            safe = sym_name.strip().upper()
            return root_resolved / "data" / "tuning" / "datasets" / f"{safe}_signals.parquet"
        return dataset_path(sym_name)

    all_trades = load_closed_trades_readonly(db_path, cutoff_msc, default_origin="legacy")

    journal_events = [
        e for e in read_jsonl(journal_file)
        if (_parse_audit_ts_utc(e.get("logged_at")) or datetime.min.replace(tzinfo=timezone.utc)) >= cutoff_dt
    ]
    fill_flow_map: dict[str, str] = {}
    signal_meta_by_sym: list[dict[str, Any]] = []
    blocked_rows: list[dict[str, Any]] = []
    synthetic_blocked_filtered = 0
    for ev in journal_events:
        kind = ev.get("event")
        if kind == "filled" and ev.get("position_id") is not None:
            fill_flow_map[str(ev["position_id"])] = str(ev.get("flow") or "UNKNOWN")
        elif kind == "signal":
            signal_meta_by_sym.append(ev)
        elif kind == "blocked":
            tcode_up = str(ev.get("trap_code") or "").strip().upper()
            reason_up = str(ev.get("reason") or "").strip().upper()
            if tcode_up == "TRAP_TEST" or "TRAP_TEST" in reason_up or "MAGICMOCK" in str(ev).upper():
                synthetic_blocked_filtered += 1
                continue
            blocked_rows.append(ev)

    manual_trades = [t for t in all_trades if t["origin"] == "manual"]
    legacy_trades = [
        t for t in all_trades
        if t["origin"] in ("legacy", "unknown") and t["position_id"] not in fill_flow_map
    ]
    auto_trades = [
        t for t in all_trades
        if t["origin"] != "manual"
        and not (t["origin"] in ("legacy", "unknown") and t["position_id"] not in fill_flow_map)
    ]

    legacy_origin_aliases = {
        "auto_l8": "X6",
        "auto_l9": "X7",
        "auto_l10": "X8",
        "auto_u1": "O1",
        "auto_u2": "O2",
        "exp_l8": "X6",
        "exp_l9": "X7",
        "exp_l10": "X8",
        "exp_u1": "O1",
        "exp_u2": "O2",
        "auto_b2_legacy": "B2_LEGACY",
        "flow_boss": "BOSS",
        "auto_boss": "BOSS",
        "boss": "BOSS",
    }
    legacy_journal_flow_aliases = {
        "L8": "X6",
        "L9": "X7",
        "L10": "X8",
        "U1": "O1",
        "U2": "O2",
    }
    for t in auto_trades:
        orig_raw = str(t.get("origin") or "").strip().lower()
        sym_up = str(t.get("symbol") or "").strip().upper()
        if orig_raw in legacy_origin_aliases:
            t["flow"] = legacy_origin_aliases[orig_raw]
        elif orig_raw in ("auto_smc", "auto_l1"):
            t["flow"] = core_slot_flow_id(sym_up, 1)
        elif orig_raw in ("auto_l2", "auto_sfp_l2"):
            t["flow"] = core_slot_flow_id(sym_up, 2)
        elif (
            orig_raw.startswith("auto_")
            and len(orig_raw) >= 7
            and orig_raw[5] in ("x", "b", "j", "g", "e", "t", "o")
            and orig_raw[6:].isdigit()
        ):
            t["flow"] = orig_raw[5:].upper()
        elif (
            orig_raw.startswith("flow_")
            and len(orig_raw) >= 7
            and orig_raw[5] in ("x", "b", "j", "g", "e", "t", "o")
            and orig_raw[6:].isdigit()
        ):
            t["flow"] = orig_raw[5:].upper()
        elif (
            orig_raw.startswith("exp_")
            and len(orig_raw) >= 6
            and orig_raw[4] in ("x", "b", "j", "g", "e", "t", "o")
            and orig_raw[5:].isdigit()
        ):
            t["flow"] = orig_raw[4:].upper()
        elif orig_raw.startswith("auto_l") and orig_raw[6:].isdigit():
            t["flow"] = f"L{orig_raw[6:]}"
        else:
            raw_fl = fill_flow_map.get(t["position_id"], "L1" if orig_raw == "auto_smc" else "UNKNOWN").upper()
            if raw_fl == "L1":
                t["flow"] = core_slot_flow_id(sym_up, 1)
            elif raw_fl == "L2":
                t["flow"] = core_slot_flow_id(sym_up, 2)
            else:
                t["flow"] = legacy_journal_flow_aliases.get(raw_fl, raw_fl)

    overall_auto = compute_group_stats(auto_trades)
    overall_manual = compute_group_stats(manual_trades)
    overall_legacy = compute_group_stats(legacy_trades)

    sym_rows: list[list[Any]] = []
    sym_stats_map: dict[str, dict[str, Any]] = {}
    flags: list[str] = []

    for sym in LIVE_SYMBOLS:
        try:
            lp = load_live_params_readonly(db_path, sym)
            role_txt = _role_label(sym, lp["trigger_tf"], lp["setup_tf"], lp["macro_tf"])
            param_txt = f"disp={lp['displacement_mult']}, pen={lp['max_penetration_atr']}, wick={lp['min_wick_body_ratio']}, sl={lp['swing_left']}"
        except Exception:
            role_txt = "-"
            param_txt = "-"
        sub = [t for t in auto_trades if t["symbol"].upper() == sym.upper()]
        st = compute_group_stats(sub)
        sym_stats_map[sym] = {"role": role_txt, "params": param_txt, **st}
        sym_rows.append([
            sym,
            role_txt,
            st["n"],
            f"{_fmt(st['wr'], 1)}%",
            _fmt(st["pf"]),
            _fmt(st["payoff"]),
            f"{st['tp_cnt']}/{st['trail_cnt']}/{st['be_cnt']}/{st['sl_cnt']}",
            f"{st['net_usc']:+.0f} USC (${st['net_usd']:+.2f})",
            f"{_fmt(st['hold_med_min'], 0)}m",
        ])
        if st["n"] >= 8 and st["pf"] is not None and st["pf"] < 0.85:
            flags.append(
                f"⚠️ **[UNDERPERFORMING_SYMBOL — {sym}]**: {st['n']} lệnh Auto trong {days}d nhưng PF={st['pf']:.2f} "
                f"({st['net_usc']:+.0f} USC). Cần xét lại phân vai Timeframe hoặc siết điều kiện vào lệnh."
            )
        if st["n"] >= 8 and st["sl_cnt"] / max(st["n"], 1) >= 0.65:
            flags.append(
                f"⚠️ **[HIGH_RAW_SL_RATE — {sym}]**: {st['sl_cnt']}/{st['n']} ({st['sl_cnt']/st['n']*100:.0f}%) lệnh cắn SL gốc "
                f"trước khi kịp lên BE/Trailing — cần kiểm tra độ rộng SL hoặc nhiễu khung Trigger."
            )

    flow_rows: list[list[Any]] = []
    from app.configs import symbol_short_prefix
    from app.experimental_flows import resolve_effective_flow_configs

    eff_catalog_cfgs = resolve_effective_flow_configs(db_path=db_path, root_dir=root_resolved)
    eff_cfg_by_fid = {c.flow_id.upper(): c for c in eff_catalog_cfgs}
    dol_tp_flows = sorted(
        c.flow_id.upper()
        for c in eff_catalog_cfgs
        if str(getattr(c, "tp_mode", "legacy_rr") or "legacy_rr") == "tiered_clear_path_dol"
    )
    dynamic_catalog: list[tuple[str, str]] = [
        (
            c.flow_id.upper(),
            (
                f"{symbol_short_prefix(c.symbol)} {c.flow_id.upper()} "
                f"({c.poi_kind} {c.trigger_tf} — {c.symbol}"
                + (
                    " · DOL-TP)"
                    if str(getattr(c, "tp_mode", "legacy_rr") or "legacy_rr") == "tiered_clear_path_dol"
                    else ")"
                )
            ),
        )
        for c in eff_catalog_cfgs
    ]
    seen_dyn = {k for k, _ in dynamic_catalog}
    legacy_tail = [
        ("BOSS", "BOSS AI Review & Execution"),
        ("J2", "JPY J2 (Legacy — Đã xóa)"),
        ("G3", "GBP G3 (Legacy — Đã xóa)"),
        ("B2_LEGACY", "BTC B2 SFP (Legacy — Đã xóa)"),
        ("L4", "XAU L4 (Legacy — Đã gộp vào X1)"),
        ("L5", "XAU L5 (Legacy — Đã gộp vào X1)"),
        ("L7", "XAU L7 (Legacy — Đã gộp vào X1)"),
        ("UNKNOWN", "Lệnh trước khi gắn nhãn luồng"),
    ]
    flow_catalog = tuple(dynamic_catalog + [(k, v) for k, v in legacy_tail if k not in seen_dyn])
    known_catalog_keys = {k for k, _ in flow_catalog}
    for fl_key, fl_label in flow_catalog:
        sub_f = [t for t in auto_trades if t.get("flow") == fl_key]
        if not sub_f and fl_key not in ("X1", "X5", "B1", "J1", "G1", "E1"):
            continue
        st_f = compute_group_stats(sub_f)
        flow_rows.append([
            fl_label, st_f["n"], f"{_fmt(st_f['wr'], 1)}%", _fmt(st_f["pf"]),
            f"{st_f['tp_cnt']}/{st_f['trail_cnt']}/{st_f['be_cnt']}/{st_f['sl_cnt']}",
            f"{st_f['net_usc']:+.0f} USC (${st_f['net_usd']:+.2f})",
        ])
    for extra_fl in sorted({str(t.get("flow") or "") for t in auto_trades} - known_catalog_keys):
        if not extra_fl:
            continue
        sub_extra = [t for t in auto_trades if t.get("flow") == extra_fl]
        st_extra = compute_group_stats(sub_extra)
        flow_rows.append([
            f"Flow {extra_fl}", st_extra["n"], f"{_fmt(st_extra['wr'], 1)}%", _fmt(st_extra["pf"]),
            f"{st_extra['tp_cnt']}/{st_extra['trail_cnt']}/{st_extra['be_cnt']}/{st_extra['sl_cnt']}",
            f"{st_extra['net_usc']:+.0f} USC (${st_extra['net_usd']:+.2f})",
        ])

    peer_flows = discover_peer_flows_readonly(root_dir=root_resolved, live_db_path=db_path)
    epochs = resolve_flow_strategy_epochs_readonly(root_resolved, cutoff_utc=cutoff_dt)
    all_paper_isolated_trades: list[dict[str, Any]] = []
    scorecard_rows: list[list[Any]] = []
    flow_promotion_scorecard: list[dict[str, Any]] = []
    promotion_candidates: list[dict[str, Any]] = []
    demotion_alerts: list[dict[str, Any]] = []
    creeping_sl_alerts: list[str] = []

    for pf in peer_flows:
        sym = pf["symbol"]
        fid = pf["flow_id"]
        fid_up = fid.strip().upper()
        raw_live = [
            t for t in auto_trades
            if t["symbol"].upper() == sym.upper() and t.get("flow") == fid
        ]
        raw_paper = [
            t for t in load_closed_trades_readonly(pf["paper_db_path"], cutoff_msc)
            if t["origin"] != "manual" and t["symbol"].upper() == sym.upper()
        ]
        all_paper_isolated_trades.extend(raw_paper)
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
        flow_drift = compute_rolling_sl_drift(
            active_stream,
            time_key="closed_at",
            outcome_key="outcome",
            include_daily_series=False,
        )
        note_txt = gate_res["note"]
        prior_mode_n = prior_live_n if mode_up == "LIVE" else prior_paper_n
        if ep_dt is not None and prior_mode_n > 0:
            note_txt = (
                f"{note_txt} (Kỳ cấu hình mới từ {ep_dt.strftime('%Y-%m-%d %H:%M')} UTC; "
                f"bỏ qua {prior_mode_n} lệnh cấu hình cũ)."
            )
        live_cell = (
            f"{st_live['n']} • {_fmt(st_live['wr'], 1)}% • {_fmt(st_live['pf'])} • {st_live['net_usc']:+.0f} USC"
            if st_live["n"] > 0
            else "0 lệnh"
        )
        paper_cell = (
            f"{st_paper['n']} • {_fmt(st_paper['wr'], 1)}% • {_fmt(st_paper['pf'])} • "
            f"-{st_paper['max_dd_usd']*100:.0f} • {st_paper['net_usc']:+.0f} USC"
            if st_paper["n"] > 0
            else "0 lệnh"
        )
        scorecard_rows.append([
            f"{sym} {fid}",
            pf["configured_mode"],
            live_cell,
            paper_cell,
            format_sl_drift_badge(flow_drift),
            gate_res["badge"],
        ])
        card = {
            "flow_key": pf["flow_key"],
            "symbol": sym,
            "flow_id": fid,
            "role": pf["role"],
            "configured_mode": pf["configured_mode"],
            "config_hash": pf.get("config_hash"),
            "epoch_since_utc": ep_dt.isoformat() if ep_dt is not None else None,
            "prior_epoch_live_n": prior_live_n,
            "prior_epoch_paper_n": prior_paper_n,
            "live_stats": st_live,
            "paper_stats": st_paper,
            "sl_drift": flow_drift,
            "verdict": gate_res["verdict"],
            "badge": gate_res["badge"],
            "note": note_txt,
        }
        flow_promotion_scorecard.append(card)
        if mode_up != "OFF" and flow_drift["alert"]:
            creeping_sl_alerts.append(pf["flow_key"])
            flags.append(
                f"📉 **[CREEPING_SL_DRIFT — {sym} {fid} ({mode_up})]**: Tỷ lệ cắn SL gốc tăng dần theo ngày từ "
                f"`{flow_drift['prior_sl_pct']:.0f}%` lên `{flow_drift['tail_sl_pct']:.0f}%` "
                f"(`{flow_drift['daily_sl_slope_pct_per_day']:+.1f}%/ngày`, chuỗi cuối `{flow_drift['tail_sl_trade_streak']}` lệnh / "
                f"`{flow_drift['tail_sl_day_streak']}` ngày). Chạy `entry_autopsy.py` kiểm tra lệch pha Regime hoặc cạn kiệt vùng POI."
            )
        if gate_res["verdict"] == "PROMOTE_TO_LIVE":
            promotion_candidates.append(card)
            flags.append(
                f"🟢 **[PROMOTE_TO_LIVE_CANDIDATE — {sym} {fid}]**: {gate_res['note']}"
            )
        elif gate_res["verdict"] == "DEMOTE_TO_PAPER":
            demotion_alerts.append(card)
            flags.append(
                f"🔴 **[DEMOTE_TO_PAPER_ALERT — {sym} {fid}]**: {gate_res['note']}"
            )

    overall_paper_isolated = compute_group_stats(all_paper_isolated_trades)

    boss_paper_db = db_path.parent / "boss_paper.db"
    boss_paper_trades = [
        t for t in load_closed_trades_readonly(boss_paper_db, cutoff_msc, default_origin="flow_BOSS")
        if t["origin"] != "manual"
    ] if boss_paper_db.is_file() else []
    boss_live_trades = [t for t in auto_trades if t.get("flow") == "BOSS"]
    boss_flow_summary = {
        "paper_db_exists": boss_paper_db.is_file(),
        "live_stats": compute_group_stats(boss_live_trades),
        "paper_stats": compute_group_stats(boss_paper_trades),
    }

    dol_fid_set = set(dol_tp_flows)
    dol_live_trades = [t for t in auto_trades if t.get("flow") in dol_fid_set]
    leg_live_trades = [t for t in auto_trades if t.get("flow") in eff_cfg_by_fid and t.get("flow") not in dol_fid_set]
    tp_mode_breakdown = {
        "tiered_clear_path_dol_flows": dol_tp_flows,
        "tiered_clear_path_dol_live": compute_group_stats(dol_live_trades),
        "legacy_rr_live": compute_group_stats(leg_live_trades),
    }

    ses_rows: list[list[Any]] = []
    for ses_name in ("Phiên Á (07-14h)", "Phiên Âu (14-19h)", "Phiên Mỹ (19-07h)"):
        sub_s = [t for t in auto_trades if t["session"] == ses_name]
        st_s = compute_group_stats(sub_s)
        ses_rows.append([
            ses_name, st_s["n"], f"{_fmt(st_s['wr'], 1)}%", _fmt(st_s["pf"]),
            f"{st_s['net_usc']:+.0f} USC (${st_s['net_usd']:+.2f})",
        ])
        if st_s["n"] >= 8 and st_s["pf"] is not None and st_s["pf"] < 0.75:
            flags.append(
                f"⚠️ **[WEAK_SESSION_ALPHA — {ses_name}]**: {st_s['n']} lệnh có PF={st_s['pf']:.2f} "
                f"({st_s['net_usc']:+.0f} USC). Kiểm tra dãn spread hoặc giật râu tin tức trong phiên này."
            )

    active_roster_upper = {s.upper() for s in LIVE_SYMBOLS}
    gate_counts: dict[tuple[str, str, str], int] = {}
    for b in blocked_rows:
        sym_raw = str(b.get("symbol", "?")).strip() or "?"
        sym_lbl = sym_raw if sym_raw.upper() in active_roster_upper else f"{sym_raw} (legacy)"
        gk = (sym_lbl, str(b.get("flow") or "-"), str(b.get("gate", "?")))
        gate_counts[gk] = gate_counts.get(gk, 0) + 1
    gate_table_rows = [
        [sym, fl, gate, cnt]
        for (sym, fl, gate), cnt in sorted(gate_counts.items(), key=lambda x: (-x[1], x[0]))
    ]

    antitrap_events = [b for b in blocked_rows if b.get("gate") == "antitrap_shield"]
    shield_by_sym: dict[str, dict[str, Any]] = {
        s: {"blocked": 0, "saved_sl": 0, "missed_win": 0, "net_r": 0.0, "by_trap": {}}
        for s in LIVE_SYMBOLS
    }
    if antitrap_events:
        live_ohlcv = ParquetOHLCVStore(live_ohlcv_dir)
        tune_ohlcv = ParquetOHLCVStore(tune_ohlcv_dir)
        cached_trig_df: dict[tuple[str, str], tuple[pd.DataFrame, int, Any, Any, Any]] = {}
        cached_live_params: dict[str, dict[str, Any]] = {}
        for ev in antitrap_events:
            sym = str(ev.get("symbol") or "").strip()
            matched_sym = next((s for s in LIVE_SYMBOLS if s.upper() == sym.upper()), None)
            if not matched_sym:
                continue
            tcode = str(ev.get("trap_code") or "unknown").strip()
            if tcode.upper() == "TRAP_TEST":
                continue

            try:
                if matched_sym not in cached_live_params:
                    cached_live_params[matched_sym] = load_live_params_readonly(db_path, matched_sym)
                lp = cached_live_params[matched_sym]
                raw_ev_fl = str(ev.get("flow") or "L1").strip().upper()
                norm_ev_fl = legacy_journal_flow_aliases.get(raw_ev_fl, raw_ev_fl)
                if norm_ev_fl == "L1":
                    norm_ev_fl = core_slot_flow_id(matched_sym.upper(), 1).upper()
                elif norm_ev_fl == "L2":
                    norm_ev_fl = core_slot_flow_id(matched_sym.upper(), 2).upper()
                ev_fcfg = eff_cfg_by_fid.get(norm_ev_fl)
                if ev_fcfg is not None:
                    ttf = str(ev_fcfg.trigger_tf)
                    ev_rr = float(ev_fcfg.primary_rr)
                elif raw_ev_fl == "L2" and lp.get("l2_trigger_tf"):
                    ttf = str(lp["l2_trigger_tf"])
                    ev_rr = float(lp.get("l2_primary_rr") or PRIMARY_RR)
                else:
                    ttf = str(lp["trigger_tf"])
                    ev_rr = float(PRIMARY_RR)

                cache_k = (matched_sym, ttf)
                if cache_k not in cached_trig_df:
                    parts = []
                    for st_o in (tune_ohlcv, live_ohlcv):
                        dfo = st_o.load_frame(ttf, matched_sym.upper())
                        if dfo is not None and not dfo.empty:
                            parts.append(to_utc(dfo))
                    merged_df = to_utc(pd.concat(parts, ignore_index=True)) if parts else pd.DataFrame()
                    if not merged_df.empty:
                        cached_trig_df[cache_k] = (
                            merged_df,
                            timeframe_minutes(ttf),
                            merged_df["high"].to_numpy(float),
                            merged_df["low"].to_numpy(float),
                            merged_df["close"].to_numpy(float),
                        )
                    else:
                        cached_trig_df[cache_k] = (merged_df, timeframe_minutes(ttf), None, None, None)
                df_t, t_min, hi_arr, lo_arr, cl_arr = cached_trig_df[cache_k]
                bar_iso = ev.get("bar_time")
                entry_v = float(ev.get("entry") or 0.0)
                sl_d = float(ev.get("sl_dist") or 0.0)
                if sl_d <= 0.0 and entry_v > 0.0 and ev.get("stop") is not None:
                    sl_d = abs(entry_v - float(ev["stop"]))
                side_v = str(ev.get("side") or "buy").strip().lower()

                rec = shield_by_sym[matched_sym]
                if not df_t.empty and bar_iso and entry_v > 0 and sl_d > 0 and side_v in ("buy", "sell"):
                    b_ts = pd.Timestamp(bar_iso)
                    b_utc = b_ts.tz_convert("UTC") if b_ts.tzinfo is not None else b_ts.tz_localize("UTC")
                    idx_b = int(df_t["datetime"].searchsorted(b_utc))
                    if 0 <= idx_b < len(df_t) - 2:
                        matched_bar_dt = pd.Timestamp(df_t["datetime"].iloc[idx_b])
                        if abs((matched_bar_dt - b_utc).total_seconds()) > max(t_min * 120, 900):
                            rec["blocked"] += 1
                            rec["by_trap"][tcode] = rec["by_trap"].get(tcode, 0) + 1
                            continue
                        bar_hi = float(hi_arr[idx_b])
                        bar_lo = float(lo_arr[idx_b])
                        bar_cl = float(cl_arr[idx_b])
                        off_mkt_tol = max(4.0 * max(bar_hi - bar_lo, 0.0), 4.0 * sl_d, abs(bar_cl) * 0.03)
                        if not (bar_lo - off_mkt_tol <= entry_v <= bar_hi + off_mkt_tol):
                            synthetic_blocked_filtered += 1
                            continue
                        rec["blocked"] += 1
                        rec["by_trap"][tcode] = rec["by_trap"].get(tcode, 0) + 1
                        spec_cf = asset_spec(matched_sym)
                        sp_cost = max(0.0, float(spec_cf.get("spread_cost", 0.0)))
                        slp_cost = max(0.0, float(spec_cf.get("slippage_cost", 0.0)))
                        sim_entry_bid = (
                            entry_v - sp_cost
                            if (side_v == "buy" and sp_cost > 0.0 and entry_v >= bar_cl + 0.5 * sp_cost)
                            else entry_v
                        )
                        hold_h = 16 if t_min <= 5 else (24 if t_min < 15 else 36)
                        max_h = max(24, int(hold_h * 60 / max(t_min, 1)))
                        sim_cf = simulate_trade(
                            hi_arr,
                            lo_arr,
                            cl_arr,
                            idx_b,
                            side_v,
                            sim_entry_bid,
                            sl_d,
                            ev_rr,
                            matched_sym,
                            max_hold=max_h,
                            trig_min=t_min,
                            spread=sp_cost,
                            slippage=slp_cost,
                        )
                        r_cf = float(sim_cf["r"])
                        if r_cf < -0.15:
                            rec["saved_sl"] += 1
                        elif r_cf > 0.15:
                            rec["missed_win"] += 1
                        rec["net_r"] = round(rec["net_r"] - r_cf, 2)
                    else:
                        rec["blocked"] += 1
                        rec["by_trap"][tcode] = rec["by_trap"].get(tcode, 0) + 1
                else:
                    rec["blocked"] += 1
                    rec["by_trap"][tcode] = rec["by_trap"].get(tcode, 0) + 1
            except Exception:
                rec = shield_by_sym[matched_sym]
                rec["blocked"] += 1
                rec["by_trap"][tcode] = rec["by_trap"].get(tcode, 0) + 1

    shield_table_rows: list[list[Any]] = []
    for sym in LIVE_SYMBOLS:
        rec = shield_by_sym[sym]
        m = read_json(_sym_meta_file(sym)) or {}
        sl_live = str(m.get("live_params", {}).get("swing_left", 2))
        ds_at = (m.get("l1_funnel", {}).get(sl_live, {}) or {}).get("antitrap") or {}
        ds_txt = (
            f"Chặn {ds_at.get('blocked', 0)} (Cứu {ds_at.get('saved_sl', 0)} SL / Lỡ {ds_at.get('missed_win', 0)} Win, {ds_at.get('net_r_saved', 0.0):+.1f}R)"
            if ds_at
            else "-"
        )
        shield_table_rows.append([
            sym,
            rec["blocked"],
            rec["saved_sl"],
            rec["missed_win"],
            f"{rec['net_r']:+.2f}R",
            ", ".join(f"{k}:{v}" for k, v in rec["by_trap"].items()) or "-",
            ds_txt,
        ])
        if rec["blocked"] >= 20 and rec["net_r"] < -2.0:
            flags.append(
                f"⚠️ **[SHIELD_OVERFILTER_CHECK — {sym}]**: Khiên chống bẫy đã chặn `{rec['blocked']}` tín hiệu "
                f"nhưng hiệu quả ròng âm (`{rec['net_r']:+.2f}R`, cứu {rec['saved_sl']} SL < bỏ lỡ {rec['missed_win']} Win). "
                f"Xem xét nới lỏng ngưỡng khiên cho riêng {sym}."
            )

    param_changes = [
        c for c in read_jsonl(param_changes_file)
        if (_parse_audit_ts_utc(c.get("logged_at")) or datetime.min.replace(tzinfo=timezone.utc)) >= cutoff_dt
    ]
    change_rows = [
        [
            str(c.get("logged_at", ""))[:16],
            f"{c.get('symbol')} [{c.get('flow')}]" if c.get("flow") else c.get("symbol"),
            c.get("param"),
            f"{c.get('old')} → {c.get('new')}",
        ]
        for c in param_changes[-20:]
    ]

    ds_rows: list[list[Any]] = []
    for sym in LIVE_SYMBOLS:
        m = read_json(_sym_meta_file(sym))
        if not m:
            continue
        tfs = "/".join(m.get("signature", {}).get("tfs", []))
        sl_live = str(m.get("live_params", {}).get("swing_left", 2))
        fn = m.get("l1_funnel", {}).get(sl_live, {})
        zt, zr, ztr = fn.get("zones_total", 0), fn.get("zones_retested", 0), fn.get("zones_triggered", 0)
        ds_rows.append([
            sym, tfs, m.get("trading_days", "-"), m.get("rows", 0),
            f"{zt} → {zr} → {ztr}",
            m.get("market_impulse", {}).get("dist", {}).get(">=1.0x", "-"),
        ])

    live_ohlcv_g2 = ParquetOHLCVStore(live_ohlcv_dir)
    tune_ohlcv_g2 = ParquetOHLCVStore(tune_ohlcv_dir)
    regime_atr_rows: list[list[Any]] = []
    regime_plan_rows: list[list[Any]] = []
    regime_calibration_map: dict[str, dict[str, Any]] = {}
    tag_rr = str(PRIMARY_RR).replace(".", "")

    for sym in LIVE_SYMBOLS:
        sym_up = sym.upper()
        nd = (
            2
            if any(k in sym_up for k in ("BTC", "XAU", "GOLD", "USTEC", "NAS100"))
            else (3 if any(k in sym_up for k in ("JPY", "USOIL", "WTI")) else 5)
        )
        rprof = get_risk_profile(sym)
        pprof = get_plan_profile(sym)

        parts_15 = []
        for st_src in (tune_ohlcv_g2, live_ohlcv_g2):
            d15 = st_src.load_frame("15min", sym.upper())
            if d15 is not None and not d15.empty:
                parts_15.append(to_utc(d15))
        df_15 = to_utc(pd.concat(parts_15, ignore_index=True)) if parts_15 else pd.DataFrame()
        if not df_15.empty:
            df_15_win = df_15[df_15["datetime"] >= pd.Timestamp(cutoff_dt)]
            if len(df_15_win) < 40:
                df_15_win = df_15.tail(400)
            atr_s = atr(df_15_win.reset_index(drop=True), 14).dropna()
        else:
            atr_s = pd.Series(dtype=float)

        med_atr15 = float(atr_s.median()) if not atr_s.empty else None
        p85_atr15 = float(atr_s.quantile(0.85)) if not atr_s.empty else None
        last_close_15 = float(df_15["close"].iloc[-1]) if not df_15.empty else None
        from app.configs import get_symbol_profile as _get_sprof
        sprof = _get_sprof(sym)
        dyn_chk = resolve_dynamic_sl_tp_bounds(
            sym,
            sl_min_override=getattr(sprof, "l1_sl_min_dist", None),
            sl_max_override=getattr(sprof, "l1_sl_max_dist", None),
            regime_atr_15m=med_atr15,
            current_price=last_close_15,
        )
        reg_scale_now = float(dyn_chk["regime_scale"])
        eff_min_d = float(dyn_chk["sl_min_override"]) if dyn_chk["sl_min_override"] is not None else float(dyn_chk["min_dist"])
        eff_max_d = float(dyn_chk["sl_max_dist"])
        min_ratio = (eff_min_d / med_atr15) if (med_atr15 and med_atr15 > 0) else None
        max_ratio = (eff_max_d / p85_atr15) if (p85_atr15 and p85_atr15 > 0) else None

        ds_p = _sym_dataset_file(sym)
        df_ds = pd.read_parquet(ds_p) if ds_p.exists() else pd.DataFrame()
        bound_txt = "-"
        floor_pct = cap_pct = 0.0
        if not df_ds.empty and "sl_bound" in df_ds.columns:
            vc = df_ds["sl_bound"].value_counts(normalize=True) * 100.0
            floor_pct = float(vc.get("floor", 0.0))
            cap_pct = float(vc.get("cap", 0.0))
            struct_pct = float(vc.get("structure", 0.0))
            bound_txt = f"F:{floor_pct:.0f}% / S:{struct_pct:.0f}% / C:{cap_pct:.0f}%"

        has_tf_override = getattr(sprof, "l1_sl_min_dist", None) is not None
        scale_tag = f"Scale={reg_scale_now:.2f}x"
        if cap_pct >= 38.0:
            atr_status = f"⚠️ Cắt trần SL cao ({scale_tag}, Cap={cap_pct:.0f}%)"
            flags.append(
                f"⚠️ **[SL_CAP_MID_AIR_EXPOSURE — {sym}]**: `{cap_pct:.0f}%` tín hiệu chạm trần `sl_max_dist={eff_max_d:.{nd}f}` "
                f"(`{bound_txt}`), khiến SL bị kéo lơ lửng vào giữa FVG/OTE nơi nhà cái thường quay lại mitigate. "
                f"Cấm chỉ nới rộng SL thụ động làm phình 1R gây trễ BE +1.2R; ưu tiên dời Entry về sau Sweep / OTE hoặc lọc bỏ tín hiệu đuổi xa điểm Invalidation."
            )
        else:
            atr_status = f"✅ Động ({scale_tag}, Wide Anti-Hunt)" if has_tf_override else f"✅ Động ({scale_tag})"
        rec_bounds: dict[str, float] | None = None
        if (not has_tf_override) and min_ratio is not None and max_ratio is not None and med_atr15 and p85_atr15:
            above_abs_floor = eff_min_d > (rprof.abs_min_dist * 1.05)
            too_tight = (max_ratio < 1.65) or (cap_pct >= 38.0 and max_ratio < 2.20)
            too_wide = above_abs_floor and ((min_ratio > 1.45) or (floor_pct >= 68.0 and min_ratio > 1.15))
            if too_tight or too_wide:
                rec_min = round(max(rprof.abs_min_dist, 0.85 * med_atr15), nd)
                rec_max = round(max(rec_min * 2.2, 2.45 * p85_atr15), nd)
                rel_min = abs(rec_min - eff_min_d) / max(eff_min_d, 1e-9)
                rel_max = abs(rec_max - eff_max_d) / max(eff_max_d, 1e-9)
                if max(rel_min, rel_max) >= 0.08:
                    rec_tpf = round(rec_min * 1.45, nd)
                    rec_tpc = round(rec_max * 2.10, nd)
                    rec_bounds = {
                        "min_dist": rec_min,
                        "max_dist": rec_max,
                        "tp_floor": rec_tpf,
                        "tp_ceiling": rec_tpc,
                    }
                    atr_status = f"📐 Gợi ý: SL [{rec_min:.{nd}f}–{rec_max:.{nd}f}]"
                    flags.append(
                        f"📐 **[REGIME_ATR_DRIFT — {sym}]**: Biến động 30d (`Med ATR15={med_atr15:.{nd}f}`, `P85={p85_atr15:.{nd}f}`) "
                        f"làm biên SL hiện tại `[{eff_min_d:.{nd}f}–{eff_max_d:.{nd}f}]` lệch chuẩn (`{bound_txt}`). "
                        f"Gợi ý hiệu chuẩn `risk_profiles.py`: `min_dist={rec_min:.{nd}f}, max_dist={rec_max:.{nd}f}, "
                        f"tp_floor={rec_tpf:.{nd}f}, tp_ceiling={rec_tpc:.{nd}f}`."
                    )

        regime_atr_rows.append([
            sym,
            f"{med_atr15:.{nd}f} / {p85_atr15:.{nd}f}" if (med_atr15 and p85_atr15) else "-",
            f"[{eff_min_d:.{nd}f} – {eff_max_d:.{nd}f}]",
            f"{_fmt(min_ratio)}x / {_fmt(max_ratio)}x",
            bound_txt,
            atr_status,
        ])

        l2_active_for_sym = sprof is None or bool(sprof.enable_luong_2)
        cur_sc = max(
            float(pprof.base_min_pool_score),
            float(getattr(sprof, "l2_default_min_pool_score", None) or 0.0),
        )
        tier_summary = "-"
        rec_score: float | None = None
        if l2_active_for_sym and not df_ds.empty and "pool_score" in df_ds.columns and f"r_{tag_rr}" in df_ds.columns:
            try:
                lp = load_live_params_readonly(db_path, sym)
                l2_sw_val = int(lp.get("l2_swing_left", lp["swing_left"]))
                r_num = pd.to_numeric(df_ds[f"r_{tag_rr}"], errors="coerce")
                sub_l2 = df_ds[
                    (df_ds["flow"] == "L2")
                    & (df_ds["swing_left"] == l2_sw_val)
                    & (df_ds["pen_atr"] <= float(lp["max_penetration_atr"]))
                    & ((df_ds["wick_ratio"] >= float(lp["min_wick_body_ratio"])) | (df_ds["wick_range"] >= 0.35))
                    & (~df_ds[f"out_{tag_rr}"].isin(["OPEN", "SKIP"]))
                    & r_num.notna()
                    & r_num.map(math.isfinite)
                ].sort_values(["entry_time", "pool_score"], ascending=[True, False]).drop_duplicates("entry_time")
                if not sub_l2.empty:
                    t_parts = []
                    cur_sub = sub_l2[sub_l2["pool_score"] >= cur_sc]
                    cur_sum = float(cur_sub[f"r_{tag_rr}"].sum()) if not cur_sub.empty else 0.0
                    cur_exp = float(cur_sub[f"r_{tag_rr}"].mean()) if not cur_sub.empty else 0.0
                    best_sc_cand = (cur_sc, cur_exp, cur_sum, len(cur_sub))
                    for sc_v in (2.50, 2.75, 3.00, 3.25):
                        s_v = sub_l2[sub_l2["pool_score"] >= sc_v]
                        n_v = len(s_v)
                        sum_v = float(s_v[f"r_{tag_rr}"].sum()) if n_v else 0.0
                        exp_v = float(s_v[f"r_{tag_rr}"].mean()) if n_v else 0.0
                        mark = "*" if abs(sc_v - cur_sc) < 1e-6 else ""
                        t_parts.append(f"{sc_v:.2f}{mark}:n={n_v}({sum_v:+.1f}R)")
                        if (
                            n_v >= 8
                            and abs(sc_v - cur_sc) > 1e-6
                            and (sum_v - cur_sum) >= 1.50
                            and (exp_v - cur_exp) >= 0.12
                            and sum_v > best_sc_cand[2]
                        ):
                            best_sc_cand = (sc_v, exp_v, sum_v, n_v)
                    tier_summary = " • ".join(t_parts)
                    if abs(best_sc_cand[0] - cur_sc) > 1e-6:
                        rec_score = best_sc_cand[0]
                        flags.append(
                            f"🎯 **[PLAN_SCORE_CALIBRATION — {sym}]**: Ngưỡng `base_min_pool_score={best_sc_cand[0]:.2f}` "
                            f"đạt `{best_sc_cand[2]:+.2f}R` (`n={best_sc_cand[3]}`, exp `{best_sc_cand[1]:+.2f}R`), "
                            f"vượt cấu hình hiện tại `{cur_sc:.2f}` (`{cur_sum:+.2f}R`). Có thể cập nhật qua `configs/symbol_plan_overrides.json`."
                        )
            except Exception:
                pass

        da_lbl = f"Bật ({pprof.daily_anchor_zone_tf})" if pprof.enable_daily_anchor else "Tắt (FX)"
        eff_l1_chase = float(getattr(sprof, "l1_default_max_chase_atr", None) or L1_MAX_CHASE_ATR)
        l1_lbl = (
            "Tắt (L2 Sniper)"
            if is_forex_l2_only_symbol(sym)
            else (
                "Chuyên biệt L1 (L2 tắt)"
                if (sprof is not None and not bool(sprof.enable_luong_2))
                else f"Chase<={eff_l1_chase}x / Disc<={int(L1_DISCOUNT_PULLBACK_CAP*100)}%"
            )
        )
        regime_plan_rows.append([
            sym,
            f"{cur_sc:.2f}đ" if l2_active_for_sym else "Tắt L2",
            da_lbl,
            l1_lbl,
            tier_summary,
            f"👉 Đổi sang {rec_score:.2f}đ" if rec_score is not None else "✅ Giữ nguyên",
        ])
        regime_calibration_map[sym] = {
            "median_atr_15m": round(med_atr15, nd) if med_atr15 else None,
            "p85_atr_15m": round(p85_atr15, nd) if p85_atr15 else None,
            "regime_scale": round(reg_scale_now, 4),
            "sl_min_to_med_atr": round(min_ratio, 2) if min_ratio else None,
            "sl_max_to_p85_atr": round(max_ratio, 2) if max_ratio else None,
            "sl_bound_dist": bound_txt,
            "recommended_risk_bounds": rec_bounds,
            "current_min_pool_score": cur_sc,
            "recommended_min_pool_score": rec_score,
        }

    if overall_auto["n"] < 15:
        flags.insert(
            0,
            f"ℹ️ **[LOW_SAMPLE_NOTICE]**: Tổng số lệnh Auto đóng trong {days} ngày mới đạt `{overall_auto['n']}` lệnh "
            f"(< 30 lệnh chuẩn). Ưu tiên theo dõi tích lũy thêm mẫu trước khi thay đổi kiến trúc lớn.",
        )
    if not flags:
        flags.append("✅ Không phát hiện cờ cảnh báo suy thoái cấu trúc nghiêm trọng nào trong 30 ngày qua.")

    md_lines = [
        f"# BÁO CÁO KIỂM TOÁN CHIẾN LƯỢC HÀNG THÁNG ({days} NGÀY) — {now_vn:%Y-%m-%d %H:%M} GMT+7",
        f"- **Khoảng thời gian đánh giá:** `{cutoff_dt:%Y-%m-%d %H:%M}` → `{now_utc:%Y-%m-%d %H:%M}` UTC (`{days}` ngày).",
        f"- ** Tổng kết Auto SMC (`{overall_auto['n']}` lệnh):** Winrate=`{_fmt(overall_auto['wr'], 1)}%`, PF=`{_fmt(overall_auto['pf'])}`, "
        f"Payoff=`{_fmt(overall_auto['payoff'])}`, Net PnL=`{overall_auto['net_usc']:+.1f} USC` (`${overall_auto['net_usd']:+.2f}`), "
        f"MaxDD=`-{overall_auto['max_dd_usd']*100:.0f} USC` (`-${overall_auto['max_dd_usd']:.2f}`).",
        f"- **Hiệu quả Bộ Quản trị SL/TP mới:** `{overall_auto['tp_cnt']}` TP đầy đủ | "
        f"**`{overall_auto['trail_cnt']}` Khóa lãi Trailing/Partial (`{overall_auto['trail_saved_usd']*100:+.0f} USC`)** | "
        f"`{overall_auto['be_cnt']}` Hòa vốn BE | `{overall_auto['sl_cnt']}` SL gốc.",
        f"- **Lệnh Thủ công tách biệt (`{overall_manual['n']}` lệnh):** Net PnL=`{overall_manual['net_usc']:+.1f} USC` (`${overall_manual['net_usd']:+.2f}`).",
        *(
            [
                f"- **Lệnh Legacy/Thiếu owner (`{overall_legacy['n']}` lệnh — tách riêng khỏi Auto/L1):** "
                f"Net PnL=`{overall_legacy['net_usc']:+.1f} USC` (`${overall_legacy['net_usd']:+.2f}`)."
            ]
            if overall_legacy["n"] > 0
            else []
        ),
        "",
        "## 1. Sức khỏe Thực chiến theo Từng Mã & Phân vai Hybrid",
        _md_table(
            ["Symbol", "Vai trò (TF)", "Số lệnh", "WR%", "PF", "Payoff", "TP/Trail/BE/SL", "Net PnL", "Giữ lệnh TV"],
            sym_rows,
        ),
        "",
        "## 2. Hiệu suất Thực chiến theo Luồng (Live MT5)",
        _md_table(["Luồng chiến lược", "Số lệnh", "WR%", "PF", "TP/Trail/BE/SL", "Net PnL"], flow_rows),
        "",
        f"## 2B. Kiểm Định Tách Biệt Paper Cô Lập & Cổng Chuyển Đổi Paper ⇄ Live ({len(peer_flows)} Luồng Ngang Hàng)",
        f"- **Tổng kết các DB Paper Cô Lập (`{overall_paper_isolated['n']}` lệnh):** "
        f"WR=`{_fmt(overall_paper_isolated['wr'], 1)}%`, PF=`{_fmt(overall_paper_isolated['pf'])}`, "
        f"Net PnL=`{overall_paper_isolated['net_usc']:+.1f} USC` (`${overall_paper_isolated['net_usd']:+.2f}`).",
        f"- **Nhóm Tiered Clear-Path DOL TP (`{', '.join(dol_tp_flows) or '-'}` — `{tp_mode_breakdown['tiered_clear_path_dol_live']['n']}` lệnh Live):** "
        f"WR=`{_fmt(tp_mode_breakdown['tiered_clear_path_dol_live']['wr'], 1)}%`, PF=`{_fmt(tp_mode_breakdown['tiered_clear_path_dol_live']['pf'])}`, "
        f"Net=`{tp_mode_breakdown['tiered_clear_path_dol_live']['net_usc']:+.1f} USC`.",
        f"- **Luồng độc lập BOSS (`boss_paper.db` + Live `flow_BOSS`):** "
        f"Live=`{boss_flow_summary['live_stats']['n']}` lệnh (`{boss_flow_summary['live_stats']['net_usc']:+.1f} USC`) | "
        f"Paper=`{boss_flow_summary['paper_stats']['n']}` lệnh (`{boss_flow_summary['paper_stats']['net_usc']:+.1f} USC`).",
        _md_table(
            ["Mã & Luồng", "Chế Độ", "Live 30d (n • WR% • PF • Net)", "Paper Cô Lập 30d (n • WR% • PF • MaxDD • Net)", "Độ Dốc SL (Drift)", "Phán Quyết Cổng"],
            scorecard_rows,
        ),
        "",
        "## 3. Phân bổ Hiệu suất theo Phiên Giao dịch (GMT+7)",
        _md_table(["Phiên", "Số lệnh", "WR%", "PF", "Net PnL"], ses_rows),
        "",
        "## 4. Hoạt động của Cổng Rủi ro / Khiên Bảo vệ & Tinh chỉnh Tham số",
        f"- Tổng tín hiệu ghi nhận trong `live_journal.jsonl`: `{len(signal_meta_by_sym)}` | Bị cổng chặn: `{len(blocked_rows)}`.",
        _md_table(["Symbol", "Flow", "Gate chặn", "Số lần"], gate_table_rows),
        "",
        "### 🛡️ Bảng Chấm Điểm Hiệu Quả Khiên Chống Bẫy Thông Minh (`Trap Shield Scorecard`):",
        _md_table(
            ["Symbol", "Live Bị Chặn", "Cứu SL", "Lỡ Win", "Hiệu quả Ròng (Live)", "Chi tiết Loại Bẫy", "Đối chiếu Dataset 14d"],
            shield_table_rows,
        ),
        "",
        f"### Lịch sử tự động vi chỉnh tham số trong {days} ngày (`{len(param_changes)}` lần):",
        _md_table(["Thời điểm UTC", "Symbol", "Tham số", "Thay đổi"], change_rows),
        "",
        "## 5. Phễu Cấu trúc & Độ biến động từ Dataset Kiểm định Gần nhất",
        _md_table(["Symbol", "TF", "Ngày GD", "Ứng viên", "Phễu L1 (Zone→Retest→Trig)", "% Nến >=1.0x ATR"], ds_rows),
        "",
        "## 6. Kiểm Toán Hiệu Chuẩn Hằng Số Chế Độ Nhóm 2 (`Group-2 Regime Calibration`)",
        "### 📐 6.1. Độ Trôi Biên SL/TP so với Biến Động `ATR_15m` Thực Tế 30 Ngày (`SymbolRiskProfile`)",
        _md_table(
            ["Symbol", "Med / P85 ATR_15m", "Dải SL Hiện Tại", "min/Med & max/P85", "Phân Bổ Chạm Biên SL", "Khuyến Nghị Hiệu Chuẩn"],
            regime_atr_rows,
        ),
        "",
        "### 🎯 6.2. Đối Chiếu Ngưỡng Lọc `SymbolPlanProfile` & Chốt Chặn Luồng 1",
        _md_table(
            ["Symbol", "Min Score L2", "Điểm Tựa Ngày", "Chốt Chặn L1", "Phổ Kết Quả Theo Ngưỡng Điểm L2", "Khuyến Nghị Plan"],
            regime_plan_rows,
        ),
        "",
        "## 7. Cờ Chẩn đoán Định lượng Tự động (R&D Evidence Flags)",
        *[f"- {fl}" for fl in flags],
        "",
    ]

    summary_payload = {
        "generated_at": now_utc.isoformat(),
        "window_days": days,
        "covered_flows": sorted(eff_cfg_by_fid.keys()),
        "overall_auto": overall_auto,
        "overall_paper_isolated": overall_paper_isolated,
        "overall_manual": overall_manual,
        "overall_legacy": overall_legacy,
        "boss_flow": boss_flow_summary,
        "tp_mode_breakdown": tp_mode_breakdown,
        "by_symbol": sym_stats_map,
        "flow_promotion_scorecard": flow_promotion_scorecard,
        "promotion_candidates": [c["flow_key"] for c in promotion_candidates],
        "demotion_alerts": [c["flow_key"] for c in demotion_alerts],
        "creeping_sl_alerts": creeping_sl_alerts,
        "journal_signals": len(signal_meta_by_sym),
        "journal_blocked": len(blocked_rows),
        "synthetic_blocked_filtered": synthetic_blocked_filtered,
        "antitrap_shield_by_symbol": shield_by_sym,
        "regime_calibration_group2": regime_calibration_map,
        "param_changes_count": len(param_changes),
        "flags": flags,
    }
    return "\n".join(md_lines), summary_payload


def run_and_save_audit_report(
    days: int = 30,
    *,
    root_dir: Path | None = None,
    live_db_path: Path | None = None,
) -> dict[str, Any]:
    custom_root = root_dir is not None
    root_resolved = Path(root_dir).resolve() if custom_root else ROOT
    reports_dir = (root_resolved / "reports") if custom_root else REPORTS_DIR
    tuning_dir = (root_resolved / "data" / "tuning") if custom_root else TUNING_DIR
    summary_json_path = (tuning_dir / "monthly_audit_summary.json") if custom_root else MONTHLY_SUMMARY_JSON

    md_text, summary = generate_audit_report(
        days=days,
        root_dir=root_resolved if custom_root else None,
        live_db_path=live_db_path,
    )
    reports_dir.mkdir(parents=True, exist_ok=True)
    tuning_dir.mkdir(parents=True, exist_ok=True)

    month_tag = datetime.now(HCM).strftime("%Y_%m")
    dated_path = reports_dir / f"monthly_strategy_audit_{month_tag}.md"
    latest_path = reports_dir / "monthly_strategy_audit_latest.md"
    _atomic_write_text(dated_path, md_text)
    _atomic_write_text(latest_path, md_text)
    _atomic_write_text(summary_json_path, json.dumps(summary, indent=2, ensure_ascii=False, default=str))

    state_res = update_routine_context_state(
        updated_by="monthly_strategy_audit",
        root_dir=root_resolved if custom_root else None,
        live_db_path=live_db_path,
        extra_audit={
            "window_days": days,
            "active_regime_flags": summary.get("flags", [])[:12],
            "promotion_candidates": summary.get("promotion_candidates", []),
            "demotion_alerts": summary.get("demotion_alerts", []),
            "creeping_sl_alerts": summary.get("creeping_sl_alerts", []),
        },
    )
    if not state_res.get("ok", False):
        print(
            f"[WARNING] Không cập nhật được routine_context_state.json: {state_res.get('error', 'unknown_error')}",
            file=sys.stderr,
        )

    return {
        "dated_path": dated_path,
        "latest_path": latest_path,
        "summary_path": summary_json_path,
        "summary": summary,
    }


def main() -> int:
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    parser = argparse.ArgumentParser(description="Kiểm toán chiến lược 30 ngày (100% Read-Only).")
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--with-ai", action="store_true", help="Chạy tiếp agy CLI để viết Mục 8 ngay sau khi tổng hợp.")
    args = parser.parse_args()
    if int(args.days) <= 0:
        print(f"[!] --days phải > 0 (nhận {args.days}).", file=sys.stderr)
        return 1

    res = run_and_save_audit_report(days=args.days)

    print(f"[✓] Đã xuất báo cáo kiểm toán {args.days} ngày:")
    print(f"  • Markdown : {res['dated_path']}")
    print(f"  • Latest   : {res['latest_path']}")
    print(f"  • JSON     : {res['summary_path']}")

    if args.with_ai:
        from app.llm_audit import run_llm_monthly_analysis

        ai_res = run_llm_monthly_analysis()
        status_str = str(ai_res.get("status") or "").strip().lower()
        prefix = "[✓]" if status_str in ("ok", "success", "skipped") else "[!]"
        print(f"{prefix} AI Mục 8 ({ai_res.get('status')}): {ai_res.get('message')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

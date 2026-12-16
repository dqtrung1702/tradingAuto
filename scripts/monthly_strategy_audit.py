"""Kiểm toán Hiệu suất Thực chiến 30 Ngày & Chẩn đoán R&D Chiến lược (100% Read-Only).

Đọc trực tiếp lịch sử giao dịch thật trong SQLite (`closed_trades`), nhật ký vận hành (`live_journal.jsonl`),
lịch sử tinh chỉnh tham số (`param_changes.jsonl`) và thống kê cấu trúc từ dataset để xuất báo cáo định lượng
phục vụ đánh giá nâng cấp chiến lược hàng tháng:
  - Đầu ra Markdown : `reports/monthly_strategy_audit_<YYYY-MM>.md` & `reports/monthly_strategy_audit_latest.md`
  - Đầu ra JSON     : `data/tuning/monthly_audit_summary.json`

TUYỆT ĐỐI KHÔNG ghi sửa SQLite, không đổi tham số, không can thiệp Live Engine.
"""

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

from app.config import get_settings  # noqa: E402
from app.configs import (
    L1_DISCOUNT_PULLBACK_CAP,
    L1_MAX_CHASE_ATR,
    core_slot_flow_id,
    get_plan_profile,
    get_risk_profile,
    resolve_dynamic_sl_tp_bounds,
)
from app.indicators import atr  # noqa: E402
from app.ohlcv_store import ParquetOHLCVStore  # noqa: E402
from app.routine_state import (
    compute_group_stats,
    compute_rolling_sl_drift,
    discover_peer_flows_readonly,
    evaluate_promotion_gate,
    format_sl_drift_badge,
    load_closed_trades_readonly,
    load_live_params_readonly,
    update_routine_context_state,
)
from tuning_common import (  # noqa: E402
    JOURNAL_PATH,
    LIVE_SYMBOLS,
    OHLCV_DIR,
    PARAM_CHANGES_PATH,
    PRIMARY_RR,
    REPORTS_DIR,
    TUNING_DIR,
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
        return f"7 Luồng B1–B7 ({combo} + 5m/9m/15m)"
    if "XAU" in s_up:
        return f"8 Luồng X1–X8 (X1 {combo} + 3m/5m/15m)"
    if "EURUSD" in s_up:
        return f"3 Luồng E1–E3 (E1 {combo} + 15m)"
    if "USDJPY" in s_up:
        return f"1 Luồng J1 OB Sniper ({combo})"
    if "GBPUSD" in s_up:
        return f"2 Luồng G1–G2 ({combo})"
    if "USTEC" in s_up or "NAS100" in s_up:
        return "1 Luồng T1 Swing-Sweep RSI Div (5min/15min/1h)"
    if "USOIL" in s_up or "WTI" in s_up:
        return "2 Luồng O1–O2 (5min/15min/1h)"
    if trig_tf == "5min":
        return f"Smart Scalp ({combo})"
    if trig_tf == "9min":
        return f"Fast Intraday ({combo})"
    return f"Swing Trend ({combo})"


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
    root_resolved = Path(root_dir).resolve() if root_dir is not None else ROOT
    db_path = Path(live_db_path) if live_db_path is not None else Path(settings.paper_db_path)
    all_trades = load_closed_trades_readonly(db_path, cutoff_msc, default_origin="legacy")

    # Đọc journal 30 ngày & ghép flow/pattern theo position_id trước khi phân loại legacy/auto
    journal_events = [
        e for e in read_jsonl(JOURNAL_PATH)
        if str(e.get("logged_at", "")) >= cutoff_dt.isoformat()
    ]
    fill_flow_map: dict[str, str] = {}
    signal_meta_by_sym: list[dict[str, Any]] = []
    blocked_rows: list[dict[str, Any]] = []
    for ev in journal_events:
        kind = ev.get("event")
        if kind == "filled" and ev.get("position_id") is not None:
            fill_flow_map[str(ev["position_id"])] = str(ev.get("flow") or "UNKNOWN")
        elif kind == "signal":
            signal_meta_by_sym.append(ev)
        elif kind == "blocked":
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
        "auto_b2_legacy": "B2_LEGACY",
    }
    for t in auto_trades:
        orig_raw = str(t.get("origin") or "").strip().lower()
        sym_up = str(t.get("symbol") or "").strip().upper()
        if orig_raw in legacy_origin_aliases:
            t["flow"] = legacy_origin_aliases[orig_raw]
        elif orig_raw in ("auto_smc", "auto_l1"):
            t["flow"] = core_slot_flow_id(sym_up, 1)
        elif orig_raw == "auto_l2":
            t["flow"] = core_slot_flow_id(sym_up, 2)
        elif (
            orig_raw.startswith("auto_")
            and len(orig_raw) >= 7
            and orig_raw[5] in ("x", "b", "j", "g", "e", "t", "o")
            and orig_raw[6:].isdigit()
        ):
            t["flow"] = orig_raw[5:].upper()
        elif orig_raw.startswith("auto_l") and orig_raw[6:].isdigit():
            t["flow"] = f"L{orig_raw[6:]}"
        else:
            raw_fl = fill_flow_map.get(t["position_id"], "L1" if orig_raw == "auto_smc" else "UNKNOWN").upper()
            if raw_fl == "L1":
                t["flow"] = core_slot_flow_id(sym_up, 1)
            elif raw_fl == "L2":
                t["flow"] = core_slot_flow_id(sym_up, 2)
            else:
                t["flow"] = raw_fl

    overall_auto = compute_group_stats(auto_trades)
    overall_manual = compute_group_stats(manual_trades)
    overall_legacy = compute_group_stats(legacy_trades)

    # 1. Bảng theo từng mã Hybrid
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
    flow_catalog = (
        ("X1", "XAU X1 (Strong OB 5m — XAUUSDc)"),
        ("X2", "XAU X2 (Liquidity Breakout 5m — XAUUSDc)"),
        ("X3", "XAU X3 (Broken Liquidity S/R Flip 15m — XAUUSDc)"),
        ("X4", "XAU X4 (Breaker OB Retest 5m — XAUUSDc)"),
        ("X5", "XAU X5 (Key Liquidity SFP 15m — XAUUSDc)"),
        ("X6", "XAU X6 (SFP Scalp 3m — XAUUSDc)"),
        ("X7", "XAU X7 (EMA21 Pullback 15m — XAUUSDc)"),
        ("X8", "XAU X8 (Range Breakout-20 15m — XAUUSDc)"),
        ("B1", "BTC B1 (POI Retest 5m — BTCUSDc)"),
        ("B2", "BTC B2 (EMA21 Pullback 15m — BTCUSDc)"),
        ("B3", "BTC B3 (OB Breaker 9m — BTCUSDc)"),
        ("B4", "BTC B4 (V-Reversal Breakout 15m — BTCUSDc)"),
        ("B5", "BTC B5 (Swing-Sweep RSI Div 15m — BTCUSDc)"),
        ("B6", "BTC B6 (Liquidity Breakout 15m — BTCUSDc)"),
        ("B7", "BTC B7 (Broken Liquidity S/R Flip 5m — BTCUSDc)"),
        ("J1", "JPY J1 (Strong OB Aligned 30m — USDJPYc)"),
        ("G1", "GBP G1 (Strong OB Retest 15m — GBPUSDc)"),
        ("G2", "GBP G2 (Liquidity Breakout 15m — GBPUSDc)"),
        ("E1", "EUR E1 (Key Liquidity SFP 30m — EURUSDc)"),
        ("E2", "EUR E2 (Liquidity Breakout 15m — EURUSDc)"),
        ("E3", "EUR E3 (Broken Liquidity S/R Flip 15m — EURUSDc)"),
        ("T1", "USTEC T1 (Swing-Sweep RSI Div 06-13 UTC — USTECc)"),
        ("O1", "USOIL O1 (V-Reversal Breakout 13-20 UTC — USOILc)"),
        ("O2", "USOIL O2 (Liquidity Breakout 5m — USOILc)"),
        ("B2_LEGACY", "BTC B2 SFP (Legacy — Đã xóa)"),
        ("L4", "XAU L4 (Legacy — Đã gộp vào X1)"),
        ("L5", "XAU L5 (Legacy — Đã gộp vào X1)"),
        ("L7", "XAU L7 (Legacy — Đã gộp vào X1)"),
        ("UNKNOWN", "Lệnh trước khi gắn nhãn luồng"),
    )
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

    # 2B. Kiểm định Tách Biệt Paper Cô Lập & Cổng Chuyển Đổi Paper <-> Live (25 cá thể luồng ngang hàng)
    peer_flows = discover_peer_flows_readonly(root_dir=root_resolved, live_db_path=db_path)
    all_paper_isolated_trades: list[dict[str, Any]] = []
    scorecard_rows: list[list[Any]] = []
    flow_promotion_scorecard: list[dict[str, Any]] = []
    promotion_candidates: list[dict[str, Any]] = []
    demotion_alerts: list[dict[str, Any]] = []
    creeping_sl_alerts: list[str] = []

    for pf in peer_flows:
        sym = pf["symbol"]
        fid = pf["flow_id"]
        sub_live = [
            t for t in auto_trades
            if t["symbol"].upper() == sym.upper() and t.get("flow") == fid
        ]
        st_live = compute_group_stats(sub_live)
        sub_paper = [
            t for t in load_closed_trades_readonly(pf["paper_db_path"], cutoff_msc)
            if t["origin"] != "manual" and t["symbol"].upper() == sym.upper()
        ]
        all_paper_isolated_trades.extend(sub_paper)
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
            "live_stats": st_live,
            "paper_stats": st_paper,
            "sl_drift": flow_drift,
            "verdict": gate_res["verdict"],
            "badge": gate_res["badge"],
            "note": gate_res["note"],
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

    # 3. Bảng theo Phiên giao dịch VN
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

    # 4. Thống kê Gate vận hành, Bảng Chấm Điểm Khiên Chống Bẫy (Trap Shield Scorecard) & Lịch sử đổi tham số 30 ngày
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

    # Đối chứng kết quả thực tế của các tín hiệu bị Khiên Chống Bẫy (`antitrap_shield`) chặn trong 30 ngày
    antitrap_events = [b for b in blocked_rows if b.get("gate") == "antitrap_shield"]
    shield_by_sym: dict[str, dict[str, Any]] = {
        s: {"blocked": 0, "saved_sl": 0, "missed_win": 0, "net_r": 0.0, "by_trap": {}}
        for s in LIVE_SYMBOLS
    }
    if antitrap_events:
        live_ohlcv = ParquetOHLCVStore(settings.ohlcv_dir)
        tune_ohlcv = ParquetOHLCVStore(str(OHLCV_DIR))
        cached_trig_df: dict[str, tuple[pd.DataFrame, int]] = {}
        for ev in antitrap_events:
            sym = str(ev.get("symbol") or "").strip()
            matched_sym = next((s for s in LIVE_SYMBOLS if s.upper() == sym.upper()), None)
            if not matched_sym:
                continue
            rec = shield_by_sym[matched_sym]
            rec["blocked"] += 1
            tcode = str(ev.get("trap_code") or "unknown")
            rec["by_trap"][tcode] = rec["by_trap"].get(tcode, 0) + 1

            try:
                if matched_sym not in cached_trig_df:
                    lp = load_live_params_readonly(db_path, matched_sym)
                    ttf = lp["trigger_tf"]
                    parts = []
                    for st_o in (tune_ohlcv, live_ohlcv):
                        dfo = st_o.load_frame(ttf, matched_sym.upper())
                        if dfo is not None and not dfo.empty:
                            parts.append(to_utc(dfo))
                    merged_df = to_utc(pd.concat(parts, ignore_index=True)) if parts else pd.DataFrame()
                    cached_trig_df[matched_sym] = (merged_df, timeframe_minutes(ttf))
                df_t, t_min = cached_trig_df[matched_sym]
                bar_iso = ev.get("bar_time")
                entry_v = float(ev.get("entry") or 0.0)
                sl_d = float(ev.get("sl_dist") or 0.0)
                side_v = str(ev.get("side") or "buy")
                if not df_t.empty and bar_iso and entry_v > 0 and sl_d > 0:
                    b_ts = pd.Timestamp(bar_iso)
                    b_utc = b_ts.tz_convert("UTC") if b_ts.tzinfo is not None else b_ts.tz_localize("UTC")
                    idx_b = int(df_t["datetime"].searchsorted(b_utc))
                    if 0 <= idx_b < len(df_t) - 2:
                        hold_h = 16 if t_min <= 5 else (24 if t_min < 15 else 36)
                        max_h = max(24, int(hold_h * 60 / max(t_min, 1)))
                        sim_cf = simulate_trade(
                            df_t["high"].to_numpy(float),
                            df_t["low"].to_numpy(float),
                            df_t["close"].to_numpy(float),
                            idx_b,
                            side_v,
                            entry_v,
                            sl_d,
                            PRIMARY_RR,
                            matched_sym,
                            max_hold=max_h,
                            trig_min=t_min,
                        )
                        r_cf = float(sim_cf["r"])
                        if r_cf < -0.15:
                            rec["saved_sl"] += 1
                        elif r_cf > 0.15:
                            rec["missed_win"] += 1
                        rec["net_r"] = round(rec["net_r"] - r_cf, 2)
            except Exception:
                pass

    shield_table_rows: list[list[Any]] = []
    for sym in LIVE_SYMBOLS:
        rec = shield_by_sym[sym]
        m = read_json(meta_path(sym)) or {}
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
        c for c in read_jsonl(PARAM_CHANGES_PATH)
        if str(c.get("logged_at", "")) >= cutoff_dt.isoformat()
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

    # 5. Tóm tắt Meta cấu trúc từ kho Dataset gần nhất (nếu có)
    ds_rows: list[list[Any]] = []
    for sym in LIVE_SYMBOLS:
        m = read_json(meta_path(sym))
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

    # 6. Kiểm toán Hiệu chuẩn Chế độ Biến động Nhóm 2 (Group-2 Regime Calibration: ATR_15m 30d vs RiskProfile & PlanProfile)
    live_ohlcv_g2 = ParquetOHLCVStore(settings.ohlcv_dir)
    tune_ohlcv_g2 = ParquetOHLCVStore(str(OHLCV_DIR))
    regime_atr_rows: list[list[Any]] = []
    regime_plan_rows: list[list[Any]] = []
    regime_calibration_map: dict[str, dict[str, Any]] = {}
    tag_rr = str(PRIMARY_RR).replace(".", "")

    for sym in LIVE_SYMBOLS:
        nd = 2 if ("BTC" in sym.upper() or "XAU" in sym.upper()) else (3 if "JPY" in sym.upper() else 5)
        rprof = get_risk_profile(sym)
        pprof = get_plan_profile(sym)

        # 6a. Đo Median & P85 ATR_15m thực tế trong cửa sổ `days` ngày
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

        # Tỷ lệ chạm biên SL (floor / structure / cap) từ dataset gần nhất
        ds_p = dataset_path(sym)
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

        # 6b. Đối chiếu bậc `base_min_pool_score` (2.50 / 2.75 / 3.00 / 3.25) & trạng thái PlanProfile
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
                sub_l2 = df_ds[
                    (df_ds["flow"] == "L2")
                    & (df_ds["swing_left"] == int(lp["swing_left"]))
                    & (df_ds["pen_atr"] <= float(lp["max_penetration_atr"]))
                    & ((df_ds["wick_ratio"] >= float(lp["min_wick_body_ratio"])) | (df_ds["wick_range"] >= 0.35))
                    & (df_ds[f"out_{tag_rr}"] != "OPEN")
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
        "overall_auto": overall_auto,
        "overall_paper_isolated": overall_paper_isolated,
        "overall_manual": overall_manual,
        "overall_legacy": overall_legacy,
        "by_symbol": sym_stats_map,
        "flow_promotion_scorecard": flow_promotion_scorecard,
        "promotion_candidates": [c["flow_key"] for c in promotion_candidates],
        "demotion_alerts": [c["flow_key"] for c in demotion_alerts],
        "creeping_sl_alerts": creeping_sl_alerts,
        "journal_signals": len(signal_meta_by_sym),
        "journal_blocked": len(blocked_rows),
        "antitrap_shield_by_symbol": shield_by_sym,
        "regime_calibration_group2": regime_calibration_map,
        "param_changes_count": len(param_changes),
        "flags": flags,
    }
    return "\n".join(md_lines), summary_payload


def main() -> int:
    parser = argparse.ArgumentParser(description="Kiểm toán chiến lược 30 ngày (100% Read-Only).")
    parser.add_argument("--days", type=int, default=30)
    args = parser.parse_args()

    md_text, summary = generate_audit_report(days=args.days)
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    TUNING_DIR.mkdir(parents=True, exist_ok=True)

    month_tag = datetime.now(HCM).strftime("%Y_%m")
    dated_path = REPORTS_DIR / f"monthly_strategy_audit_{month_tag}.md"
    latest_path = REPORTS_DIR / "monthly_strategy_audit_latest.md"
    dated_path.write_text(md_text, encoding="utf-8")
    latest_path.write_text(md_text, encoding="utf-8")
    MONTHLY_SUMMARY_JSON.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    state_res = update_routine_context_state(
        updated_by="monthly_strategy_audit",
        extra_audit={
            "window_days": args.days,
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

    print(f"[✓] Đã xuất báo cáo kiểm toán {args.days} ngày:")
    print(f"  • Markdown : {dated_path}")
    print(f"  • Latest   : {latest_path}")
    print(f"  • JSON     : {MONTHLY_SUMMARY_JSON}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

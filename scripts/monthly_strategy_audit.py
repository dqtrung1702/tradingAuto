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
from decimal import Decimal
import json
import math
from pathlib import Path
import sqlite3
import sys
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from app.config import get_settings  # noqa: E402
from app.configs import (  # noqa: E402
    L1_DISCOUNT_PULLBACK_CAP,
    L1_MAX_CHASE_ATR,
    get_plan_profile,
    get_risk_profile,
)
from app.indicators import atr  # noqa: E402
from app.ohlcv_store import ParquetOHLCVStore  # noqa: E402
from app.smc_risk import classify_close_outcome  # noqa: E402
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
    load_live_params,
    meta_path,
    read_json,
    read_jsonl,
    simulate_trade,
    timeframe_minutes,
    to_utc,
)

HCM = ZoneInfo("Asia/Ho_Chi_Minh")
MONTHLY_SUMMARY_JSON = TUNING_DIR / "monthly_audit_summary.json"


def _session_vn(dt_utc: datetime) -> str:
    vn_hour = dt_utc.astimezone(HCM).hour
    if 7 <= vn_hour < 14:
        return "Phiên Á (07-14h)"
    if 14 <= vn_hour < 19:
        return "Phiên Âu (14-19h)"
    return "Phiên Mỹ (19-07h)"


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


def _role_label(trig_tf: str, setup_tf: str, macro_tf: str) -> str:
    combo = f"{trig_tf}/{setup_tf}/{macro_tf}"
    if trig_tf == "5min":
        return f"Smart Scalp ({combo})"
    if trig_tf == "9min":
        return f"Fast Intraday ({combo})"
    return f"Swing Trend ({combo})"


def load_closed_trades_readonly(db_path: Path, cutoff_msc: int) -> list[dict[str, Any]]:
    if not db_path.exists():
        return []
    uri = f"file:{db_path.as_posix()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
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
            )
            opened_msc = int(r["opened_at_msc"])
            closed_msc = int(r["closed_at_msc"])
            open_dt = datetime.fromtimestamp(opened_msc / 1000.0, tz=timezone.utc)
            close_dt = datetime.fromtimestamp(closed_msc / 1000.0, tz=timezone.utc)
            out.append({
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
                "origin": origins.get(pid, "auto_smc"),
                "pnl_usd": float(pnl_dec),
                "pnl_usc": float(pnl_dec) * 100.0,
                "session": _session_vn(open_dt),
                "weekday": open_dt.astimezone(HCM).strftime("%a"),
            })
        return out
    finally:
        conn.close()


def compute_group_stats(trades: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(trades)
    if n == 0:
        return {
            "n": 0, "wins": 0, "losses": 0, "be": 0, "wr": None, "pf": None,
            "payoff": None, "net_usd": 0.0, "net_usc": 0.0, "max_dd_usd": 0.0,
            "hold_med_min": None, "tp_cnt": 0, "trail_cnt": 0, "be_cnt": 0,
            "sl_cnt": 0, "trail_saved_usd": 0.0,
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


def generate_audit_report(days: int = 30) -> tuple[str, dict[str, Any]]:
    now_utc = datetime.now(timezone.utc)
    now_vn = now_utc.astimezone(HCM)
    cutoff_dt = now_utc - timedelta(days=days)
    cutoff_msc = int(cutoff_dt.timestamp() * 1000)

    settings = get_settings()
    db_path = Path(settings.paper_db_path)
    all_trades = load_closed_trades_readonly(db_path, cutoff_msc)
    auto_trades = [t for t in all_trades if t["origin"] != "manual"]
    manual_trades = [t for t in all_trades if t["origin"] == "manual"]

    # Đọc journal 30 ngày & ghép flow/pattern theo position_id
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

    for t in auto_trades:
        orig_raw = str(t.get("origin") or "").strip().lower()
        sym_up = str(t.get("symbol") or "").strip().upper()
        is_btc_sym = "BTC" in sym_up
        if orig_raw.startswith("auto_b") and orig_raw[6:].isdigit():
            t["flow"] = f"B{orig_raw[6:]}"
        elif orig_raw.startswith("auto_l") and orig_raw[6:].isdigit():
            t["flow"] = "B2" if (is_btc_sym and orig_raw == "auto_l2") else f"L{orig_raw[6:]}"
        else:
            raw_fl = fill_flow_map.get(t["position_id"], "L1" if orig_raw == "auto_smc" else "UNKNOWN")
            if is_btc_sym and raw_fl in ("L1", "L2"):
                t["flow"] = f"B{raw_fl[1]}"
            else:
                t["flow"] = raw_fl

    overall_auto = compute_group_stats(auto_trades)
    overall_manual = compute_group_stats(manual_trades)

    # 1. Bảng theo từng mã Hybrid
    sym_rows: list[list[Any]] = []
    sym_stats_map: dict[str, dict[str, Any]] = {}
    flags: list[str] = []

    for sym in LIVE_SYMBOLS:
        try:
            lp = load_live_params(sym)
            role_txt = _role_label(lp["trigger_tf"], lp["setup_tf"], lp["macro_tf"])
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

    # 2. Bảng theo Luồng (XAU/FX L1, L2, XAU L4..L10 & nhóm BTC B1..B5) từ origin + journal khớp thực tế
    flow_rows: list[list[Any]] = []
    flow_catalog = (
        ("L1", "Luồng L1 (POI Retest — XAU/GBP)"),
        ("L2", "Luồng L2 (SFP Sweep — XAU/FX)"),
        ("L4", "XAU L4 (OB Breaker — XAUUSDc)"),
        ("L5", "XAU L5 (FVG IFVG — XAUUSDc)"),
        ("L7", "XAU L7 (FVG Displacement — XAUUSDc)"),
        ("L8", "XAU L8 (SFP Scalp 3m — XAUUSDc)"),
        ("L9", "XAU L9 (EMA21 Pullback — XAUUSDc)"),
        ("L10", "XAU L10 (Range Breakout-20 — XAUUSDc)"),
        ("B1", "BTC B1 (POI Retest — BTCUSDc)"),
        ("B2", "BTC B2 (SFP Sweep — BTCUSDc)"),
        ("B3", "BTC B3 (EMA21 Pullback — BTCUSDc)"),
        ("B4", "BTC B4 (OB Breaker — BTCUSDc)"),
        ("B5", "BTC B5 (FVG Displacement — BTCUSDc)"),
        ("UNKNOWN", "Lệnh trước khi gắn nhãn luồng"),
    )
    for fl_key, fl_label in flow_catalog:
        sub_f = [t for t in auto_trades if t.get("flow") == fl_key]
        if not sub_f and fl_key not in ("L1", "L2"):
            continue
        st_f = compute_group_stats(sub_f)
        flow_rows.append([
            fl_label, st_f["n"], f"{_fmt(st_f['wr'], 1)}%", _fmt(st_f["pf"]),
            f"{st_f['tp_cnt']}/{st_f['trail_cnt']}/{st_f['be_cnt']}/{st_f['sl_cnt']}",
            f"{st_f['net_usc']:+.0f} USC (${st_f['net_usd']:+.2f})",
        ])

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
    gate_counts: dict[tuple[str, str], int] = {}
    for b in blocked_rows:
        gk = (str(b.get("symbol", "?")), str(b.get("gate", "?")))
        gate_counts[gk] = gate_counts.get(gk, 0) + 1
    gate_table_rows = [[sym, gate, cnt] for (sym, gate), cnt in sorted(gate_counts.items(), key=lambda x: (-x[1], x[0]))]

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
                    lp = load_live_params(matched_sym)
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
        [str(c.get("logged_at", ""))[:16], c.get("symbol"), c.get("param"), f"{c.get('old')} → {c.get('new')}"]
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
        from app.configs import get_symbol_profile as _get_sprof
        sprof = _get_sprof(sym)
        eff_min_d = float(getattr(sprof, "l1_sl_min_dist", None) or rprof.min_dist)
        eff_max_d = float(getattr(sprof, "l1_sl_max_dist", None) or rprof.max_dist)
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
        atr_status = "✅ Khớp chế độ (Wide Anti-Hunt)" if has_tf_override else "✅ Khớp chế độ"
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
        cur_sc = pprof.base_min_pool_score
        tier_summary = "-"
        rec_score: float | None = None
        if not df_ds.empty and "pool_score" in df_ds.columns and f"r_{tag_rr}" in df_ds.columns:
            try:
                lp = load_live_params(sym)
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
        l1_lbl = "Tắt (L2 Sniper)" if is_forex_l2_only_symbol(sym) else f"Chase<={L1_MAX_CHASE_ATR}x / Disc<={int(L1_DISCOUNT_PULLBACK_CAP*100)}%"
        regime_plan_rows.append([
            sym,
            f"{cur_sc:.2f}đ",
            da_lbl,
            l1_lbl,
            tier_summary,
            f"👉 Đổi sang {rec_score:.2f}đ" if rec_score is not None else "✅ Giữ nguyên",
        ])
        regime_calibration_map[sym] = {
            "median_atr_15m": round(med_atr15, nd) if med_atr15 else None,
            "p85_atr_15m": round(p85_atr15, nd) if p85_atr15 else None,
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
        "",
        "## 1. Sức khỏe Thực chiến theo Từng Mã & Phân vai Hybrid",
        _md_table(
            ["Symbol", "Vai trò (TF)", "Số lệnh", "WR%", "PF", "Payoff", "TP/Trail/BE/SL", "Net PnL", "Giữ lệnh TV"],
            sym_rows,
        ),
        "",
        "## 2. Hiệu suất Thực chiến theo Luồng (Luồng 1 vs Luồng 2)",
        _md_table(["Luồng chiến lược", "Số lệnh", "WR%", "PF", "TP/Trail/BE/SL", "Net PnL"], flow_rows),
        "",
        "## 3. Phân bổ Hiệu suất theo Phiên Giao dịch (GMT+7)",
        _md_table(["Phiên", "Số lệnh", "WR%", "PF", "Net PnL"], ses_rows),
        "",
        "## 4. Hoạt động của Cổng Rủi ro / Khiên Bảo vệ & Tinh chỉnh Tham số",
        f"- Tổng tín hiệu ghi nhận trong `live_journal.jsonl`: `{len(signal_meta_by_sym)}` | Bị cổng chặn: `{len(blocked_rows)}`.",
        _md_table(["Symbol", "Gate chặn", "Số lần"], gate_table_rows),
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
        "overall_manual": overall_manual,
        "by_symbol": sym_stats_map,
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

    print(f"[✓] Đã xuất báo cáo kiểm toán {args.days} ngày:")
    print(f"  • Markdown : {dated_path}")
    print(f"  • Latest   : {latest_path}")
    print(f"  • JSON     : {MONTHLY_SUMMARY_JSON}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

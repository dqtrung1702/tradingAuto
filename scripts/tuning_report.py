"""Bước 3: báo cáo dữ liệu 1 tuần + KHUYẾN NGHỊ tinh chỉnh tham số bằng quy tắc cứng (Luồng 1 + Luồng 2).

Đầu vào : data/tuning/datasets/*_signals.parquet, *_meta.json, live_journal.jsonl, param_changes.jsonl, SQLite.
Đầu ra  : reports/tuning_report_<ngày>.md (+ _latest.md)  và  data/tuning/recommendations.json.

Đặc điểm cốt lõi:
  - Phục vụ đầy đủ CẢ Luồng 1 (displacement_mult, OB vs FVG, phễu zone->retest->trigger, latency)
    LẪN Luồng 2 (max_penetration_atr, min_wick_body_ratio, eqh_tolerance_atr, Liquidity Run vs True Sweep, tier/pool)
    và tham số chung (swing_left), đồng thời đo tác động ghép chuỗi 1 lệnh/symbol.
  - Cổng quyết định ghép cặp trên cùng chuỗi thời gian 7 ngày + kiểm tra cooldown 3 ngày tự động từ `param_changes.jsonl`.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from tuning_common import (  # noqa: E402
    BE_TRIGGER_RR, DEFAULT_MIN_POOL_SCORE, DEFAULT_WINDOW_DAYS, EFFECTIVE_BUFFER_CAP_ATR,
    HIGH_CONVICTION_L2_SCORE, JOURNAL_PATH, L1_ALLOW_SFP_WITHOUT_MSS, L1_MAX_MSS_BODY_ATR,
    LIVE_SYMBOLS, MIN_OPPOSING_RR, MIN_SWEEP_PENETRATION_ATR, PARAM_CHANGES_PATH,
    PRIMARY_RR, RECOMMENDATIONS_PATH, REPORTS_DIR, RR_LEVELS, RULES, dataset_path,
    get_symbol_profile, is_forex_l2_only_symbol, load_live_params, meta_path, read_json, read_jsonl,
)
from app.configs import get_plan_profile  # noqa: E402

FAR_FUTURE = pd.Timestamp("2200-01-01", tz="UTC")
CLI_FLAG = {
    "displacement_mult": "--displacement",
    "max_penetration_atr": "--max-penetration",
    "min_wick_body_ratio": "--min-wick-ratio",
    "eqh_tolerance_atr": "--eqh-tolerance",
    "swing_left": "--swing-left",
}
# Lưu ý: `l2_swing_left` / `l2_buffer_atr_mult` KHÔNG nằm trong danh mục 5 tham số được phép tự động tinh chỉnh
# (xem prompts/smc_param_tuning_prompt.md; `--sl-buffer` bị cấm). `update_smc_params.py` vẫn hỗ trợ để chỉnh tay.
PARAM_FLOW = {
    "displacement_mult": "L1",
    "max_penetration_atr": "L2",
    "min_wick_body_ratio": "L2",
    "eqh_tolerance_atr": "L2",
    "swing_left": "L1",
}
TAG = str(PRIMARY_RR).replace(".", "")


def _filter_l2_by_plan_score(s: pd.DataFrame, symbol: str = "", min_score: float | None = None) -> pd.DataFrame:
    if s.empty or "pool_score" not in s.columns:
        return s
    prof = get_plan_profile(symbol) if symbol else None
    base_req = float(min_score) if min_score is not None else (float(prof.base_min_pool_score) if prof else DEFAULT_MIN_POOL_SCORE)
    if prof is not None and min_score is None and prof.weekend_min_pool_score > base_req and "entry_time" in s.columns:
        req_arr = np.where(pd.to_datetime(s["entry_time"], utc=True).dt.weekday >= 5, float(prof.weekend_min_pool_score), base_req)
        return s[s["pool_score"] >= req_arr]
    return s[s["pool_score"] >= base_req]


# ----------------------------------------------------------------------------- chuỗi lệnh & chỉ số
def l1_events(df: pd.DataFrame, swing_left: int, disp: float, symbol: str = "") -> pd.DataFrame:
    s = df[(df["flow"] == "L1") & (df["swing_left"] == swing_left)]
    if s.empty or "mss_ratio" not in s.columns:
        return s
    sym_prof = get_symbol_profile(symbol) if symbol else None
    if sym_prof is not None and sym_prof.l1_ob_only and "zone_kind" in s.columns:
        s = s[s["zone_kind"] == "order_block"]
        if s.empty:
            return s
    sfp_ok = (s["sfp_flag"].eq(True) if "sfp_flag" in s.columns else False) if L1_ALLOW_SFP_WITHOUT_MSS else False
    mss_ok = s["mss_ratio"].notna() & (s["mss_ratio"] >= disp) & (s["mss_ratio"] <= L1_MAX_MSS_BODY_ATR)
    s = s[sfp_ok | mss_ok].sort_values("entry_time")
    return s.drop_duplicates("zone_id", keep="first")


def l2_events(
    df: pd.DataFrame,
    swing_left: int,
    tol: float,
    pen: float,
    wick: float,
    min_score: float | None = None,
    symbol: str = "",
) -> pd.DataFrame:
    tol_col = df["tol"].astype(float)
    s = df[(df["flow"] == "L2") & (df["swing_left"] == swing_left) & ((tol_col < 0) | np.isclose(tol_col, tol))]
    if s.empty:
        return s
    s = _filter_l2_by_plan_score(s, symbol=symbol, min_score=min_score)
    if s.empty:
        return s
    s = s[
        (s["pen_atr"] >= MIN_SWEEP_PENETRATION_ATR)
        & (s["pen_atr"] <= pen)
        & ((s["wick_ratio"] >= wick) | (s["wick_range"] >= 0.35))
    ]
    if s.empty:
        return s
    sort_cols = ["entry_time"] + (["pool_score"] if "pool_score" in s.columns else []) + ["priority", "wick_abs"]
    asc_flags = [True] + ([False] if "pool_score" in s.columns else []) + [True, False]
    return s.sort_values(sort_cols, ascending=asc_flags).drop_duplicates("entry_time")


def greedy(events: pd.DataFrame) -> pd.DataFrame:
    """1 lệnh/symbol: bỏ qua ứng viên nằm trong thời gian đang giữ lệnh trước (L2 >= 3.4đ ưu tiên trước L1 cùng nến)."""
    if events.empty:
        return events
    if "pool_score" in events.columns:
        high_l2 = (events["flow"] == "L2") & (events["pool_score"].fillna(0.0) >= HIGH_CONVICTION_L2_SCORE)
        prio = np.where(high_l2, 0, np.where(events["flow"] == "L1", 1, 2))
    else:
        prio = (events["flow"] == "L2").astype(int)
    ev = events.assign(_prio=prio).sort_values(["entry_time", "_prio"])
    busy = None
    keep = []
    for idx, entry_time, exit_time in zip(ev.index, ev["entry_time"], ev[f"exit_{TAG}"]):
        if busy is not None and entry_time < busy:
            continue
        keep.append(idx)
        busy = exit_time if pd.notna(exit_time) else FAR_FUTURE
    return ev.loc[keep]


def _sub_wr_exp(sub: pd.DataFrame) -> tuple[int, float, float]:
    if sub.empty:
        return 0, math.nan, math.nan
    out = sub[f"out_{TAG}"]
    w, l = int((out == "WIN").sum()), int((out == "LOSS").sum())
    wr = (w / (w + l) * 100.0) if (w + l) > 0 else math.nan
    return int(len(sub)), wr, float(sub[f"r_{TAG}"].mean())


def metrics(chosen: pd.DataFrame, mid: pd.Timestamp | None) -> dict:
    closed = chosen[chosen[f"out_{TAG}"] != "OPEN"] if not chosen.empty else chosen
    n = len(closed)
    if n == 0:
        return {
            "n": 0, "exp": 0.0, "se": math.inf, "pf": 0.0, "wr": 0.0, "sum_r": 0.0, "max_dd": 0.0,
            "h1": math.nan, "h2": math.nan, "n_l1": 0, "wr_l1": math.nan, "exp_l1": math.nan,
            "n_l2": 0, "wr_l2": math.nan, "exp_l2": math.nan, "wins": 0, "losses": 0, "be": 0,
            "trade_keys": set(), "daily_r": {},
        }
    r = closed[f"r_{TAG}"].to_numpy(float)
    out = closed[f"out_{TAG}"]
    gain, loss = float(r[r > 0].sum()), float(-r[r < 0].sum())
    cum = np.cumsum(r)
    wins, losses = int((out == "WIN").sum()), int((out == "LOSS").sum())

    def half(mask: np.ndarray) -> float:
        return float(r[mask].mean()) if mask.sum() >= 3 else math.nan

    if mid is not None:
        early = (closed["entry_time"] < mid).to_numpy()
        h1, h2 = half(early), half(~early)
    else:
        h1 = h2 = math.nan

    n_l1, wr_l1, exp_l1 = _sub_wr_exp(closed[closed["flow"] == "L1"])
    n_l2, wr_l2, exp_l2 = _sub_wr_exp(closed[closed["flow"] == "L2"])
    keys = set(zip(closed["entry_time"].astype(str), closed["flow"], closed["side"]))
    daily_r = closed.groupby(closed["entry_time"].dt.strftime("%Y-%m-%d"))[f"r_{TAG}"].sum().to_dict()

    return {
        "n": n,
        "exp": float(r.mean()),
        "se": float(r.std(ddof=1) / math.sqrt(n)) if n > 1 else math.inf,
        "pf": float(gain / loss) if loss > 0 else (99.0 if gain > 0 else 0.0),
        "wr": wins / (wins + losses) * 100 if wins + losses else 0.0,
        "sum_r": float(r.sum()),
        "max_dd": float((np.maximum.accumulate(cum) - cum).max()),
        "h1": h1,
        "h2": h2,
        "n_l1": n_l1, "wr_l1": wr_l1, "exp_l1": exp_l1,
        "n_l2": n_l2, "wr_l2": wr_l2, "exp_l2": exp_l2,
        "wins": wins, "losses": losses, "be": int((out == "BE").sum()),
        "trade_keys": keys,
        "daily_r": {k: float(v) for k, v in daily_r.items()},
    }


def evaluate(df: pd.DataFrame, p: dict, mid: pd.Timestamp | None, symbol: str = "") -> tuple[dict, pd.DataFrame]:
    l2_ev = l2_events(
        df,
        p["swing_left"],
        p["eqh_tolerance_atr"],
        p["max_penetration_atr"],
        p["min_wick_body_ratio"],
        symbol=symbol,
    )
    if is_forex_l2_only_symbol(symbol):
        ev = l2_ev
    else:
        ev = pd.concat([l1_events(df, p["swing_left"], p["displacement_mult"], symbol=symbol), l2_ev])
    chosen = greedy(ev)
    return metrics(chosen, mid), chosen


# ----------------------------------------------------------------------------- cooldown & quyết định
def active_cooldowns(now: datetime) -> dict[tuple[str, str], str]:
    """Trả về {(SYMBOL_UPPER, param): iso_timestamp} của các thay đổi còn trong thời gian cooldown."""
    cutoff = now - timedelta(days=RULES["cooldown_days"])
    out: dict[tuple[str, str], str] = {}
    for row in read_jsonl(PARAM_CHANGES_PATH):
        ts_str = str(row.get("logged_at", ""))
        sym = str(row.get("symbol", "")).upper()
        param = str(row.get("param", ""))
        if not ts_str or not sym or not param:
            continue
        try:
            ts = datetime.fromisoformat(ts_str)
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            if ts >= cutoff:
                out[(sym, param)] = ts.strftime("%Y-%m-%d %H:%M UTC")
        except ValueError:
            continue
    return out


def grid_for(name: str, live_val: float, meta: dict) -> list[float]:
    if name == "displacement_mult":
        vals = {round(float(x), 2) for x in np.arange(0.4, 2.01, 0.1)}
    elif name == "max_penetration_atr":
        vals = {round(float(x), 2) for x in np.arange(0.4, 1.31, 0.1)}
    elif name == "min_wick_body_ratio":
        vals = {0.8, 0.95, 1.1, 1.25, 1.4, 1.55, 1.7, 1.85, 2.0}
    elif name == "eqh_tolerance_atr":
        vals = {round(float(t), 3) for t in meta.get("tols_evaluated", [0.06, 0.08, 0.10, 0.12, 0.14, 0.16])}
    else:
        vals = {float(s) for s in meta.get("signature", {}).get("swing_lefts", [2, 3])}
    vals.add(round(float(live_val), 3))
    return sorted(vals)


def nearest(values: list[float], target: float) -> float:
    return min(values, key=lambda v: abs(v - target))


def _paired_stats(cur: dict, cand: dict) -> tuple[int, int, int]:
    """Trả (affected_trades, better_days, worse_days) giữa cand và cur trên cùng tuần."""
    affected = len(cur["trade_keys"] ^ cand["trade_keys"])
    all_days = set(cur["daily_r"]) | set(cand["daily_r"])
    better = worse = 0
    for d in all_days:
        diff = cand["daily_r"].get(d, 0.0) - cur["daily_r"].get(d, 0.0)
        if diff > 1e-6:
            better += 1
        elif diff < -1e-6:
            worse += 1
    return affected, better, worse


def decide(
    symbol: str,
    name: str,
    live_val: float,
    table: dict[float, dict],
    coverage_ok: bool,
    cooldown_since: str | None,
) -> dict:
    vals = sorted(table)
    live_key = nearest(vals, live_val)
    cur = table[live_key]
    limit = RULES["step_limit"][name]
    flow_focus = PARAM_FLOW.get(name, "ALL")
    min_flow_n = int(RULES.get("min_flow_trades", 8))
    min_flow_dexp = float(RULES.get("min_delta_flow_exp_r", 0.15))

    result = {
        "param": name, "flow": flow_focus, "live": live_val, "decision": "keep", "to": None,
        "delta_exp_r": 0.0, "delta_flow_exp_r": None, "delta_sum_r": 0.0, "affected_trades": 0,
        "reason": "", "failed": [], "cli": None,
    }
    if flow_focus == "L1" and is_forex_l2_only_symbol(symbol):
        result["reason"] = "Mã Forex chuyên biệt Luồng 2 (L1 đã tắt để chống nhiễu bẫy cấu trúc liên ngân hàng)."
        return result
    if not coverage_ok:
        result["reason"] = f"Độ phủ tuần < {RULES['min_trading_days']} ngày giao dịch."
        return result
    if cooldown_since is not None:
        result["decision"] = "cooldown"
        result["reason"] = f"Cooldown {RULES['cooldown_days']} ngày (đã đổi lúc {cooldown_since})."
        return result

    best, best_score, best_delta, best_fdelta, best_dsum, best_aff = None, -math.inf, -math.inf, None, 0.0, 0
    near, near_failed, near_score, near_delta = None, [], -math.inf, -math.inf
    tol_h = RULES["half_tolerance_r"]
    fk_n = "n_l1" if flow_focus == "L1" else ("n_l2" if flow_focus == "L2" else None)
    fk_exp = "exp_l1" if flow_focus == "L1" else ("exp_l2" if flow_focus == "L2" else None)

    for i, v in enumerate(vals):
        if v == live_key or abs(v - live_key) > limit + 1e-9:
            continue
        m = table[v]
        delta = m["exp"] - cur["exp"]
        dsum = m["sum_r"] - cur["sum_r"]
        affected, better_days, worse_days = _paired_stats(cur, m)
        neighbors = [table[vals[j]]["exp"] for j in (i - 1, i + 1) if 0 <= j < len(vals) and table[vals[j]]["n"] > 0]

        flow_delta: float | None = None
        m_fn = int(m.get(fk_n, 0)) if fk_n else 0
        cur_fn = int(cur.get(fk_n, 0)) if fk_n else 0
        flow_neighbors: list[float] = []
        if fk_n and fk_exp:
            m_fexp = float(m.get(fk_exp, math.nan))
            cur_fexp = float(cur.get(fk_exp, math.nan))
            if not math.isnan(m_fexp) and not math.isnan(cur_fexp):
                flow_delta = m_fexp - cur_fexp
            flow_neighbors = [
                float(table[vals[j]].get(fk_exp, math.nan))
                for j in (i - 1, i + 1)
                if 0 <= j < len(vals)
                and int(table[vals[j]].get(fk_n, 0)) > 0
                and not math.isnan(float(table[vals[j]].get(fk_exp, math.nan)))
            ]
        else:
            cur_fexp = math.nan

        sample_ok = (m["n"] >= RULES["min_trades"]) or (fk_n is not None and m_fn >= min_flow_n)
        exp_ok = (delta >= RULES["min_delta_exp_r"]) or (
            fk_n is not None
            and m_fn >= min_flow_n
            and cur_fn >= 4
            and flow_delta is not None
            and flow_delta >= min_flow_dexp
            and delta >= 0.0
        )
        neighbor_ok = (bool(neighbors) and float(np.mean(neighbors)) >= cur["exp"]) or (
            fk_exp is not None
            and not math.isnan(cur_fexp)
            and bool(flow_neighbors)
            and float(np.mean(flow_neighbors)) >= cur_fexp
            and delta >= 0.0
        )
        score = max(delta, flow_delta) if flow_delta is not None else delta

        sample_lbl = (
            f"n>={RULES['min_trades']} hoặc n_{flow_focus.lower()}>={min_flow_n} (={m['n']}/{m_fn})"
            if fk_n else f"n>={RULES['min_trades']} (={m['n']})"
        )
        exp_lbl = (
            f"Δexp>={RULES['min_delta_exp_r']}R hoặc Δexp_{flow_focus.lower()}>={min_flow_dexp}R "
            f"(={delta:+.2f}R / {flow_delta:+.2f}R)"
            if flow_delta is not None
            else f"Δexp>={RULES['min_delta_exp_r']}R (={delta:+.2f})"
        )

        checks = {
            sample_lbl: sample_ok,
            f"lệnh đổi>={RULES['min_affected_trades']} (={affected})": affected >= RULES["min_affected_trades"],
            exp_lbl: exp_ok,
            f"ΔΣR>={RULES['min_delta_sum_r']}R (={dsum:+.2f})": dsum >= RULES["min_delta_sum_r"],
            "ổn định 2 nửa tuần": (
                not math.isnan(m["h1"]) and not math.isnan(m["h2"])
                and not math.isnan(cur["h1"]) and not math.isnan(cur["h2"])
                and m["h1"] >= cur["h1"] - tol_h and m["h2"] >= cur["h2"] - tol_h
            ),
            f"ngày cải thiện>={RULES['min_better_days']} & >xấu ({better_days}+/{worse_days}-)": (
                better_days >= RULES["min_better_days"] and better_days > worse_days
            ),
            "không đỉnh nhọn (lân cận >= live)": neighbor_ok,
        }
        failed = [k for k, ok in checks.items() if not ok]
        if not failed:
            if score > best_score:
                best, best_score, best_delta, best_fdelta, best_dsum, best_aff = v, score, delta, flow_delta, dsum, affected
        elif score > near_score:
            near, near_failed, near_score, near_delta = v, failed, score, delta

    if best is not None:
        m_best = table[best]
        val_fmt = int(best) if name == "swing_left" else best
        flow_note = (
            f", Δexp_{flow_focus}={best_fdelta:+.2f}R"
            if best_fdelta is not None
            else ""
        )
        result.update(
            decision="change",
            to=val_fmt,
            delta_exp_r=round(best_delta, 3),
            delta_flow_exp_r=(round(best_fdelta, 3) if best_fdelta is not None else None),
            delta_sum_r=round(best_dsum, 2),
            affected_trades=best_aff,
            reason=(
                f"vượt mọi cổng (n={m_best['n']}, đổi {best_aff} lệnh, "
                f"exp {cur['exp']:+.2f}R → {m_best['exp']:+.2f}R{flow_note}, ΣR {cur['sum_r']:+.2f} → {m_best['sum_r']:+.2f})"
            ),
            cli=f"{CLI_FLAG[name]} {val_fmt}",
        )
    else:
        result["failed"] = near_failed
        result["reason"] = (
            f"giữ nguyên; ứng viên gần nhất {near} (Δexp {near_delta:+.2f}R) trượt: {near_failed}"
            if near is not None
            else "giữ nguyên; không có giá trị lân cận nào trong biên bước cho phép"
        )
    return result


def select_non_conflicting_changes(decisions: dict[str, dict]) -> None:
    """Cho phép tối đa 1 tham số Luồng 1 + 1 tham số Luồng 2 đổi song hành trên cùng 1 mã.

    - Luồng 1 (`displacement_mult`) không còn chặn các đề xuất hợp lệ của Luồng 2 (`max_penetration_atr`,
      `min_wick_body_ratio`, `eqh_tolerance_atr`) và ngược lại.
    - Trong nội bộ Luồng 2 (có 3 tham số), chỉ chọn tối đa 1 tham số mạnh nhất/lần chạy để tránh nhiễu chéo.
    - Tham số dùng chung `swing_left` (`ALL`) tác động cả 2 luồng nên không đi kèm tham số khác trong cùng phiên.
    """
    def _rank_key(d: dict) -> float:
        f_del = d.get("delta_flow_exp_r")
        return float(max(d.get("delta_exp_r", 0.0), f_del if f_del is not None else -math.inf))

    eligible = sorted([d for d in decisions.values() if d.get("decision") == "change"], key=lambda d: -_rank_key(d))
    used_flows: set[str] = set()
    kept = 0
    max_total = int(RULES.get("max_changes_per_run", 2))
    for d in eligible:
        fl = PARAM_FLOW.get(d["param"], "ALL")
        conflict = (
            kept >= max_total
            or "ALL" in used_flows
            or (fl == "ALL" and bool(used_flows))
            or (fl in used_flows)
        )
        if conflict:
            d["decision"] = "deferred"
            scope = f"Luồng {fl[1]}" if fl in ("L1", "L2") else "cả 2 luồng (swing_left)"
            d["reason"] += f" — HOÃN: tối đa 1 tham số/{scope} mỗi lần chạy."
            d["cli"] = None
        else:
            used_flows.add(fl)
            kept += 1


# ----------------------------------------------------------------------------- markdown helpers
def fmt(x: float, nd: int = 2) -> str:
    if x is None or (isinstance(x, float) and math.isnan(x)):
        return "-"
    if isinstance(x, float) and math.isinf(x):
        return "inf"
    return f"{x:.{nd}f}"


def md_table(headers: list[str], rows: list[list]) -> str:
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join([":---:"] * len(headers)) + "|"]
    out += ["| " + " | ".join(str(c) for c in row) + " |" for row in rows]
    return "\n".join(out)


def param_table_md(name: str, live_val: float, table: dict[float, dict]) -> str:
    vals = sorted(table)
    live_key = nearest(vals, live_val)
    cur = table[live_key]
    flow_focus = PARAM_FLOW[name]
    rows = []
    for v in vals:
        m = table[v]
        tag = "👉 live" if v == live_key else ""
        aff, b_days, w_days = _paired_stats(cur, m)
        v_disp = int(v) if name == "swing_left" else v
        if flow_focus == "L1":
            flow_col = f"{m['n_l1']} ({fmt(m['wr_l1'],0)}% / {fmt(m['exp_l1'])}R)"
        elif flow_focus == "L2":
            flow_col = f"{m['n_l2']} ({fmt(m['wr_l2'],0)}% / {fmt(m['exp_l2'])}R)"
        else:
            flow_col = f"L1:{fmt(m['exp_l1'])}R / L2:{fmt(m['exp_l2'])}R"
        rows.append([
            v_disp, tag, flow_col, m["n"], f"{m['n_l1']}/{m['n_l2']}",
            f"{aff} ({b_days}+/{w_days}-)", fmt(m["wr"], 1), fmt(m["pf"]),
            fmt(m["exp"]), fmt(m["h1"]), fmt(m["h2"]), fmt(m["sum_r"]), fmt(m["max_dd"]),
        ])
    focus_hdr = "L1 riêng (n/WR/exp)" if flow_focus == "L1" else (
        "L2 riêng (n/WR/exp)" if flow_focus == "L2" else "exp L1 / L2"
    )
    return md_table(
        [name, "", focus_hdr, "n tổng", "L1/L2", "đổi (ngày +/-)", "WR%", "PF", "exp R", "1/2 đầu", "1/2 sau", "ΣR", "maxDD R"],
        rows,
    )


# ----------------------------------------------------------------------------- chẩn đoán sâu L1 + L2
def diagnostics_md(df: pd.DataFrame, meta: dict, live: dict, chosen: pd.DataFrame, symbol: str = "") -> str:
    sl, tol = live["_sl"], live["_tol"]
    eff_min_l2 = get_plan_profile(symbol).base_min_pool_score if symbol else DEFAULT_MIN_POOL_SCORE
    parts: list[str] = []

    # 1. Phễu Luồng 1 & OB vs FVG + Phân phối xung lực thị trường
    funnel = meta.get("l1_funnel", {}).get(str(sl), {})
    imp = meta.get("market_impulse", {})
    l1 = df[(df["flow"] == "L1") & (df["swing_left"] == sl)]
    l1_lines = []
    if funnel:
        zt, zr, ztr = funnel.get("zones_total", 0), funnel.get("zones_retested", 0), funnel.get("zones_triggered", 0)
        zfvg = funnel.get("zones_fvg", 0)
        zob = funnel.get("zones_ob", 0) or max(0, zt - zfvg)
        l1_lines.append(
            f"**Phễu Luồng 1 (swing_left={sl}):** {zt} Zone hợp lệ (OB={zob}, FVG={zfvg}) "
            f"→ {zr} được Retest ({(zr/zt*100 if zt else 0):.0f}%) → {ztr} có Trigger xác nhận ({(ztr/zr*100 if zr else 0):.0f}%)."
        )
    if imp.get("dist"):
        dist_txt = ", ".join(f"{k}: {v}%" for k, v in imp["dist"].items())
        l1_lines.append(f"**Phân phối nến xung lực thị trường (body/ATR, {imp.get('bars',0)} nến):** {dist_txt}.")
    if not l1.empty and "mss_ratio" in l1.columns:
        first = l1.sort_values("entry_time").drop_duplicates("zone_id")
        q = first["mss_ratio"].dropna()
        sfp_cnt = int(first["sfp_flag"].eq(True).sum()) if "sfp_flag" in first.columns else 0
        lat_med = float(first["latency_bars"].median()) if "latency_bars" in first else math.nan
        q_str = f"{q.quantile(.25):.2f}/{q.quantile(.5):.2f}/{q.quantile(.75):.2f}/{q.quantile(.9):.2f}" if len(q) else "-"
        l1_lines.append(
            f"**Đặc trưng Trigger L1:** mss_ratio p25/p50/p75/p90 = {q_str}; "
            f"{sfp_cnt}/{len(first)} zone kích hoạt bằng SFP-trigger nội bộ; "
            f"trần nến dãn biên `<= {L1_MAX_MSS_BODY_ATR:.2f}×ATR`; "
            f"độ trễ retest→trigger trung vị = {fmt(lat_med, 0)} nến."
        )
        # Bảng OB vs FVG trên tập lệnh L1 đã qua ngưỡng disp live
        l1_live = l1_events(df, sl, live["displacement_mult"], symbol=symbol)
        l1_live = l1_live[l1_live[f"out_{TAG}"] != "OPEN"]
        if not l1_live.empty and "zone_kind" in l1_live:
            zk_rows = []
            for zk, g in l1_live.groupby("zone_kind"):
                cnt, wr, ex = _sub_wr_exp(g)
                zk_rows.append([zk.upper(), cnt, fmt(wr, 1), fmt(ex), fmt(float(g[f"r_{TAG}"].sum()))])
            l1_lines.append("**Luồng 1 theo loại vùng (OB vs FVG ở disp live):**\n" + md_table(
                ["loại vùng", "n", "WR%", "exp R", "ΣR"], zk_rows
            ))
    if l1_lines:
        parts.append("\n".join(l1_lines))

    # 2. Chẩn đoán chuyên sâu Luồng 2 (Liquidity Run vs True Sweep, pen_atr, wick_ratio, tier/pool)
    tol_col = df["tol"].astype(float)
    l2_raw = df[(df["flow"] == "L2") & (df["swing_left"] == sl) & ((tol_col < 0) | np.isclose(tol_col, tol))]
    l2_raw = l2_raw[l2_raw[f"out_{TAG}"] != "OPEN"]
    if not l2_raw.empty:
        sort_cols = ["entry_time"] + (["pool_score"] if "pool_score" in l2_raw.columns else []) + ["priority", "wick_abs"]
        asc_flags = [True] + ([False] if "pool_score" in l2_raw.columns else []) + [True, False]
        eq_count = int(l2_raw["pool_kind"].astype(str).str.startswith(("eqh", "eql")).sum())
        l2_scored = _filter_l2_by_plan_score(l2_raw, symbol=symbol)
        l2_bar = l2_scored.sort_values(sort_cols, ascending=asc_flags).drop_duplicates("entry_time") if not l2_scored.empty else l2_scored
        wf = l2_bar[(l2_bar["wick_ratio"] >= live["min_wick_body_ratio"]) | (l2_bar["wick_range"] >= 0.35)] if not l2_bar.empty else l2_bar
        ratio_only = wf[wf["wick_range"] < 0.35] if not wf.empty else wf
        parts.append(
            f"**Hiệu lực tham số L2 (ngưỡng Key Liquidity >= {eff_min_l2}đ):** "
            f"`min_wick_body_ratio` quyết định riêng {len(ratio_only)}/{len(wf)} nến quét "
            f"(còn lại đã qua nhờ `wick/range>=0.35`); tổng số ứng viên quét đúng cụm `EQH/EQL` (15m/1h/4h) = {eq_count}."
        )

        # Bảng độ xuyên pen_atr + tỉ lệ Liquidity Run (LOSS & MFE < 0.2R)
        pen_bins = pd.cut(wf["pen_atr"], [0, 0.2, 0.4, 0.6, 0.8, 1.0, 1.5])
        pen_rows = []
        for b, g in wf.groupby(pen_bins, observed=True):
            if len(g) == 0:
                continue
            liq_run_pct = float(((g[f"out_{TAG}"] == "LOSS") & (g["mfe_r"] < 0.2)).mean() * 100)
            pen_rows.append([str(b), int(len(g)), fmt(float(g[f"r_{TAG}"].mean())), f"{liq_run_pct:.0f}%"])
        if pen_rows:
            parts.append(
                "**Luồng 2 theo độ xuyên `pen_atr` (kèm % Liquidity Run = LOSS có MFE < 0.2R):**\n"
                + md_table(["dải pen/ATR", "n", "exp R", "Liquidity Run %"], pen_rows)
            )

        # Bảng tỷ lệ râu/thân wick_ratio trên tập đã lọc pen live
        pf_pen = l2_bar[l2_bar["pen_atr"] <= live["max_penetration_atr"]]
        w_bins = pd.cut(pf_pen["wick_ratio"], [0, 1.0, 1.2, 1.5, 2.0, 100.0])
        w_rows = []
        for b, g in pf_pen.groupby(w_bins, observed=True):
            if len(g) == 0:
                continue
            w_rows.append([str(b), int(len(g)), fmt(float(g[f"r_{TAG}"].mean()))])
        if w_rows:
            parts.append("**Luồng 2 theo tỷ lệ râu/thân `wick_ratio` (ở max_pen live):**\n" + md_table(
                ["dải wick/body", "n", "exp R"], w_rows
            ))

        # Bảng tầng / loại mỏ thanh khoản ở cấu hình live L2
        l2_live = wf[wf["pen_atr"] <= live["max_penetration_atr"]]
        if not l2_live.empty:
            tp_rows = []
            for (tr, pk), g in l2_live.groupby(["tier", "pool_kind"]):
                liq_run_pct = float(((g[f"out_{TAG}"] == "LOSS") & (g["mfe_r"] < 0.2)).mean() * 100)
                tp_rows.append([tr, pk, int(len(g)), fmt(float(g[f"r_{TAG}"].mean())), f"{liq_run_pct:.0f}%"])
            parts.append(
                "**Luồng 2 theo tầng/loại mỏ thanh khoản (chỉ chẩn đoán cấu trúc):**\n"
                + md_table(["tier", "pool_kind", "n", "exp R", "Liquidity Run %"], tp_rows)
            )

    # 3. Chất lượng lệnh Baseline (MFE/MAE, Đa mức R:R Swing Intraday, Phiên, SL Bound)
    closed = chosen[chosen[f"out_{TAG}"] != "OPEN"] if not chosen.empty else chosen
    if not closed.empty:
        q_rows = []
        for fl in ("L1", "L2"):
            sub = closed[closed["flow"] == fl]
            if sub.empty:
                continue
            losses = sub[sub[f"out_{TAG}"] == "LOSS"]
            inst_stop = float((losses["mfe_r"] < 0.2).mean() * 100) if not losses.empty else 0.0
            near_be = float(((losses["mfe_r"] >= 0.5) & (losses["mfe_r"] < BE_TRIGGER_RR)).mean() * 100) if not losses.empty else 0.0
            rr_exps = [fmt(float(sub[f"r_{str(rr).replace('.','')}"].mean())) for rr in RR_LEVELS]
            q_rows.append([fl, int(len(sub)), f"{inst_stop:.0f}%", f"{near_be:.0f}%", *rr_exps])
        if q_rows:
            rr_hdrs = [f"exp@{rr}R" for rr in RR_LEVELS]
            parts.append(
                "**Chất lượng MFE/MAE & Đối chiếu mục tiêu R:R (lệnh baseline):**\n"
                + md_table(
                    ["luồng", "n", "% LOSS chết ngay (<0.2R)", f"% LOSS hụt BE (0.5-{BE_TRIGGER_RR}R)", *rr_hdrs],
                    q_rows,
                )
            )

        ses = closed.groupby("session")[f"r_{TAG}"].agg(["count", "mean", "sum"]).reset_index()
        parts.append("**Theo phiên (lệnh baseline):**\n" + md_table(
            ["phiên", "n", "exp R", "ΣR"],
            [[r.session, int(r["count"]), fmt(r["mean"]), fmt(r["sum"])] for _, r in ses.iterrows()],
        ))

    bound = df.loc[df["swing_left"] == sl, "sl_bound"].value_counts(normalize=True) * 100
    eff = min(live["buffer_atr_mult"], EFFECTIVE_BUFFER_CAP_ATR)
    parts.append(
        "**Cấu trúc SL:** " + ", ".join(f"{k}={v:.0f}%" for k, v in bound.items())
        + f" | `buffer_atr_mult` live = {live['buffer_atr_mult']}×ATR (code kẹp `min(buffer, {EFFECTIVE_BUFFER_CAP_ATR}×ATR)` "
        f"⇒ hiệu lực = {eff}×ATR)."
    )
    return "\n\n".join(parts)


def live_sections_md(days: int) -> str:
    parts: list[str] = []
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    try:
        from app.tuning_journal import read_events
        ev = [e for e in read_events(JOURNAL_PATH) if e.get("logged_at", "") >= cutoff.isoformat()]
    except Exception:  # noqa: BLE001
        ev = []
    if ev:
        d = pd.DataFrame(ev)
        sig = d[d["event"] == "signal"].groupby(["symbol", "flow"]).size().reset_index(name="n") if "flow" in d else pd.DataFrame()
        blk = d[d["event"] == "blocked"].groupby(["symbol", "gate"]).size().reset_index(name="n") if "gate" in d else pd.DataFrame()
        fil = d[d["event"] == "filled"].groupby("symbol").size().reset_index(name="n")
        parts.append(f"**Live journal {days} ngày:** {len(ev)} sự kiện.")
        if not sig.empty:
            parts.append("Tín hiệu live theo luồng:\n" + md_table(["symbol", "flow", "n"], sig.values.tolist()))
        if not blk.empty:
            parts.append("Tín hiệu BỊ GATE CHẶN (vận hành, không liên quan tham số SMC):\n" + md_table(["symbol", "gate", "n"], blk.values.tolist()))
        if not fil.empty:
            parts.append("Đã khớp lệnh live:\n" + md_table(["symbol", "n"], fil.values.tolist()))
    else:
        parts.append(f"_Live journal {days} ngày chưa có sự kiện._")

    changes = [c for c in read_jsonl(PARAM_CHANGES_PATH) if str(c.get("logged_at", "")) >= cutoff.isoformat()]
    if changes:
        c_rows = [[c.get("logged_at", "")[:16], c.get("symbol"), c.get("param"), f"{c.get('old')} → {c.get('new')}"] for c in changes[-15:]]
        parts.append(f"**Lịch sử đổi tham số {days} ngày gần nhất (`param_changes.jsonl`):**\n" + md_table(
            ["thời điểm UTC", "symbol", "tham số", "thay đổi"], c_rows
        ))
    return "\n\n".join(parts)


# ----------------------------------------------------------------------------- main
def analyze_symbol(symbol: str, days: int, cooldowns: dict[tuple[str, str], str]) -> tuple[str, dict]:
    meta = read_json(meta_path(symbol))
    path = dataset_path(symbol)
    if not meta or not path.exists():
        return f"## {symbol}\n_Chưa có dataset — chạy `scripts/tuning_run.py`._\n", {"symbol": symbol, "status": "no_dataset"}
    df = pd.read_parquet(path)
    live = dict(meta["live_params"])
    try:
        live.update(load_live_params(symbol))
    except Exception:
        pass
    if not df.empty:
        max_dt = pd.to_datetime(meta.get("eval_last", df["entry_time"].max()), utc=True)
        df = df[df["entry_time"] >= max_dt - pd.Timedelta(days=days)].reset_index(drop=True)

    trading_days = float(meta.get("trading_days", meta.get("span_days", 0.0)))
    eval_span = float(meta.get("eval_span_days", meta.get("span_days", 0.0)))
    coverage_ok = trading_days >= RULES["min_trading_days"]
    if df.empty:
        return f"## {symbol}\n_Dataset rỗng trong cửa sổ {days} ngày._\n", {"symbol": symbol, "status": "empty"}

    sls = sorted(df["swing_left"].dropna().unique())
    tols = sorted(set(meta.get("tols_evaluated", [0.08, 0.10, 0.12, 0.16])) | {round(live["eqh_tolerance_atr"], 3)})
    live["_sl"] = int(nearest([float(s) for s in sls], live["swing_left"]))
    live["_tol"] = float(nearest([float(t) for t in tols], live["eqh_tolerance_atr"]))
    mid = df["entry_time"].min() + (df["entry_time"].max() - df["entry_time"].min()) / 2
    base_params = {
        "swing_left": live["_sl"],
        "displacement_mult": live["displacement_mult"],
        "max_penetration_atr": live["max_penetration_atr"],
        "min_wick_body_ratio": live["min_wick_body_ratio"],
        "eqh_tolerance_atr": live["_tol"],
    }
    base_m, base_chosen = evaluate(df, base_params, mid, symbol=symbol)

    flow_mode_lbl = "Chuyên biệt L2 Sniper" if is_forex_l2_only_symbol(symbol) else "Ghép L1+L2"
    lines = [
        f"## {symbol}",
        f"- Cửa sổ {days} ngày: `{str(meta.get('eval_first',''))[:16]}` → `{str(meta.get('eval_last',''))[:16]}` UTC "
        f"(span {eval_span}d lịch / **{trading_days}d giao dịch**, {meta.get('bars_trigger_window', meta.get('bars_trigger', 0))} nến "
        f"{live['trigger_tf']}), {len(df)} ứng viên. TF: {live['trigger_tf']}/{live['setup_tf']}/{live['macro_tf']}.",
        f"- Tham số live: `disp={live['displacement_mult']}`, `buffer={live['buffer_atr_mult']}`, `swing_left={live['swing_left']}`, "
        f"`max_pen={live['max_penetration_atr']}`, `min_wick={live['min_wick_body_ratio']}`, `eqh_tol={live['eqh_tolerance_atr']}`.",
        f"- **Baseline {days}d ({flow_mode_lbl}, R:R={PRIMARY_RR}R):** n={base_m['n']} (L1={base_m['n_l1']}, L2={base_m['n_l2']}), "
        f"WR={fmt(base_m['wr'], 1)}%, PF={fmt(base_m['pf'])}, exp={fmt(base_m['exp'])}R, ΣR={fmt(base_m['sum_r'])} | "
        f"Riêng L1: WR={fmt(base_m['wr_l1'],1)}%, exp={fmt(base_m['exp_l1'])}R | "
        f"Riêng L2: WR={fmt(base_m['wr_l2'],1)}%, exp={fmt(base_m['exp_l2'])}R.",
    ]
    if not coverage_ok:
        lines.append(f"- ⚠️ Độ phủ {trading_days}d giao dịch < {RULES['min_trading_days']}d → KHÓA mọi đề xuất đổi tham số.")

    decisions: dict[str, dict] = {}
    for name in CLI_FLAG:
        if name not in RULES.get("step_limit", {}):
            continue
        live_val = live["_sl"] if name == "swing_left" else live["_tol"] if name == "eqh_tolerance_atr" else live[name]
        values = grid_for(name, live_val, meta)
        table = {}
        for v in values:
            p = dict(base_params)
            p[name] = int(v) if name == "swing_left" else v
            table[v] = evaluate(df, p, mid, symbol=symbol)[0]
        cd = cooldowns.get((symbol.upper(), name))
        decisions[name] = decide(symbol, name, float(live_val), table, coverage_ok, cd)
        lines.append(f"\n### Quét `{name}` ({PARAM_FLOW[name]} — các tham số khác giữ live)\n" + param_table_md(name, float(live_val), table))
        d = decisions[name]
        lines.append(
            f"→ **{d['decision'].upper()}**"
            + (f" `{d['live']} → {d['to']}`" if d["decision"] == "change" else "")
            + f": {d['reason']}"
        )

    select_non_conflicting_changes(decisions)

    lines.append("\n### Chẩn đoán chuyên sâu Luồng 1 & Luồng 2\n" + diagnostics_md(df, meta, live, base_chosen, symbol=symbol))

    clean_base = {
        k: (None if isinstance(v, float) and (math.isnan(v) or math.isinf(v)) else v)
        for k, v in base_m.items()
        if k not in ("trade_keys", "daily_r")
    }
    summary = {
        "symbol": symbol,
        "status": "ok",
        "window_days": days,
        "trading_days": trading_days,
        "coverage_ok": coverage_ok,
        "baseline": clean_base,
        "decisions": decisions,
        "apply": [
            {
                "symbol": symbol,
                **{
                    k: d[k]
                    for k in (
                        "param", "flow", "live", "to", "cli",
                        "delta_exp_r", "delta_flow_exp_r", "delta_sum_r", "affected_trades",
                    )
                },
            }
            for d in decisions.values()
            if d["decision"] == "change"
        ],
    }
    return "\n".join(lines) + "\n", summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Báo cáo & khuyến nghị tinh chỉnh tham số SMC Hybrid (Luồng 1 + Luồng 2, 2 tuần).")
    parser.add_argument("--symbols", default=",".join(LIVE_SYMBOLS))
    parser.add_argument("--days", type=int, default=DEFAULT_WINDOW_DAYS)
    args = parser.parse_args()

    now = datetime.now(timezone.utc)
    cooldowns = active_cooldowns(now)
    md = [
        f"# BÁO CÁO TINH CHỈNH THAM SỐ SMC HYBRID — LUỒNG 1 + LUỒNG 2 ({args.days} NGÀY) — {now:%Y-%m-%d %H:%M} UTC",
        f"Mô phỏng đúng đội hình Hybrid live (`BTC/GBPUSD: 15m/1h/4h [L1V2+L2V3]`, `XAU: 9m/45m/3h [L1V2+L2V3]`, `EURUSD: 15m/1h/4h [L2]`, `USDJPY: 5m/15m/1h [L2]`): "
        f"1 lệnh/symbol, L1 ưu tiên cùng nến, SL/TP/BE khớp code live (co giãn `sqrt(tf/15)` + ATR động, L1 bảo vệ mép Zone OB/FVG, "
        f"mục tiêu chuẩn {PRIMARY_RR}R, BE {BE_TRIGGER_RR}R + offset, L2 dùng Opposing Liquidity Pool TP `[1.5R, 2.5R]`), "
        f"SL xét trước TP trong cùng nến. Cho phép tối đa 1 tham số Luồng 1 + 1 tham số Luồng 2 đổi độc lập/symbol/lần chạy.\n"
        f"Cổng quyết định cứng: `{json.dumps(RULES, ensure_ascii=False)}`\n",
        "## Theo dõi vận hành live (journal + lịch sử đổi tham số)\n" + live_sections_md(args.days) + "\n",
    ]
    all_summary = {"generated_at": now.isoformat(), "rules": RULES, "symbols": {}, "apply": []}
    for sym in [s.strip() for s in args.symbols.split(",") if s.strip()]:
        text, summ = analyze_symbol(sym, args.days, cooldowns)
        md.append(text)
        all_summary["symbols"][sym] = summ
        all_summary["apply"].extend(summ.get("apply", []))

    apply_lines = ["## TỔNG HỢP LỆNH ĐƯỢC PHÉP ÁP DỤNG (LUỒNG 1 + LUỒNG 2)"]
    if all_summary["apply"]:
        for a in all_summary["apply"]:
            fl_tag = f"[{a.get('flow', 'ALL')}] "
            f_note = (
                f", Δexp_{a['flow']} {a['delta_flow_exp_r']:+.2f}R"
                if a.get("delta_flow_exp_r") is not None
                else ""
            )
            apply_lines.append(
                f"- **{a['symbol']}** {fl_tag}`{a['param']}` {a['live']} → {a['to']} "
                f"(đổi {a['affected_trades']} lệnh, Δexp {a['delta_exp_r']:+.2f}R{f_note}, ΔΣR {a['delta_sum_r']:+.2f}R): "
                f"`.venv\\Scripts\\python.exe scripts/update_smc_params.py --symbol {a['symbol']} {a['cli']}`"
            )
    else:
        apply_lines.append("- KHÔNG có thay đổi nào của Luồng 1 hay Luồng 2 vượt đủ 7 cổng thống kê. Giữ nguyên toàn bộ tham số hiện tại.")
    md.insert(2, "\n".join(apply_lines) + "\n")

    REPORTS_DIR.mkdir(exist_ok=True)
    text = "\n".join(md)
    (REPORTS_DIR / f"tuning_report_{now:%Y-%m-%d}.md").write_text(text, encoding="utf-8")
    (REPORTS_DIR / "tuning_report_latest.md").write_text(text, encoding="utf-8")
    RECOMMENDATIONS_PATH.parent.mkdir(parents=True, exist_ok=True)
    RECOMMENDATIONS_PATH.write_text(json.dumps(all_summary, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    print("\n".join(apply_lines))
    print(f"\nBáo cáo: reports/tuning_report_latest.md\nJSON   : {RECOMMENDATIONS_PATH}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

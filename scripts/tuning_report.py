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
from tuning_common import (
    BE_TRIGGER_RR,
    BUILDER_VERSION,
    DEFAULT_MIN_POOL_SCORE,
    DEFAULT_WINDOW_DAYS,
    EFFECTIVE_BUFFER_CAP_ATR,
    FLOW_TUNABLE_PARAMS_BY_POI,
    HIGH_CONVICTION_L2_SCORE,
    JOURNAL_PATH,
    L1_ALLOW_SFP_WITHOUT_MSS,
    L1_MAX_MSS_BODY_ATR,
    LIVE_SYMBOLS,
    MIN_SWEEP_PENETRATION_ATR,
    PARAM_CHANGES_PATH,
    PRIMARY_RR,
    RECOMMENDATIONS_PATH,
    REPORTS_DIR,
    ROOT,
    RR_LEVELS,
    RULES,
    atomic_write_text,
    dataset_path,
    flow_dataset_path,
    flow_meta_path,
    get_symbol_profile,
    is_forex_l2_only_symbol,
    load_live_params,
    load_specialized_flow_configs,
    meta_path,
    min_trading_days_for_window,
    read_json,
    read_jsonl,
    specialized_flow_window_days,
    undelegated_legacy_core_slots,
)
from app.configs import core_slot_flow_id, get_plan_profile
from app.sl_drift import compute_rolling_sl_drift, format_sl_drift_badge
from app.smc_strategy import allowed_l1_zone_kinds

_ACTIVE_ROSTER_UPPER = frozenset(s.strip().upper() for s in LIVE_SYMBOLS)


def _tag_roster_symbol(sym: str) -> str:
    s = str(sym or "").strip()
    if not s or s.upper() in _ACTIVE_ROSTER_UPPER:
        return s or "-"
    return f"{s} (legacy — ngoài roster)"


def _git_commit_short(root: Path) -> str:
    try:
        head = (root / ".git" / "HEAD").read_text(encoding="utf-8").strip()
        if head.startswith("ref:"):
            ref_path = root / ".git" / head.split(":", 1)[1].strip()
            if ref_path.exists():
                return ref_path.read_text(encoding="utf-8").strip()[:8]
        return head[:8] or "unknown"
    except Exception:
        return "unknown"


FAR_FUTURE = pd.Timestamp("2200-01-01", tz="UTC")
CLI_FLAG = {
    "displacement_mult": "--displacement",
    "max_penetration_atr": "--max-penetration",
    "min_wick_body_ratio": "--min-wick-ratio",
    "eqh_tolerance_atr": "--eqh-tolerance",
    "swing_left": "--swing-left",
}
PARAM_FLOW = {
    "displacement_mult": "L1",
    "max_penetration_atr": "L2",
    "min_wick_body_ratio": "L2",
    "eqh_tolerance_atr": "L2",
    "swing_left": "L1",
}
TAG = str(PRIMARY_RR).replace(".", "")


def _effective_l2_min_score(symbol: str = "", min_score: float | None = None, live_override: float | None = None) -> float:
    if min_score is not None:
        return float(min_score)
    prof = get_plan_profile(symbol) if symbol else None
    sprof = get_symbol_profile(symbol) if symbol else None
    plan_min = float(prof.base_min_pool_score) if prof else DEFAULT_MIN_POOL_SCORE
    sprof_min = float(sprof.l2_default_min_pool_score) if (sprof is not None and sprof.l2_default_min_pool_score is not None) else 0.0
    live_min = float(live_override) if live_override is not None else 0.0
    return max(plan_min, sprof_min, live_min)


def _filter_l2_by_plan_score(
    s: pd.DataFrame,
    symbol: str = "",
    min_score: float | None = None,
    live_override: float | None = None,
) -> pd.DataFrame:
    if s.empty or "pool_score" not in s.columns:
        return s
    prof = get_plan_profile(symbol) if symbol else None
    base_req = _effective_l2_min_score(symbol, min_score=min_score, live_override=live_override)
    if prof is not None and min_score is None and prof.weekend_min_pool_score > base_req and "entry_time" in s.columns:
        req_arr = np.where(pd.to_datetime(s["entry_time"], utc=True).dt.weekday >= 5, float(prof.weekend_min_pool_score), base_req)
        return s[s["pool_score"] >= req_arr]
    return s[s["pool_score"] >= base_req]


def l1_events(
    df: pd.DataFrame,
    swing_left: int,
    disp: float,
    symbol: str = "",
    *,
    ob_only_override: bool | None = None,
    max_mss_body_override: float | None = None,
) -> pd.DataFrame:
    if df.empty or "flow" not in df.columns or "swing_left" not in df.columns:
        return df.iloc[0:0]
    s = df[(df["flow"] == "L1") & (df["swing_left"] == swing_left)]
    if s.empty or "mss_ratio" not in s.columns:
        return s
    sym_prof = get_symbol_profile(symbol) if symbol else None
    if (sym_prof is not None or ob_only_override is not None) and "zone_kind" in s.columns:
        eff_ob_only = bool(ob_only_override) if ob_only_override is not None else bool(sym_prof and sym_prof.l1_ob_only)
        allowed_kinds = allowed_l1_zone_kinds(
            ob_only=eff_ob_only,
            composite_poi=bool(sym_prof and getattr(sym_prof, "l1_composite_poi", False)),
        )
        if allowed_kinds is not None:
            s = s[s["zone_kind"].isin(allowed_kinds)]
            if s.empty:
                return s
    eff_max_mss = (
        float(max_mss_body_override)
        if max_mss_body_override is not None
        else float(getattr(sym_prof, "l1_default_max_mss_body_atr", None) or L1_MAX_MSS_BODY_ATR)
    )
    sfp_ok = (s["sfp_flag"].eq(True) if "sfp_flag" in s.columns else False) if L1_ALLOW_SFP_WITHOUT_MSS else False
    mss_ok = s["mss_ratio"].notna() & (s["mss_ratio"] >= disp) & (s["mss_ratio"] <= eff_max_mss)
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
    live_min_score: float | None = None,
) -> pd.DataFrame:
    if df.empty or "flow" not in df.columns or "swing_left" not in df.columns or "tol" not in df.columns:
        return df.iloc[0:0]
    tol_col = df["tol"].astype(float)
    s = df[(df["flow"] == "L2") & (df["swing_left"] == swing_left) & ((tol_col < 0) | np.isclose(tol_col, tol))]
    if s.empty:
        return s
    s = _filter_l2_by_plan_score(s, symbol=symbol, min_score=min_score, live_override=live_min_score)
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


def greedy(events: pd.DataFrame, tag: str = TAG) -> pd.DataFrame:
    if events.empty:
        return events
    out_col = f"out_{tag}"
    if out_col in events.columns:
        events = events[events[out_col] != "SKIP"]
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
    for idx, entry_time, exit_time in zip(ev.index, ev["entry_time"], ev[f"exit_{tag}"]):
        if busy is not None and entry_time < busy:
            continue
        keep.append(idx)
        busy = exit_time if pd.notna(exit_time) else FAR_FUTURE
    return ev.loc[keep]


def _parse_ts_or(raw: object, fallback: pd.Timestamp) -> pd.Timestamp:
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return fallback
    ts = pd.to_datetime(raw, utc=True, errors="coerce")
    return fallback if pd.isna(ts) else pd.Timestamp(ts)


def _parse_iso_utc(raw: object) -> datetime | None:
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


def _sub_wr_exp(sub: pd.DataFrame, tag: str = TAG) -> tuple[int, float, float]:
    if sub.empty:
        return 0, math.nan, math.nan
    out = sub[f"out_{tag}"]
    w, l = int((out == "WIN").sum()), int((out == "LOSS").sum())
    wr = (w / (w + l) * 100.0) if (w + l) > 0 else math.nan
    r_vals = pd.to_numeric(sub[f"r_{tag}"], errors="coerce")
    return int(len(sub)), wr, float(r_vals.mean())


def metrics(
    chosen: pd.DataFrame,
    mid: pd.Timestamp | None,
    holdout_start: pd.Timestamp | None = None,
    tag: str = TAG,
) -> dict:
    closed = chosen[~chosen[f"out_{tag}"].isin(["OPEN", "SKIP"])] if not chosen.empty else chosen
    if not closed.empty:
        r_raw = pd.to_numeric(closed[f"r_{tag}"], errors="coerce").to_numpy(float)
        fin_mask = np.isfinite(r_raw)
        if not bool(fin_mask.all()):
            closed = closed.loc[fin_mask]
    n = len(closed)
    if n == 0:
        empty = {
            "n": 0, "exp": 0.0, "se": math.inf, "pf": 0.0, "wr": 0.0, "sum_r": 0.0, "max_dd": 0.0,
            "h1": math.nan, "h2": math.nan, "n_l1": 0, "wr_l1": math.nan, "exp_l1": math.nan,
            "n_l2": 0, "wr_l2": math.nan, "exp_l2": math.nan, "wins": 0, "losses": 0, "be": 0,
            "trade_keys": set(), "daily_r": {},
            "sl_drift": compute_rolling_sl_drift([], include_daily_series=False),
        }
        if holdout_start is not None:
            empty.update(
                train_n=0, train_exp=0.0, train_sum_r=0.0,
                train_exp_l1=math.nan, train_exp_l2=math.nan,
                oos_n=0, oos_exp=0.0, oos_sum_r=0.0,
            )
        return empty
    r = closed[f"r_{tag}"].to_numpy(float)
    out = closed[f"out_{tag}"]
    gain, loss = float(r[r > 0].sum()), float(-r[r < 0].sum())
    cum = np.cumsum(r)
    peak = np.maximum(0.0, np.maximum.accumulate(cum))
    wins, losses = int((out == "WIN").sum()), int((out == "LOSS").sum())

    def half(mask: np.ndarray) -> float:
        return float(r[mask].mean()) if mask.sum() >= 3 else math.nan

    if mid is not None:
        early = (closed["entry_time"] < mid).to_numpy()
        h1, h2 = half(early), half(~early)
    else:
        h1 = h2 = math.nan

    n_l1, wr_l1, exp_l1 = _sub_wr_exp(closed[closed["flow"] == "L1"], tag=tag)
    n_l2, wr_l2, exp_l2 = _sub_wr_exp(closed[closed["flow"] == "L2"], tag=tag)
    keys = set(zip(closed["entry_time"].astype(str), closed["flow"], closed["side"]))
    daily_r = closed.groupby(closed["entry_time"].dt.strftime("%Y-%m-%d"))[f"r_{tag}"].sum().to_dict()

    res = {
        "n": n,
        "exp": float(r.mean()),
        "se": float(r.std(ddof=1) / math.sqrt(n)) if n > 1 else math.inf,
        "pf": float(gain / loss) if loss > 0 else (99.0 if gain > 0 else 0.0),
        "wr": wins / (wins + losses) * 100 if wins + losses else 0.0,
        "sum_r": float(r.sum()),
        "max_dd": float((peak - cum).max()),
        "h1": h1,
        "h2": h2,
        "n_l1": n_l1, "wr_l1": wr_l1, "exp_l1": exp_l1,
        "n_l2": n_l2, "wr_l2": wr_l2, "exp_l2": exp_l2,
        "wins": wins, "losses": losses, "be": int((out == "BE").sum()),
        "trade_keys": keys,
        "daily_r": {k: float(v) for k, v in daily_r.items()},
        "sl_drift": compute_rolling_sl_drift(
            closed,
            time_key="entry_time",
            outcome_key=f"out_{tag}",
            include_daily_series=False,
        ),
    }
    if holdout_start is not None:
        in_train = closed["entry_time"] < holdout_start
        tr_sub = closed[in_train]
        oos_sub = closed[~in_train]
        _, _, tr_exp_l1 = _sub_wr_exp(tr_sub[tr_sub["flow"] == "L1"], tag=tag)
        _, _, tr_exp_l2 = _sub_wr_exp(tr_sub[tr_sub["flow"] == "L2"], tag=tag)
        res.update(
            train_n=int(len(tr_sub)),
            train_exp=float(tr_sub[f"r_{tag}"].mean()) if not tr_sub.empty else 0.0,
            train_sum_r=float(tr_sub[f"r_{tag}"].sum()) if not tr_sub.empty else 0.0,
            train_exp_l1=tr_exp_l1,
            train_exp_l2=tr_exp_l2,
            oos_n=int(len(oos_sub)),
            oos_exp=float(oos_sub[f"r_{tag}"].mean()) if not oos_sub.empty else 0.0,
            oos_sum_r=float(oos_sub[f"r_{tag}"].sum()) if not oos_sub.empty else 0.0,
        )
    return res


def evaluate(
    df: pd.DataFrame,
    p: dict,
    mid: pd.Timestamp | None,
    symbol: str = "",
    holdout_start: pd.Timestamp | None = None,
) -> tuple[dict, pd.DataFrame]:
    sprof = get_symbol_profile(symbol)
    run_l1 = bool(sprof.enable_luong_1 if sprof is not None else (not is_forex_l2_only_symbol(symbol)))
    run_l2 = bool(sprof.enable_luong_2 if sprof is not None else True)
    l2_sw = int(p.get("l2_swing_left", p["swing_left"]))
    live_l2_sc = p.get("l2_min_pool_score")
    if not run_l1 and not run_l2:
        ev = df.iloc[0:0].copy()
    elif not run_l1:
        ev = l2_events(
            df,
            l2_sw,
            p["eqh_tolerance_atr"],
            p["max_penetration_atr"],
            p["min_wick_body_ratio"],
            symbol=symbol,
            live_min_score=live_l2_sc,
        )
    elif not run_l2:
        ev = l1_events(
            df, p["swing_left"], p["displacement_mult"], symbol=symbol,
            ob_only_override=p.get("l1_ob_only"), max_mss_body_override=p.get("max_mss_body_atr"),
        )
    else:
        l2_ev = l2_events(
            df,
            l2_sw,
            p["eqh_tolerance_atr"],
            p["max_penetration_atr"],
            p["min_wick_body_ratio"],
            symbol=symbol,
            live_min_score=live_l2_sc,
        )
        ev = pd.concat([
            l1_events(
                df, p["swing_left"], p["displacement_mult"], symbol=symbol,
                ob_only_override=p.get("l1_ob_only"), max_mss_body_override=p.get("max_mss_body_atr"),
            ),
            l2_ev,
        ])
    chosen = greedy(ev)
    return metrics(chosen, mid, holdout_start=holdout_start), chosen


def _active_core_slot_ids(sym_upper: str) -> tuple[str, str]:
    sprof = get_symbol_profile(sym_upper)
    l1_on = bool(sprof.enable_luong_1) if sprof is not None else (not is_forex_l2_only_symbol(sym_upper))
    l2_on = bool(sprof.enable_luong_2) if sprof is not None else True
    c1 = core_slot_flow_id(sym_upper, 1).upper() if (l1_on and not is_forex_l2_only_symbol(sym_upper)) else ""
    c2 = core_slot_flow_id(sym_upper, 2).upper() if l2_on else ""
    if c1 in ("L1", "L2"):
        c1 = ""
    if c2 in ("L1", "L2"):
        c2 = ""
    return c1, c2


def active_cooldowns(now: datetime) -> dict[tuple[str, str], str]:
    cutoff = now - timedelta(days=RULES["cooldown_days"])
    out: dict[tuple[str, str], str] = {}
    for row in read_jsonl(PARAM_CHANGES_PATH):
        ts_str = str(row.get("logged_at", ""))
        sym = str(row.get("symbol", "")).strip().upper()
        fl = str(row.get("flow") or "").strip().upper()
        param = str(row.get("param", "")).strip()
        if not ts_str or not sym or not param:
            continue
        try:
            ts = datetime.fromisoformat(ts_str)
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            if ts < cutoff:
                continue
            ts_fmt = ts.strftime("%Y-%m-%d %H:%M UTC")
        except ValueError:
            continue

        c1, c2 = _active_core_slot_ids(sym)
        if fl:
            out[(f"{sym}:{fl}", param)] = ts_fmt
            if fl == c1 and param in ("displacement_mult", "swing_left", "buffer_atr_mult"):
                out[(sym, param)] = ts_fmt
            elif fl == c2:
                if param in ("max_penetration_atr", "min_wick_body_ratio", "eqh_tolerance_atr"):
                    out[(sym, param)] = ts_fmt
                elif param == "swing_left":
                    out[(sym, "l2_swing_left")] = ts_fmt
                    if not c1:
                        out[(sym, "swing_left")] = ts_fmt
        else:
            out[(sym, param)] = ts_fmt
            if param in ("displacement_mult", "buffer_atr_mult") and c1:
                out[(f"{sym}:{c1}", param)] = ts_fmt
            elif param == "swing_left":
                if c1:
                    out[(f"{sym}:{c1}", "swing_left")] = ts_fmt
                elif c2:
                    out[(f"{sym}:{c2}", "swing_left")] = ts_fmt
            elif param == "l2_swing_left" and c2:
                out[(f"{sym}:{c2}", "swing_left")] = ts_fmt
            elif param in ("max_penetration_atr", "min_wick_body_ratio", "eqh_tolerance_atr") and c2:
                out[(f"{sym}:{c2}", param)] = ts_fmt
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


def _extract_drift_info(row: dict) -> dict:
    raw = row.get("sl_drift")
    if isinstance(raw, dict):
        return raw
    return {
        "alert": False,
        "tail_sl_pct": 0.0,
        "prior_sl_pct": 0.0,
        "daily_sl_slope_pct_per_day": 0.0,
        "drift_status": "STABLE",
    }


def _candidate_clears_or_improves_creep(cur_drift: dict, cand_drift: dict, tail_drop_req: float) -> bool:
    cur_alert = bool(cur_drift.get("alert", False))
    cand_alert = bool(cand_drift.get("alert", False))
    cur_tail = float(cur_drift.get("tail_sl_pct", 0.0))
    cand_tail = float(cand_drift.get("tail_sl_pct", 0.0))
    cur_slope = float(cur_drift.get("daily_sl_slope_pct_per_day", 0.0))
    cand_slope = float(cand_drift.get("daily_sl_slope_pct_per_day", 0.0))
    if not cand_alert:
        if not cur_alert:
            return True
        return cand_tail <= (cur_tail - tail_drop_req) and cand_slope < cur_slope
    if not cur_alert:
        return False
    return cand_tail <= (cur_tail - tail_drop_req) and cand_slope <= (cur_slope - 1.5)


def decide(
    symbol: str,
    name: str,
    live_val: float,
    table: dict[float, dict],
    coverage_ok: bool,
    cooldown_since: str | None,
) -> dict:
    limit = RULES["step_limit"][name]
    flow_focus = PARAM_FLOW.get(name, "ALL")
    min_flow_n = int(RULES.get("min_flow_trades", 8))
    min_flow_dexp = float(RULES.get("min_delta_flow_exp_r", 0.15))

    result = {
        "param": name, "flow": flow_focus, "live": live_val, "decision": "keep", "to": None,
        "delta_exp_r": 0.0, "delta_flow_exp_r": None, "delta_sum_r": 0.0, "affected_trades": 0,
        "trigger_mode": "standard", "reason": "", "failed": [], "cli": None,
    }
    if not table:
        result["reason"] = "không có bảng dữ liệu để đánh giá."
        return result
    vals = sorted(table)
    live_key = nearest(vals, live_val)
    cur = table[live_key]
    sprof = get_symbol_profile(symbol)
    if flow_focus == "L1" and is_forex_l2_only_symbol(symbol):
        result["reason"] = "Mã Forex chuyên biệt Luồng 2 (L1 đã tắt để chống nhiễu bẫy cấu trúc liên ngân hàng)."
        return result
    if flow_focus == "L1" and sprof is not None and not bool(sprof.enable_luong_1):
        result["reason"] = "Mã chuyên biệt không mở Luồng 1 trong hồ sơ chiến lược."
        return result
    if flow_focus == "L2" and sprof is not None and not bool(sprof.enable_luong_2):
        result["reason"] = "Mã chuyên biệt Luồng 1 (L2 đã bị loại bỏ khỏi hồ sơ chiến lược)."
        return result
    if not coverage_ok:
        result["reason"] = f"Độ phủ tuần < {RULES['min_trading_days']} ngày giao dịch."
        return result
    if cooldown_since is not None:
        result["decision"] = "cooldown"
        result["reason"] = f"Cooldown {RULES['cooldown_days']} ngày (đã đổi lúc {cooldown_since})."
        return result

    best, best_score, best_delta, best_fdelta, best_dsum, best_aff = None, -math.inf, -math.inf, None, 0.0, 0
    best_mode = "standard"
    near, near_failed, near_score, near_delta = None, [], -math.inf, -math.inf
    tol_h = RULES["half_tolerance_r"]
    block_creep_on = bool(RULES.get("block_creeping_sl_candidates", True))
    recovery_on = bool(RULES.get("enable_sl_decay_recovery", True))
    tail_drop_req = float(RULES.get("decay_recovery_min_tail_sl_drop_pct", 15.0))
    cur_drift = _extract_drift_info(cur)
    live_creeping = bool(cur_drift.get("alert", False))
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
        if "train_exp" in m and "train_exp" in cur:
            rank_delta = float(m["train_exp"]) - float(cur["train_exp"])
            tr_fk = f"train_{fk_exp}" if fk_exp else None
            if tr_fk and tr_fk in m and tr_fk in cur:
                m_trf = float(m[tr_fk])
                c_trf = float(cur[tr_fk])
                if not math.isnan(m_trf) and not math.isnan(c_trf):
                    score = max(rank_delta, m_trf - c_trf)
                else:
                    score = rank_delta
            else:
                score = rank_delta
        else:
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
        if "oos_n" in m and "oos_n" in cur:
            oos_n_ok = int(m["oos_n"]) >= 2 and int(cur["oos_n"]) >= 2
            oos_ok = oos_n_ok and (float(m["oos_exp"]) >= float(cur["oos_exp"]) - tol_h)
            oos_lbl = (
                f"ngoài mẫu Holdout 30% (OOS n={m['oos_n']}/{cur['oos_n']}, "
                f"{float(m['oos_exp']):+.2f}R vs live {float(cur['oos_exp']):+.2f}R)"
                if oos_n_ok
                else f"ngoài mẫu Holdout 30% OOS>=2 (m={m['oos_n']}, live={cur['oos_n']} — chưa đủ bằng chứng)"
            )
            checks[oos_lbl] = oos_ok
        cand_drift = _extract_drift_info(m)
        if block_creep_on and ("sl_drift" in m or "sl_drift" in cur):
            creep_gate_ok = (not bool(cand_drift.get("alert", False))) or _candidate_clears_or_improves_creep(
                cur_drift, cand_drift, tail_drop_req
            )
            checks[
                f"không trượt SL cuối kỳ ({cand_drift.get('drift_status', 'STABLE')}, tail={float(cand_drift.get('tail_sl_pct', 0.0)):.0f}%)"
            ] = creep_gate_ok

        failed = [k for k, ok in checks.items() if not ok]
        cand_mode = "standard"
        if failed and recovery_on and live_creeping:
            rec_min_dexp = float(RULES.get("decay_recovery_min_delta_exp_r", 0.05))
            rec_min_fexp = float(RULES.get("decay_recovery_min_delta_flow_exp_r", 0.08))
            rec_min_dsum = float(RULES.get("decay_recovery_min_delta_sum_r", 0.75))
            rec_min_aff = int(RULES.get("decay_recovery_min_affected_trades", 2))
            rec_h2_gain = float(RULES.get("decay_recovery_min_h2_gain_r", 0.08))
            rec_h1_drop = float(RULES.get("decay_recovery_max_h1_drop_r", 0.15))
            rec_oos_exp_gain = float(RULES.get("decay_recovery_min_oos_exp_gain_r", 0.10))
            rec_oos_sum_gain = float(RULES.get("decay_recovery_min_oos_sum_gain_r", 0.60))
            rec_exp_ok = (delta >= rec_min_dexp) or (
                fk_n is not None
                and m_fn >= min_flow_n
                and cur_fn >= 4
                and flow_delta is not None
                and flow_delta >= rec_min_fexp
                and delta >= 0.0
            )
            rec_oos_ok = (
                "oos_n" in m
                and "oos_n" in cur
                and int(m["oos_n"]) >= 2
                and int(cur["oos_n"]) >= 2
                and float(m["oos_exp"]) >= float(cur["oos_exp"]) + rec_oos_exp_gain
                and float(m.get("oos_sum_r", 0.0)) >= float(cur.get("oos_sum_r", 0.0)) + rec_oos_sum_gain
            )
            rec_checks = {
                sample_lbl: sample_ok,
                f"lệnh đổi phục hồi>={rec_min_aff} (={affected})": affected >= rec_min_aff,
                f"Δexp phục hồi>={rec_min_dexp}R": rec_exp_ok,
                f"ΔΣR phục hồi>={rec_min_dsum}R (={dsum:+.2f})": dsum >= rec_min_dsum,
                "hạ nhiệt SL tăng dần cuối kỳ": _candidate_clears_or_improves_creep(cur_drift, cand_drift, tail_drop_req),
                "phục hồi nửa sau & giữ nửa đầu": (
                    not math.isnan(m["h1"]) and not math.isnan(m["h2"])
                    and not math.isnan(cur["h1"]) and not math.isnan(cur["h2"])
                    and m["h1"] >= cur["h1"] - rec_h1_drop
                    and m["h2"] >= cur["h2"] + rec_h2_gain
                ),
                f"ngày cải thiện>={RULES['min_better_days']} & >xấu ({better_days}+/{worse_days}-)": (
                    better_days >= RULES["min_better_days"] and better_days > worse_days
                ),
                "không đỉnh nhọn (lân cận >= live)": neighbor_ok,
                "Holdout OOS 30% phục hồi dương rõ": rec_oos_ok,
            }
            rec_failed = [k for k, ok in rec_checks.items() if not ok]
            if not rec_failed:
                failed = []
                cand_mode = "decay_recovery"
                tail_gain = (float(cur_drift.get("tail_sl_pct", 0.0)) - float(cand_drift.get("tail_sl_pct", 0.0))) / 100.0
                score = score + 0.5 * tail_gain

        if not failed:
            if score > best_score:
                best, best_score, best_delta, best_fdelta, best_dsum, best_aff = v, score, delta, flow_delta, dsum, affected
                best_mode = cand_mode
        elif score > near_score:
            near, near_failed, near_score, near_delta = v, failed, score, delta

    if best is not None:
        m_best = table[best]
        best_drift = _extract_drift_info(m_best)
        val_fmt = int(best) if name == "swing_left" else best
        flow_note = (
            f", Δexp_{flow_focus}={best_fdelta:+.2f}R"
            if best_fdelta is not None
            else ""
        )
        mode_prefix = (
            f"[KHẮC PHỤC SL TĂNG DẦN: Tail SL {float(cur_drift.get('tail_sl_pct', 0.0)):.0f}%→{float(best_drift.get('tail_sl_pct', 0.0)):.0f}%] "
            if best_mode == "decay_recovery"
            else ""
        )
        result.update(
            decision="change",
            to=val_fmt,
            delta_exp_r=round(best_delta, 3),
            delta_flow_exp_r=(round(best_fdelta, 3) if best_fdelta is not None else None),
            delta_sum_r=round(best_dsum, 2),
            affected_trades=best_aff,
            trigger_mode=best_mode,
            reason=(
                f"{mode_prefix}vượt mọi cổng (n={m_best['n']}, đổi {best_aff} lệnh, "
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
    has_oos = "oos_n" in cur
    has_drift = "sl_drift" in cur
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
        row_items = [
            v_disp, tag, flow_col, m["n"], f"{m['n_l1']}/{m['n_l2']}",
            f"{aff} ({b_days}+/{w_days}-)", fmt(m["wr"], 1), fmt(m["pf"]),
            fmt(m["exp"]), fmt(m["h1"]), fmt(m["h2"]), fmt(m["sum_r"]), fmt(m["max_dd"]),
        ]
        if has_oos:
            row_items.append(f"{m['oos_n']} / {fmt(m['oos_exp'])}R")
        if has_drift and isinstance(m.get("sl_drift"), dict):
            row_items.append(format_sl_drift_badge(m["sl_drift"]))
        rows.append(row_items)
    focus_hdr = "L1 riêng (n/WR/exp)" if flow_focus == "L1" else (
        "L2 riêng (n/WR/exp)" if flow_focus == "L2" else "exp L1 / L2"
    )
    hdrs = [name, "", focus_hdr, "n tổng", "L1/L2", "đổi (ngày +/-)", "WR%", "PF", "exp R", "1/2 đầu", "1/2 sau", "ΣR", "maxDD R"]
    if has_oos:
        hdrs.append("OOS 30% (n/exp)")
    if has_drift:
        hdrs.append("SL Drift")
    return md_table(hdrs, rows)


def diagnostics_md(df: pd.DataFrame, meta: dict, live: dict, chosen: pd.DataFrame, symbol: str = "") -> str:
    sl, tol = live["_sl"], live["_tol"]
    l2_sl = int(live.get("_l2_sl", sl))
    live_l2_sc = live.get("l2_min_pool_score")
    eff_min_l2 = _effective_l2_min_score(symbol, live_override=live_l2_sc) if symbol else DEFAULT_MIN_POOL_SCORE
    parts: list[str] = []

    funnel = meta.get("l1_funnel", {}).get(str(sl), {})
    imp = meta.get("market_impulse", {})
    l1 = df[(df["flow"] == "L1") & (df["swing_left"] == sl)] if ("flow" in df.columns and "swing_left" in df.columns) else df.iloc[0:0]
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
        l1_live = l1_events(df, sl, live["displacement_mult"], symbol=symbol)
        l1_live = l1_live[~l1_live[f"out_{TAG}"].isin(["OPEN", "SKIP"])]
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

    if "tol" in df.columns and "flow" in df.columns and "swing_left" in df.columns:
        tol_col = df["tol"].astype(float)
        l2_raw = df[(df["flow"] == "L2") & (df["swing_left"] == l2_sl) & ((tol_col < 0) | np.isclose(tol_col, tol))]
        l2_raw = l2_raw[~l2_raw[f"out_{TAG}"].isin(["OPEN", "SKIP"])]
    else:
        l2_raw = df.iloc[0:0]
    if not l2_raw.empty:
        sort_cols = ["entry_time"] + (["pool_score"] if "pool_score" in l2_raw.columns else []) + ["priority", "wick_abs"]
        asc_flags = [True] + ([False] if "pool_score" in l2_raw.columns else []) + [True, False]
        eq_count = int(l2_raw["pool_kind"].astype(str).str.startswith(("eqh", "eql")).sum())
        l2_scored = _filter_l2_by_plan_score(l2_raw, symbol=symbol, live_override=live_l2_sc)
        l2_bar = l2_scored.sort_values(sort_cols, ascending=asc_flags).drop_duplicates("entry_time") if not l2_scored.empty else l2_scored
        wf = l2_bar[(l2_bar["wick_ratio"] >= live["min_wick_body_ratio"]) | (l2_bar["wick_range"] >= 0.35)] if not l2_bar.empty else l2_bar
        ratio_only = wf[wf["wick_range"] < 0.35] if not wf.empty else wf
        parts.append(
            f"**Hiệu lực tham số L2 (ngưỡng Key Liquidity >= {eff_min_l2}đ):** "
            f"`min_wick_body_ratio` quyết định riêng {len(ratio_only)}/{len(wf)} nến quét "
            f"(còn lại đã qua nhờ `wick/range>=0.35`); tổng số ứng viên quét đúng cụm `EQH/EQL` (15m/1h/4h) = {eq_count}."
        )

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

    closed = chosen[~chosen[f"out_{TAG}"].isin(["OPEN", "SKIP"])] if not chosen.empty else chosen
    if not closed.empty:
        q_rows = []
        for fl in ("L1", "L2"):
            sub = closed[closed["flow"] == fl]
            if sub.empty:
                continue
            losses = sub[sub[f"out_{TAG}"] == "LOSS"]
            inst_stop = float((losses["mfe_r"] < 0.2).mean() * 100) if not losses.empty else 0.0
            near_be = float(((losses["mfe_r"] >= 0.5) & (losses["mfe_r"] < BE_TRIGGER_RR)).mean() * 100) if not losses.empty else 0.0
            rr_exps = []
            for rr in RR_LEVELS:
                rr_t = str(rr).replace(".", "")
                r_col = f"r_{rr_t}"
                o_col = f"out_{rr_t}"
                if r_col not in sub.columns:
                    rr_exps.append("-")
                elif o_col in sub.columns:
                    valid_r = sub.loc[~sub[o_col].isin(["OPEN", "SKIP"]), r_col]
                    rr_exps.append(fmt(float(valid_r.mean())) if len(valid_r) > 0 else "-")
                else:
                    rr_exps.append(fmt(float(sub[r_col].mean())))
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

    bound = (
        df.loc[df["swing_left"] == sl, "sl_bound"].value_counts(normalize=True) * 100
        if ("swing_left" in df.columns and "sl_bound" in df.columns)
        else pd.Series(dtype=float)
    )
    sprof_diag = get_symbol_profile(symbol) if symbol else None
    eff_buf_cap = float(getattr(sprof_diag, "l1_buffer_cap_atr", None) or EFFECTIVE_BUFFER_CAP_ATR)
    eff = min(live["buffer_atr_mult"], eff_buf_cap)
    parts.append(
        "**Cấu trúc SL:** " + ", ".join(f"{k}={v:.0f}%" for k, v in bound.items())
        + f" | `buffer_atr_mult` live = {live['buffer_atr_mult']}×ATR (code kẹp `min(buffer, {eff_buf_cap}×ATR)` "
        f"⇒ hiệu lực = {eff}×ATR)."
    )
    return "\n\n".join(parts)


def live_sections_md(days: int) -> str:
    parts: list[str] = []
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    try:
        from app.tuning_journal import read_events
        ev = [
            e for e in read_events(JOURNAL_PATH)
            if (_parse_iso_utc(e.get("logged_at")) or datetime.min.replace(tzinfo=timezone.utc)) >= cutoff
        ]
    except Exception:
        ev = []
    if ev:
        d = pd.DataFrame(ev)
        if "symbol" in d:
            d["symbol"] = d["symbol"].map(_tag_roster_symbol)
        sig = (
            d[d["event"] == "signal"].groupby(["symbol", "flow"]).size().reset_index(name="n")
            if ("event" in d and "symbol" in d and "flow" in d)
            else pd.DataFrame()
        )
        if "event" in d and "gate" in d and "symbol" in d:
            d_blk = d[d["event"] == "blocked"].copy()
            if not d_blk.empty:
                d_blk["flow"] = d_blk["flow"].fillna("-") if "flow" in d_blk else "-"
                blk = d_blk.groupby(["symbol", "flow", "gate"]).size().reset_index(name="n")
            else:
                blk = pd.DataFrame()
        else:
            blk = pd.DataFrame()
        fil = (
            d[d["event"] == "filled"].groupby("symbol").size().reset_index(name="n")
            if ("event" in d and "symbol" in d)
            else pd.DataFrame()
        )
        parts.append(f"**Live journal {days} ngày:** {len(ev)} sự kiện.")
        if not sig.empty:
            parts.append("Tín hiệu live theo luồng:\n" + md_table(["symbol", "flow", "n"], sig.values.tolist()))
        if not blk.empty:
            parts.append("Tín hiệu BỊ GATE CHẶN (vận hành, không liên quan tham số SMC):\n" + md_table(["symbol", "flow", "gate", "n"], blk.values.tolist()))
        if not fil.empty:
            parts.append("Đã khớp lệnh live:\n" + md_table(["symbol", "n"], fil.values.tolist()))
    else:
        parts.append(f"_Live journal {days} ngày chưa có sự kiện._")

    changes = [
        c for c in read_jsonl(PARAM_CHANGES_PATH)
        if (_parse_iso_utc(c.get("logged_at")) or datetime.min.replace(tzinfo=timezone.utc)) >= cutoff
    ]
    if changes:
        c_rows = [
            [
                c.get("logged_at", "")[:16],
                (
                    f"{_tag_roster_symbol(str(c.get('symbol') or ''))} [{str(c.get('flow')).upper()}]"
                    if c.get("flow")
                    else _tag_roster_symbol(str(c.get("symbol") or ""))
                ),
                c.get("param"),
                f"{c.get('old')} → {c.get('new')}",
            ]
            for c in changes[-15:]
        ]
        parts.append(f"**Lịch sử đổi tham số {days} ngày gần nhất (`param_changes.jsonl`):**\n" + md_table(
            ["thời điểm UTC", "symbol / luồng", "tham số", "thay đổi"], c_rows
        ))
    return "\n\n".join(parts)


def _dedupe_nonempty_col(s: pd.DataFrame, col: str) -> pd.DataFrame:
    if s.empty or col not in s.columns:
        return s
    valid = s[col].notna() & (s[col].astype(str) != "")
    if valid.all():
        return s.drop_duplicates(col, keep="first")
    if valid.any():
        return pd.concat([s[valid].drop_duplicates(col, keep="first"), s[~valid]]).sort_values("entry_time")
    return s


def specialized_flow_events(df: pd.DataFrame, cfg, p: dict, tag: str | None = None) -> pd.DataFrame:
    if df.empty:
        return df
    s = df[df["swing_left"] == int(p["swing_left"])]
    if s.empty:
        return s
    eff_tag = tag if tag is not None else ("flow" if ("out_flow" in df.columns and "r_flow" in df.columns) else TAG)
    out_col = f"out_{eff_tag}"
    if out_col in s.columns:
        s = s[s[out_col] != "SKIP"]
        if s.empty:
            return s
    pk = cfg.poi_kind
    if pk in ("sfp_sweep", "key_liquidity_sfp"):
        if "tol" not in s.columns:
            return s.iloc[0:0]
        tol_col = s["tol"].astype(float)
        s = s[(tol_col < 0) | np.isclose(tol_col, float(p["eqh_tolerance_atr"]))]
        if s.empty:
            return s
        min_sc = max(_effective_l2_min_score(cfg.symbol), float(cfg.min_pool_score or 0.0))
        s = _filter_l2_by_plan_score(s, symbol=cfg.symbol, min_score=min_sc)
        if s.empty:
            return s
        min_pen = max(MIN_SWEEP_PENETRATION_ATR, float(cfg.min_penetration_atr))
        s = s[
            (s["pen_atr"] >= min_pen)
            & (s["pen_atr"] <= float(p["max_penetration_atr"]))
            & ((s["wick_ratio"] >= float(p["min_wick_body_ratio"])) | (s["wick_range"] >= 0.35))
        ]
        if s.empty:
            return s
        sort_cols = ["entry_time"] + (["pool_score"] if "pool_score" in s.columns else []) + ["priority", "wick_abs"]
        asc_flags = [True] + ([False] if "pool_score" in s.columns else []) + [True, False]
        return s.sort_values(sort_cols, ascending=asc_flags).drop_duplicates("entry_time")

    if pk == "swing_sweep_div":
        min_pen = float(cfg.min_penetration_atr)
        s = s[
            (s["pen_atr"] >= min_pen)
            & (s["pen_atr"] <= float(p["max_penetration_atr"]))
            & ((s["wick_ratio"] >= float(p["min_wick_body_ratio"])) | (s["wick_range"] >= 0.35))
        ]
        if s.empty:
            return s
        if "div_valid" in s.columns:
            s = s[s["div_valid"].eq(True)]
            if s.empty:
                return s
        if "rsi_diff_abs" in s.columns and "side" in s.columns:
            s = s.sort_values(["entry_time", "side", "pivot_rank"], ascending=[True, True, True]).drop_duplicates(["entry_time", "side"])
            return s.sort_values(["entry_time", "rsi_diff_abs", "pivot_rank"], ascending=[True, False, True]).drop_duplicates("entry_time")
        return s.sort_values(["entry_time", "pivot_rank"], ascending=[True, True]).drop_duplicates("entry_time")

    if pk == "liq_flip_retest":
        if "mss_ratio" not in s.columns:
            return s.iloc[0:0]
        max_pen_f = float(p["max_penetration_atr"])
        mid_col = s["mid_deep_atr"] if "mid_deep_atr" in s.columns else s["pen_atr"]
        return (
            s[
                s["mss_ratio"].notna()
                & (s["mss_ratio"] >= float(p["displacement_mult"]))
                & (s["pen_atr"] <= max_pen_f)
                & (mid_col <= max_pen_f)
            ]
            .sort_values("entry_time")
            .drop_duplicates("entry_time")
        )

    if pk == "ict_2022":
        s = _dedupe_nonempty_col(s.sort_values("entry_time"), "zone_id")
        return s.drop_duplicates("entry_time")

    if pk == "range_mean_reversion":
        return s.sort_values("entry_time").drop_duplicates("entry_time")

    if "mss_ratio" not in s.columns:
        return s.iloc[0:0]
    s = s[s["mss_ratio"].notna() & (s["mss_ratio"] >= float(p["displacement_mult"]))].sort_values("entry_time")
    if s.empty:
        return s
    if pk == "silver_bullet":
        s = _dedupe_nonempty_col(s, "zone_id")
        s = _dedupe_nonempty_col(s, "sb_window_id")
        return s.drop_duplicates("entry_time")
    if pk == "ote_confluence":
        s = _dedupe_nonempty_col(s, "zone_id")
        return s.drop_duplicates("entry_time")
    return s


def evaluate_specialized_flow(
    df: pd.DataFrame,
    cfg,
    p: dict,
    mid: pd.Timestamp | None,
    holdout_start: pd.Timestamp | None = None,
    *,
    tag: str | None = None,
) -> tuple[dict, pd.DataFrame]:
    tag_col = tag if tag is not None else ("flow" if ("out_flow" in df.columns and "r_flow" in df.columns) else TAG)
    ev = specialized_flow_events(df, cfg, p, tag=tag_col)
    chosen = greedy(ev, tag=tag_col)
    return metrics(chosen, mid, holdout_start=holdout_start, tag=tag_col), chosen


def decide_specialized_flow(
    cfg,
    name: str,
    live_val: float,
    table: dict[float, dict],
    coverage_ok: bool,
    min_cov_days: float,
    cooldown_since: str | None,
) -> dict:
    fid = cfg.flow_id.upper()
    limit = RULES["step_limit"][name]
    min_flow_n = int(RULES.get("min_flow_trades", 8))
    min_flow_dexp = float(RULES.get("min_delta_flow_exp_r", 0.15))

    result = {
        "param": name,
        "flow": fid,
        "live": live_val,
        "decision": "keep",
        "to": None,
        "delta_exp_r": 0.0,
        "delta_flow_exp_r": None,
        "delta_sum_r": 0.0,
        "affected_trades": 0,
        "trigger_mode": "standard",
        "reason": "",
        "failed": [],
        "cli": None,
    }
    if not table:
        result["reason"] = "không có bảng dữ liệu để đánh giá."
        return result
    vals = sorted(table)
    live_key = nearest(vals, live_val)
    cur = table[live_key]
    if not coverage_ok:
        result["reason"] = f"Độ phủ cửa sổ < {min_cov_days} ngày giao dịch."
        return result
    if cooldown_since is not None:
        result["decision"] = "cooldown"
        result["reason"] = f"Cooldown {RULES['cooldown_days']} ngày (đã đổi lúc {cooldown_since})."
        return result

    best, best_score, best_delta, best_dsum, best_aff = None, -math.inf, -math.inf, 0.0, 0
    best_mode = "standard"
    near, near_failed, near_score, near_delta = None, [], -math.inf, -math.inf
    tol_h = RULES["half_tolerance_r"]
    block_creep_on = bool(RULES.get("block_creeping_sl_candidates", True))
    recovery_on = bool(RULES.get("enable_sl_decay_recovery", True))
    tail_drop_req = float(RULES.get("decay_recovery_min_tail_sl_drop_pct", 15.0))
    cur_drift = _extract_drift_info(cur)
    live_creeping = bool(cur_drift.get("alert", False))

    for i, v in enumerate(vals):
        if v == live_key or abs(v - live_key) > limit + 1e-9:
            continue
        m = table[v]
        delta = m["exp"] - cur["exp"]
        dsum = m["sum_r"] - cur["sum_r"]
        affected, better_days, worse_days = _paired_stats(cur, m)
        neighbors = [table[vals[j]]["exp"] for j in (i - 1, i + 1) if 0 <= j < len(vals) and table[vals[j]]["n"] > 0]

        sample_ok = m["n"] >= min_flow_n
        exp_ok = (delta >= min_flow_dexp) or (m["n"] >= RULES["min_trades"] and delta >= RULES["min_delta_exp_r"])
        neighbor_ok = bool(neighbors) and float(np.mean(neighbors)) >= cur["exp"]
        score = (float(m["train_exp"]) - float(cur["train_exp"])) if ("train_exp" in m and "train_exp" in cur) else delta

        checks = {
            f"n>={min_flow_n} (={m['n']})": sample_ok,
            f"lệnh đổi>={RULES['min_affected_trades']} (={affected})": affected >= RULES["min_affected_trades"],
            f"Δexp>={min_flow_dexp}R (={delta:+.2f}R)": exp_ok,
            f"ΔΣR>={RULES['min_delta_sum_r']}R (={dsum:+.2f})": dsum >= RULES["min_delta_sum_r"],
            "ổn định 2 nửa cửa sổ": (
                not math.isnan(m["h1"]) and not math.isnan(m["h2"])
                and not math.isnan(cur["h1"]) and not math.isnan(cur["h2"])
                and m["h1"] >= cur["h1"] - tol_h and m["h2"] >= cur["h2"] - tol_h
            ),
            f"ngày cải thiện>={RULES['min_better_days']} & >xấu ({better_days}+/{worse_days}-)": (
                better_days >= RULES["min_better_days"] and better_days > worse_days
            ),
            "không đỉnh nhọn (lân cận >= live)": neighbor_ok,
        }
        if "oos_n" in m and "oos_n" in cur:
            oos_n_ok = int(m["oos_n"]) >= 2 and int(cur["oos_n"]) >= 2
            oos_ok = oos_n_ok and (float(m["oos_exp"]) >= float(cur["oos_exp"]) - tol_h)
            oos_lbl = (
                f"ngoài mẫu Holdout 30% (OOS n={m['oos_n']}/{cur['oos_n']}, "
                f"{float(m['oos_exp']):+.2f}R vs live {float(cur['oos_exp']):+.2f}R)"
                if oos_n_ok
                else f"ngoài mẫu Holdout 30% OOS>=2 (m={m['oos_n']}, live={cur['oos_n']} — chưa đủ bằng chứng)"
            )
            checks[oos_lbl] = oos_ok
        cand_drift = _extract_drift_info(m)
        if block_creep_on and ("sl_drift" in m or "sl_drift" in cur):
            creep_gate_ok = (not bool(cand_drift.get("alert", False))) or _candidate_clears_or_improves_creep(
                cur_drift, cand_drift, tail_drop_req
            )
            checks[
                f"không trượt SL cuối kỳ ({cand_drift.get('drift_status', 'STABLE')}, tail={float(cand_drift.get('tail_sl_pct', 0.0)):.0f}%)"
            ] = creep_gate_ok

        failed = [k for k, ok in checks.items() if not ok]
        cand_mode = "standard"
        if failed and recovery_on and live_creeping:
            rec_min_dexp = float(RULES.get("decay_recovery_min_specialized_delta_exp_r", 0.06))
            rec_min_dsum = float(RULES.get("decay_recovery_min_delta_sum_r", 0.75))
            rec_min_aff = int(RULES.get("decay_recovery_min_affected_trades", 2))
            rec_h2_gain = float(RULES.get("decay_recovery_min_h2_gain_r", 0.08))
            rec_h1_drop = float(RULES.get("decay_recovery_max_h1_drop_r", 0.15))
            rec_oos_exp_gain = float(RULES.get("decay_recovery_min_oos_exp_gain_r", 0.10))
            rec_oos_sum_gain = float(RULES.get("decay_recovery_min_oos_sum_gain_r", 0.60))
            rec_oos_ok = (
                "oos_n" in m
                and "oos_n" in cur
                and int(m["oos_n"]) >= 2
                and int(cur["oos_n"]) >= 2
                and float(m["oos_exp"]) >= float(cur["oos_exp"]) + rec_oos_exp_gain
                and float(m.get("oos_sum_r", 0.0)) >= float(cur.get("oos_sum_r", 0.0)) + rec_oos_sum_gain
            )
            rec_checks = {
                f"n>={min_flow_n} (={m['n']})": sample_ok,
                f"lệnh đổi phục hồi>={rec_min_aff} (={affected})": affected >= rec_min_aff,
                f"Δexp phục hồi>={rec_min_dexp}R (={delta:+.2f}R)": delta >= rec_min_dexp,
                f"ΔΣR phục hồi>={rec_min_dsum}R (={dsum:+.2f})": dsum >= rec_min_dsum,
                "hạ nhiệt SL tăng dần cuối kỳ": _candidate_clears_or_improves_creep(cur_drift, cand_drift, tail_drop_req),
                "phục hồi nửa sau & giữ nửa đầu": (
                    not math.isnan(m["h1"]) and not math.isnan(m["h2"])
                    and not math.isnan(cur["h1"]) and not math.isnan(cur["h2"])
                    and m["h1"] >= cur["h1"] - rec_h1_drop
                    and m["h2"] >= cur["h2"] + rec_h2_gain
                ),
                f"ngày cải thiện>={RULES['min_better_days']} & >xấu ({better_days}+/{worse_days}-)": (
                    better_days >= RULES["min_better_days"] and better_days > worse_days
                ),
                "không đỉnh nhọn (lân cận >= live)": neighbor_ok,
                "Holdout OOS 30% phục hồi dương rõ": rec_oos_ok,
            }
            rec_failed = [k for k, ok in rec_checks.items() if not ok]
            if not rec_failed:
                failed = []
                cand_mode = "decay_recovery"
                tail_gain = (float(cur_drift.get("tail_sl_pct", 0.0)) - float(cand_drift.get("tail_sl_pct", 0.0))) / 100.0
                score = score + 0.5 * tail_gain

        if not failed:
            if score > best_score:
                best, best_score, best_delta, best_dsum, best_aff = v, score, delta, dsum, affected
                best_mode = cand_mode
        elif score > near_score:
            near, near_failed, near_score, near_delta = v, failed, score, delta

    if best is not None:
        m_best = table[best]
        best_drift = _extract_drift_info(m_best)
        val_fmt = int(best) if name == "swing_left" else best
        mode_prefix = (
            f"[KHẮC PHỤC SL TĂNG DẦN: Tail SL {float(cur_drift.get('tail_sl_pct', 0.0)):.0f}%→{float(best_drift.get('tail_sl_pct', 0.0)):.0f}%] "
            if best_mode == "decay_recovery"
            else ""
        )
        result.update(
            decision="change",
            to=val_fmt,
            delta_exp_r=round(best_delta, 3),
            delta_flow_exp_r=round(best_delta, 3),
            delta_sum_r=round(best_dsum, 2),
            affected_trades=best_aff,
            trigger_mode=best_mode,
            reason=(
                f"{mode_prefix}vượt mọi cổng (n={m_best['n']}, đổi {best_aff} lệnh, "
                f"exp {cur['exp']:+.2f}R → {m_best['exp']:+.2f}R, ΣR {cur['sum_r']:+.2f} → {m_best['sum_r']:+.2f})"
            ),
            cli=f"--flow {fid} {CLI_FLAG[name]} {val_fmt}",
        )
    else:
        result["failed"] = near_failed
        result["reason"] = (
            f"giữ nguyên; ứng viên gần nhất {near} (Δexp {near_delta:+.2f}R) trượt: {near_failed}"
            if near is not None
            else "giữ nguyên; không có giá trị lân cận nào trong biên bước cho phép"
        )
    return result


def select_single_flow_change(decisions: dict[str, dict], flow_id: str) -> None:
    eligible = sorted(
        [d for d in decisions.values() if d.get("decision") == "change"],
        key=lambda d: -float(d.get("delta_exp_r", 0.0)),
    )
    for idx, d in enumerate(eligible):
        if idx >= 1:
            d["decision"] = "deferred"
            d["reason"] += f" — HOÃN: tối đa 1 tham số/luồng {flow_id} mỗi lần chạy."
            d["cli"] = None


def specialized_param_table_md(name: str, live_val: float, table: dict[float, dict]) -> str:
    vals = sorted(table)
    live_key = nearest(vals, live_val)
    cur = table[live_key]
    has_oos = "oos_n" in cur
    has_drift = "sl_drift" in cur
    rows = []
    for v in vals:
        m = table[v]
        tag = "👉 live" if v == live_key else ""
        aff, b_days, w_days = _paired_stats(cur, m)
        v_disp = int(v) if name == "swing_left" else v
        row_items = [
            v_disp, tag, m["n"], f"{aff} ({b_days}+/{w_days}-)",
            fmt(m["wr"], 1), fmt(m["pf"]), fmt(m["exp"]),
            fmt(m["h1"]), fmt(m["h2"]), fmt(m["sum_r"]), fmt(m["max_dd"]),
        ]
        if has_oos:
            row_items.append(f"{m['oos_n']} / {fmt(m['oos_exp'])}R")
        if has_drift and isinstance(m.get("sl_drift"), dict):
            row_items.append(format_sl_drift_badge(m["sl_drift"]))
        rows.append(row_items)
    hdrs = [name, "", "n", "đổi (ngày +/-)", "WR%", "PF", "exp R", "1/2 đầu", "1/2 sau", "ΣR", "maxDD R"]
    if has_oos:
        hdrs.append("OOS 30% (n/exp)")
    if has_drift:
        hdrs.append("SL Drift")
    return md_table(hdrs, rows)


def analyze_specialized_flow(cfg, base_days: int, cooldowns: dict[tuple[str, str], str]) -> tuple[str, dict]:
    fid = cfg.flow_id.upper()
    symbol = cfg.symbol
    tunable = FLOW_TUNABLE_PARAMS_BY_POI.get(cfg.poi_kind, ("displacement_mult",))
    exp_days = specialized_flow_window_days(cfg.trigger_tf, base_days)
    min_cov = min_trading_days_for_window(exp_days)
    if not cfg.enabled:
        return (
            f"### {symbol} [{fid}] — {cfg.name}\n_Luồng đang tắt (`enabled=False`) — bỏ qua quét tham số._\n",
            {
                "flow_id": fid, "symbol": symbol, "poi_kind": cfg.poi_kind,
                "enabled": False, "status": "disabled", "window_days": exp_days,
                "min_trading_days": min_cov, "trading_days": 0.0, "coverage_ok": True,
                "decisions": {}, "apply": [],
            },
        )

    meta = read_json(flow_meta_path(fid))
    d_path = flow_dataset_path(fid)
    if not meta:
        return (
            f"### {symbol} [{fid}] — {cfg.name}\n_Chưa có dataset `{d_path.name}` — chạy `scripts/tuning_run.py`._\n",
            {
                "flow_id": fid, "symbol": symbol, "poi_kind": cfg.poi_kind,
                "enabled": True, "status": "no_dataset", "window_days": exp_days,
                "min_trading_days": min_cov, "trading_days": 0.0, "coverage_ok": False,
                "decisions": {}, "apply": [],
            },
        )

    flow_days = int(meta.get("window_days", exp_days))
    min_cov = min_trading_days_for_window(flow_days)
    trading_days = float(meta.get("trading_days", 0.0))
    bars_win = int(meta.get("bars_trigger_window", 0))
    coverage_ok = (trading_days >= min_cov) and (bars_win > 0)

    df = pd.read_parquet(d_path) if d_path.exists() else pd.DataFrame()
    if not df.empty and "entry_time" in df.columns:
        df = df.assign(entry_time=pd.to_datetime(df["entry_time"], utc=True, errors="coerce"))
        df = df[df["entry_time"].notna()].reset_index(drop=True)
    if not df.empty:
        max_dt = _parse_ts_or(meta.get("eval_last"), df["entry_time"].max())
        df = df[df["entry_time"] >= max_dt - pd.Timedelta(days=flow_days)].reset_index(drop=True)

    if df.empty:
        if bars_win <= 0:
            return (
                f"### {symbol} [{fid}] — {cfg.name}\n_Thiếu nến Trigger trong cửa sổ {flow_days} ngày._\n",
                {
                    "flow_id": fid, "symbol": symbol, "poi_kind": cfg.poi_kind,
                    "enabled": True, "status": "empty", "window_days": flow_days,
                    "min_trading_days": min_cov, "trading_days": trading_days, "coverage_ok": False,
                    "decisions": {}, "apply": [],
                },
            )
        zero_decisions = {
            nm: {
                "param": nm, "flow": fid, "live": getattr(cfg, nm),
                "decision": "keep", "to": None, "delta_exp_r": 0.0, "delta_flow_exp_r": None,
                "delta_sum_r": 0.0, "affected_trades": 0,
                "reason": f"0 ứng viên khớp điều kiện cấu trúc {cfg.poi_kind} trong {flow_days}d — giữ nguyên.",
                "failed": [f"n>={RULES.get('min_flow_trades', 8)} (=0)"], "cli": None,
            }
            for nm in tunable
            if nm in CLI_FLAG
        }
        return (
            f"### {symbol} [{fid}] — {cfg.name} (Cửa sổ {flow_days}d | {trading_days}d giao dịch)\n"
            f"- Không phát sinh ứng viên `{cfg.poi_kind}` trong {flow_days} ngày ({bars_win} nến {cfg.trigger_tf}) → **KEEP 100%**.\n",
            {
                "flow_id": fid, "symbol": symbol, "poi_kind": cfg.poi_kind,
                "enabled": True, "status": "ok", "window_days": flow_days,
                "builder_version": meta.get("signature", {}).get("builder"),
                "min_trading_days": min_cov, "trading_days": trading_days, "coverage_ok": coverage_ok,
                "baseline": {"n": 0, "exp": 0.0, "sum_r": 0.0, "wr": 0.0, "pf": 0.0},
                "decisions": zero_decisions, "apply": [],
            },
        )

    sls = sorted(df["swing_left"].dropna().unique()) if "swing_left" in df.columns else []
    tols = sorted(set(meta.get("tols_evaluated", [round(float(cfg.eqh_tolerance_atr), 3)])) | {round(float(cfg.eqh_tolerance_atr), 3)})
    sl_live = int(nearest([float(s) for s in sls], float(cfg.swing_left))) if sls else int(cfg.swing_left)
    tol_live = float(nearest([float(t) for t in tols], float(cfg.eqh_tolerance_atr)))
    eval_first_dt = _parse_ts_or(meta.get("eval_first"), df["entry_time"].min())
    eval_last_dt = _parse_ts_or(meta.get("eval_last"), df["entry_time"].max())
    t_min = min(eval_first_dt, df["entry_time"].min())
    t_max = max(eval_last_dt, df["entry_time"].max())
    mid = t_min + (t_max - t_min) / 2
    holdout_start = t_min + (t_max - t_min) * 0.70

    base_p = {
        "swing_left": sl_live,
        "displacement_mult": float(cfg.displacement_mult),
        "max_penetration_atr": float(cfg.max_penetration_atr),
        "min_wick_body_ratio": float(cfg.min_wick_body_ratio),
        "eqh_tolerance_atr": tol_live,
    }
    base_m, _ = evaluate_specialized_flow(df, cfg, base_p, mid, holdout_start=holdout_start)
    mode_badge = "LIVE MT5" if cfg.live_mode else "PAPER"
    lines = [
        f"### {symbol} [{fid}] — {cfg.name} (`{mode_badge}` | Cửa sổ {flow_days}d)",
        f"- Dữ liệu {flow_days}d: `{str(meta.get('eval_first',''))[:16]}` → `{str(meta.get('eval_last',''))[:16]}` UTC "
        f"(**{trading_days}d giao dịch** / yêu cầu >= {min_cov}d, {bars_win} nến {cfg.trigger_tf}), {len(df)} ứng viên. "
        f"TF: `{cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf}` | R:R=`{cfg.primary_rr}R`.",
        f"- **Holdout (Zero-Leakage):** Train 70% (n={base_m.get('train_n', 0)}, exp={fmt(base_m.get('train_exp', 0.0))}R) | "
        f"**Holdout OOS 30%** (n={base_m.get('oos_n', 0)}, exp={fmt(base_m.get('oos_exp', 0.0))}R).",
        f"- **Baseline {flow_days}d:** n={base_m['n']}, WR={fmt(base_m['wr'], 1)}%, PF={fmt(base_m['pf'])}, "
        f"exp={fmt(base_m['exp'])}R, ΣR={fmt(base_m['sum_r'])}, maxDD={fmt(base_m['max_dd'])}R | "
        f"**SL Drift:** {format_sl_drift_badge(base_m['sl_drift'])}.",
    ]
    if not coverage_ok:
        lines.append(f"- ⚠️ Độ phủ {trading_days}d < {min_cov}d → KHÓA mọi đề xuất đổi tham số của {fid}.")

    decisions: dict[str, dict] = {}
    for name in tunable:
        if name not in CLI_FLAG or name not in RULES.get("step_limit", {}):
            continue
        live_val = sl_live if name == "swing_left" else (tol_live if name == "eqh_tolerance_atr" else float(getattr(cfg, name)))
        values = grid_for(name, live_val, meta)
        table = {}
        for v in values:
            p = dict(base_p)
            p[name] = int(v) if name == "swing_left" else v
            table[v] = evaluate_specialized_flow(df, cfg, p, mid, holdout_start=holdout_start)[0]
        cd = cooldowns.get((f"{symbol.upper()}:{fid}", name))
        decisions[name] = decide_specialized_flow(cfg, name, float(live_val), table, coverage_ok, min_cov, cd)
        lines.append(f"\n#### Quét `{name}` cho `{fid}`\n" + specialized_param_table_md(name, float(live_val), table))
        d = decisions[name]
        lines.append(
            f"→ **{d['decision'].upper()}**"
            + (f" `{d['live']} → {d['to']}`" if d["decision"] == "change" else "")
            + f": {d['reason']}"
        )

    select_single_flow_change(decisions, fid)
    clean_base = {
        k: (None if isinstance(v, float) and (math.isnan(v) or math.isinf(v)) else v)
        for k, v in base_m.items()
        if k not in ("trade_keys", "daily_r")
    }
    summary = {
        "flow_id": fid,
        "symbol": symbol,
        "name": cfg.name,
        "poi_kind": cfg.poi_kind,
        "enabled": True,
        "live_mode": bool(cfg.live_mode),
        "status": "ok",
        "builder_version": meta.get("signature", {}).get("builder"),
        "window_days": flow_days,
        "min_trading_days": min_cov,
        "trading_days": trading_days,
        "coverage_ok": coverage_ok,
        "holdout_window": {
            "train_start_utc": t_min.isoformat(),
            "holdout_start_utc": holdout_start.isoformat(),
            "end_utc": t_max.isoformat(),
            "train_fraction": 0.70,
        },
        "baseline": clean_base,
        "decisions": decisions,
        "apply": [
            {
                "symbol": symbol,
                "is_specialized": True,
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


def analyze_symbol(symbol: str, days: int, cooldowns: dict[tuple[str, str], str]) -> tuple[str, dict]:
    meta = read_json(meta_path(symbol))
    path = dataset_path(symbol)
    legacy_l1_on, legacy_l2_on, delegated_core_fids = undelegated_legacy_core_slots(symbol)
    specialized_only = (not legacy_l1_on) and (not legacy_l2_on)
    if specialized_only:
        if not meta:
            return (
                f"## {symbol}\n_Chưa có dataset — chạy `scripts/tuning_run.py`._\n",
                {
                    "symbol": symbol,
                    "status": "no_dataset",
                    "specialized_only": True,
                    "delegated_core_flows": delegated_core_fids,
                    "decisions": {},
                    "apply": [],
                },
            )
        trading_days = float(meta.get("trading_days", meta.get("span_days", 0.0)))
        coverage_ok = trading_days >= RULES["min_trading_days"]
        builder_ver = meta.get("signature", {}).get("builder")
        delegated_note = (
            f"đã ủy quyền 100% sang luồng hợp nhất `{', '.join(delegated_core_fids)}`"
            if delegated_core_fids
            else "tắt `L1` & `L2`"
        )
        return (
            f"## {symbol}\n- Mã chạy theo kiến trúc 34 luồng hợp nhất ({delegated_note}; chi tiết xem mục Luồng Chuyên biệt bên dưới). Độ phủ `{trading_days}d` giao dịch.\n",
            {
                "symbol": symbol,
                "status": "ok",
                "specialized_only": True,
                "delegated_core_flows": delegated_core_fids,
                "trading_days": trading_days,
                "coverage_ok": coverage_ok,
                "builder_version": builder_ver,
                "decisions": {},
                "apply": [],
            },
        )
    if not meta:
        return f"## {symbol}\n_Chưa có dataset — chạy `scripts/tuning_run.py`._\n", {"symbol": symbol, "status": "no_dataset"}
    builder_ver = meta.get("signature", {}).get("builder")
    df = pd.read_parquet(path) if path.exists() else pd.DataFrame()
    if not df.empty and "entry_time" in df.columns:
        df = df.assign(entry_time=pd.to_datetime(df["entry_time"], utc=True, errors="coerce"))
        df = df[df["entry_time"].notna()].reset_index(drop=True)
    live = dict(meta["live_params"])
    try:
        live.update(load_live_params(symbol))
    except Exception:
        pass
    if not df.empty:
        max_dt = _parse_ts_or(meta.get("eval_last"), df["entry_time"].max())
        df = df[df["entry_time"] >= max_dt - pd.Timedelta(days=days)].reset_index(drop=True)

    trading_days = float(meta.get("trading_days", meta.get("span_days", 0.0)))
    eval_span = float(meta.get("eval_span_days", meta.get("span_days", 0.0)))
    bars_win_sym = int(meta.get("bars_trigger_window", meta.get("bars_trigger", 0)))
    coverage_ok = trading_days >= RULES["min_trading_days"] and bars_win_sym > 0
    if df.empty:
        if bars_win_sym <= 0:
            return f"## {symbol}\n_Dataset rỗng trong cửa sổ {days} ngày._\n", {"symbol": symbol, "status": "empty"}
        zero_decs = {
            nm: {
                "param": nm, "flow": PARAM_FLOW[nm], "live": live.get(nm),
                "decision": "keep", "to": None, "delta_exp_r": 0.0, "delta_flow_exp_r": None,
                "delta_sum_r": 0.0, "affected_trades": 0,
                "reason": f"0 ứng viên trong {days}d ({bars_win_sym} nến {live.get('trigger_tf')}) — giữ nguyên.",
                "failed": [f"n>={RULES.get('min_trades', 12)} (=0)"], "cli": None,
            }
            for nm in CLI_FLAG
            if nm in RULES.get("step_limit", {})
        }
        return (
            f"## {symbol}\n- Cửa sổ {days} ngày ({trading_days}d giao dịch, {bars_win_sym} nến {live.get('trigger_tf')}): 0 ứng viên → **KEEP 100%**.\n",
            {
                "symbol": symbol,
                "status": "ok",
                "builder_version": builder_ver,
                "window_days": days,
                "trading_days": trading_days,
                "coverage_ok": coverage_ok,
                "baseline": {"n": 0, "n_l1": 0, "n_l2": 0, "exp": 0.0, "sum_r": 0.0, "wr": 0.0, "pf": 0.0},
                "decisions": zero_decs,
                "apply": [],
            },
        )

    sls = sorted(df["swing_left"].dropna().unique()) if "swing_left" in df.columns else []
    tols = sorted(set(meta.get("tols_evaluated", [0.08, 0.10, 0.12, 0.16])) | {round(live["eqh_tolerance_atr"], 3)})
    live["_sl"] = int(nearest([float(s) for s in sls], live["swing_left"])) if sls else int(live["swing_left"])
    raw_l2_sl = live.get("l2_swing_left", live["swing_left"])
    live["_l2_sl"] = int(nearest([float(s) for s in sls], raw_l2_sl)) if sls else int(raw_l2_sl)
    live["_tol"] = float(nearest([float(t) for t in tols], live["eqh_tolerance_atr"]))
    t_min, t_max = df["entry_time"].min(), df["entry_time"].max()
    mid = t_min + (t_max - t_min) / 2
    holdout_start = t_min + (t_max - t_min) * 0.70
    base_params = {
        "swing_left": live["_sl"],
        "l2_swing_left": live["_l2_sl"],
        "l2_min_pool_score": live.get("l2_min_pool_score"),
        "displacement_mult": live["displacement_mult"],
        "max_penetration_atr": live["max_penetration_atr"],
        "min_wick_body_ratio": live["min_wick_body_ratio"],
        "eqh_tolerance_atr": live["_tol"],
    }
    base_m, base_chosen = evaluate(df, base_params, mid, symbol=symbol, holdout_start=holdout_start)

    sprof_rep = get_symbol_profile(symbol)
    flow_mode_lbl = (
        "Chuyên biệt L2 Sniper"
        if is_forex_l2_only_symbol(symbol)
        else ("Chuyên biệt L1 Strong OB" if (sprof_rep is not None and not bool(sprof_rep.enable_luong_2)) else "Ghép L1+L2")
    )
    lines = [
        f"## {symbol}",
        f"- Cửa sổ {days} ngày: `{str(meta.get('eval_first',''))[:16]}` → `{str(meta.get('eval_last',''))[:16]}` UTC "
        f"(span {eval_span}d lịch / **{trading_days}d giao dịch**, {meta.get('bars_trigger_window', meta.get('bars_trigger', 0))} nến "
        f"{live['trigger_tf']}), {len(df)} ứng viên. TF: {live['trigger_tf']}/{live['setup_tf']}/{live['macro_tf']}.",
        f"- **Phân tách Holdout (Zero-Leakage):** Train 70% đầu (`< {holdout_start:%Y-%m-%d %H:%M} UTC`: n={base_m.get('train_n', 0)}, exp={fmt(base_m.get('train_exp', 0.0))}R) | "
        f"**Holdout OOS 30% cuối** (`>= {holdout_start:%Y-%m-%d %H:%M} UTC`, không tham gia chọn tham số: n={base_m.get('oos_n', 0)}, exp={fmt(base_m.get('oos_exp', 0.0))}R).",
        f"- Tham số live: `disp={live['displacement_mult']}`, `buffer={live['buffer_atr_mult']}`, `swing_left={live['swing_left']}`, "
        f"`max_pen={live['max_penetration_atr']}`, `min_wick={live['min_wick_body_ratio']}`, `eqh_tol={live['eqh_tolerance_atr']}`.",
        f"- **Baseline {days}d ({flow_mode_lbl}, R:R={PRIMARY_RR}R):** n={base_m['n']} (L1={base_m['n_l1']}, L2={base_m['n_l2']}), "
        f"WR={fmt(base_m['wr'], 1)}%, PF={fmt(base_m['pf'])}, exp={fmt(base_m['exp'])}R, ΣR={fmt(base_m['sum_r'])} | "
        f"Riêng L1: WR={fmt(base_m['wr_l1'],1)}%, exp={fmt(base_m['exp_l1'])}R | "
        f"Riêng L2: WR={fmt(base_m['wr_l2'],1)}%, exp={fmt(base_m['exp_l2'])}R | "
        f"**SL Drift:** {format_sl_drift_badge(base_m['sl_drift'])}.",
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
            table[v] = evaluate(df, p, mid, symbol=symbol, holdout_start=holdout_start)[0]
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
        "builder_version": builder_ver,
        "window_days": days,
        "trading_days": trading_days,
        "coverage_ok": coverage_ok,
        "holdout_window": {
            "train_start_utc": t_min.isoformat(),
            "holdout_start_utc": holdout_start.isoformat(),
            "end_utc": t_max.isoformat(),
            "train_fraction": 0.70,
        },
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
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    parser = argparse.ArgumentParser(description="Báo cáo & khuyến nghị tinh chỉnh tham số SMC Hybrid (Luồng 1 + Luồng 2, 2 tuần).")
    parser.add_argument("--symbols", default=",".join(LIVE_SYMBOLS))
    parser.add_argument("--days", type=int, default=DEFAULT_WINDOW_DAYS)
    args = parser.parse_args()
    if int(args.days) <= 0:
        print(f"[!] --days phải > 0 (nhận {args.days}).", file=sys.stderr)
        return 1

    now = datetime.now(timezone.utc)
    cooldowns = active_cooldowns(now)
    sym_list: list[str] = []
    seen_syms: set[str] = set()
    for raw_s in args.symbols.split(","):
        s = raw_s.strip()
        if s and s.upper() not in seen_syms:
            seen_syms.add(s.upper())
            sym_list.append(s)
    if not sym_list:
        print("[!] Danh sách --symbols rỗng.", file=sys.stderr)
        return 1
    spec_cfgs_by_sym = {sym: load_specialized_flow_configs(sym) for sym in sym_list}
    spec_cfgs_all = [c for sym in sym_list for c in spec_cfgs_by_sym[sym]]
    provenance = {
        "run_id": f"tune_{now:%Y%m%dT%H%M%SZ}",
        "generated_at_utc": now.isoformat(),
        "git_commit": _git_commit_short(ROOT),
        "active_roster": list(LIVE_SYMBOLS),
        "symbols_analyzed": sym_list,
        "specialized_flows_analyzed": [c.flow_id for c in spec_cfgs_all if c.enabled],
        "builder_version": BUILDER_VERSION,
        "window_days": args.days,
        "cli_args": f"scripts/tuning_report.py --symbols {args.symbols} --days {args.days}",
    }
    md = [
        f"# BÁO CÁO TINH CHỈNH THAM SỐ SMC HYBRID — TOÀN ĐỘI HÌNH 34 LUỒNG ({args.days}D / 28D) — {now:%Y-%m-%d %H:%M} UTC",
        f"- **Provenance:** `run_id={provenance['run_id']}` | `commit={provenance['git_commit']}` | "
        f"`roster={','.join(LIVE_SYMBOLS)}` | `specialized={','.join(provenance['specialized_flows_analyzed']) or 'none'}` | "
        f"`builder_v={BUILDER_VERSION}` | `cli={provenance['cli_args']}`\n"
        f"Mô phỏng 1:1 toàn bộ 34 cá thể luồng ngang hàng trên 7 tài sản (`X1..X11`, `B1..B12`, `T1`, `O1..O3`, `E1..E3`, `G1,G2,G4`, `J1`; cửa sổ ngắn `{args.days}d` / khung >=15m `{specialized_flow_window_days('15min', args.days)}d`). "
        f"Mỗi luồng đánh giá theo đúng SL/TP động (`Rolling ATR_15m`)/BE/Barrier thực tế, 7 cổng cứng + Holdout OOS 30% + Cooldown 3 ngày.\n"
        f"Cổng quyết định cứng: `{json.dumps(RULES, ensure_ascii=False)}`\n",
        "## Theo dõi vận hành live (journal + lịch sử đổi tham số)\n" + live_sections_md(args.days) + "\n",
    ]
    all_summary = {
        "generated_at": now.isoformat(),
        "provenance": provenance,
        "rules": RULES,
        "symbols": {},
        "specialized_flows": {},
        "apply": [],
    }
    for sym in sym_list:
        text, summ = analyze_symbol(sym, args.days, cooldowns)
        md.append(text)
        all_summary["symbols"][sym] = summ
        all_summary["apply"].extend(summ.get("apply", []))
        for f_cfg in spec_cfgs_by_sym[sym]:
            f_text, f_summ = analyze_specialized_flow(f_cfg, args.days, cooldowns)
            md.append(f_text)
            all_summary["specialized_flows"][f_cfg.flow_id.upper()] = f_summ
            all_summary["apply"].extend(f_summ.get("apply", []))

    apply_lines = ["## TỔNG HỢP LỆNH ĐƯỢC PHÉP ÁP DỤNG (ĐỘI HÌNH 34 LUỒNG)"]
    if all_summary["apply"]:
        for a in all_summary["apply"]:
            fl_tag = f"[{a.get('flow', 'ALL')}] "
            f_note = (
                f", Δexp_{a['flow']} {a['delta_flow_exp_r']:+.2f}R"
                if a.get("delta_flow_exp_r") is not None and not a.get("is_specialized")
                else ""
            )
            apply_lines.append(
                f"- **{a['symbol']}** {fl_tag}`{a['param']}` {a['live']} → {a['to']} "
                f"(đổi {a['affected_trades']} lệnh, Δexp {a['delta_exp_r']:+.2f}R{f_note}, ΔΣR {a['delta_sum_r']:+.2f}R): "
                f"`.venv\\Scripts\\python.exe scripts/update_smc_params.py --symbol {a['symbol']} {a['cli']}`"
            )
    else:
        apply_lines.append("- KHÔNG có thay đổi nào trên cả 34 luồng vượt đủ 7 cổng thống kê & Holdout OOS 30%. Giữ nguyên toàn bộ tham số hiện tại.")
    md.insert(2, "\n".join(apply_lines) + "\n")

    REPORTS_DIR.mkdir(exist_ok=True)
    text = "\n".join(md)
    atomic_write_text(REPORTS_DIR / f"tuning_report_{now:%Y-%m-%d}.md", text)
    atomic_write_text(REPORTS_DIR / "tuning_report_latest.md", text)
    atomic_write_text(
        RECOMMENDATIONS_PATH,
        json.dumps(all_summary, indent=2, ensure_ascii=False, default=str),
    )
    try:
        from app.routine_state import update_routine_context_state

        state_res = update_routine_context_state(
            updated_by="smc_param_tuning",
            extra_tuning={
                "window_days": args.days,
                "pending_recommendations": [
                    {
                        "symbol": a.get("symbol"),
                        "flow": a.get("flow"),
                        "param": a.get("param"),
                        "live": a.get("live"),
                        "to": a.get("to"),
                        "delta_exp_r": a.get("delta_exp_r"),
                    }
                    for a in all_summary.get("apply", [])
                ],
                "symbol_baselines_14d": {
                    sym: {
                        "n": (summ.get("baseline") or {}).get("n"),
                        "exp": (summ.get("baseline") or {}).get("exp"),
                        "sum_r": (summ.get("baseline") or {}).get("sum_r"),
                    }
                    for sym, summ in all_summary.get("symbols", {}).items()
                    if isinstance(summ, dict) and summ.get("status") == "ok"
                },
                "specialized_flow_baselines": {
                    fid: {
                        "symbol": fs.get("symbol"),
                        "window_days": fs.get("window_days"),
                        "n": (fs.get("baseline") or {}).get("n"),
                        "exp": (fs.get("baseline") or {}).get("exp"),
                        "sum_r": (fs.get("baseline") or {}).get("sum_r"),
                        "sl_drift_status": ((fs.get("baseline") or {}).get("sl_drift") or {}).get("drift_status"),
                    }
                    for fid, fs in all_summary.get("specialized_flows", {}).items()
                    if isinstance(fs, dict) and fs.get("status") == "ok"
                },
                "creeping_sl_alerts": [
                    *[
                        sym
                        for sym, summ in all_summary.get("symbols", {}).items()
                        if isinstance(summ, dict)
                        and (((summ.get("baseline") or {}).get("sl_drift") or {}).get("alert") is True)
                    ],
                    *[
                        f"{fs.get('symbol')}:{fid}"
                        for fid, fs in all_summary.get("specialized_flows", {}).items()
                        if isinstance(fs, dict)
                        and (((fs.get("baseline") or {}).get("sl_drift") or {}).get("alert") is True)
                    ],
                ],
            },
        )
        if not state_res.get("ok", False):
            print(
                f"[WARNING] Không cập nhật được routine_context_state.json: {state_res.get('error', 'unknown_error')}",
                file=sys.stderr,
            )
    except Exception as exc:
        print(f"[WARNING] Lỗi cập nhật routine_context_state.json: {exc}", file=sys.stderr)
    print("\n".join(apply_lines))
    print(f"\nBáo cáo: reports/tuning_report_latest.md\nJSON   : {RECOMMENDATIONS_PATH}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

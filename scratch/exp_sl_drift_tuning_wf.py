from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import argparse
import json
import math
from pathlib import Path
import subprocess
import sys
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.config import get_settings
from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS
from app.ohlcv_store import ParquetOHLCVStore
from app.sl_drift import compute_rolling_sl_drift
import tuning_build_dataset as tbd
import tuning_common as tc
import tuning_report as tr

SCRATCH_DIR = ROOT / "scratch" / "sl_drift_wf"
DS_DIR = SCRATCH_DIR / "datasets"


def _resample_ohlcv(base_df: pd.DataFrame, target_min: int) -> pd.DataFrame:
    if base_df.empty:
        return pd.DataFrame()
    rule = f"{target_min}min" if target_min < 60 else (f"{target_min // 60}h" if target_min % 60 == 0 else f"{target_min}min")
    df = base_df.copy()
    df["datetime"] = pd.to_datetime(df["datetime"], utc=True)
    df = df.sort_values("datetime").drop_duplicates("datetime", keep="last").set_index("datetime")
    agg: dict[str, str] = {"open": "first", "high": "max", "low": "min", "close": "last"}
    if "volume" in df.columns:
        agg["volume"] = "sum"
    out = df.resample(rule, label="left", closed="left").agg(agg).dropna(subset=["open", "high", "low", "close"]).reset_index()
    return out


def _make_backfilled_loader(orig_loader):
    def _wrapped(store: ParquetOHLCVStore, live_store: ParquetOHLCVStore, tf: str, key: str, symbol: str) -> pd.DataFrame:
        try:
            primary = orig_loader(store, live_store, tf, key, symbol)
        except Exception:
            primary = pd.DataFrame()
        tgt_min = tc.timeframe_minutes(tf)
        if tgt_min <= 5:
            return primary
        base_candidates = []
        for b_tf in ("3min", "5min", "15min", "30min"):
            b_min = tc.timeframe_minutes(b_tf)
            if b_min < tgt_min and (tgt_min % b_min == 0):
                try:
                    bdf = orig_loader(store, live_store, b_tf, key, symbol)
                    if not bdf.empty:
                        base_candidates.append(bdf)
                        break
                except Exception:
                    continue
        if not base_candidates:
            return primary
        resampled = _resample_ohlcv(base_candidates[0], tgt_min)
        if primary.empty:
            return resampled
        p_min = primary["datetime"].min()
        early = resampled[resampled["datetime"] < p_min]
        if early.empty:
            return primary
        merged = pd.concat([early, primary], ignore_index=True)
        return merged.drop_duplicates("datetime", keep="last").sort_values("datetime").reset_index(drop=True)

    return _wrapped


def _patch_tbd_paths_and_loader() -> None:
    tbd.DATASET_DIR = DS_DIR
    tbd.dataset_path = lambda sym: DS_DIR / f"{tc.clean_symbol(sym)}_signals.parquet"
    tbd.meta_path = lambda sym: DS_DIR / f"{tc.clean_symbol(sym)}_meta.json"
    tbd.flow_dataset_path = lambda fid: DS_DIR / f"FLOW_{fid.strip().upper()}_signals.parquet"
    tbd.flow_meta_path = lambda fid: DS_DIR / f"FLOW_{fid.strip().upper()}_meta.json"
    tbd._load_merged_tf = _make_backfilled_loader(tbd._load_merged_tf)

    orig_replay = tbd.replay

    def _smart_replay(symbol: str, params: dict, frames, swing_left: int, tols: list[float], emit_from: pd.Timestamp, *, flow_mode: str = "BOTH"):
        sprof = tc.get_symbol_profile(symbol)
        run_l1 = bool(sprof.enable_luong_1 if sprof is not None else (not tc.is_forex_l2_only_symbol(symbol)))
        run_l2 = bool(sprof.enable_luong_2 if sprof is not None else True)
        if flow_mode == "L1" and not run_l1:
            return [], {}
        if flow_mode == "L2" and not run_l2:
            return [], {}
        if flow_mode == "BOTH":
            if run_l1 and not run_l2:
                flow_mode = "L1"
            elif run_l2 and not run_l1:
                flow_mode = "L2"
            elif not run_l1 and not run_l2:
                return [], {}
        return orig_replay(symbol, params, frames, swing_left, tols, emit_from, flow_mode=flow_mode)

    tbd.replay = _smart_replay


def build_single_symbol_worker(sym: str, history_days: int) -> None:
    DS_DIR.mkdir(parents=True, exist_ok=True)
    _patch_tbd_paths_and_loader()
    tbd.build_symbol(sym, [2, 3], [0.06, 0.08, 0.10, 0.12, 0.14, 0.16], history_days, True)


def build_extended_datasets(history_days: int = 70) -> None:
    DS_DIR.mkdir(parents=True, exist_ok=True)
    marker = DS_DIR / "_build_complete_v2.json"
    if marker.exists():
        info = json.loads(marker.read_text(encoding="utf-8"))
        if info.get("history_days") == history_days and info.get("builder_version") == tc.BUILDER_VERSION:
            return

    procs = []
    script_path = str(Path(__file__).resolve())
    for sym in tc.LIVE_SYMBOLS:
        cmd = [sys.executable, "-u", script_path, "--worker-sym", sym, "--days", str(history_days)]
        procs.append((sym, subprocess.Popen(cmd, cwd=str(ROOT))))
    failed = [sym for sym, p in procs if p.wait() != 0]
    if failed:
        raise RuntimeError(f"Worker build failed for: {failed}")

    marker.write_text(
        json.dumps({"history_days": history_days, "builder_version": tc.BUILDER_VERSION}),
        encoding="utf-8",
    )


def _causal_window_slice(df: pd.DataFrame, cutoff_start: pd.Timestamp, now_ts: pd.Timestamp, tag: str) -> pd.DataFrame:
    if df.empty:
        return df
    sub = df[(df["entry_time"] >= cutoff_start) & (df["entry_time"] <= now_ts)].copy()
    if sub.empty:
        return sub
    ex_col = f"exit_{tag}"
    out_col = f"out_{tag}"
    still_open = sub[ex_col].isna() | (sub[ex_col] > now_ts)
    if still_open.any():
        sub.loc[still_open, out_col] = "OPEN"
    return sub


def _candidate_clears_or_improves_creep(cur_drift: dict[str, Any], cand_drift: dict[str, Any], tail_drop_req: float) -> bool:
    if not cand_drift["alert"]:
        if not cur_drift["alert"]:
            return True
        return (
            cand_drift["tail_sl_pct"] <= cur_drift["tail_sl_pct"] - tail_drop_req
            and cand_drift["daily_sl_slope_pct_per_day"] < cur_drift["daily_sl_slope_pct_per_day"]
        )
    if not cur_drift["alert"]:
        return False
    return (
        cand_drift["tail_sl_pct"] <= cur_drift["tail_sl_pct"] - tail_drop_req
        and cand_drift["daily_sl_slope_pct_per_day"] <= cur_drift["daily_sl_slope_pct_per_day"] - 1.5
    )


def decide_core_variant(
    symbol: str,
    name: str,
    live_val: float,
    table: dict[float, dict],
    cooldown_active: bool,
    *,
    enable_block_creep: bool,
    enable_early_recovery: bool,
    recovery_dsum: float = 0.75,
    tail_drop_req: float = 15.0,
) -> dict[str, Any]:
    vals = sorted(table)
    live_key = tr.nearest(vals, live_val)
    cur = table[live_key]
    limit = tr.RULES["step_limit"][name]
    flow_focus = tr.PARAM_FLOW.get(name, "ALL")
    min_flow_n = int(tr.RULES.get("min_flow_trades", 8))
    min_flow_dexp = float(tr.RULES.get("min_delta_flow_exp_r", 0.15))

    res = {
        "param": name,
        "flow": flow_focus,
        "live": live_val,
        "decision": "keep",
        "to": None,
        "delta_exp_r": 0.0,
        "delta_flow_exp_r": None,
        "delta_sum_r": 0.0,
        "affected_trades": 0,
        "mode": "standard",
    }
    sprof = tc.get_symbol_profile(symbol)
    if flow_focus == "L1" and tc.is_forex_l2_only_symbol(symbol):
        return res
    if flow_focus == "L1" and sprof is not None and not bool(sprof.enable_luong_1):
        return res
    if flow_focus == "L2" and sprof is not None and not bool(sprof.enable_luong_2):
        return res
    if cooldown_active:
        return res

    cur_drift = cur.get("sl_drift") or {"alert": False, "tail_sl_pct": 0.0, "daily_sl_slope_pct_per_day": 0.0}
    live_creeping = bool(cur_drift.get("alert"))
    tol_h = tr.RULES["half_tolerance_r"]
    fk_n = "n_l1" if flow_focus == "L1" else ("n_l2" if flow_focus == "L2" else None)
    fk_exp = "exp_l1" if flow_focus == "L1" else ("exp_l2" if flow_focus == "L2" else None)

    best, best_score, best_delta, best_fdelta, best_dsum, best_aff, best_mode = None, -math.inf, 0.0, None, 0.0, 0, "standard"

    for i, v in enumerate(vals):
        if v == live_key or abs(v - live_key) > limit + 1e-9:
            continue
        m = table[v]
        cand_drift = m.get("sl_drift") or {"alert": False, "tail_sl_pct": 0.0, "daily_sl_slope_pct_per_day": 0.0}
        delta = m["exp"] - cur["exp"]
        dsum = m["sum_r"] - cur["sum_r"]
        affected, better_days, worse_days = tr._paired_stats(cur, m)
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

        sample_ok = (m["n"] >= tr.RULES["min_trades"]) or (fk_n is not None and m_fn >= min_flow_n)
        neighbor_ok = (bool(neighbors) and float(np.mean(neighbors)) >= cur["exp"]) or (
            fk_exp is not None
            and not math.isnan(cur_fexp)
            and bool(flow_neighbors)
            and float(np.mean(flow_neighbors)) >= cur_fexp
            and delta >= 0.0
        )
        oos_n_ok = int(m.get("oos_n", 0)) >= 2 and int(cur.get("oos_n", 0)) >= 2

        if enable_block_creep:
            if cand_drift.get("alert") and not _candidate_clears_or_improves_creep(cur_drift, cand_drift, tail_drop_req):
                continue

        std_exp_ok = (delta >= tr.RULES["min_delta_exp_r"]) or (
            fk_n is not None and m_fn >= min_flow_n and cur_fn >= 4 and flow_delta is not None and flow_delta >= min_flow_dexp and delta >= 0.0
        )
        std_pass = (
            sample_ok
            and affected >= tr.RULES["min_affected_trades"]
            and std_exp_ok
            and dsum >= tr.RULES["min_delta_sum_r"]
            and not math.isnan(m["h1"]) and not math.isnan(m["h2"])
            and not math.isnan(cur["h1"]) and not math.isnan(cur["h2"])
            and m["h1"] >= cur["h1"] - tol_h
            and m["h2"] >= cur["h2"] - tol_h
            and better_days >= tr.RULES["min_better_days"]
            and better_days > worse_days
            and neighbor_ok
            and oos_n_ok
            and float(m["oos_exp"]) >= float(cur["oos_exp"]) - tol_h
        )

        rec_pass = False
        if (not std_pass) and enable_early_recovery and live_creeping:
            rec_exp_ok = (delta >= 0.05) or (
                fk_n is not None and m_fn >= min_flow_n and cur_fn >= 4 and flow_delta is not None and flow_delta >= 0.08 and delta >= 0.0
            )
            rec_pass = (
                sample_ok
                and affected >= 2
                and rec_exp_ok
                and dsum >= recovery_dsum
                and _candidate_clears_or_improves_creep(cur_drift, cand_drift, tail_drop_req)
                and not math.isnan(m["h1"]) and not math.isnan(m["h2"])
                and not math.isnan(cur["h1"]) and not math.isnan(cur["h2"])
                and m["h1"] >= cur["h1"] - 0.15
                and m["h2"] >= cur["h2"] + 0.08
                and better_days >= 2
                and better_days > worse_days
                and neighbor_ok
                and oos_n_ok
                and float(m["oos_exp"]) >= float(cur["oos_exp"]) + 0.10
                and float(m.get("oos_sum_r", 0.0)) >= float(cur.get("oos_sum_r", 0.0)) + 0.60
            )

        if std_pass or rec_pass:
            rank_delta = float(m.get("train_exp", m["exp"])) - float(cur.get("train_exp", cur["exp"]))
            if rec_pass and not std_pass:
                tail_gain = (cur_drift["tail_sl_pct"] - cand_drift["tail_sl_pct"]) / 100.0
                score = rank_delta + 0.5 * tail_gain
            else:
                score = rank_delta
            if score > best_score:
                best = v
                best_score = score
                best_delta = delta
                best_fdelta = flow_delta
                best_dsum = dsum
                best_aff = affected
                best_mode = "standard" if std_pass else "decay_recovery"

    if best is not None:
        res.update(
            decision="change",
            to=int(best) if name == "swing_left" else float(best),
            delta_exp_r=best_delta,
            delta_flow_exp_r=best_fdelta,
            delta_sum_r=best_dsum,
            affected_trades=best_aff,
            mode=best_mode,
        )
    return res


def decide_spec_variant(
    cfg,
    name: str,
    live_val: float,
    table: dict[float, dict],
    cooldown_active: bool,
    *,
    enable_block_creep: bool,
    enable_early_recovery: bool,
    recovery_dsum: float = 0.75,
    tail_drop_req: float = 15.0,
) -> dict[str, Any]:
    fid = cfg.flow_id.upper()
    vals = sorted(table)
    live_key = tr.nearest(vals, live_val)
    cur = table[live_key]
    limit = tr.RULES["step_limit"][name]
    min_flow_n = int(tr.RULES.get("min_flow_trades", 8))
    min_flow_dexp = float(tr.RULES.get("min_delta_flow_exp_r", 0.15))
    tol_h = tr.RULES["half_tolerance_r"]

    res = {
        "param": name,
        "flow": fid,
        "live": live_val,
        "decision": "keep",
        "to": None,
        "delta_exp_r": 0.0,
        "delta_sum_r": 0.0,
        "affected_trades": 0,
        "mode": "standard",
    }
    if cooldown_active:
        return res

    cur_drift = cur.get("sl_drift") or {"alert": False, "tail_sl_pct": 0.0, "daily_sl_slope_pct_per_day": 0.0}
    live_creeping = bool(cur_drift.get("alert"))
    best, best_score, best_delta, best_dsum, best_aff, best_mode = None, -math.inf, 0.0, 0.0, 0, "standard"

    for i, v in enumerate(vals):
        if v == live_key or abs(v - live_key) > limit + 1e-9:
            continue
        m = table[v]
        cand_drift = m.get("sl_drift") or {"alert": False, "tail_sl_pct": 0.0, "daily_sl_slope_pct_per_day": 0.0}
        delta = m["exp"] - cur["exp"]
        dsum = m["sum_r"] - cur["sum_r"]
        affected, better_days, worse_days = tr._paired_stats(cur, m)
        neighbors = [table[vals[j]]["exp"] for j in (i - 1, i + 1) if 0 <= j < len(vals) and table[vals[j]]["n"] > 0]

        sample_ok = m["n"] >= min_flow_n
        neighbor_ok = bool(neighbors) and float(np.mean(neighbors)) >= cur["exp"]
        oos_n_ok = int(m.get("oos_n", 0)) >= 2 and int(cur.get("oos_n", 0)) >= 2

        if enable_block_creep:
            if cand_drift.get("alert") and not _candidate_clears_or_improves_creep(cur_drift, cand_drift, tail_drop_req):
                continue

        std_exp_ok = (delta >= min_flow_dexp) or (m["n"] >= tr.RULES["min_trades"] and delta >= tr.RULES["min_delta_exp_r"])
        std_pass = (
            sample_ok
            and affected >= tr.RULES["min_affected_trades"]
            and std_exp_ok
            and dsum >= tr.RULES["min_delta_sum_r"]
            and not math.isnan(m["h1"]) and not math.isnan(m["h2"])
            and not math.isnan(cur["h1"]) and not math.isnan(cur["h2"])
            and m["h1"] >= cur["h1"] - tol_h
            and m["h2"] >= cur["h2"] - tol_h
            and better_days >= tr.RULES["min_better_days"]
            and better_days > worse_days
            and neighbor_ok
            and oos_n_ok
            and float(m["oos_exp"]) >= float(cur["oos_exp"]) - tol_h
        )

        rec_pass = False
        if (not std_pass) and enable_early_recovery and live_creeping:
            rec_pass = (
                sample_ok
                and affected >= 2
                and delta >= 0.06
                and dsum >= recovery_dsum
                and _candidate_clears_or_improves_creep(cur_drift, cand_drift, tail_drop_req)
                and not math.isnan(m["h1"]) and not math.isnan(m["h2"])
                and not math.isnan(cur["h1"]) and not math.isnan(cur["h2"])
                and m["h1"] >= cur["h1"] - 0.15
                and m["h2"] >= cur["h2"] + 0.08
                and better_days >= 2
                and better_days > worse_days
                and neighbor_ok
                and oos_n_ok
                and float(m["oos_exp"]) >= float(cur["oos_exp"]) + 0.10
                and float(m.get("oos_sum_r", 0.0)) >= float(cur.get("oos_sum_r", 0.0)) + 0.60
            )

        if std_pass or rec_pass:
            rank_delta = float(m.get("train_exp", m["exp"])) - float(cur.get("train_exp", cur["exp"]))
            if rec_pass and not std_pass:
                tail_gain = (cur_drift["tail_sl_pct"] - cand_drift["tail_sl_pct"]) / 100.0
                score = rank_delta + 0.5 * tail_gain
            else:
                score = rank_delta
            if score > best_score:
                best = v
                best_score = score
                best_delta = delta
                best_dsum = dsum
                best_aff = affected
                best_mode = "standard" if std_pass else "decay_recovery"

    if best is not None:
        res.update(
            decision="change",
            to=int(best) if name == "swing_left" else float(best),
            delta_exp_r=best_delta,
            delta_sum_r=best_dsum,
            affected_trades=best_aff,
            mode=best_mode,
        )
    return res


def simulate_walk_forward_policy(
    policy_name: str,
    *,
    enable_tuning: bool,
    enable_block_creep: bool = False,
    enable_early_recovery: bool = False,
    recovery_dsum: float = 0.75,
    tail_drop_req: float = 15.0,
) -> dict[str, Any]:
    all_oos_trades: list[dict[str, Any]] = []
    change_events: list[dict[str, Any]] = []
    blocked_creep_count = 0
    recovery_trigger_count = 0

    eval_start = pd.Timestamp("2026-10-20T21:00:00Z")
    eval_end = pd.Timestamp("2026-12-15T21:00:00Z")
    checkpoints = pd.date_range(eval_start, eval_end, freq="1D")

    for sym in tc.LIVE_SYMBOLS:
        sprof = tc.get_symbol_profile(sym)
        specialized_only = bool(sprof is not None and (not bool(sprof.enable_luong_1)) and (not bool(sprof.enable_luong_2)))
        m_path = DS_DIR / f"{tc.clean_symbol(sym)}_meta.json"
        d_path = DS_DIR / f"{tc.clean_symbol(sym)}_signals.parquet"
        if not specialized_only and m_path.exists() and d_path.exists():
            meta = json.loads(m_path.read_text(encoding="utf-8"))
            df_full = pd.read_parquet(d_path)
            if not df_full.empty:
                sls = sorted(df_full["swing_left"].dropna().unique())
                tols = sorted(set(meta.get("tols_evaluated", [0.08, 0.10, 0.12, 0.16])))
                init_p = tc.get_symbol_profile(sym)
                cur_p = {
                    "swing_left": int(tr.nearest([float(s) for s in sls], float(init_p.default_swing_left))),
                    "l2_swing_left": int(tr.nearest([float(s) for s in sls], float(init_p.l2_default_swing_left))),
                    "l2_min_pool_score": init_p.l2_default_min_pool_score,
                    "displacement_mult": float(init_p.default_displacement_mult),
                    "max_penetration_atr": float(init_p.default_max_penetration_atr),
                    "min_wick_body_ratio": float(init_p.default_min_wick_body_ratio),
                    "eqh_tolerance_atr": float(tr.nearest([float(t) for t in tols], float(init_p.default_eqh_tolerance_atr))),
                }
                cd_until: dict[str, pd.Timestamp] = {}
                busy_until: pd.Timestamp | None = None

                for idx_cp in range(len(checkpoints) - 1):
                    now_ts = checkpoints[idx_cp]
                    next_ts = checkpoints[idx_cp + 1]
                    if enable_tuning:
                        win_start = now_ts - pd.Timedelta(days=14)
                        df_win = _causal_window_slice(df_full, win_start, now_ts, tr.TAG)
                        if not df_win.empty:
                            mid = win_start + pd.Timedelta(days=7)
                            holdout = win_start + pd.Timedelta(days=14 * 0.70)
                            decs = {}
                            for nm in tr.CLI_FLAG:
                                if nm not in tr.RULES["step_limit"]:
                                    continue
                                lv = cur_p["swing_left"] if nm == "swing_left" else cur_p[nm]
                                vals = tr.grid_for(nm, lv, meta)
                                tbl = {}
                                for v in vals:
                                    p_try = dict(cur_p)
                                    p_try[nm] = int(v) if nm == "swing_left" else float(v)
                                    tbl[v] = tr.evaluate(df_win, p_try, mid, symbol=sym, holdout_start=holdout)[0]
                                is_cd = nm in cd_until and now_ts < cd_until[nm]
                                if enable_block_creep and not is_cd:
                                    d_no_blk = decide_core_variant(
                                        sym, nm, float(lv), tbl, False,
                                        enable_block_creep=False, enable_early_recovery=enable_early_recovery,
                                        recovery_dsum=recovery_dsum, tail_drop_req=tail_drop_req,
                                    )
                                else:
                                    d_no_blk = None
                                d_res = decide_core_variant(
                                    sym, nm, float(lv), tbl, is_cd,
                                    enable_block_creep=enable_block_creep, enable_early_recovery=enable_early_recovery,
                                    recovery_dsum=recovery_dsum, tail_drop_req=tail_drop_req,
                                )
                                if d_no_blk and d_no_blk["decision"] == "change" and d_res["decision"] != "change":
                                    blocked_creep_count += 1
                                decs[nm] = d_res
                            tr.select_non_conflicting_changes(decs)
                            for nm, d in decs.items():
                                if d["decision"] == "change":
                                    if d.get("mode") == "decay_recovery":
                                        recovery_trigger_count += 1
                                    old_v = cur_p[nm]
                                    cur_p[nm] = d["to"]
                                    cd_until[nm] = now_ts + pd.Timedelta(days=3)
                                    change_events.append({
                                        "ts": now_ts.isoformat(), "target": sym, "param": nm,
                                        "old": old_v, "new": d["to"], "mode": d.get("mode"),
                                    })

                    df_day_slice = df_full[(df_full["entry_time"] > now_ts) & (df_full["entry_time"] <= next_ts)]
                    if not df_day_slice.empty:
                        _, day_ev = tr.evaluate(df_day_slice, cur_p, None, symbol=sym, holdout_start=None)
                        for _, row in day_ev.iterrows():
                            et = row["entry_time"]
                            xt = row[f"exit_{tr.TAG}"]
                            if busy_until is not None and et < busy_until:
                                continue
                            oc = str(row[f"out_{tr.TAG}"])
                            if oc == "OPEN":
                                continue
                            busy_until = xt if pd.notna(xt) else now_ts + pd.Timedelta(hours=24)
                            all_oos_trades.append({
                                "symbol": sym,
                                "flow_id": f"{sym}_{row['flow']}",
                                "side": str(row["side"]),
                                "entry_utc": et,
                                "exit_utc": xt if pd.notna(xt) else et,
                                "outcome": "SL" if oc == "LOSS" else ("TP" if oc == "WIN" else "BE"),
                                "r_mult": float(row[f"r_{tr.TAG}"]),
                            })

        for cfg in tc.load_specialized_flow_configs(sym):
            if not cfg.enabled:
                continue
            fid = cfg.flow_id.upper()
            fm_p = DS_DIR / f"FLOW_{fid}_meta.json"
            fd_p = DS_DIR / f"FLOW_{fid}_signals.parquet"
            if not fm_p.exists() or not fd_p.exists():
                continue
            f_meta = json.loads(fm_p.read_text(encoding="utf-8"))
            f_df = pd.read_parquet(fd_p)
            if f_df.empty:
                continue
            f_tag = "flow" if ("out_flow" in f_df.columns and "r_flow" in f_df.columns) else tr.TAG
            tunable = tc.FLOW_TUNABLE_PARAMS_BY_POI.get(cfg.poi_kind, ("displacement_mult",))
            flow_days = tc.specialized_flow_window_days(cfg.trigger_tf, 14)
            sls_f = sorted(f_df["swing_left"].dropna().unique())
            tols_f = sorted(set(f_meta.get("tols_evaluated", [round(float(cfg.eqh_tolerance_atr), 3)])) | {round(float(cfg.eqh_tolerance_atr), 3)})
            default_cfg = next((c for c in DEFAULT_EXPERIMENTAL_FLOWS if c.flow_id.upper() == fid), cfg)
            cur_fp = {
                "swing_left": int(tr.nearest([float(s) for s in sls_f], float(default_cfg.swing_left))),
                "displacement_mult": float(default_cfg.displacement_mult),
                "max_penetration_atr": float(default_cfg.max_penetration_atr),
                "min_wick_body_ratio": float(default_cfg.min_wick_body_ratio),
                "eqh_tolerance_atr": float(tr.nearest([float(t) for t in tols_f], float(default_cfg.eqh_tolerance_atr))),
            }
            cd_f: dict[str, pd.Timestamp] = {}
            busy_f: pd.Timestamp | None = None

            for idx_cp in range(len(checkpoints) - 1):
                now_ts = checkpoints[idx_cp]
                next_ts = checkpoints[idx_cp + 1]
                if enable_tuning:
                    win_start = now_ts - pd.Timedelta(days=flow_days)
                    df_win = _causal_window_slice(f_df, win_start, now_ts, f_tag)
                    if not df_win.empty:
                        mid = win_start + pd.Timedelta(days=flow_days / 2.0)
                        holdout = win_start + pd.Timedelta(days=flow_days * 0.70)
                        decs_f = {}
                        for nm in tunable:
                            if nm not in tr.CLI_FLAG or nm not in tr.RULES["step_limit"]:
                                continue
                            lv = cur_fp[nm]
                            vals = tr.grid_for(nm, lv, f_meta)
                            tbl = {}
                            for v in vals:
                                p_try = dict(cur_fp)
                                p_try[nm] = int(v) if nm == "swing_left" else float(v)
                                tbl[v] = tr.evaluate_specialized_flow(df_win, cfg, p_try, mid, holdout_start=holdout)[0]
                            is_cd = nm in cd_f and now_ts < cd_f[nm]
                            if enable_block_creep and not is_cd:
                                d_nb = decide_spec_variant(
                                    cfg, nm, float(lv), tbl, False,
                                    enable_block_creep=False, enable_early_recovery=enable_early_recovery,
                                    recovery_dsum=recovery_dsum, tail_drop_req=tail_drop_req,
                                )
                            else:
                                d_nb = None
                            d_res = decide_spec_variant(
                                cfg, nm, float(lv), tbl, is_cd,
                                enable_block_creep=enable_block_creep, enable_early_recovery=enable_early_recovery,
                                recovery_dsum=recovery_dsum, tail_drop_req=tail_drop_req,
                            )
                            if d_nb and d_nb["decision"] == "change" and d_res["decision"] != "change":
                                blocked_creep_count += 1
                            decs_f[nm] = d_res
                        tr.select_single_flow_change(decs_f, fid)
                        for nm, d in decs_f.items():
                            if d["decision"] == "change":
                                if d.get("mode") == "decay_recovery":
                                    recovery_trigger_count += 1
                                old_v = cur_fp[nm]
                                cur_fp[nm] = d["to"]
                                cd_f[nm] = now_ts + pd.Timedelta(days=3)
                                change_events.append({
                                    "ts": now_ts.isoformat(), "target": f"{sym}:{fid}", "param": nm,
                                    "old": old_v, "new": d["to"], "mode": d.get("mode"),
                                })

                df_day = f_df[(f_df["entry_time"] > now_ts) & (f_df["entry_time"] <= next_ts)]
                if not df_day.empty:
                    _, day_ev = tr.evaluate_specialized_flow(df_day, cfg, cur_fp, None, holdout_start=None)
                    for _, row in day_ev.iterrows():
                        et = row["entry_time"]
                        xt = row[f"exit_{f_tag}"]
                        if busy_f is not None and et < busy_f:
                            continue
                        oc = str(row[f"out_{f_tag}"])
                        if oc == "OPEN":
                            continue
                        busy_f = xt if pd.notna(xt) else now_ts + pd.Timedelta(hours=24)
                        all_oos_trades.append({
                            "symbol": sym,
                            "flow_id": fid,
                            "side": str(row["side"]),
                            "entry_utc": et,
                            "exit_utc": xt if pd.notna(xt) else et,
                            "outcome": "SL" if oc == "LOSS" else ("TP" if oc == "WIN" else "BE"),
                            "r_mult": float(row[f"r_{f_tag}"]),
                        })

    tdf = pd.DataFrame(all_oos_trades).sort_values("entry_utc").reset_index(drop=True) if all_oos_trades else pd.DataFrame()
    if tdf.empty:
        return {"policy": policy_name, "n": 0}

    def _calc(sub: pd.DataFrame) -> dict[str, float]:
        if sub.empty:
            return {"n": 0, "net_r": 0.0, "pf": 0.0, "wr": 0.0, "sl_pct": 0.0, "exp_r": 0.0, "mdd_r": 0.0}
        r = sub["r_mult"].astype(float)
        gw = float(r[r > 0].sum())
        gl = float(-r[r < 0].sum())
        pf = round(gw / gl, 2) if gl > 1e-9 else 99.0
        eq = r.cumsum()
        mdd = float((eq.cummax() - eq).max())
        oc = sub["outcome"]
        return {
            "n": int(len(sub)),
            "net_r": round(float(r.sum()), 2),
            "pf": pf,
            "wr": round(float((oc == "TP").mean() * 100.0), 1),
            "sl_pct": round(float((oc == "SL").mean() * 100.0), 1),
            "exp_r": round(float(r.mean()), 3),
            "mdd_r": round(mdd, 2),
        }

    mid_wf = eval_start + (eval_end - eval_start) / 2
    full_m = _calc(tdf)
    h1_m = _calc(tdf[tdf["entry_utc"] < mid_wf])
    h2_m = _calc(tdf[tdf["entry_utc"] >= mid_wf])
    return {
        "policy": policy_name,
        "full": full_m,
        "h1": h1_m,
        "h2": h2_m,
        "changes": len(change_events),
        "blocked_creep": blocked_creep_count,
        "recovery_triggers": recovery_trigger_count,
        "change_events": change_events,
        "trades_df": tdf,
    }


def _diff_attribution(base_df: pd.DataFrame, cand_df: pd.DataFrame) -> dict[str, Any]:
    b_keys = {
        (r.symbol, r.flow_id, r.side, r.entry_utc): (r.outcome, float(r.r_mult))
        for r in base_df.itertuples(index=False)
    }
    c_keys = {
        (r.symbol, r.flow_id, r.side, r.entry_utc): (r.outcome, float(r.r_mult))
        for r in cand_df.itertuples(index=False)
    }
    removed = [b_keys[k] for k in (b_keys.keys() - c_keys.keys())]
    added = [c_keys[k] for k in (c_keys.keys() - b_keys.keys())]
    saved_sl = sum(1 for oc, _ in removed if oc == "SL")
    clipped_win = sum(1 for oc, _ in removed if oc == "TP")
    rej_net_r = round(sum(r for _, r in removed), 2)
    rej_exp_r = round(rej_net_r / len(removed), 3) if removed else 0.0
    add_win = sum(1 for oc, _ in added if oc == "TP")
    add_sl = sum(1 for oc, _ in added if oc == "SL")
    add_net_r = round(sum(r for _, r in added), 2)
    return {
        "removed_n": len(removed),
        "saved_sl": saved_sl,
        "clipped_win": clipped_win,
        "rej_net_r": rej_net_r,
        "rej_exp_r": rej_exp_r,
        "added_n": len(added),
        "added_win": add_win,
        "added_sl": add_sl,
        "add_net_r": add_net_r,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker-sym", default=None)
    parser.add_argument("--days", type=int, default=70)
    args = parser.parse_args()
    if args.worker_sym:
        build_single_symbol_worker(args.worker_sym, args.days)
        return 0

    print(f"Building {args.days}-day causal candidate datasets in parallel across 7 symbols ...")
    build_extended_datasets(history_days=args.days)

    print("\nRunning Causal Daily 04:00 Walk-Forward Comparison (56 OOS Days across 24 Flows)...")
    runs = [
        simulate_walk_forward_policy("0_Static_NoTune", enable_tuning=False),
        simulate_walk_forward_policy("1_Baseline_7Gates", enable_tuning=True, enable_block_creep=False, enable_early_recovery=False),
        simulate_walk_forward_policy("2_Only_BlockCreep", enable_tuning=True, enable_block_creep=True, enable_early_recovery=False),
        simulate_walk_forward_policy("3_Only_EarlyRecovery", enable_tuning=True, enable_block_creep=False, enable_early_recovery=True, recovery_dsum=0.75, tail_drop_req=15.0),
        simulate_walk_forward_policy("4_Combined_P1(0.50,12%)", enable_tuning=True, enable_block_creep=True, enable_early_recovery=True, recovery_dsum=0.50, tail_drop_req=12.0),
        simulate_walk_forward_policy("5_Combined_P2(0.75,15%)", enable_tuning=True, enable_block_creep=True, enable_early_recovery=True, recovery_dsum=0.75, tail_drop_req=15.0),
        simulate_walk_forward_policy("6_Combined_P3(1.00,15%)", enable_tuning=True, enable_block_creep=True, enable_early_recovery=True, recovery_dsum=1.00, tail_drop_req=15.0),
        simulate_walk_forward_policy("7_Combined_P4(1.00,18%)", enable_tuning=True, enable_block_creep=True, enable_early_recovery=True, recovery_dsum=1.00, tail_drop_req=18.0),
    ]

    print(
        f"\n{'Policy':26s} | {'n':>4s} | {'Net R':>8s} | {'PF':>5s} | {'WR%':>5s} | {'SL%':>5s} | "
        f"{'MaxDD':>6s} | {'H1 Net':>7s} | {'H2 Net':>7s} | {'Chg':>3s} | {'Blk':>3s} | {'Rec':>3s}"
    )
    print("-" * 116)
    for r in runs:
        f = r["full"]
        print(
            f"{r['policy']:26s} | {f['n']:4d} | {f['net_r']:+8.2f} | {f['pf']:5.2f} | {f['wr']:5.1f} | {f['sl_pct']:5.1f} | "
            f"{f['mdd_r']:6.2f} | {r['h1']['net_r']:+7.2f} | {r['h2']['net_r']:+7.2f} | "
            f"{r['changes']:3d} | {r['blocked_creep']:3d} | {r['recovery_triggers']:3d}"
        )

    base_r = runs[1]
    print("\n--- ATTRIBUTION VS 1_Baseline_7Gates ---")
    for r in runs[2:]:
        att = _diff_attribution(base_r["trades_df"], r["trades_df"])
        d_net = r["full"]["net_r"] - base_r["full"]["net_r"]
        print(
            f"  {r['policy']:26s}: dNet={d_net:+6.2f}R | Removed={att['removed_n']} (SavedSL={att['saved_sl']}, ClippedWin={att['clipped_win']}, RejExp={att['rej_exp_r']:+.3f}R) | "
            f"Added={att['added_n']} (Win={att['added_win']}, SL={att['added_sl']}, AddNet={att['add_net_r']:+.2f}R)"
        )
        if r["policy"] == "5_Combined_P2(0.75,15%)":
            for ev in r["change_events"]:
                print(f"    -> {ev['ts'][:10]} {ev['target']:12s} {ev['param']:20s}: {ev['old']} -> {ev['new']} ({ev['mode']})")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

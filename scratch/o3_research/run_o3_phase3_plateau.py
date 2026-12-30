from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import asdict, replace
import json
from pathlib import Path
import sys
import time
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app.config import get_settings
from app.configs import get_risk_profile
from app.experimental_flows import ExperimentalFlowConfig, resolve_effective_flow_configs
from app.sl_drift import compute_rolling_sl_drift
from app.vector_core import MmapBundle, load_merged_symbol_tensors
import scripts.backtest_live_parity as btlp
from tools.quant_tournament_harness import evaluate_plateau_series
from tools.radartrading_ops import compare_manifests_programmatic

OUT_ROOT = ROOT / "scratch" / "o3_research"
ALL_TFS = ["1min", "3min", "5min", "15min", "30min", "1h", "2h", "4h", "1d"]

W_TICK = pd.Timestamp("2026-09-20T00:00:00Z")
W_AUG15 = pd.Timestamp("2026-08-15T00:00:00Z")
W_1Y = pd.Timestamp("2026-01-01T00:00:00Z")
W_17M = pd.Timestamp("2025-08-01T00:00:00Z")
W_END = pd.Timestamp("2026-12-23T06:00:00Z")


def _df_sig(df: pd.DataFrame) -> tuple[int, int, int, float]:
    n = len(df)
    if n == 0:
        return (0, 0, 0, 0.0)
    dt_arr = df["datetime"].to_numpy()
    cl_arr = df["close"].to_numpy()
    return (n, int(pd.Timestamp(dt_arr[0]).value), int(pd.Timestamp(dt_arr[-1]).value), float(cl_arr[-1]))


def _install_memoizer() -> None:
    if getattr(btlp, "_O3_P3_MEMO", False):
        return
    caches: dict[str, dict[Any, Any]] = {"bias": {}, "poi": {}, "mss": {}, "ctx": {}}
    orig_bias = btlp.determine_structure_bias
    orig_poi = btlp.detect_poi_zones_by_kind
    orig_mss = btlp.has_mss_displacement
    orig_ctx = btlp._passes_market_context_gate

    def _m_bias(frame: pd.DataFrame, left: int = 2) -> Any:
        k = (_df_sig(frame), int(left))
        c = caches["bias"]
        if k in c:
            return c[k]
        r = orig_bias(frame, left=left)
        c[k] = r
        return r

    def _m_poi(frame: pd.DataFrame, side: Any, poi_kind: str, left: int = 2) -> Any:
        k = (_df_sig(frame), str(side), str(poi_kind), int(left))
        c = caches["poi"]
        if k in c:
            return list(c[k])
        r = orig_poi(frame, side, poi_kind, left=left)
        c[k] = tuple(r)
        return r

    def _m_mss(frame: pd.DataFrame, side: Any, displacement_atr: float = 0.5, swing_window: int = 2) -> bool:
        k = (_df_sig(frame), str(side), round(float(displacement_atr), 6), int(swing_window))
        c = caches["mss"]
        if k in c:
            return bool(c[k])
        r = bool(orig_mss(frame, side, displacement_atr=displacement_atr, swing_window=swing_window))
        c[k] = r
        return r

    def _m_ctx(
        trig_df: pd.DataFrame,
        setup_df: pd.DataFrame,
        macro_df: pd.DataFrame,
        *,
        poi_kind: str,
        side: str,
        trig_tf: str,
        setup_tf: str,
        macro_tf: str,
        swing_left: int = 2,
        macro_swing_left: int | None = None,
    ) -> bool:
        k = (
            _df_sig(trig_df),
            _df_sig(setup_df),
            _df_sig(macro_df),
            str(poi_kind),
            str(side),
            str(trig_tf),
            str(setup_tf),
            str(macro_tf),
            int(swing_left),
            int(macro_swing_left or 0),
        )
        c = caches["ctx"]
        if k in c:
            return bool(c[k])
        r = bool(
            orig_ctx(
                trig_df,
                setup_df,
                macro_df,
                poi_kind=poi_kind,
                side=side,
                trig_tf=trig_tf,
                setup_tf=setup_tf,
                macro_tf=macro_tf,
                swing_left=swing_left,
                macro_swing_left=macro_swing_left,
            )
        )
        c[k] = r
        return r

    btlp.determine_structure_bias = _m_bias
    btlp.detect_poi_zones_by_kind = _m_poi
    btlp.has_mss_displacement = _m_mss
    btlp._passes_market_context_gate = _m_ctx
    setattr(btlp, "_O3_P3_MEMO", True)


def _atomic_write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    tmp.replace(path)


def _save_light_manifest(
    path: Path,
    start_utc: pd.Timestamp,
    cfg: ExperimentalFlowConfig,
    trades: list[btlp.SimTrade],
    grid_meta: dict[str, Any] | None = None,
) -> Path:
    payload: dict[str, Any] = {
        "schema_version": 1,
        "start_utc": start_utc.isoformat(),
        "config_snapshot": {"symbols": {}, "experimental_flows": {cfg.flow_id: asdict(cfg)}},
        "trades": [
            {
                "symbol": t.symbol,
                "flow_id": t.flow_id,
                "side": t.side,
                "entry_utc": t.entry_utc.isoformat(),
                "exit_utc": t.exit_utc.isoformat(),
                "entry": t.entry,
                "sl": t.sl,
                "final_sl": t.final_sl,
                "tp": t.tp,
                "final_tp": t.final_tp,
                "exit_px": t.exit_px,
                "risk": t.risk,
                "volume": t.volume,
                "outcome": t.outcome,
                "r_mult": round(float(t.r_mult), 4),
                "tick_exact": bool(t.tick_exact),
                "note": t.note,
                "lifecycle_note": t.lifecycle_note,
            }
            for t in trades
        ],
    }
    if grid_meta is not None:
        payload["grid_point"] = grid_meta
    _atomic_write_json(path, payload)
    return path


def _export_mmap(start_utc: pd.Timestamp, tag: str) -> Path:
    settings = get_settings()
    sym = "USOILc"
    rp = get_risk_profile(sym)
    t_map, _, st_tensor = load_merged_symbol_tensors(
        sym,
        ALL_TFS,
        start_utc,
        main_ohlcv_dir=ROOT / settings.ohlcv_dir,
        tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
        parquet_ticks_dir=ROOT / settings.parquet_dir,
        spread_cost=float(rp.spread_cost),
        slippage_cost=float(rp.slippage_cost),
    )
    mmap_dir = OUT_ROOT / "mmap_p3" / f"{tag}_{int(time.time() * 1000)}"
    MmapBundle.export(mmap_dir, {sym.upper(): t_map}, {sym.upper(): st_tensor}, start_utc_msc=int(start_utc.timestamp() * 1000))
    return mmap_dir


def _attach_env(mmap_dir: Path) -> tuple[dict[str, pd.DataFrame], btlp.SymbolPriceStream, list[tuple[int, int, str]]]:
    sym = "USOILc"
    att = MmapBundle.attach(mmap_dir)
    frames = att.get_symbol_frames(sym, ALL_TFS)
    st = att.get_stream_tensor(sym)
    assert st is not None
    stream = btlp.SymbolPriceStream.from_tensor(st)
    btlp._merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "15min", "30min", "1h", "2h", "4h"})
    for tf in ("5min", "15min", "30min", "1h", "2h", "4h", "1d"):
        btlp._ensure_tf_frame(frames, tf)
    news_wins = btlp._merge_archived_news_windows(sym, btlp._precompute_news_windows_msc(sym))
    return frames, stream, news_wins


def _run_cfg(
    cfg: ExperimentalFlowConfig,
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
) -> list[btlp.SimTrade]:
    sl_tp_ov = {
        "buffer_cap_atr": cfg.buffer_cap_atr,
        "sl_min_dist": cfg.sl_min_dist,
        "sl_max_dist": cfg.sl_max_dist,
        "max_sl_atr": cfg.max_sl_atr,
        "max_sl_chase_atr": cfg.max_sl_chase_atr,
        "tp_floor_override": cfg.tp_floor,
        "tp_ceiling_override": cfg.tp_ceiling,
    }
    return btlp.backtest_experimental_poi_flow(
        cfg.symbol,
        cfg.flow_id,
        cfg.poi_kind,
        cfg.trigger_tf,
        cfg.setup_tf,
        cfg.macro_tf,
        frames,
        stream,
        news_wins,
        start_utc,
        swing_left=cfg.swing_left,
        macro_swing_left=cfg.macro_swing_left,
        disp_mult=cfg.displacement_mult,
        buf_mult=cfg.buffer_atr_mult,
        primary_rr=cfg.primary_rr,
        max_chase=cfg.max_chase_atr,
        max_mss_body=cfg.max_mss_body_atr,
        zone_ttl_bars=cfg.zone_ttl_bars,
        retest_win=cfg.retest_window_bars,
        london_ny_only=cfg.london_ny_only,
        asia_weekend_only=cfg.asia_weekend_only,
        session_start_utc=cfg.session_start_utc,
        session_end_utc=cfg.session_end_utc,
        align_setup=cfg.align_setup_bias,
        max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
        min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
        same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
        live_cent_mode=bool(cfg.live_mode),
        sl_tp_overrides=sl_tp_ov,
        carry_busy_until=None,
    )


def _stats(trades: list[btlp.SimTrade], start_utc: pd.Timestamp, end_utc: pd.Timestamp) -> dict[str, Any]:
    closed = [t for t in trades if t.outcome != "OPEN" and start_utc <= t.entry_utc <= end_utc]
    n = len(closed)
    if n == 0:
        return {
            "n": 0,
            "net_r": 0.0,
            "pf": 0.0,
            "wr_pct": 0.0,
            "mdd_r": 0.0,
            "buy_n": 0,
            "buy_r": 0.0,
            "sell_n": 0,
            "sell_r": 0.0,
            "tick_n": 0,
            "tick_cov": 0.0,
            "tick_r": 0.0,
            "tick_pf": 0.0,
            "h1_r": 0.0,
            "h2_r": 0.0,
            "drift": "INSUFFICIENT_SAMPLE",
            "alert": False,
        }
    r = np.array([float(t.r_mult) for t in closed], dtype=np.float64)
    gw = float(r[r > 0].sum())
    gl = float(-r[r < 0].sum())
    pf = round(gw / gl, 2) if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
    eq = np.cumsum(r)
    pk = np.maximum.accumulate(np.maximum(0.0, eq))
    mdd = round(float(np.max(pk - eq)), 2)
    wins = sum(1 for t in closed if t.outcome in ("TP", "TRAIL"))
    buys = [t for t in closed if t.side == "buy"]
    sells = [t for t in closed if t.side == "sell"]
    ticks = [t for t in closed if t.tick_exact]
    tr_arr = np.array([float(t.r_mult) for t in ticks], dtype=np.float64) if ticks else np.empty(0)
    tgw = float(tr_arr[tr_arr > 0].sum()) if len(tr_arr) else 0.0
    tgl = float(-tr_arr[tr_arr < 0].sum()) if len(tr_arr) else 0.0
    tpf = round(tgw / tgl, 2) if tgl > 1e-9 else (99.0 if tgw > 0 else 0.0)
    mid = closed[0].entry_utc + (closed[-1].entry_utc - closed[0].entry_utc) / 2
    h1_r = round(sum(float(t.r_mult) for t in closed if t.entry_utc < mid), 2)
    h2_r = round(sum(float(t.r_mult) for t in closed if t.entry_utc >= mid), 2)
    df_dr = pd.DataFrame([{"entry_utc": t.entry_utc, "outcome": t.outcome, "r_mult": float(t.r_mult)} for t in closed])
    dr = compute_rolling_sl_drift(df_dr, time_key="entry_utc", outcome_key="outcome", include_daily_series=False)
    return {
        "n": n,
        "net_r": round(float(r.sum()), 2),
        "pf": pf,
        "wr_pct": round(wins / n * 100.0, 1),
        "mdd_r": mdd,
        "buy_n": len(buys),
        "buy_r": round(sum(float(t.r_mult) for t in buys), 2),
        "sell_n": len(sells),
        "sell_r": round(sum(float(t.r_mult) for t in sells), 2),
        "tick_n": len(ticks),
        "tick_cov": round(len(ticks) / n * 100.0, 1),
        "tick_r": round(float(tr_arr.sum()), 2) if len(tr_arr) else 0.0,
        "tick_pf": tpf,
        "h1_r": h1_r,
        "h2_r": h2_r,
        "drift": str(dr.get("drift_status")),
        "alert": bool(dr.get("alert")),
    }


def _worker_eval_param(task: dict[str, Any]) -> dict[str, Any]:
    _install_memoizer()
    mmap_aug = Path(task["mmap_aug"])
    mmap_17m = Path(task["mmap_17m"])
    mp_base_aug = Path(task["mp_base_aug"])
    mp_base_17m = Path(task["mp_base_17m"])
    mp_anc_aug = Path(task["mp_anc_aug"])
    mp_anc_17m = Path(task["mp_anc_17m"])
    anchor_ov: dict[str, Any] = task["anchor_ov"]
    param_name: str = task["param_name"]
    values: list[float | int] = task["values"]
    prefix: str = task["prefix"]
    manifests_dir = Path(task["manifests_dir"])

    cfgs = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    anc_cfg = replace(cfgs["O3"], **anchor_ov)
    f_aug, s_aug, nw_aug = _attach_env(mmap_aug)
    f_17m, s_17m, nw_17m = _attach_env(mmap_17m)

    int_keys = {"swing_left", "macro_swing_left", "retest_window_bars", "zone_ttl_bars", "session_start_utc", "session_end_utc"}
    pts_vs_base_aug: list[dict[str, Any]] = []
    pts_vs_anc_aug: list[dict[str, Any]] = []
    pts_vs_base_17m: list[dict[str, Any]] = []
    pts_vs_anc_17m: list[dict[str, Any]] = []

    for v in values:
        cv = int(v) if param_name in int_keys else float(v)
        ov: dict[str, Any] = {param_name: cv}
        if param_name == "sl_max_dist" and float(cv) > 0.85:
            ov["tp_ceiling"] = round(max(1.65, float(cv) * 2.0), 2)
        cfg_v = replace(anc_cfg, **ov)
        pid = f"O3_{prefix}_{param_name}_{v:g}"

        ta = _run_cfg(cfg_v, f_aug, s_aug, nw_aug, W_AUG15)
        tm = _run_cfg(cfg_v, f_17m, s_17m, nw_17m, W_17M)

        mpa = _save_light_manifest(
            manifests_dir / prefix / "aug15" / param_name / f"{pid}.json",
            W_AUG15,
            cfg_v,
            ta,
            grid_meta={"point_id": pid, "param_name": param_name, "param_value": float(v)},
        )
        mpm = _save_light_manifest(
            manifests_dir / prefix / "17m" / param_name / f"{pid}.json",
            W_17M,
            cfg_v,
            tm,
            grid_meta={"point_id": pid, "param_name": param_name, "param_value": float(v)},
        )

        ab_ba = compare_manifests_programmatic(mp_base_aug, mpa, flows={"O3"})
        ab_aa = compare_manifests_programmatic(mp_anc_aug, mpa, flows={"O3"})
        ab_bm = compare_manifests_programmatic(mp_base_17m, mpm, flows={"O3"})
        ab_am = compare_manifests_programmatic(mp_anc_17m, mpm, flows={"O3"})

        sa = _stats(ta, W_AUG15, W_END)
        sm = _stats(tm, W_17M, W_END)
        sy = _stats(tm, W_1Y, W_END)
        so_26 = _stats(tm, W_1Y, W_AUG15 - pd.Timedelta(seconds=1))
        so_25 = _stats(tm, W_17M, W_1Y - pd.Timedelta(seconds=1))

        is_scalp = cfg_v.trigger_tf in ("1min", "3min", "5min", "9min")
        t_ok = (not is_scalp) or (sa["tick_cov"] >= 50.0 and sa["tick_n"] >= 5)

        common = {
            "point_id": pid,
            "param_name": param_name,
            "param_value": float(v),
            "window_aligned": True,
            "is_scalp_tf": is_scalp,
            "tick_n": sa["tick_n"],
            "tick_coverage_pct": sa["tick_cov"],
            "tick_coverage_ok": t_ok,
        }
        pts_vs_base_aug.append({**common, "manifest_path": str(mpa), "ab_comparison": ab_ba, "sa": sa, "sm": sm, "sy": sy, "so_26": so_26, "so_25": so_25})
        pts_vs_anc_aug.append({**common, "manifest_path": str(mpa), "ab_comparison": ab_aa})
        pts_vs_base_17m.append({**common, "manifest_path": str(mpm), "ab_comparison": ab_bm})
        pts_vs_anc_17m.append({**common, "manifest_path": str(mpm), "ab_comparison": ab_am})

    p_ba = evaluate_plateau_series(pts_vs_base_aug, min_span=3)
    p_aa = evaluate_plateau_series(pts_vs_anc_aug, min_span=3)
    p_bm = evaluate_plateau_series(pts_vs_base_17m, min_span=3)
    p_am = evaluate_plateau_series(pts_vs_anc_17m, min_span=3)

    rows: list[dict[str, Any]] = []
    for ba, aa, bm, am in zip(p_ba, p_aa, p_bm, p_am):
        sa = ba["sa"]
        sm = ba["sm"]
        sy = ba["sy"]
        so26 = ba["so_26"]
        so25 = ba["so_25"]
        ab_ba = ba["ab_comparison"]
        ab_bm = bm["ab_comparison"]
        rows.append(
            {
                "val": ba["param_value"],
                "aug_n": sa["n"],
                "aug_r": sa["net_r"],
                "aug_dr": ab_ba["delta_net_r"],
                "aug_pf": sa["pf"],
                "aug_wr": sa["wr_pct"],
                "aug_dd": sa["mdd_r"],
                "tick_n": sa["tick_n"],
                "tick_cov": sa["tick_cov"],
                "tick_r": sa["tick_r"],
                "tick_pf": sa["tick_pf"],
                "aug_rej_e": ab_ba["removed"]["exp_r"],
                "aug_wf": ab_ba["walk_forward_stable"],
                "aug_gates": ab_ba["all_gates_passed"],
                "aug_plat": ba["plateau_status"],
                "aug_span": ba["contiguous_span_len"],
                "anc_aug_plat": aa["plateau_status"],
                "m17_n": sm["n"],
                "m17_r": sm["net_r"],
                "m17_dr": ab_bm["delta_net_r"],
                "m17_pf": sm["pf"],
                "m17_dd": sm["mdd_r"],
                "m17_buy_r": sm["buy_r"],
                "m17_sell_r": sm["sell_r"],
                "m17_rej_e": ab_bm["removed"]["exp_r"],
                "m17_wf": ab_bm["walk_forward_stable"],
                "m17_gates": ab_bm["all_gates_passed"],
                "m17_plat": bm["plateau_status"],
                "m17_span": bm["contiguous_span_len"],
                "anc_m17_plat": am["plateau_status"],
                "y1_n": sy["n"],
                "y1_r": sy["net_r"],
                "y1_pf": sy["pf"],
                "oos26_r": so26["net_r"],
                "oos26_pf": so26["pf"],
                "oos25_r": so25["net_r"],
                "oos25_pf": so25["pf"],
                "drift": sa["drift"],
                "alert": sa["alert"],
            }
        )
    return {"prefix": prefix, "param_name": param_name, "rows": rows}


def _worker_eval_combo(task: dict[str, Any]) -> dict[str, Any]:
    _install_memoizer()
    mmap_aug = Path(task["mmap_aug"])
    mmap_17m = Path(task["mmap_17m"])
    mp_base_aug = Path(task["mp_base_aug"])
    mp_base_17m = Path(task["mp_base_17m"])
    label: str = task["label"]
    ov: dict[str, Any] = task["ov"]
    manifests_dir = Path(task["manifests_dir"])

    cfgs = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    cfg = replace(cfgs["O3"], **ov)
    f_aug, s_aug, nw_aug = _attach_env(mmap_aug)
    f_17m, s_17m, nw_17m = _attach_env(mmap_17m)

    ta = _run_cfg(cfg, f_aug, s_aug, nw_aug, W_AUG15)
    tm = _run_cfg(cfg, f_17m, s_17m, nw_17m, W_17M)
    mpa = _save_light_manifest(manifests_dir / "combos" / "aug15" / f"{label}.json", W_AUG15, cfg, ta)
    mpm = _save_light_manifest(manifests_dir / "combos" / "17m" / f"{label}.json", W_17M, cfg, tm)

    ab_a = compare_manifests_programmatic(mp_base_aug, mpa, flows={"O3"})
    ab_m = compare_manifests_programmatic(mp_base_17m, mpm, flows={"O3"})
    sa = _stats(ta, W_AUG15, W_END)
    st = _stats(ta, W_TICK, W_END)
    sm = _stats(tm, W_17M, W_END)
    sy = _stats(tm, W_1Y, W_END)
    so26 = _stats(tm, W_1Y, W_AUG15 - pd.Timedelta(seconds=1))
    so25 = _stats(tm, W_17M, W_1Y - pd.Timedelta(seconds=1))

    return {
        "label": label,
        "ov": ov,
        "aug": sa,
        "tick95d": st,
        "m17": sm,
        "y1": sy,
        "oos26": so26,
        "oos25": so25,
        "ab_aug_gates": ab_a["all_gates_passed"],
        "ab_aug_wf": ab_a["walk_forward_stable"],
        "ab_aug_rej_e": ab_a["removed"]["exp_r"],
        "ab_aug_sc": f"{ab_a['removed']['saved_sl']}/{ab_a['removed']['clipped_win']}",
        "ab_m17_gates": ab_m["all_gates_passed"],
        "ab_m17_wf": ab_m["walk_forward_stable"],
        "ab_m17_rej_e": ab_m["removed"]["exp_r"],
        "ab_m17_sc": f"{ab_m['removed']['saved_sl']}/{ab_m['removed']['clipped_win']}",
    }


def main() -> int:
    t0 = time.monotonic()
    _install_memoizer()
    cfgs = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    base_cfg = cfgs["O3"]

    mp_base_aug = sorted((OUT_ROOT / "baseline_aug15").glob("run_*.json"))[-1]
    mp_base_17m = sorted((OUT_ROOT / "baseline_17m").glob("run_*.json"))[-1]

    mmap_aug = _export_mmap(W_AUG15, "p3_aug15")
    mmap_17m = _export_mmap(W_17M, "p3_17m")
    manifests_dir = OUT_ROOT / "phase3_manifests"
    try:
        f_aug, s_aug, nw_aug = _attach_env(mmap_aug)
        f_17m, s_17m, nw_17m = _attach_env(mmap_17m)

        anchor_ov = {
            "trigger_tf": "5min",
            "setup_tf": "15min",
            "macro_tf": "1h",
            "session_start_utc": 12,
            "session_end_utc": 20,
        }
        anc_cfg = replace(base_cfg, **anchor_ov)
        ta_anc = _run_cfg(anc_cfg, f_aug, s_aug, nw_aug, W_AUG15)
        tm_anc = _run_cfg(anc_cfg, f_17m, s_17m, nw_17m, W_17M)
        mp_anc_aug = _save_light_manifest(manifests_dir / "anchor_5m15m1h_nymex_aug15.json", W_AUG15, anc_cfg, ta_anc)
        mp_anc_17m = _save_light_manifest(manifests_dir / "anchor_5m15m1h_nymex_17m.json", W_17M, anc_cfg, tm_anc)
        del f_aug, s_aug, f_17m, s_17m

        grids_5m: dict[str, list[float | int]] = {
            "session_start_utc": [6, 8, 10, 11, 12, 13, 14, 15],
            "session_end_utc": [17, 18, 19, 20, 21],
            "displacement_mult": [0.35, 0.45, 0.50, 0.55, 0.60, 0.70, 0.80],
            "buffer_atr_mult": [0.40, 0.50, 0.60, 0.70, 0.80, 0.95, 1.10],
            "primary_rr": [1.20, 1.30, 1.40, 1.50, 1.60, 1.75, 1.90],
            "max_chase_atr": [0.60, 0.80, 1.00, 1.20, 1.40, 1.60, 2.00, 2.50],
            "max_mss_body_atr": [1.10, 1.25, 1.40, 1.55, 1.65, 1.85, 2.10],
            "retest_window_bars": [6, 8, 10, 12, 16, 20, 24],
            "zone_ttl_bars": [16, 24, 32, 40, 48, 64],
            "swing_left": [2, 3, 4],
            "macro_swing_left": [2, 3, 4, 5],
            "max_macro_e21_counter_atr": [0.00, 0.15, 0.30, 0.50, 0.75],
            "sl_min_dist": [0.18, 0.22, 0.26, 0.30, 0.35],
            "sl_max_dist": [0.65, 0.75, 0.85, 1.00, 1.20],
        }

        param_tasks = [
            {
                "mmap_aug": str(mmap_aug),
                "mmap_17m": str(mmap_17m),
                "mp_base_aug": str(mp_base_aug),
                "mp_base_17m": str(mp_base_17m),
                "mp_anc_aug": str(mp_anc_aug),
                "mp_anc_17m": str(mp_anc_17m),
                "anchor_ov": anchor_ov,
                "param_name": pn,
                "values": vs,
                "prefix": "5m15m1h_nymex",
                "manifests_dir": str(manifests_dir),
            }
            for pn, vs in grids_5m.items()
        ]

        combos: list[tuple[str, dict[str, Any]]] = [
            ("15m_chase1.3_disp0.75", {"max_chase_atr": 1.3, "displacement_mult": 0.75}),
            ("15m_chase1.3_ret4", {"max_chase_atr": 1.3, "retest_window_bars": 4}),
            ("15m_disp0.75_ret4", {"displacement_mult": 0.75, "retest_window_bars": 4}),
            ("15m_chase1.3_disp0.75_ret6", {"max_chase_atr": 1.3, "displacement_mult": 0.75, "retest_window_bars": 6}),
            ("15m_chase1.3_ttl24_mss1.2", {"max_chase_atr": 1.3, "zone_ttl_bars": 24, "max_mss_body_atr": 1.2}),
            ("15m_sess13_20_disp0.35", {"session_start_utc": 13, "session_end_utc": 20, "displacement_mult": 0.35}),
            ("5m15m1h_s11_20", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "session_start_utc": 11, "session_end_utc": 20}),
            ("5m15m1h_s12_20", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "session_start_utc": 12, "session_end_utc": 20}),
            ("5m15m1h_s13_20", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "session_start_utc": 13, "session_end_utc": 20}),
            ("5m15m1h_s12_21", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "session_start_utc": 12, "session_end_utc": 21}),
            ("5m15m1h_s13_21", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "session_start_utc": 13, "session_end_utc": 21}),
        ]
        combo_tasks = [
            {
                "mmap_aug": str(mmap_aug),
                "mmap_17m": str(mmap_17m),
                "mp_base_aug": str(mp_base_aug),
                "mp_base_17m": str(mp_base_17m),
                "label": lbl,
                "ov": ov,
                "manifests_dir": str(manifests_dir),
            }
            for lbl, ov in combos
        ]

        out: dict[str, Any] = {"grids_5m15m1h_nymex": {}, "combos": []}
        with ProcessPoolExecutor(max_workers=4) as pool:
            futs_p = {pool.submit(_worker_eval_param, tk): tk["param_name"] for tk in param_tasks}
            futs_c = {pool.submit(_worker_eval_combo, tk): tk["label"] for tk in combo_tasks}

            for fut in as_completed(futs_p):
                res = fut.result()
                out["grids_5m15m1h_nymex"][res["param_name"]] = res["rows"]
                print(f"[GRID DONE] {res['param_name']} ({len(res['rows'])} pts) at {time.monotonic() - t0:.1f}s", flush=True)

            for fut in as_completed(futs_c):
                rc = fut.result()
                out["combos"].append(rc)
                print(f"[COMBO DONE] {rc['label']} at {time.monotonic() - t0:.1f}s", flush=True)

        for pn in grids_5m:
            print(f"\n=== 5m/15m/1h NYMEX (12-20) PLATEAU :: {pn} ===")
            for r in out["grids_5m15m1h_nymex"][pn]:
                print(
                    f"  val={r['val']:<6g} | AUG15: n={r['aug_n']:2d} Net={r['aug_r']:+6.2f}R(d={r['aug_dr']:+6.2f}) PF={r['aug_pf']:4.2f} WR={r['aug_wr']:4.1f}% DD={r['aug_dd']:4.2f} "
                    f"Tick={r['tick_r']:+5.2f}R({r['tick_n']}/{r['aug_n']}={r['tick_cov']:4.1f}%) RejE={r['aug_rej_e']:+6.3f} WF={str(r['aug_wf']):<5s} [{r['aug_plat']}:{r['aug_span']}] "
                    f"|| 17M: n={r['m17_n']:2d} Net={r['m17_r']:+6.2f}R(d={r['m17_dr']:+6.2f}) PF={r['m17_pf']:4.2f} DD={r['m17_dd']:4.2f} (B={r['m17_buy_r']:+5.1f}/S={r['m17_sell_r']:+5.1f}) "
                    f"WF={str(r['m17_wf']):<5s} [{r['m17_plat']}:{r['m17_span']}] || 1Y={r['y1_r']:+6.2f}R(PF={r['y1_pf']:4.2f}) OOS26={r['oos26_r']:+5.2f}R OOS25={r['oos25_r']:+5.2f}R"
                )

        print("\n=== COMBOS (15m/1h/4h RESCUE CHECK & 5m/15m/1h SESSION NEIGHBORS) ===")
        out["combos"].sort(key=lambda x: x["label"])
        for c in out["combos"]:
            sa, sm, sy = c["aug"], c["m17"], c["y1"]
            print(
                f"  {c['label']:28s} | AUG15: n={sa['n']:2d} Net={sa['net_r']:+6.2f}R PF={sa['pf']:4.2f} DD={sa['mdd_r']:4.2f} Tick={sa['tick_r']:+5.2f}R({sa['tick_cov']:4.1f}%) Gates={str(c['ab_aug_gates']):<5s} S/C={c['ab_aug_sc']:<5s} RejE={c['ab_aug_rej_e']:+6.3f} "
                f"|| 17M: n={sm['n']:2d} Net={sm['net_r']:+6.2f}R PF={sm['pf']:4.2f} DD={sm['mdd_r']:4.2f} Gates={str(c['ab_m17_gates']):<5s} || 1Y={sy['net_r']:+6.2f}R(PF={sy['pf']:4.2f}) OOS26={c['oos26']['net_r']:+5.2f}R OOS25={c['oos25']['net_r']:+5.2f}R"
            )

        out["elapsed_sec"] = round(time.monotonic() - t0, 2)
        _atomic_write_json(OUT_ROOT / "phase3_report.json", out)
        print(f"\n[DONE PHASE 3] Elapsed={out['elapsed_sec']}s -> saved phase3_report.json", flush=True)
    finally:
        MmapBundle.cleanup(mmap_aug)
        MmapBundle.cleanup(mmap_17m)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

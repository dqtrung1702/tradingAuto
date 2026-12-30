from __future__ import annotations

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

WINDOWS: dict[str, pd.Timestamp] = {
    "tick95d": pd.Timestamp("2026-09-20T00:00:00Z"),
    "aug15": pd.Timestamp("2026-08-15T00:00:00Z"),
    "1y": pd.Timestamp("2026-01-01T00:00:00Z"),
    "17m": pd.Timestamp("2025-08-01T00:00:00Z"),
}


def _df_sig(df: pd.DataFrame) -> tuple[int, int, int, float]:
    n = len(df)
    if n == 0:
        return (0, 0, 0, 0.0)
    dt_arr = df["datetime"].to_numpy()
    cl_arr = df["close"].to_numpy()
    return (n, int(pd.Timestamp(dt_arr[0]).value), int(pd.Timestamp(dt_arr[-1]).value), float(cl_arr[-1]))


def _install_memoizer() -> None:
    if getattr(btlp, "_O3_MEMO", False):
        return
    caches: dict[str, dict[Any, Any]] = {"bias": {}, "poi": {}, "mss": {}}
    orig_bias = btlp.determine_structure_bias
    orig_poi = btlp.detect_poi_zones_by_kind
    orig_mss = btlp.has_mss_displacement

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

    btlp.determine_structure_bias = _m_bias
    btlp.detect_poi_zones_by_kind = _m_poi
    btlp.has_mss_displacement = _m_mss
    setattr(btlp, "_O3_MEMO", True)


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


def _run_cfg(
    cfg: ExperimentalFlowConfig,
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
) -> list[btlp.SimTrade]:
    for tf in (cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "15min"):
        btlp._ensure_tf_frame(frames, tf)
    if cfg.min_opposing_htf_ob_room_r is not None and cfg.min_opposing_htf_ob_room_r > 0:
        btlp._ensure_tf_frame(frames, "1h")
        btlp._ensure_tf_frame(frames, "4h")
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


def _quick_stats(trades: list[btlp.SimTrade], start_utc: pd.Timestamp, end_utc: pd.Timestamp) -> dict[str, Any]:
    closed = [t for t in trades if t.outcome != "OPEN" and start_utc <= t.entry_utc <= end_utc]
    n = len(closed)
    if n == 0:
        return {
            "n": 0,
            "net_r": 0.0,
            "pf": 0.0,
            "wr_pct": 0.0,
            "sl_pct": 0.0,
            "mdd_r": 0.0,
            "buy_n": 0,
            "buy_r": 0.0,
            "sell_n": 0,
            "sell_r": 0.0,
            "tick_n": 0,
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
    sls = sum(1 for t in closed if t.outcome == "SL")
    buys = [t for t in closed if t.side == "buy"]
    sells = [t for t in closed if t.side == "sell"]
    ticks = [t for t in closed if t.tick_exact]
    t_r = np.array([float(t.r_mult) for t in ticks], dtype=np.float64) if ticks else np.empty(0)
    tgw = float(t_r[t_r > 0].sum()) if len(t_r) else 0.0
    tgl = float(-t_r[t_r < 0].sum()) if len(t_r) else 0.0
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
        "sl_pct": round(sls / n * 100.0, 1),
        "mdd_r": mdd,
        "buy_n": len(buys),
        "buy_r": round(sum(float(t.r_mult) for t in buys), 2),
        "sell_n": len(sells),
        "sell_r": round(sum(float(t.r_mult) for t in sells), 2),
        "tick_n": len(ticks),
        "tick_r": round(float(t_r.sum()), 2) if len(t_r) else 0.0,
        "tick_pf": tpf,
        "h1_r": h1_r,
        "h2_r": h2_r,
        "drift": str(dr.get("drift_status")),
        "alert": bool(dr.get("alert")),
    }


def _build_env_for_window(start_utc: pd.Timestamp, tag: str) -> tuple[Path, dict[str, pd.DataFrame], btlp.SymbolPriceStream, list[tuple[int, int, str]]]:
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
    mmap_dir = OUT_ROOT / "mmap_cache" / f"{tag}_{int(time.time() * 1000)}"
    MmapBundle.export(mmap_dir, {sym.upper(): t_map}, {sym.upper(): st_tensor}, start_utc_msc=int(start_utc.timestamp() * 1000))
    att = MmapBundle.attach(mmap_dir)
    frames = att.get_symbol_frames(sym, ALL_TFS)
    st = att.get_stream_tensor(sym)
    assert st is not None
    stream = btlp.SymbolPriceStream.from_tensor(st)
    btlp._merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "15min", "30min", "1h", "2h", "4h"})
    for tf in ("5min", "15min", "30min", "1h", "2h", "4h", "1d"):
        btlp._ensure_tf_frame(frames, tf)
    news_wins = btlp._merge_archived_news_windows(sym, btlp._precompute_news_windows_msc(sym))
    return mmap_dir, frames, stream, news_wins


def _assert_cli_parity(win_key: str, got_trades: list[btlp.SimTrade]) -> Path:
    cli_dir = OUT_ROOT / f"baseline_{win_key}"
    mp = sorted(cli_dir.glob("run_*.json"))[-1]
    obj = json.loads(mp.read_text(encoding="utf-8"))
    exp = [t for t in obj.get("trades", []) if t["flow_id"] == "O3"]
    if len(exp) != len(got_trades):
        raise AssertionError(f"Parity mismatch on {win_key}: expected {len(exp)}, got {len(got_trades)}")
    for i, (e, g) in enumerate(zip(exp, got_trades)):
        if e["entry_utc"] != g.entry_utc.isoformat() or e["outcome"] != g.outcome or abs(float(e["r_mult"]) - round(float(g.r_mult), 4)) > 1e-4:
            raise AssertionError(f"Parity trade mismatch on {win_key}[{i}]: cli={e} vs mmap={g}")
    return mp


def _eval_1d_plateau(
    base_mp_aug: Path,
    base_mp_17m: Path,
    base_cfg: ExperimentalFlowConfig,
    param_name: str,
    values: list[float | int],
    env_aug: tuple[dict[str, pd.DataFrame], btlp.SymbolPriceStream, list[tuple[int, int, str]]],
    env_17m: tuple[dict[str, pd.DataFrame], btlp.SymbolPriceStream, list[tuple[int, int, str]]],
    manifests_dir: Path,
    extra_overrides: dict[str, Any] | None = None,
    prefix: str = "cur",
) -> dict[str, Any]:
    end_utc = pd.Timestamp("2026-12-23T06:00:00Z")
    pts_aug: list[dict[str, Any]] = []
    pts_17m: list[dict[str, Any]] = []
    int_keys = {"swing_left", "macro_swing_left", "retest_window_bars", "zone_ttl_bars", "session_start_utc", "session_end_utc"}

    for v in values:
        cv = int(v) if param_name in int_keys else float(v)
        ov: dict[str, Any] = dict(extra_overrides or {})
        ov[param_name] = cv
        if param_name == "session_start_utc" and "session_end_utc" not in ov:
            ov["session_end_utc"] = 20
        if param_name == "sl_max_dist" and float(cv) > 0.85 and "tp_ceiling" not in ov:
            ov["tp_ceiling"] = round(max(1.65, float(cv) * 2.0), 2)
        cfg_v = replace(base_cfg, **ov)
        pid = f"O3_{prefix}_{param_name}_{v:g}"

        trs_aug = _run_cfg(cfg_v, env_aug[0], env_aug[1], env_aug[2], WINDOWS["aug15"])
        mp_aug = _save_light_manifest(
            manifests_dir / prefix / "aug15" / param_name / f"{pid}.json",
            WINDOWS["aug15"],
            cfg_v,
            trs_aug,
            grid_meta={"point_id": pid, "param_name": param_name, "param_value": float(v)},
        )
        ab_aug = compare_manifests_programmatic(base_mp_aug, mp_aug, flows={"O3"})

        trs_17m = _run_cfg(cfg_v, env_17m[0], env_17m[1], env_17m[2], WINDOWS["17m"])
        mp_17m = _save_light_manifest(
            manifests_dir / prefix / "17m" / param_name / f"{pid}.json",
            WINDOWS["17m"],
            cfg_v,
            trs_17m,
            grid_meta={"point_id": pid, "param_name": param_name, "param_value": float(v)},
        )
        ab_17m = compare_manifests_programmatic(base_mp_17m, mp_17m, flows={"O3"})

        st_aug = _quick_stats(trs_aug, WINDOWS["aug15"], end_utc)
        st_17m = _quick_stats(trs_17m, WINDOWS["17m"], end_utc)
        st_oos_pre_aug = _quick_stats(trs_17m, WINDOWS["17m"], WINDOWS["aug15"] - pd.Timedelta(seconds=1))
        st_1y = _quick_stats(trs_17m, WINDOWS["1y"], end_utc)

        is_scalp = cfg_v.trigger_tf in ("1min", "3min", "5min", "9min")
        tick_ok_aug = True
        if is_scalp and int(ab_aug["candidate"]["n"]) >= 5:
            tick_ok_aug = float(ab_aug["candidate"]["tick_coverage_pct"]) >= 50.0 and int(ab_aug["candidate"]["tick_n"]) >= 5

        pts_aug.append(
            {
                "point_id": pid,
                "param_name": param_name,
                "param_value": float(v),
                "manifest_path": str(mp_aug),
                "window_aligned": bool(ab_aug["start_utc_match"]),
                "is_scalp_tf": is_scalp,
                "tick_n": int(ab_aug["candidate"]["tick_n"]),
                "tick_coverage_pct": float(ab_aug["candidate"]["tick_coverage_pct"]),
                "tick_coverage_ok": tick_ok_aug,
                "ab_comparison": ab_aug,
                "stats_aug": st_aug,
                "stats_17m": st_17m,
                "stats_1y": st_1y,
                "stats_oos_pre_aug": st_oos_pre_aug,
            }
        )
        pts_17m.append(
            {
                "point_id": pid,
                "param_name": param_name,
                "param_value": float(v),
                "manifest_path": str(mp_17m),
                "window_aligned": bool(ab_17m["start_utc_match"]),
                "is_scalp_tf": is_scalp,
                "tick_n": int(ab_17m["candidate"]["tick_n"]),
                "tick_coverage_pct": float(ab_17m["candidate"]["tick_coverage_pct"]),
                "tick_coverage_ok": True,
                "ab_comparison": ab_17m,
            }
        )

    plat_aug = evaluate_plateau_series(pts_aug, min_span=3)
    plat_17m = evaluate_plateau_series(pts_17m, min_span=3)
    rows: list[dict[str, Any]] = []
    for pa, pm in zip(plat_aug, plat_17m):
        aba = pa["ab_comparison"]
        abm = pm["ab_comparison"]
        sa = pa["stats_aug"]
        sm = pa["stats_17m"]
        sy = pa["stats_1y"]
        so = pa["stats_oos_pre_aug"]
        rows.append(
            {
                "val": pa["param_value"],
                "aug_n": sa["n"],
                "aug_r": sa["net_r"],
                "aug_dr": aba["delta_net_r"],
                "aug_pf": sa["pf"],
                "aug_wr": sa["wr_pct"],
                "aug_dd": sa["mdd_r"],
                "aug_tick_r": sa["tick_r"],
                "aug_tick_pf": sa["tick_pf"],
                "aug_saved_clip": f"{aba['removed']['saved_sl']}/{aba['removed']['clipped_win']}",
                "aug_rej_exp": aba["removed"]["exp_r"],
                "aug_wf": aba["walk_forward_stable"],
                "aug_gates": aba["all_gates_passed"],
                "aug_span": pa["contiguous_span_len"],
                "aug_plat": pa["plateau_status"],
                "m17_n": sm["n"],
                "m17_r": sm["net_r"],
                "m17_dr": abm["delta_net_r"],
                "m17_pf": sm["pf"],
                "m17_wr": sm["wr_pct"],
                "m17_dd": sm["mdd_r"],
                "m17_rej_exp": abm["removed"]["exp_r"],
                "m17_wf": abm["walk_forward_stable"],
                "m17_gates": abm["all_gates_passed"],
                "m17_span": pm["contiguous_span_len"],
                "m17_plat": pm["plateau_status"],
                "y1_n": sy["n"],
                "y1_r": sy["net_r"],
                "y1_pf": sy["pf"],
                "oos_pre_n": so["n"],
                "oos_pre_r": so["net_r"],
                "oos_pre_pf": so["pf"],
            }
        )
    return {"param": param_name, "prefix": prefix, "rows": rows}


def _print_plateau_block(res: dict[str, Any]) -> None:
    print(f"\n=== PLATEAU [{res['prefix']}] :: {res['param']} ===")
    for r in res["rows"]:
        print(
            f"  val={r['val']:<6g} | AUG15: n={r['aug_n']:2d} Net={r['aug_r']:+6.2f}R(d={r['aug_dr']:+6.2f}) PF={r['aug_pf']:5.2f} WR={r['aug_wr']:4.1f}% DD={r['aug_dd']:4.2f} "
            f"Tick={r['aug_tick_r']:+5.2f}R S/C={r['aug_saved_clip']:<5s} RejE={r['aug_rej_exp']:+6.3f} WF={str(r['aug_wf']):<5s} [{r['aug_plat']}:{r['aug_span']}] "
            f"|| 17M: n={r['m17_n']:2d} Net={r['m17_r']:+6.2f}R(d={r['m17_dr']:+6.2f}) PF={r['m17_pf']:5.2f} DD={r['m17_dd']:4.2f} RejE={r['m17_rej_exp']:+6.3f} WF={str(r['m17_wf']):<5s} [{r['m17_plat']}:{r['m17_span']}] "
            f"|| 1Y={r['y1_r']:+6.2f}R(PF={r['y1_pf']:4.2f}) OOS_PreAug={r['oos_pre_r']:+6.2f}R(PF={r['oos_pre_pf']:4.2f},n={r['oos_pre_n']})"
        )


def main() -> int:
    t0 = time.monotonic()
    _install_memoizer()
    cfgs = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    base_cfg = cfgs["O3"]
    end_utc = pd.Timestamp("2026-12-23T06:00:00Z")

    mmap_aug, f_aug, s_aug, nw_aug = _build_env_for_window(WINDOWS["aug15"], "o3_aug15")
    mmap_17m, f_17m, s_17m, nw_17m = _build_env_for_window(WINDOWS["17m"], "o3_17m")
    try:
        trs_base_aug = _run_cfg(base_cfg, f_aug, s_aug, nw_aug, WINDOWS["aug15"])
        trs_base_17m = _run_cfg(base_cfg, f_17m, s_17m, nw_17m, WINDOWS["17m"])
        mp_base_aug = _assert_cli_parity("aug15", trs_base_aug)
        mp_base_17m = _assert_cli_parity("17m", trs_base_17m)
        print(
            f"[PARITY 100% OK] MmapBundle matches CLI backtest_live_parity.py on aug15 ({len(trs_base_aug)} trades) & 17m ({len(trs_base_17m)} trades) in {time.monotonic() - t0:.1f}s.",
            flush=True,
        )

        env_aug = (f_aug, s_aug, nw_aug)
        env_17m = (f_17m, s_17m, nw_17m)
        manifests_dir = OUT_ROOT / "grid_manifests"

        grids_15m: dict[str, list[float | int]] = {
            "max_chase_atr": [0.40, 0.55, 0.70, 0.85, 1.00, 1.15, 1.30, 1.50, 1.75, 2.00],
            "primary_rr": [1.15, 1.25, 1.30, 1.35, 1.40, 1.50, 1.65, 1.80],
            "displacement_mult": [0.35, 0.45, 0.50, 0.55, 0.65, 0.75, 0.85],
            "buffer_atr_mult": [0.40, 0.55, 0.70, 0.85, 1.00, 1.15],
            "retest_window_bars": [4, 6, 8, 10, 12, 16, 20],
            "zone_ttl_bars": [16, 24, 32, 40, 48, 64],
            "swing_left": [2, 3, 4],
            "macro_swing_left": [2, 3, 4, 5],
            "max_mss_body_atr": [1.05, 1.20, 1.35, 1.50, 1.65, 1.90],
            "max_macro_e21_counter_atr": [0.00, 0.15, 0.30, 0.50, 0.75],
            "min_opposing_htf_ob_room_r": [0.60, 0.80, 1.00, 1.20, 1.50],
            "same_side_sl_cooldown_hours": [2.0, 4.0, 6.0, 8.0, 12.0, 24.0],
            "sl_max_dist": [0.85, 1.05, 1.25, 1.45, 1.70],
            "session_start_utc": [6, 7, 11, 12, 13, 14],
        }

        report: dict[str, Any] = {"phase1_15m_1h_4h_1d": {}, "phase2_struct_and_tf": [], "phase3_2d_plateaus": {}}
        for p_name, vals in grids_15m.items():
            res = _eval_1d_plateau(mp_base_aug, mp_base_17m, base_cfg, p_name, vals, env_aug, env_17m, manifests_dir, prefix="15m_1h_4h")
            report["phase1_15m_1h_4h_1d"][p_name] = res["rows"]
            _print_plateau_block(res)

        print("\n================ PHASE 2: STRUCTURAL & MULTI-TIMEFRAME ARCHITECTURES ================")
        tf_candidates: list[tuple[str, dict[str, Any]]] = [
            ("15m_1h_4h_base", {}),
            ("15m_1h_4h_align", {"align_setup_bias": True}),
            ("15m_1h_4h_dynSL", {"sl_min_dist": None, "sl_max_dist": None, "tp_floor": None, "tp_ceiling": None}),
            ("15m_1h_4h_24h", {"london_ny_only": False}),
            ("5m_1h_4h_raw", {"trigger_tf": "5min", "setup_tf": "1h", "macro_tf": "4h"}),
            ("5m_1h_4h_align", {"trigger_tf": "5min", "setup_tf": "1h", "macro_tf": "4h", "align_setup_bias": True}),
            ("5m_1h_4h_chase1.2", {"trigger_tf": "5min", "setup_tf": "1h", "macro_tf": "4h", "max_chase_atr": 1.2}),
            ("5m_1h_4h_align_chase1.2", {"trigger_tf": "5min", "setup_tf": "1h", "macro_tf": "4h", "align_setup_bias": True, "max_chase_atr": 1.2}),
            ("5m_30m_4h_raw", {"trigger_tf": "5min", "setup_tf": "30min", "macro_tf": "4h"}),
            ("5m_30m_4h_align", {"trigger_tf": "5min", "setup_tf": "30min", "macro_tf": "4h", "align_setup_bias": True}),
            ("5m_30m_2h_raw", {"trigger_tf": "5min", "setup_tf": "30min", "macro_tf": "2h"}),
            ("5m_30m_2h_align", {"trigger_tf": "5min", "setup_tf": "30min", "macro_tf": "2h", "align_setup_bias": True}),
            ("5m_15m_1h_raw", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"}),
            ("5m_15m_1h_align", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "align_setup_bias": True}),
            ("5m_15m_1h_nymex", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "session_start_utc": 12, "session_end_utc": 20}),
            ("5m_15m_1h_align_nymex", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "align_setup_bias": True, "session_start_utc": 12, "session_end_utc": 20}),
            ("5m_15m_4h_raw", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "4h"}),
            ("5m_15m_4h_align", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "4h", "align_setup_bias": True}),
            ("15m_1h_2h_raw", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "2h"}),
            ("15m_1h_2h_align", {"trigger_tf": "15min", "setup_tf": "1h", "macro_tf": "2h", "align_setup_bias": True}),
        ]

        for lbl, ov in tf_candidates:
            c_tf = replace(base_cfg, **ov)
            ta = _run_cfg(c_tf, f_aug, s_aug, nw_aug, WINDOWS["aug15"])
            tm = _run_cfg(c_tf, f_17m, s_17m, nw_17m, WINDOWS["17m"])
            sa = _quick_stats(ta, WINDOWS["aug15"], end_utc)
            sm = _quick_stats(tm, WINDOWS["17m"], end_utc)
            sy = _quick_stats(tm, WINDOWS["1y"], end_utc)
            so = _quick_stats(tm, WINDOWS["17m"], WINDOWS["aug15"] - pd.Timedelta(seconds=1))
            rec = {"label": lbl, "overrides": ov, "aug15": sa, "17m": sm, "1y": sy, "oos_pre_aug": so}
            report["phase2_struct_and_tf"].append(rec)
            print(
                f"  {lbl:24s} | AUG15: n={sa['n']:2d} Net={sa['net_r']:+6.2f}R PF={sa['pf']:5.2f} WR={sa['wr_pct']:4.1f}% DD={sa['mdd_r']:4.2f} Tick={sa['tick_r']:+5.2f}R(n={sa['tick_n']:2d}) "
                f"|| 17M: n={sm['n']:3d} Net={sm['net_r']:+6.2f}R PF={sm['pf']:5.2f} DD={sm['mdd_r']:4.2f} (B={sm['buy_r']:+5.1f}/S={sm['sell_r']:+5.1f}) "
                f"|| 1Y: n={sy['n']:2d} Net={sy['net_r']:+6.2f}R PF={sy['pf']:5.2f} || OOS_PreAug: n={so['n']:2d} Net={so['net_r']:+6.2f}R PF={so['pf']:5.2f}"
            )

        _atomic_write_json(OUT_ROOT / "phase1_2_report.json", report)
        print(f"\n[DONE PHASE 1 & 2] Elapsed={time.monotonic() - t0:.1f}s -> saved phase1_2_report.json", flush=True)
    finally:
        MmapBundle.cleanup(mmap_aug)
        MmapBundle.cleanup(mmap_17m)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

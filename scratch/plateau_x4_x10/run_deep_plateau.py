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
from scripts.portfolio_replay import replay_portfolio
from tools.quant_tournament_harness import evaluate_plateau_series
from tools.radartrading_ops import compare_manifests_programmatic
from tools.radartrading_ops.diagnostics import _compute_trade_excursion

OUT_ROOT = ROOT / "scratch" / "plateau_x4_x10"
BASELINE_MANIFEST = OUT_ROOT / "baseline_full" / "run_20261223T024254Z_1a2398a2.json"

ALL_TFS = [
    "1min",
    "3min",
    "5min",
    "9min",
    "15min",
    "20min",
    "30min",
    "45min",
    "1h",
    "2h",
    "3h",
    "4h",
    "1d",
]


def _df_sig(df: pd.DataFrame) -> tuple[int, int, int, float]:
    n = len(df)
    if n == 0:
        return (0, 0, 0, 0.0)
    dt_arr = df["datetime"].to_numpy()
    cl_arr = df["close"].to_numpy()
    return (n, int(pd.Timestamp(dt_arr[0]).value), int(pd.Timestamp(dt_arr[-1]).value), float(cl_arr[-1]))


def _install_pure_smc_memoizer() -> dict[str, dict[Any, Any]]:
    caches: dict[str, dict[Any, Any]] = {
        "bias": {},
        "poi": {},
        "ict": {},
        "mss": {},
    }
    if getattr(btlp, "_MEMO_INSTALLED", False):
        return getattr(btlp, "_MEMO_CACHES")

    orig_bias = btlp.determine_structure_bias
    orig_poi = btlp.detect_poi_zones_by_kind
    orig_ict = btlp.find_ict_2022_zones
    orig_mss = btlp.has_mss_displacement

    def _memo_bias(frame: pd.DataFrame, left: int = 2) -> Any:
        key = (_df_sig(frame), int(left))
        c = caches["bias"]
        if key in c:
            return c[key]
        res = orig_bias(frame, left=left)
        c[key] = res
        return res

    def _memo_poi(frame: pd.DataFrame, side: Any, poi_kind: str, left: int = 2) -> Any:
        key = (_df_sig(frame), str(side), str(poi_kind), int(left))
        c = caches["poi"]
        if key in c:
            return list(c[key])
        res = orig_poi(frame, side, poi_kind, left=left)
        c[key] = tuple(res)
        return res

    def _memo_ict(
        trigger_frame: pd.DataFrame,
        setup_frame: pd.DataFrame,
        side: Any,
        swing_left: int = 3,
        lookback_bars: int = 10,
        max_fvg_age_bars: int = 6,
    ) -> Any:
        key = (_df_sig(trigger_frame), _df_sig(setup_frame), str(side), int(swing_left), int(lookback_bars), int(max_fvg_age_bars))
        c = caches["ict"]
        if key in c:
            return list(c[key])
        res = orig_ict(
            trigger_frame,
            setup_frame,
            side,
            swing_left=swing_left,
            lookback_bars=lookback_bars,
            max_fvg_age_bars=max_fvg_age_bars,
        )
        c[key] = tuple(res)
        return res

    def _memo_mss(
        frame: pd.DataFrame,
        side: Any,
        displacement_atr: float = 0.55,
        swing_window: int = 2,
    ) -> bool:
        key = (_df_sig(frame), str(side), round(float(displacement_atr), 6), int(swing_window))
        c = caches["mss"]
        if key in c:
            return bool(c[key])
        res = bool(orig_mss(frame, side, displacement_atr=displacement_atr, swing_window=swing_window))
        c[key] = res
        return res

    btlp.determine_structure_bias = _memo_bias
    btlp.detect_poi_zones_by_kind = _memo_poi
    btlp.find_ict_2022_zones = _memo_ict
    btlp.has_mss_displacement = _memo_mss
    setattr(btlp, "_MEMO_INSTALLED", True)
    setattr(btlp, "_MEMO_CACHES", caches)
    return caches


def _atomic_write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    tmp.replace(path)


def _run_single_cfg(
    cfg: ExperimentalFlowConfig,
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
) -> list[btlp.SimTrade]:
    sym = cfg.symbol
    for tf in (cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "15min"):
        btlp._ensure_tf_frame(frames, tf)
    if cfg.min_opposing_htf_ob_room_r is not None and cfg.min_opposing_htf_ob_room_r > 0:
        btlp._ensure_tf_frame(frames, "1h")
        btlp._ensure_tf_frame(frames, "4h")
    cfg_sl_tp_ov = {
        "buffer_cap_atr": cfg.buffer_cap_atr,
        "sl_min_dist": cfg.sl_min_dist,
        "sl_max_dist": cfg.sl_max_dist,
        "max_sl_atr": cfg.max_sl_atr,
        "max_sl_chase_atr": cfg.max_sl_chase_atr,
        "tp_floor_override": cfg.tp_floor,
        "tp_ceiling_override": cfg.tp_ceiling,
    }
    if cfg.poi_kind == "ict_2022":
        return btlp.backtest_ict_2022_flow(
            sym,
            cfg.flow_id,
            cfg.trigger_tf,
            cfg.setup_tf,
            cfg.macro_tf,
            frames,
            stream,
            news_wins,
            start_utc,
            swing_left=cfg.swing_left,
            macro_swing_left=cfg.macro_swing_left,
            buf_mult=cfg.buffer_atr_mult,
            primary_rr=cfg.primary_rr,
            max_chase=cfg.max_chase_atr,
            max_mss_body=cfg.max_mss_body_atr,
            london_ny_only=cfg.london_ny_only,
            asia_weekend_only=cfg.asia_weekend_only,
            session_start_utc=cfg.session_start_utc,
            session_end_utc=cfg.session_end_utc,
            align_setup=cfg.align_setup_bias,
            max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
            min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
            same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
            live_cent_mode=bool(cfg.live_mode),
            sl_tp_overrides=cfg_sl_tp_ov,
            carry_busy_until=None,
        )
    return btlp.backtest_experimental_poi_flow(
        sym,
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
        sl_tp_overrides=cfg_sl_tp_ov,
        carry_busy_until=None,
    )


def _summarize_trades(
    trades: list[btlp.SimTrade],
    start_utc: pd.Timestamp,
    end_utc: pd.Timestamp,
    stream: btlp.SymbolPriceStream | None = None,
) -> dict[str, Any]:
    closed = [t for t in trades if t.outcome != "OPEN"]
    n = len(closed)
    if n == 0:
        return {
            "n": 0,
            "tp": 0,
            "trail": 0,
            "be": 0,
            "sl": 0,
            "net_r": 0.0,
            "pf": 0.0,
            "wr_pct": 0.0,
            "tp_pct": 0.0,
            "sl_pct": 0.0,
            "exp_r": 0.0,
            "mdd_r": 0.0,
            "avg_sl": 0.0,
            "avg_tp": 0.0,
            "tick_n": 0,
            "tick_cov_pct": 0.0,
            "buy_n": 0,
            "buy_net_r": 0.0,
            "sell_n": 0,
            "sell_net_r": 0.0,
            "h1_n": 0,
            "h1_net_r": 0.0,
            "h1_pf": 0.0,
            "h2_n": 0,
            "h2_net_r": 0.0,
            "h2_pf": 0.0,
            "last45d_n": 0,
            "last45d_net_r": 0.0,
            "last45d_pf": 0.0,
            "portfolio_accepted": 0,
            "portfolio_rejected": 0,
            "portfolio_net_r": 0.0,
            "sl_drift_status": "INSUFFICIENT_SAMPLE",
            "sl_drift_alert": False,
            "prior_sl_pct": 0.0,
            "tail_sl_pct": 0.0,
            "sl_pathologies": {},
        }
    r_arr = np.array([float(t.r_mult) for t in closed], dtype=np.float64)
    gw = float(r_arr[r_arr > 0].sum())
    gl = float(-r_arr[r_arr < 0].sum())
    pf = round(gw / gl, 2) if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
    eq = np.cumsum(r_arr)
    pk = np.maximum.accumulate(np.maximum(0.0, eq))
    mdd = round(float(np.max(pk - eq)), 2)
    tp_c = sum(1 for t in closed if t.outcome == "TP")
    tr_c = sum(1 for t in closed if t.outcome == "TRAIL")
    be_c = sum(1 for t in closed if t.outcome == "BE")
    sl_c = sum(1 for t in closed if t.outcome == "SL")
    tick_n = sum(1 for t in closed if t.tick_exact)

    buy_trs = [t for t in closed if t.side == "buy"]
    sell_trs = [t for t in closed if t.side == "sell"]

    mid_cal = start_utc + (end_utc - start_utc) / 2
    cut_45d = end_utc - pd.Timedelta(days=45)

    def _sub_stats(sub: list[btlp.SimTrade]) -> tuple[int, float, float]:
        if not sub:
            return 0, 0.0, 0.0
        sr = np.array([float(x.r_mult) for x in sub], dtype=np.float64)
        sgw = float(sr[sr > 0].sum())
        sgl = float(-sr[sr < 0].sum())
        spf = round(sgw / sgl, 2) if sgl > 1e-9 else (99.0 if sgw > 0 else 0.0)
        return len(sub), round(float(sr.sum()), 2), spf

    h1_n, h1_net, h1_pf = _sub_stats([t for t in closed if t.entry_utc < mid_cal])
    h2_n, h2_net, h2_pf = _sub_stats([t for t in closed if t.entry_utc >= mid_cal])
    d45_n, d45_net, d45_pf = _sub_stats([t for t in closed if t.entry_utc >= cut_45d])

    rep = replay_portfolio(closed)
    df_dr = pd.DataFrame(
        [{"entry_utc": t.entry_utc, "outcome": t.outcome, "r_mult": float(t.r_mult)} for t in closed]
    )
    dr = compute_rolling_sl_drift(df_dr, time_key="entry_utc", outcome_key="outcome", include_daily_series=False)

    path_cnt: dict[str, int] = {}
    if stream is not None:
        for t in closed:
            if t.outcome != "SL":
                continue
            ex = _compute_trade_excursion(
                {
                    "side": t.side,
                    "entry": t.entry,
                    "sl": t.sl,
                    "tp": t.tp,
                    "risk": t.risk,
                    "r_mult": t.r_mult,
                    "lifecycle_note": t.lifecycle_note,
                    "outcome": t.outcome,
                    "entry_utc": t.entry_utc,
                    "exit_utc": t.exit_utc,
                },
                stream,
            )
            pk_name = str(ex.get("sl_pathology") or "UNKNOWN")
            path_cnt[pk_name] = path_cnt.get(pk_name, 0) + 1

    return {
        "n": n,
        "tp": tp_c,
        "trail": tr_c,
        "be": be_c,
        "sl": sl_c,
        "net_r": round(float(r_arr.sum()), 2),
        "pf": pf,
        "wr_pct": round((tp_c + tr_c) / n * 100.0, 1),
        "tp_pct": round(tp_c / n * 100.0, 1),
        "sl_pct": round(sl_c / n * 100.0, 1),
        "exp_r": round(float(r_arr.mean()), 3),
        "mdd_r": mdd,
        "avg_sl": round(float(np.mean([t.risk for t in closed])), 2),
        "avg_tp": round(float(np.mean([abs(t.tp - t.entry) for t in closed])), 2),
        "tick_n": tick_n,
        "tick_cov_pct": round(tick_n / n * 100.0, 1),
        "buy_n": len(buy_trs),
        "buy_net_r": round(sum(float(t.r_mult) for t in buy_trs), 2),
        "sell_n": len(sell_trs),
        "sell_net_r": round(sum(float(t.r_mult) for t in sell_trs), 2),
        "h1_n": h1_n,
        "h1_net_r": h1_net,
        "h1_pf": h1_pf,
        "h2_n": h2_n,
        "h2_net_r": h2_net,
        "h2_pf": h2_pf,
        "last45d_n": d45_n,
        "last45d_net_r": d45_net,
        "last45d_pf": d45_pf,
        "portfolio_accepted": len(rep.accepted),
        "portfolio_rejected": len(rep.rejected),
        "portfolio_net_r": round(float(rep.net_r_accepted), 2),
        "sl_drift_status": str(dr.get("drift_status")),
        "sl_drift_alert": bool(dr.get("alert")),
        "prior_sl_pct": round(float(dr.get("prior_sl_pct") or 0.0), 1),
        "tail_sl_pct": round(float(dr.get("tail_sl_pct") or 0.0), 1),
        "sl_pathologies": path_cnt,
    }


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


def _export_mmap_for_window(start_utc: pd.Timestamp, tag: str) -> Path:
    settings = get_settings()
    sym = "XAUUSDc"
    rp = get_risk_profile(sym)
    t_map, _, stream_tensor = load_merged_symbol_tensors(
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
    MmapBundle.export(
        mmap_dir,
        {sym.upper(): t_map},
        {sym.upper(): stream_tensor},
        start_utc_msc=int(start_utc.timestamp() * 1000),
    )
    return mmap_dir


def _attach_mmap_window(mmap_dir: Path) -> tuple[dict[str, pd.DataFrame], btlp.SymbolPriceStream, list[tuple[int, int, str]]]:
    sym = "XAUUSDc"
    attached = MmapBundle.attach(mmap_dir)
    frames = attached.get_symbol_frames(sym, ALL_TFS)
    st_tensor = attached.get_stream_tensor(sym)
    assert st_tensor is not None
    stream = btlp.SymbolPriceStream.from_tensor(st_tensor)
    btlp._merge_ohlcv_from_ticks(
        frames,
        stream,
        {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h"},
    )
    news_wins = btlp._merge_archived_news_windows(sym, btlp._precompute_news_windows_msc(sym))
    return frames, stream, news_wins


def _assert_parity_against_cli_baseline(
    x4_trs: list[btlp.SimTrade],
    x10_trs: list[btlp.SimTrade],
) -> None:
    if not BASELINE_MANIFEST.exists():
        raise FileNotFoundError(f"Missing CLI baseline manifest: {BASELINE_MANIFEST}")
    cli_obj = json.loads(BASELINE_MANIFEST.read_text(encoding="utf-8"))
    cli_trades = cli_obj.get("trades") or []
    for fid, got in (("X4", x4_trs), ("X10", x10_trs)):
        exp = [t for t in cli_trades if t["flow_id"] == fid]
        if len(exp) != len(got):
            raise AssertionError(f"Parity mismatch {fid}: expected {len(exp)} trades, got {len(got)}")
        for idx, (e, g) in enumerate(zip(exp, got)):
            if (
                e["entry_utc"] != g.entry_utc.isoformat()
                or e["outcome"] != g.outcome
                or abs(float(e["r_mult"]) - round(float(g.r_mult), 4)) > 1e-4
            ):
                raise AssertionError(f"Trade mismatch {fid}[{idx}]: cli={e} vs mmap={g}")


def _evaluate_1d_grid_against_ref(
    ref_manifest: Path,
    pts_info: list[dict[str, Any]],
    flow_id: str,
    is_scalp: bool,
) -> list[dict[str, Any]]:
    raw_eval: list[dict[str, Any]] = []
    for item in pts_info:
        ab = compare_manifests_programmatic(ref_manifest, item["manifest_path"], flows={flow_id})
        cand_n = int(ab["candidate"]["n"])
        tick_n = int(ab["candidate"].get("tick_n", 0))
        tick_cov = float(ab["candidate"].get("tick_coverage_pct", 0.0))
        tick_ok = True
        if is_scalp and cand_n >= 5:
            tick_ok = tick_cov >= 50.0 and tick_n >= 5
        raw_eval.append(
            {
                "point_id": item["point_id"],
                "param_name": item["param_name"],
                "param_value": float(item["param_value"]),
                "manifest_path": str(item["manifest_path"]),
                "window_aligned": bool(ab["start_utc_match"]),
                "is_scalp_tf": is_scalp,
                "tick_n": tick_n,
                "tick_coverage_pct": tick_cov,
                "tick_coverage_ok": tick_ok,
                "ab_comparison": ab,
                "full_metrics": item["metrics"],
            }
        )
    return evaluate_plateau_series(raw_eval, min_span=3)


def _compact_series(series: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out_s: list[dict[str, Any]] = []
    for pt in series:
        ab = pt["ab_comparison"]
        fm = pt["full_metrics"]
        out_s.append(
            {
                "val": pt["param_value"],
                "n": fm["n"],
                "net_r": fm["net_r"],
                "dnet_r": ab["delta_net_r"],
                "pf": fm["pf"],
                "wr_pct": fm["wr_pct"],
                "mdd_r": fm["mdd_r"],
                "dmdd_r": ab["delta_mdd_r"],
                "h1_net_r": fm["h1_net_r"],
                "h2_net_r": fm["h2_net_r"],
                "last45d_net_r": fm["last45d_net_r"],
                "tick_cov_pct": fm["tick_cov_pct"],
                "saved_sl": ab["removed"]["saved_sl"],
                "clipped_win": ab["removed"]["clipped_win"],
                "rej_exp_r": round(float(ab["removed"]["exp_r"]), 3),
                "added_n": ab["added"]["n"],
                "added_exp_r": round(float(ab["added"]["exp_r"]), 3),
                "wf_ok": ab["walk_forward_stable"],
                "no_tail_creep": ab["no_new_tail_sl_creep"],
                "drift_status": fm["sl_drift_status"],
                "span": pt["contiguous_span_len"],
                "plateau_status": pt["plateau_status"],
                "verdict": pt["verdict"],
            }
        )
    return out_s


def _worker_run_trio_task(task: dict[str, Any]) -> dict[str, Any]:
    _install_pure_smc_memoizer()
    fid: str = task["fid"]
    trio_key: str = task["trio_key"]
    t_tf, s_tf, m_tf = task["tfs"]
    is_scalp: bool = task["is_scalp"]
    grids_def: dict[str, list[float | int]] = task["grids_def"]
    mmap_dir = Path(task["mmap_dir"])
    cur_mp = Path(task["cur_mp"])
    manifests_dir = Path(task["manifests_dir"])
    start_full = pd.Timestamp(task["start_utc"])
    end_utc = pd.Timestamp(task["end_utc"])
    run_struct: bool = bool(task["run_struct"])

    cfgs_map = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    base_cfg = cfgs_map[fid]
    frames, stream, news_wins = _attach_mmap_window(mmap_dir)

    anchor_cfg = replace(base_cfg, trigger_tf=t_tf, setup_tf=s_tf, macro_tf=m_tf)
    anchor_trs = _run_single_cfg(anchor_cfg, frames, stream, news_wins, start_full)
    anchor_mp = _save_light_manifest(
        manifests_dir / f"{fid}_{trio_key}_anchor.json",
        start_full,
        anchor_cfg,
        anchor_trs,
    )
    anchor_metrics = _summarize_trades(anchor_trs, start_full, end_utc, stream=stream)
    ab_vs_cur = compare_manifests_programmatic(cur_mp, anchor_mp, flows={fid})
    anchor_info = {
        "timeframes": f"{t_tf}/{s_tf}/{m_tf}",
        "metrics": anchor_metrics,
        "ab_vs_current_5m_1h_4h": {
            "delta_net_r": ab_vs_cur["delta_net_r"],
            "delta_mdd_r": ab_vs_cur["delta_mdd_r"],
            "all_gates_passed": ab_vs_cur["all_gates_passed"],
            "net_r_improved": ab_vs_cur["net_r_improved"],
            "max_dd_ok": ab_vs_cur["max_dd_ok"],
            "rejected_expectancy_negative": ab_vs_cur["rejected_expectancy_negative"],
            "walk_forward_stable": ab_vs_cur["walk_forward_stable"],
            "no_new_tail_sl_creep": ab_vs_cur["no_new_tail_sl_creep"],
            "removed": ab_vs_cur["removed"],
            "added": ab_vs_cur["added"],
        },
    }

    grids_vs_cur: dict[str, Any] = {}
    grids_vs_anc: dict[str, Any] = {}

    for p_name, vals in grids_def.items():
        pts_info: list[dict[str, Any]] = []
        for val in vals:
            cast_val = int(val) if p_name in ("swing_left", "retest_window_bars", "zone_ttl_bars") else float(val)
            cand_cfg = replace(anchor_cfg, **{p_name: cast_val})
            if p_name == "sl_min_dist" and float(cast_val) < 10.0:
                cand_cfg = replace(cand_cfg, tp_floor=round(float(cast_val) * 1.5, 2))
            cand_trs = _run_single_cfg(cand_cfg, frames, stream, news_wins, start_full)
            pid = f"{fid}_{trio_key}_{p_name}_{val:g}"
            mp = _save_light_manifest(
                manifests_dir / trio_key / p_name / f"{pid}.json",
                start_full,
                cand_cfg,
                cand_trs,
                grid_meta={"point_id": pid, "param_name": p_name, "param_value": float(val)},
            )
            m_sum = _summarize_trades(cand_trs, start_full, end_utc, stream=None)
            pts_info.append(
                {
                    "point_id": pid,
                    "param_name": p_name,
                    "param_value": float(val),
                    "manifest_path": mp,
                    "metrics": m_sum,
                }
            )
        grids_vs_cur[p_name] = _compact_series(_evaluate_1d_grid_against_ref(cur_mp, pts_info, fid, is_scalp))
        grids_vs_anc[p_name] = _compact_series(_evaluate_1d_grid_against_ref(anchor_mp, pts_info, fid, is_scalp))

    sv_out: dict[str, Any] = {}
    if run_struct:
        struct_variants = {
            "align_setup_true": replace(anchor_cfg, align_setup_bias=True),
            "all_sessions_24h": replace(anchor_cfg, london_ny_only=False),
            "dynamic_sl_tp_none": replace(
                anchor_cfg,
                sl_min_dist=None,
                sl_max_dist=None,
                tp_floor=None,
                tp_ceiling=None,
            ),
            "align_plus_dynamic_sl": replace(
                anchor_cfg,
                align_setup_bias=True,
                sl_min_dist=None,
                sl_max_dist=None,
                tp_floor=None,
                tp_ceiling=None,
            ),
            "cooldown_2h_same_side": replace(anchor_cfg, same_side_sl_cooldown_hours=2.0),
        }
        for sv_name, sv_cfg in struct_variants.items():
            sv_trs = _run_single_cfg(sv_cfg, frames, stream, news_wins, start_full)
            sv_out[sv_name] = _summarize_trades(sv_trs, start_full, end_utc, stream=None)

    return {
        "fid": fid,
        "trio_key": trio_key,
        "anchor": anchor_info,
        "grids_vs_cur": grids_vs_cur,
        "grids_vs_anc": grids_vs_anc,
        "struct_variants": sv_out,
    }


def _worker_run_year_anchor(task: dict[str, Any]) -> dict[str, Any]:
    _install_pure_smc_memoizer()
    fid: str = task["fid"]
    trio_key: str = task["trio_key"]
    t_tf, s_tf, m_tf = task["tfs"]
    mmap_dir = Path(task["mmap_dir"])
    start_year = pd.Timestamp(task["start_utc"])
    end_utc = pd.Timestamp(task["end_utc"])
    cfgs_map = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    yr_cfg = replace(cfgs_map[fid], trigger_tf=t_tf, setup_tf=s_tf, macro_tf=m_tf)
    frames, stream, news_wins = _attach_mmap_window(mmap_dir)
    yr_trs = _run_single_cfg(yr_cfg, frames, stream, news_wins, start_year)
    return {
        "fid": fid,
        "trio_key": trio_key,
        "metrics": _summarize_trades(yr_trs, start_year, end_utc, stream=stream),
    }


def main() -> int:
    t0 = time.monotonic()
    _install_pure_smc_memoizer()
    cfgs_map = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    x4_base = cfgs_map["X4"]
    x10_base = cfgs_map["X10"]

    start_full = pd.Timestamp("2026-08-15 00:00:00+00:00")
    end_utc = pd.Timestamp("2026-12-23 02:39:00+00:00")

    mmap_dir = _export_mmap_for_window(start_full, "full_aug15")
    try:
        frames, stream, news_wins = _attach_mmap_window(mmap_dir)
        x4_cur_trs = _run_single_cfg(x4_base, frames, stream, news_wins, start_full)
        x10_cur_trs = _run_single_cfg(x10_base, frames, stream, news_wins, start_full)
        _assert_parity_against_cli_baseline(x4_cur_trs, x10_cur_trs)
        print(
            f"[PARITY OK] Memoized MmapBundle matches CLI backtest_live_parity.py 100% on X4 ({len(x4_cur_trs)}) & X10 ({len(x10_cur_trs)}) in {time.monotonic() - t0:.1f}s.",
            flush=True,
        )
        del frames, stream

        manifests_dir = OUT_ROOT / "manifests_full"
        x4_cur_mp = _save_light_manifest(manifests_dir / "X4_5m_1h_4h_base.json", start_full, x4_base, x4_cur_trs)
        x10_cur_mp = _save_light_manifest(manifests_dir / "X10_5m_1h_4h_base.json", start_full, x10_base, x10_cur_trs)

        x4_grids_scalp: dict[str, list[float | int]] = {
            "displacement_mult": [0.35, 0.45, 0.55, 0.65, 0.75, 0.85],
            "buffer_atr_mult": [0.40, 0.55, 0.70, 0.85, 1.00, 1.15],
            "primary_rr": [1.20, 1.35, 1.50, 1.60, 1.75, 1.90],
            "max_chase_atr": [1.00, 1.50, 2.00, 2.50, 3.00],
            "retest_window_bars": [8, 12, 16, 20, 24],
            "zone_ttl_bars": [24, 36, 48, 64, 80],
            "swing_left": [2, 3, 4],
            "sl_min_dist": [5.0, 7.0, 8.5, 10.0, 12.0],
        }
        x4_grids_cur: dict[str, list[float | int]] = {
            "displacement_mult": [0.35, 0.45, 0.55, 0.65, 0.75],
            "buffer_atr_mult": [0.40, 0.55, 0.70, 0.85, 1.00],
            "primary_rr": [1.35, 1.50, 1.60, 1.75, 1.90],
            "swing_left": [2, 3, 4],
        }

        x10_grids_scalp: dict[str, list[float | int]] = {
            "buffer_atr_mult": [0.35, 0.50, 0.65, 0.80, 0.95, 1.15],
            "primary_rr": [1.30, 1.45, 1.60, 1.80, 2.00, 2.20],
            "max_chase_atr": [0.80, 1.20, 1.60, 2.00, 2.50, 3.00],
            "max_mss_body_atr": [1.15, 1.40, 1.65, 1.90, 2.20],
            "swing_left": [2, 3, 4, 5],
            "sl_min_dist": [5.0, 7.0, 8.5, 10.0, 12.0],
        }
        x10_grids_cur: dict[str, list[float | int]] = {
            "buffer_atr_mult": [0.35, 0.50, 0.65, 0.80, 0.95],
            "primary_rr": [1.45, 1.60, 1.80, 2.00, 2.20],
            "max_chase_atr": [1.20, 1.60, 2.00, 2.50, 3.00],
            "swing_left": [2, 3, 4, 5],
        }

        tasks = [
            {
                "fid": "X4",
                "trio_key": "3m_9m_1h",
                "tfs": ("3min", "9min", "1h"),
                "is_scalp": True,
                "grids_def": x4_grids_scalp,
                "mmap_dir": str(mmap_dir),
                "cur_mp": str(x4_cur_mp),
                "manifests_dir": str(manifests_dir),
                "start_utc": start_full.isoformat(),
                "end_utc": end_utc.isoformat(),
                "run_struct": True,
            },
            {
                "fid": "X4",
                "trio_key": "3m_9m_45m",
                "tfs": ("3min", "9min", "45min"),
                "is_scalp": True,
                "grids_def": x4_grids_scalp,
                "mmap_dir": str(mmap_dir),
                "cur_mp": str(x4_cur_mp),
                "manifests_dir": str(manifests_dir),
                "start_utc": start_full.isoformat(),
                "end_utc": end_utc.isoformat(),
                "run_struct": True,
            },
            {
                "fid": "X10",
                "trio_key": "3m_9m_1h",
                "tfs": ("3min", "9min", "1h"),
                "is_scalp": True,
                "grids_def": x10_grids_scalp,
                "mmap_dir": str(mmap_dir),
                "cur_mp": str(x10_cur_mp),
                "manifests_dir": str(manifests_dir),
                "start_utc": start_full.isoformat(),
                "end_utc": end_utc.isoformat(),
                "run_struct": True,
            },
            {
                "fid": "X10",
                "trio_key": "3m_9m_45m",
                "tfs": ("3min", "9min", "45min"),
                "is_scalp": True,
                "grids_def": x10_grids_scalp,
                "mmap_dir": str(mmap_dir),
                "cur_mp": str(x10_cur_mp),
                "manifests_dir": str(manifests_dir),
                "start_utc": start_full.isoformat(),
                "end_utc": end_utc.isoformat(),
                "run_struct": True,
            },
            {
                "fid": "X4",
                "trio_key": "5m_1h_4h",
                "tfs": ("5min", "1h", "4h"),
                "is_scalp": False,
                "grids_def": x4_grids_cur,
                "mmap_dir": str(mmap_dir),
                "cur_mp": str(x4_cur_mp),
                "manifests_dir": str(manifests_dir),
                "start_utc": start_full.isoformat(),
                "end_utc": end_utc.isoformat(),
                "run_struct": False,
            },
            {
                "fid": "X10",
                "trio_key": "5m_1h_4h",
                "tfs": ("5min", "1h", "4h"),
                "is_scalp": False,
                "grids_def": x10_grids_cur,
                "mmap_dir": str(mmap_dir),
                "cur_mp": str(x10_cur_mp),
                "manifests_dir": str(manifests_dir),
                "start_utc": start_full.isoformat(),
                "end_utc": end_utc.isoformat(),
                "run_struct": False,
            },
        ]

        report: dict[str, Any] = {
            "window_full": {"start_utc": start_full.isoformat(), "end_utc": end_utc.isoformat()},
            "X4": {"anchors": {}, "grids_vs_current": {}, "grids_vs_trio_anchor": {}, "structural_variants": {}},
            "X10": {"anchors": {}, "grids_vs_current": {}, "grids_vs_trio_anchor": {}, "structural_variants": {}},
        }

        with ProcessPoolExecutor(max_workers=4) as pool:
            futs = [pool.submit(_worker_run_trio_task, tk) for tk in tasks]
            for fut in as_completed(futs):
                res = fut.result()
                fid = res["fid"]
                tkey = res["trio_key"]
                report[fid]["anchors"][tkey] = res["anchor"]
                report[fid]["grids_vs_current"][tkey] = res["grids_vs_cur"]
                report[fid]["grids_vs_trio_anchor"][tkey] = res["grids_vs_anc"]
                if res["struct_variants"]:
                    report[fid]["structural_variants"][tkey] = res["struct_variants"]
                m_a = res["anchor"]["metrics"]
                print(
                    f"[GRID DONE] {fid} {tkey} ({res['anchor']['timeframes']}): anchor n={m_a['n']}, Net={m_a['net_r']:+.2f}R, PF={m_a['pf']:.2f}, DD={m_a['mdd_r']:.2f}R",
                    flush=True,
                )
    finally:
        MmapBundle.cleanup(mmap_dir)

    start_year = pd.Timestamp("2026-01-05 00:00:00+00:00")
    mmap_yr = _export_mmap_for_window(start_year, "year_2026")
    try:
        report["full_year_2026_anchors"] = {"X4": {}, "X10": {}}
        yr_tasks = [
            {
                "fid": fid,
                "trio_key": tkey,
                "tfs": tfs,
                "mmap_dir": str(mmap_yr),
                "start_utc": start_year.isoformat(),
                "end_utc": end_utc.isoformat(),
            }
            for fid in ("X4", "X10")
            for tkey, tfs in (
                ("5m_1h_4h", ("5min", "1h", "4h")),
                ("3m_9m_1h", ("3min", "9min", "1h")),
                ("3m_9m_45m", ("3min", "9min", "45min")),
            )
        ]
        with ProcessPoolExecutor(max_workers=3) as pool:
            futs_yr = [pool.submit(_worker_run_year_anchor, tk) for tk in yr_tasks]
            for fut in as_completed(futs_yr):
                res_y = fut.result()
                report["full_year_2026_anchors"][res_y["fid"]][res_y["trio_key"]] = res_y["metrics"]
                my = res_y["metrics"]
                print(
                    f"[YEAR-2026 DONE] {res_y['fid']} {res_y['trio_key']}: n={my['n']}, Net={my['net_r']:+.2f}R, PF={my['pf']:.2f}, DD={my['mdd_r']:.2f}R",
                    flush=True,
                )
    finally:
        MmapBundle.cleanup(mmap_yr)

    report["elapsed_sec"] = round(time.monotonic() - t0, 2)
    out_json = OUT_ROOT / "deep_plateau_report.json"
    _atomic_write_json(out_json, report)
    print(f"[DONE] Saved deep plateau report to {out_json} in {report['elapsed_sec']}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

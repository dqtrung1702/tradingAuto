from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict
from decimal import Decimal
import json
from pathlib import Path
import sys
import time
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from app import liquidity_context
from app.configs.risk_profiles import get_risk_profile
from app.effective_config import resolve_effective_config_snapshot
from app.experimental_flows import (
    ExperimentalFlowConfig,
    TIMEFRAMES,
    resolve_effective_flow_configs,
)
from app.flow_storage_identity import resolve_flow_storage_identity
from app.vector_core import (
    DEFAULT_BASE_TIMEFRAMES,
    MmapBundle,
    load_merged_symbol_tensors,
)
import scripts.backtest_live_parity as blp
from scripts.portfolio_replay import replay_portfolio
from scratch.group1_sl_rnd.group1_sl_engine import (
    MSS_RETEST_POI_KINDS,
    Group1SLParams,
    compute_group1_sl_tp,
)
from tools.radartrading_ops.safe_patch import compare_manifests_programmatic

FLOWS_XAU = ["X1", "X2", "X3", "X4", "X5", "X6", "X7", "X8", "X9", "X10", "X11"]
FLOWS_BTC = ["B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11", "B12"]
FLOWS_23 = FLOWS_XAU + FLOWS_BTC
SYMBOLS = ["XAUUSDc", "BTCUSDc"]

SINCE_45D_VN = "2026-11-13 00:00"
SINCE_90D_VN = "2026-09-29 00:00"

EXP_ROOT = ROOT / "scratch" / "group1_sl_rnd"
MMAP_45D = ROOT / "scratch" / "vector_mmap" / "g1_xau_btc_45d"
MMAP_90D = ROOT / "scratch" / "vector_mmap" / "g1_xau_btc_90d"

_W_SYM: str = ""
_W_START_UTC: pd.Timestamp | None = None
_W_FRAMES: dict[str, pd.DataFrame] = {}
_W_CLOSE_TS: dict[str, pd.Series] = {}
_W_STREAM: Any = None
_W_NEWS: list[tuple[int, int, str]] = []
_W_CFGS: dict[str, ExperimentalFlowConfig] = {}
_ORIG_COMPUTE_SL_TP = blp._compute_live_sl_tp
_ORIG_SIM_FORWARD = blp._sim_forward_live_parity
_ORIG_BE_TRIGGER_RR = blp.BE_TRIGGER_RR
_PENDING_BASE_RISK: dict[tuple[str, float, float], tuple[float, bool]] = {}


def vn_to_utc(since_vn: str) -> pd.Timestamp:
    return pd.Timestamp(since_vn).tz_localize("Asia/Ho_Chi_Minh").tz_convert("UTC")


def ensure_mmap(target_dir: Path, since_vn: str) -> Path:
    if (target_dir / "manifest.json").exists():
        return target_dir
    t0 = time.time()
    start_utc = vn_to_utc(since_vn)
    main_ohlcv_dir = ROOT / "data" / "ohlcv"
    tune_ohlcv_dir = ROOT / "data" / "tuning" / "ohlcv"
    tick_dir = ROOT / "data" / "parquet_ticks"
    tensors_by_sym: dict[str, dict[str, Any]] = {}
    streams_by_sym: dict[str, Any] = {}
    all_tfs = tuple(sorted(set(DEFAULT_BASE_TIMEFRAMES) | {"1h", "2h", "3h", "4h", "1d", "1w"}))
    for sym in SYMBOLS:
        rp = get_risk_profile(sym)
        t_map, _, stream = load_merged_symbol_tensors(
            sym,
            all_tfs,
            start_utc,
            main_ohlcv_dir=main_ohlcv_dir,
            tuning_ohlcv_dir=tune_ohlcv_dir,
            parquet_ticks_dir=tick_dir,
            spread_cost=float(rp.spread_cost),
            slippage_cost=float(rp.slippage_cost),
        )
        tensors_by_sym[sym.upper()] = t_map
        streams_by_sym[sym.upper()] = stream
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    MmapBundle.export(
        target_dir,
        tensors_by_sym,
        streams_by_sym,
        start_utc_msc=int(start_utc.timestamp() * 1000),
    )
    print(f"  [MmapBundle] Built {target_dir.name} in {time.time() - t0:.1f}s", flush=True)
    return target_dir


def _init_symbol_worker(sym: str, mmap_dir_str: str, since_vn: str) -> None:
    global _W_SYM, _W_START_UTC, _W_FRAMES, _W_CLOSE_TS, _W_STREAM, _W_NEWS, _W_CFGS
    _W_SYM = sym
    _W_START_UTC = vn_to_utc(since_vn)
    _W_CFGS = {
        c.flow_id: c
        for c in resolve_effective_flow_configs()
        if c.symbol.upper() == sym.upper() and c.enabled
    }
    needed_tfs = {
        "3min", "5min", "9min", "15min", "20min", "30min", "45min",
        "1h", "2h", "3h", "4h", "1d", "1w",
    }
    for c in _W_CFGS.values():
        needed_tfs.update({c.trigger_tf, c.setup_tf, c.macro_tf})
        if c.htf_bias_tf:
            needed_tfs.add(c.htf_bias_tf)

    bundle = MmapBundle.attach(mmap_dir_str)
    f_map = bundle.get_symbol_frames(sym, sorted(needed_tfs))
    st_tensor = bundle.get_stream_tensor(sym)
    stream = blp.SymbolPriceStream.from_tensor(st_tensor)
    blp._merge_ohlcv_from_ticks(
        f_map,
        stream,
        {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h"},
    )
    for tf in sorted(needed_tfs):
        blp._ensure_tf_frame(f_map, tf)
        df = f_map.get(tf)
        if df is not None and not df.empty and "datetime" in df.columns:
            td = TIMEFRAMES.get(tf, pd.Timedelta(minutes=15))
            _W_CLOSE_TS[tf] = pd.to_datetime(df["datetime"], utc=True) + td

    _W_FRAMES = f_map
    _W_STREAM = stream
    _W_NEWS = blp._merge_archived_news_windows(sym, blp._precompute_news_windows_msc(sym))


def _causal_htf_slice(tf: str, pit_at: pd.Timestamp | None) -> pd.DataFrame | None:
    if pit_at is None or tf not in _W_FRAMES or tf not in _W_CLOSE_TS:
        return None
    df = _W_FRAMES[tf]
    if df is None or df.empty:
        return None
    idx = int(_W_CLOSE_TS[tf].searchsorted(pit_at, side="right"))
    if idx < 25:
        return None
    return df.iloc[max(0, idx - 70) : idx].reset_index(drop=True)


def _run_single_flow_in_worker(flow_id: str, g1_dict: dict[str, Any] | None) -> list[dict[str, Any]]:
    cfg = _W_CFGS.get(flow_id)
    if cfg is None or _W_START_UTC is None:
        return []

    _PENDING_BASE_RISK.clear()
    blp.BE_TRIGGER_RR = _ORIG_BE_TRIGGER_RR

    if g1_dict is None:
        blp._compute_live_sl_tp = _ORIG_COMPUTE_SL_TP
        blp._sim_forward_live_parity = _ORIG_SIM_FORWARD
    else:
        g1_obj = Group1SLParams(**g1_dict)

        def _hooked_sl_tp(
            symbol: str,
            fid: str,
            side: str,
            entry: float,
            zone: Any,
            trig_df: pd.DataFrame,
            setup_df: pd.DataFrame,
            macro_df: pd.DataFrame,
            *,
            trig_tf: str,
            setup_tf: str,
            macro_tf: str,
            swing_left: int,
            buf_mult: float,
            primary_rr: float,
            min_opp_rr: float = 1.3,
            max_opp_rr: float = 2.0,
            cand_opp_tp: float | None = None,
            use_select_target: bool = False,
            adjust_tp_barriers: bool = False,
            buffer_cap_atr: float | None = None,
            sl_min_dist: float | None = None,
            sl_max_dist: float | None = None,
            max_sl_atr: float | None = None,
            max_sl_chase_atr: float | None = None,
            tp_floor_override: float | None = None,
            tp_ceiling_override: float | None = None,
            regime_atr_15m: float | None = None,
            tp_mode: str = "legacy_rr",
            poi_kind: str = "",
            eqh_tolerance_atr: float = 0.12,
            dol_params: liquidity_context.TieredDOLParams | None = None,
            dol_htf_lookup: Any = None,
        ) -> tuple[float, float, float] | None:
            f_cfg = _W_CFGS.get(fid, cfg)
            pit_at = blp._infer_frame_close_utc(trig_df, trig_tf)
            pit_pools = blp._get_pit_external_pools(symbol, pit_at, setup_df) if pit_at is not None else []
            h1_sub = _causal_htf_slice("1h", pit_at) if f_cfg.tp_mode != "legacy_rr" else None
            h4_sub = _causal_htf_slice("4h", pit_at) if f_cfg.tp_mode != "legacy_rr" else None
            res = compute_group1_sl_tp(
                symbol=symbol,
                flow_id=fid,
                poi_kind=f_cfg.poi_kind,
                side=side,
                entry=entry,
                zone=zone,
                trig_df=trig_df,
                setup_df=setup_df,
                macro_df=macro_df,
                trig_tf=trig_tf,
                setup_tf=setup_tf,
                macro_tf=macro_tf,
                swing_left=swing_left,
                retest_window_bars=int(f_cfg.retest_window_bars),
                buf_mult=buf_mult,
                primary_rr=primary_rr,
                eqh_tolerance_atr=float(f_cfg.eqh_tolerance_atr),
                tp_mode=f_cfg.tp_mode,
                dol_params=dol_params,
                htf_1h_df=h1_sub,
                htf_4h_df=h4_sub,
                pit_external_pools=pit_pools,
                adjust_tp_barriers=adjust_tp_barriers,
                buffer_cap_atr=buffer_cap_atr,
                sl_min_dist=sl_min_dist,
                sl_max_dist=sl_max_dist,
                max_sl_atr=max_sl_atr,
                max_sl_chase_atr=max_sl_chase_atr,
                tp_floor_override=tp_floor_override,
                tp_ceiling_override=tp_ceiling_override,
                regime_atr_15m=regime_atr_15m,
                g1_params=g1_obj,
            )
            if res is None or res.rejected_gate is not None:
                return None
            if g1_obj.decouple_be_to_base_r and res.shield_triggered and res.actual_risk > res.base_risk:
                _PENDING_BASE_RISK[(symbol.upper(), round(entry, 5), round(res.stop, 5))] = (
                    res.base_risk,
                    True,
                )
            return (res.stop, res.target, res.actual_risk)

        def _hooked_sim_forward(
            symbol: str,
            stream: Any,
            fill_msc: int,
            side: str,
            entry: float,
            sl: float,
            tp: float,
            risk: float,
            volume: Decimal,
            *,
            momentum_df: pd.DataFrame,
            momentum_close_msc: Any,
            opposing_walls: list[float],
            news_windows_msc: list[tuple[int, int, str]],
        ) -> dict[str, Any]:
            key = (symbol.upper(), round(entry, 5), round(sl, 5))
            info = _PENDING_BASE_RISK.pop(key, None)
            if info is not None and risk > 0:
                base_r, _ = info
                ratio = max(0.50, min(1.0, base_r / risk))
                blp.BE_TRIGGER_RR = Decimal(str(round(float(_ORIG_BE_TRIGGER_RR) * ratio, 6)))
            else:
                blp.BE_TRIGGER_RR = _ORIG_BE_TRIGGER_RR
            try:
                return _ORIG_SIM_FORWARD(
                    symbol,
                    stream,
                    fill_msc,
                    side,
                    entry,
                    sl,
                    tp,
                    risk,
                    volume,
                    momentum_df=momentum_df,
                    momentum_close_msc=momentum_close_msc,
                    opposing_walls=opposing_walls,
                    news_windows_msc=news_windows_msc,
                )
            finally:
                blp.BE_TRIGGER_RR = _ORIG_BE_TRIGGER_RR

        blp._compute_live_sl_tp = _hooked_sl_tp
        blp._sim_forward_live_parity = _hooked_sim_forward

    sym = _W_SYM
    frames = _W_FRAMES
    stream = _W_STREAM
    news_wins = _W_NEWS
    start_utc = _W_START_UTC
    dol_htf_lookup = None
    if cfg.tp_mode != "legacy_rr":
        h1_df_d = frames.get("1h", pd.DataFrame())
        h4_df_d = frames.get("4h", pd.DataFrame())
        dol_htf_lookup = (
            h1_df_d,
            _W_CLOSE_TS.get("1h", pd.Series(dtype="datetime64[ns, UTC]")),
            h4_df_d,
            _W_CLOSE_TS.get("4h", pd.Series(dtype="datetime64[ns, UTC]")),
        )
    cfg_sl_tp_ov = {
        "buffer_cap_atr": cfg.buffer_cap_atr,
        "sl_min_dist": cfg.sl_min_dist,
        "sl_max_dist": cfg.sl_max_dist,
        "max_sl_atr": cfg.max_sl_atr,
        "max_sl_chase_atr": cfg.max_sl_chase_atr,
        "tp_floor_override": cfg.tp_floor,
        "tp_ceiling_override": cfg.tp_ceiling,
        "tp_mode": cfg.tp_mode,
        "poi_kind": cfg.poi_kind,
        "eqh_tolerance_atr": float(cfg.eqh_tolerance_atr),
        "dol_params": (
            liquidity_context.TieredDOLParams(
                min_effective_rr=float(cfg.min_effective_rr),
                max_dol_rr_cap=float(cfg.max_dol_rr_cap),
                outward_extra_rr=float(cfg.outward_extra_rr),
                dol_front_run_atr=float(cfg.dol_front_run_atr),
                wall_front_pad_atr=float(cfg.wall_front_pad_atr),
                inward_min_score=float(cfg.inward_min_score),
                outward_min_score=float(cfg.outward_min_score),
                hard_wall_min_rr=float(cfg.hard_wall_min_rr),
                block_on_4h_ob_wall=bool(cfg.block_on_4h_ob_wall),
            )
            if cfg.tp_mode != "legacy_rr"
            else None
        ),
        "dol_htf_lookup": dol_htf_lookup,
    }

    try:
        if cfg.poi_kind in ("sfp_sweep", "key_liquidity_sfp"):
            tx = blp.backtest_sfp_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
                macro_swing_left=cfg.macro_swing_left,
                min_pen=cfg.min_penetration_atr, max_pen=cfg.max_penetration_atr,
                min_wick=cfg.min_wick_body_ratio, eqh_tol=cfg.eqh_tolerance_atr,
                buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                poi_kind=cfg.poi_kind,
                allow_counter_setup=cfg.allow_counter_setup,
                min_pool_score=cfg.min_pool_score,
                exclude_htf_swing=cfg.exclude_htf_swing,
                london_ny_only=cfg.london_ny_only,
                asia_weekend_only=cfg.asia_weekend_only,
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                align_setup=cfg.align_setup_bias,
                max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                max_macro_adx=cfg.max_macro_adx,
                max_setup_adx=cfg.max_setup_adx,
                htf_bias_tf=cfg.htf_bias_tf,
                same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                apply_antitrap_shield=False, use_select_target=False, live_cent_mode=bool(cfg.live_mode),
                sl_tp_overrides=cfg_sl_tp_ov, carry_busy_until=None,
            )
        elif cfg.poi_kind == "smc_poi_stack":
            tx = blp.backtest_smc_poi_stack_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
                macro_swing_left=cfg.macro_swing_left,
                disp_mult=cfg.displacement_mult,
                buf_mult=cfg.buffer_atr_mult,
                primary_rr=cfg.primary_rr,
                max_chase=cfg.max_chase_atr,
                max_mss_body=cfg.max_mss_body_atr,
                retest_win=cfg.retest_window_bars,
                ob_only=bool(cfg.ob_only),
                composite_poi=bool(cfg.composite_poi),
                enable_fvg_inducement_shield=bool(cfg.enable_fvg_inducement_shield),
                trigger_invalidation=bool(cfg.trigger_invalidation),
                london_ny_only=cfg.london_ny_only,
                asia_weekend_only=cfg.asia_weekend_only,
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                align_setup=cfg.align_setup_bias,
                max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                live_cent_mode=bool(cfg.live_mode),
                sl_tp_overrides=cfg_sl_tp_ov, carry_busy_until=None,
            )
        elif cfg.poi_kind == "ema_pullback":
            tx = blp.backtest_ema_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
                macro_swing_left=cfg.macro_swing_left,
                disp_mult=cfg.displacement_mult, max_body_mult=cfg.max_mss_body_atr,
                buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                london_ny_only=cfg.london_ny_only,
                asia_weekend_only=cfg.asia_weekend_only,
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                align_setup=cfg.align_setup_bias,
                max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                late_session_start_utc=cfg.late_session_start_utc,
                late_session_max_setup_e21_stretch_atr=cfg.late_session_max_setup_e21_stretch_atr,
                live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=cfg_sl_tp_ov, carry_busy_until=None,
            )
        elif cfg.poi_kind == "range_breakout":
            tx = blp.backtest_breakout_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
                macro_swing_left=cfg.macro_swing_left,
                lookback=cfg.breakout_lookback,
                max_box_width_atr=cfg.max_box_width_atr,
                disp_mult=cfg.displacement_mult,
                max_chase=cfg.max_chase_atr, buf_mult=cfg.buffer_atr_mult,
                primary_rr=cfg.primary_rr,
                london_ny_only=cfg.london_ny_only,
                asia_weekend_only=cfg.asia_weekend_only,
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                align_setup=cfg.align_setup_bias,
                max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                max_setup_e21_stretch_atr=cfg.max_setup_e21_stretch_atr,
                min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                live_cent_mode=bool(cfg.live_mode),
                sl_tp_overrides=cfg_sl_tp_ov, carry_busy_until=None,
            )
        elif cfg.poi_kind == "range_mean_reversion":
            tx = blp.backtest_range_mean_reversion_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
                macro_swing_left=cfg.macro_swing_left,
                buf_mult=cfg.buffer_atr_mult,
                primary_rr=cfg.primary_rr,
                max_macro_adx=float(cfg.max_macro_adx if cfg.max_macro_adx is not None else 25.0),
                max_setup_adx=float(cfg.max_setup_adx if cfg.max_setup_adx is not None else 32.0),
                bb_period=int(cfg.bb_period),
                bb_std=float(cfg.bb_std),
                min_setup_e21_stretch_atr=float(cfg.min_setup_e21_stretch_atr),
                d1_trend_align_adx=cfg.d1_trend_align_adx,
                rsi_period=int(cfg.rsi_period),
                min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                london_ny_only=cfg.london_ny_only,
                asia_weekend_only=cfg.asia_weekend_only,
                require_sweep_confirm=cfg.require_sweep_confirm,
                sweep_lookback_bars=int(cfg.sweep_lookback_bars),
                same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                live_cent_mode=bool(cfg.live_mode),
                sl_tp_overrides=cfg_sl_tp_ov, carry_busy_until=None,
            )
        elif cfg.poi_kind == "v_reversal_breakout":
            tx = blp.backtest_v_reversal_breakout_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
                lookback=cfg.breakout_lookback, disp_mult=cfg.displacement_mult,
                max_chase=cfg.max_chase_atr, buf_mult=cfg.buffer_atr_mult,
                primary_rr=cfg.primary_rr, min_stretch_atr=cfg.min_stretch_atr,
                max_macro_e21_overshoot_atr=cfg.max_macro_e21_overshoot_atr,
                min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                london_ny_only=cfg.london_ny_only,
                asia_weekend_only=cfg.asia_weekend_only,
                same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                live_cent_mode=bool(cfg.live_mode),
                sl_tp_overrides=cfg_sl_tp_ov, carry_busy_until=None,
            )
        elif cfg.poi_kind == "swing_sweep_div":
            tx = blp.backtest_swing_sweep_div_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
                macro_swing_left=cfg.macro_swing_left,
                div_lookback_bars=cfg.div_lookback_bars,
                rsi_period=cfg.rsi_period,
                min_rsi_diff=cfg.min_rsi_diff,
                rsi_extreme_low=cfg.rsi_extreme_low,
                rsi_extreme_high=cfg.rsi_extreme_high,
                min_rsi_mid_cool=cfg.min_rsi_mid_cool,
                allow_double_sweep=bool(getattr(cfg, "allow_double_sweep", False)),
                min_pen=cfg.min_penetration_atr,
                max_pen=cfg.max_penetration_atr,
                min_wick=cfg.min_wick_body_ratio,
                buf_mult=cfg.buffer_atr_mult,
                primary_rr=cfg.primary_rr,
                counter_htf_min_macro_stretch_atr=cfg.counter_htf_min_macro_stretch_atr,
                min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                london_ny_only=cfg.london_ny_only,
                asia_weekend_only=cfg.asia_weekend_only,
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                live_cent_mode=bool(cfg.live_mode),
                sl_tp_overrides=cfg_sl_tp_ov, carry_busy_until=None,
            )
        elif cfg.poi_kind == "liq_breakout":
            tx = blp.backtest_liq_breakout_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
                macro_swing_left=cfg.macro_swing_left,
                disp_mult=cfg.displacement_mult,
                min_body_ratio=cfg.min_body_ratio,
                min_pen=cfg.min_penetration_atr,
                max_chase=cfg.max_chase_atr,
                eqh_tol=cfg.eqh_tolerance_atr,
                min_pool_score=cfg.min_pool_score,
                exclude_htf_swing=cfg.exclude_htf_swing,
                buf_mult=cfg.buffer_atr_mult,
                primary_rr=cfg.primary_rr,
                align_setup=cfg.align_setup_bias,
                london_ny_only=cfg.london_ny_only,
                asia_weekend_only=cfg.asia_weekend_only,
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                max_setup_e21_stretch_atr=cfg.max_setup_e21_stretch_atr,
                failed_pool_cooldown_hours=cfg.failed_pool_cooldown_hours,
                same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                htf_bias_tf=cfg.htf_bias_tf,
                live_cent_mode=bool(cfg.live_mode),
                sl_tp_overrides=cfg_sl_tp_ov, carry_busy_until=None,
            )
        elif cfg.poi_kind == "liq_flip_retest":
            tx = blp.backtest_liq_flip_retest_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
                macro_swing_left=cfg.macro_swing_left,
                disp_mult=cfg.displacement_mult,
                retest_win=cfg.retest_window_bars,
                min_pen=cfg.min_penetration_atr,
                retest_tol=cfg.retest_tol_atr,
                max_pen=cfg.max_penetration_atr,
                max_chase=cfg.max_chase_atr,
                eqh_tol=cfg.eqh_tolerance_atr,
                min_pool_score=cfg.min_pool_score,
                exclude_htf_swing=cfg.exclude_htf_swing,
                buf_mult=cfg.buffer_atr_mult,
                primary_rr=cfg.primary_rr,
                align_setup=cfg.align_setup_bias,
                london_ny_only=cfg.london_ny_only,
                asia_weekend_only=cfg.asia_weekend_only,
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
                min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                live_cent_mode=bool(cfg.live_mode),
                sl_tp_overrides=cfg_sl_tp_ov, carry_busy_until=None,
            )
        elif cfg.poi_kind == "ict_2022":
            tx = blp.backtest_ict_2022_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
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
                sl_tp_overrides=cfg_sl_tp_ov, carry_busy_until=None,
            )
        elif cfg.poi_kind == "silver_bullet":
            tx = blp.backtest_silver_bullet_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
                macro_swing_left=cfg.macro_swing_left,
                disp_mult=cfg.displacement_mult,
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
                sl_tp_overrides=cfg_sl_tp_ov, carry_busy_until=None,
            )
        else:
            tx = blp.backtest_experimental_poi_flow(
                sym, cfg.flow_id, cfg.poi_kind, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
                macro_swing_left=cfg.macro_swing_left,
                disp_mult=cfg.displacement_mult, buf_mult=cfg.buffer_atr_mult,
                primary_rr=cfg.primary_rr, max_chase=cfg.max_chase_atr,
                max_mss_body=cfg.max_mss_body_atr, zone_ttl_bars=cfg.zone_ttl_bars,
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
                sl_tp_overrides=cfg_sl_tp_ov, carry_busy_until=None,
            )
    finally:
        blp._compute_live_sl_tp = _ORIG_COMPUTE_SL_TP
        blp._sim_forward_live_parity = _ORIG_SIM_FORWARD
        blp.BE_TRIGGER_RR = _ORIG_BE_TRIGGER_RR
        _PENDING_BASE_RISK.clear()

    return [
        {
            "symbol": t.symbol,
            "flow_id": t.flow_id,
            "entry_utc": pd.Timestamp(t.entry_utc).isoformat(),
            "exit_utc": pd.Timestamp(t.exit_utc).isoformat(),
            "side": t.side,
            "entry": t.entry,
            "sl": t.sl,
            "final_sl": t.final_sl,
            "tp": t.tp,
            "final_tp": t.final_tp,
            "exit_px": t.exit_px,
            "risk": t.risk,
            "volume": t.volume,
            "outcome": t.outcome,
            "r_mult": t.r_mult,
            "note": t.note,
            "lifecycle_note": t.lifecycle_note,
            "tick_exact": t.tick_exact,
        }
        for t in tx
    ]


class Group1SymbolPools:
    def __init__(self, mmap_dir: Path, since_vn: str, workers_per_symbol: int = 3) -> None:
        self.since_vn = since_vn
        self.start_utc = vn_to_utc(since_vn)
        self.pool_xau = ProcessPoolExecutor(
            max_workers=workers_per_symbol,
            initializer=_init_symbol_worker,
            initargs=("XAUUSDc", str(mmap_dir), since_vn),
        )
        self.pool_btc = ProcessPoolExecutor(
            max_workers=workers_per_symbol,
            initializer=_init_symbol_worker,
            initargs=("BTCUSDc", str(mmap_dir), since_vn),
        )

    def close(self) -> None:
        self.pool_xau.shutdown(wait=True)
        self.pool_btc.shutdown(wait=True)

    def run_variant(
        self,
        label: str,
        params_by_flow: dict[str, Group1SLParams | None],
        out_dir: Path,
        wanted_flows: list[str] | None = None,
        passthrough_from_manifest: Path | None = None,
    ) -> Path:
        out_dir.mkdir(parents=True, exist_ok=True)
        existing = sorted(out_dir.glob("run_*.json"))
        if existing:
            return existing[-1]
        t0 = time.time()
        flows_run = wanted_flows if wanted_flows is not None else FLOWS_23
        futs = []
        for fid in flows_run:
            p = params_by_flow.get(fid)
            p_dict = asdict(p) if p is not None else None
            if fid in FLOWS_XAU:
                futs.append(self.pool_xau.submit(_run_single_flow_in_worker, fid, p_dict))
            elif fid in FLOWS_BTC:
                futs.append(self.pool_btc.submit(_run_single_flow_in_worker, fid, p_dict))

        raw_rows: list[dict[str, Any]] = []
        for fut in futs:
            raw_rows.extend(fut.result())

        if passthrough_from_manifest is not None:
            ran_set = set(flows_run)
            base_payload = json.loads(passthrough_from_manifest.read_text(encoding="utf-8"))
            for bt in base_payload.get("trades", []):
                if bt["flow_id"] not in ran_set and bt["flow_id"] in FLOWS_23:
                    raw_rows.append(bt)

        sim_trades: list[blp.SimTrade] = []
        for d in raw_rows:
                sim_trades.append(
                    blp.SimTrade(
                        symbol=d["symbol"],
                        flow_id=d["flow_id"],
                        entry_utc=pd.Timestamp(d["entry_utc"]),
                        exit_utc=pd.Timestamp(d["exit_utc"]),
                        side=d["side"],
                        entry=float(d["entry"]),
                        sl=float(d["sl"]),
                        final_sl=float(d["final_sl"]),
                        tp=float(d["tp"]),
                        final_tp=float(d["final_tp"]),
                        exit_px=float(d["exit_px"]),
                        risk=float(d["risk"]),
                        volume=float(d["volume"]),
                        outcome=d["outcome"],
                        r_mult=float(d["r_mult"]),
                        note=d["note"],
                        lifecycle_note=d["lifecycle_note"],
                        tick_exact=bool(d["tick_exact"]),
                    )
                )

        sim_trades.sort(key=lambda t: (pd.Timestamp(t.entry_utc), t.symbol, t.flow_id))
        replay_summary: dict[str, Any] = {}
        if sim_trades:
            rep = replay_portfolio(sim_trades)
            replay_summary = {
                "accepted": len(rep.accepted),
                "rejected": len(rep.rejected),
                "net_r_accepted": round(rep.net_r_accepted, 2),
                "final_equity": round(rep.final_equity, 2),
                "return_pct": round(rep.return_pct, 2),
                "max_drawdown_pct": round(rep.max_drawdown_pct, 2),
            }

        eff_snap = resolve_effective_config_snapshot()
        storage_ids = []
        for sym_i, fid_i in sorted({(t.symbol, t.flow_id) for t in sim_trades}):
            ident = resolve_flow_storage_identity(sym_i, fid_i, ROOT / "data")
            if ident is not None:
                storage_ids.append(ident.to_manifest())

        manifest = blp.build_backtest_run_manifest(
            cli_args=f"group1_sl:{label} since_vn={self.since_vn}",
            start_utc=self.start_utc,
            config_snapshot={"variant_label": label},
            cost_model={},
            data_quality_by_symbol={},
            trades=sim_trades,
            portfolio_summary=replay_summary,
            db_comparison_notes=[],
            effective_config=eff_snap.to_manifest(),
            storage_identities=storage_ids,
        )
        saved = blp.save_backtest_run_manifest(manifest, manifest_dir=out_dir)
        closed = [t for t in sim_trades if str(t.outcome).upper() != "OPEN"]
        net_r = sum(float(t.r_mult) for t in closed)
        print(
            f"  [{label}] n={len(closed)} | Net={net_r:+.2f}R | PortNet={replay_summary.get('net_r_accepted', 0.0):+.2f}R "
            f"| {time.time() - t0:.1f}s -> {saved.name}",
            flush=True,
        )
        return saved


def summarize_ab(base_man: Path, cand_man: Path, flows: list[str]) -> dict[str, Any]:
    rep = compare_manifests_programmatic(base_man, cand_man, flows=set(flows))
    bm = rep["baseline"]
    cm = rep["candidate"]
    wf = rep["walk_forward"]
    return {
        "all_gates_passed": bool(rep["all_gates_passed"]),
        "net_r_improved": bool(rep["net_r_improved"]),
        "max_dd_ok": bool(rep["max_dd_ok"]),
        "rejected_expectancy_negative": bool(rep["rejected_expectancy_negative"]),
        "walk_forward_stable": bool(rep["walk_forward_stable"]),
        "no_new_tail_sl_creep": bool(rep["no_new_tail_sl_creep"]),
        "base": bm,
        "cand": cm,
        "delta_net_r": round(float(rep["delta_net_r"]), 2),
        "delta_pf": round(float(cm["pf"] - bm["pf"]), 2),
        "delta_wr": round(float(cm["wr_pct"] - bm["wr_pct"]), 1),
        "delta_mdd_r": round(float(rep["delta_mdd_r"]), 2),
        "saved_sl": int(rep["removed"]["saved_sl"]),
        "clipped_win": int(rep["removed"]["clipped_win"]),
        "rejected_expectancy_r": round(float(rep["removed"]["expectancy_r"]), 3),
        "modified_matched": int(rep["matched"]["modified_count"]),
        "matched_delta_r": round(float(rep["matched"]["delta_r"]), 2),
        "h1_delta_r": round(float(wf["candidate_h1"]["net_r"] - wf["baseline_h1"]["net_r"]), 2),
        "h2_delta_r": round(float(wf["candidate_h2"]["net_r"] - wf["baseline_h2"]["net_r"]), 2),
    }


def main() -> None:
    ensure_mmap(MMAP_45D, SINCE_45D_VN)
    ensure_mmap(MMAP_90D, SINCE_90D_VN)

    g0_hook_noop = {f: Group1SLParams() for f in FLOWS_23}
    g1a1_mss_span = {
        f: Group1SLParams(
            use_true_mss_protected_swing=True,
            mss_max_lookback_bars=24,
            use_retest_window_span=True,
            thick_zone_depth_frac=0.50,
            apply_chase_on_legacy_recent=True,
        )
        for f in FLOWS_23
    }
    g1a2_mss_ote62 = {
        f: Group1SLParams(
            use_true_mss_protected_swing=True,
            mss_max_lookback_bars=24,
            use_retest_window_span=True,
            thick_zone_depth_frac=0.62,
            apply_chase_on_legacy_recent=True,
        )
        for f in FLOWS_23
    }
    g1b1_shield_unstretched_tp = {
        f: Group1SLParams(
            use_pool_shield_sl=True,
            shield_min_pool_score=2.50,
            shield_reach_atr=0.32,
            shield_pad_atr=0.08,
            shield_max_risk_mult=1.22,
            shield_max_dist_grace=1.15,
            min_shield_effective_rr=1.05,
            decouple_be_to_base_r=False,
        )
        for f in FLOWS_23
    }
    g1b2_shield_decoupled_be = {
        f: Group1SLParams(
            use_pool_shield_sl=True,
            shield_min_pool_score=2.50,
            shield_reach_atr=0.32,
            shield_pad_atr=0.08,
            shield_max_risk_mult=1.22,
            shield_max_dist_grace=1.15,
            min_shield_effective_rr=1.05,
            decouple_be_to_base_r=True,
        )
        for f in FLOWS_23
    }
    g1c_combined_1a1_1b2 = {
        f: Group1SLParams(
            use_true_mss_protected_swing=True,
            mss_max_lookback_bars=24,
            use_retest_window_span=True,
            thick_zone_depth_frac=0.50,
            apply_chase_on_legacy_recent=True,
            use_pool_shield_sl=True,
            shield_min_pool_score=2.50,
            shield_reach_atr=0.32,
            shield_pad_atr=0.08,
            shield_max_risk_mult=1.22,
            shield_max_dist_grace=1.15,
            min_shield_effective_rr=1.05,
            decouple_be_to_base_r=True,
        )
        for f in FLOWS_23
    }
    g1d_inducement_gate = {
        f: Group1SLParams(
            block_unswept_inducement_under_sl=True,
            inducement_block_min_score=2.90,
            inducement_block_reach_atr=0.28,
        )
        for f in FLOWS_23
    }

    variants_45d = [
        ("g0_hook_verify", g0_hook_noop),
        ("g1a1_mss_protected_span", g1a1_mss_span),
        ("g1a2_mss_span_ote62", g1a2_mss_ote62),
        ("g1b1_shield_unstretched_tp", g1b1_shield_unstretched_tp),
        ("g1b2_shield_decoupled_base_r", g1b2_shield_decoupled_be),
        ("g1c_combined_mss_plus_decoupled_shield", g1c_combined_1a1_1b2),
        ("g1d_unswept_inducement_gate", g1d_inducement_gate),
    ]
    variants_90d = [
        ("g1a1_mss_protected_span", g1a1_mss_span),
        ("g1a2_mss_span_ote62", g1a2_mss_ote62),
        ("g1b1_shield_unstretched_tp", g1b1_shield_unstretched_tp),
        ("g1b2_shield_decoupled_base_r", g1b2_shield_decoupled_be),
        ("g1c_combined_mss_plus_decoupled_shield", g1c_combined_1a1_1b2),
        ("g1d_unswept_inducement_gate", g1d_inducement_gate),
    ]

    full_report: dict[str, Any] = {}
    cfgs_by_id = {c.flow_id: c.poi_kind for c in resolve_effective_flow_configs()}
    mss_flows = [f for f in FLOWS_23 if cfgs_by_id.get(f) in MSS_RETEST_POI_KINDS]
    non_sfp_flows = [f for f in FLOWS_23 if cfgs_by_id.get(f) not in ("sfp_sweep", "key_liquidity_sfp", "swing_sweep_div")]

    for win_tag, mmap_p, since_vn, v_list in (
        ("45d", MMAP_45D, SINCE_45D_VN, variants_45d),
        ("90d", MMAP_90D, SINCE_90D_VN, variants_90d),
    ):
        print(f"\n================ GROUP 1 SL ABLATION ({win_tag}) ================", flush=True)
        pools = Group1SymbolPools(mmap_p, since_vn, workers_per_symbol=3)
        try:
            base_man = pools.run_variant(
                f"g0_ssot_baseline_{win_tag}",
                {f: None for f in FLOWS_23},
                EXP_ROOT / f"g0_ssot_baseline_{win_tag}",
            )
            win_out: dict[str, Any] = {"baseline_manifest": str(base_man), "variants": {}}
            for v_name, v_params in v_list:
                if v_name == "g0_hook_verify":
                    sub_flows = ["X1", "X2", "X7", "B1", "B2", "B4"]
                elif v_name in ("g1a1_mss_protected_span", "g1a2_mss_span_ote62"):
                    sub_flows = mss_flows
                elif v_name == "g1d_unswept_inducement_gate":
                    sub_flows = non_sfp_flows
                else:
                    sub_flows = FLOWS_23
                cand_man = pools.run_variant(
                    f"{v_name}_{win_tag}",
                    v_params,
                    EXP_ROOT / f"{v_name}_{win_tag}",
                    wanted_flows=sub_flows,
                    passthrough_from_manifest=base_man if len(sub_flows) < len(FLOWS_23) else None,
                )
                s_all = summarize_ab(base_man, cand_man, FLOWS_23)
                s_xau = summarize_ab(base_man, cand_man, FLOWS_XAU)
                s_btc = summarize_ab(base_man, cand_man, FLOWS_BTC)
                by_f = {fid: summarize_ab(base_man, cand_man, [fid]) for fid in FLOWS_23}
                winners = [
                    f"{fid}({by_f[fid]['delta_net_r']:+.2f}R,{'P' if by_f[fid]['all_gates_passed'] else 'F'})"
                    for fid in FLOWS_23
                    if abs(by_f[fid]["delta_net_r"]) >= 0.05
                ]
                win_out["variants"][v_name] = {
                    "manifest": str(cand_man),
                    "ALL_23": s_all,
                    "XAU_11": s_xau,
                    "BTC_12": s_btc,
                    "by_flow": by_f,
                }
                print(
                    f"    -> {v_name} ({win_tag}): GATES={'PASS' if s_all['all_gates_passed'] else 'FAIL'} | "
                    f"dNet={s_all['delta_net_r']:+.2f}R (XAU {s_xau['delta_net_r']:+.2f}R | BTC {s_btc['delta_net_r']:+.2f}R) | "
                    f"PF {s_all['base']['pf']:.2f}->{s_all['cand']['pf']:.2f} | "
                    f"WR {s_all['base']['wr_pct']:.1f}%->{s_all['cand']['wr_pct']:.1f}% | "
                    f"dMDD={s_all['delta_mdd_r']:+.2f}R | Mod={s_all['modified_matched']}({s_all['matched_delta_r']:+.2f}R) | "
                    f"RejExp={s_all['rejected_expectancy_r']:+.3f}R (Saved={s_all['saved_sl']}/Clip={s_all['clipped_win']}) | "
                    f"H1={s_all['h1_delta_r']:+.2f}R H2={s_all['h2_delta_r']:+.2f}R",
                    flush=True,
                )
                if winners:
                    print(f"       Changed flows: {', '.join(winners)}", flush=True)
            full_report[win_tag] = win_out
        finally:
            pools.close()

    print("\n=== CROSS-WINDOW (45D & 90D) PER-FLOW DUAL PASS SUMMARY ===", flush=True)
    for v_name, _ in variants_90d:
        dual_pass = []
        for fid in FLOWS_23:
            f45 = full_report["45d"]["variants"][v_name]["by_flow"][fid]
            f90 = full_report["90d"]["variants"][v_name]["by_flow"][fid]
            if f45["all_gates_passed"] and f90["all_gates_passed"]:
                dual_pass.append(
                    f"{fid}[{cfgs_by_id[fid]}]:45d({f45['delta_net_r']:+.2f}R)/90d({f90['delta_net_r']:+.2f}R)"
                )
        print(f"  {v_name:40s} -> Dual-Pass ({len(dual_pass)}): {', '.join(dual_pass) if dual_pass else 'NONE'}", flush=True)

    out_json = EXP_ROOT / "group1_ablation_45d_90d_report.json"
    out_json.write_text(json.dumps(full_report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"\nSaved Group 1 Ablation Report -> {out_json}", flush=True)


if __name__ == "__main__":
    main()

from __future__ import annotations

from collections import Counter
from dataclasses import asdict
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

from app.config import get_settings
from app.configs import get_risk_profile
import app.experimental_flows as exp_fl
from app.experimental_flows import ExperimentalFlowConfig
from app.sl_drift import compute_rolling_sl_drift
import app.smc_strategy as smc_st
from app.vector_core import MmapBundle, load_merged_symbol_tensors
import scripts.backtest_live_parity as btlp
from tools.radartrading_ops import compare_manifests_programmatic
from tools.radartrading_ops.diagnostics import _compute_trade_excursion

OUT_ROOT = ROOT / "scratch" / "btc_research"
SYM = "BTCUSDc"
BTC_FLOWS = ("B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10", "B11")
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
    "6h",
    "12h",
    "1d",
]
TICK_MERGE_TFS = {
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
}

W_1Y = pd.Timestamp("2026-01-01T00:00:00Z")
W_OOS_Q1_END = pd.Timestamp("2026-04-22T23:59:59Z")
W_OOS_Q2_START = pd.Timestamp("2026-04-23T00:00:00Z")
W_OOS26_END = pd.Timestamp("2026-08-14T23:59:59Z")
W_AUG15 = pd.Timestamp("2026-08-15T00:00:00Z")
W_45D = pd.Timestamp("2026-11-09T00:00:00Z")
W_END = pd.Timestamp("2026-12-25T23:59:59Z")


def atomic_write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    tmp.replace(path)


def df_sig(df: pd.DataFrame) -> tuple[int, int, int, float]:
    n = len(df)
    if n == 0:
        return (0, 0, 0, 0.0)
    dt_i8 = df["datetime"].array.asi8
    cl_arr = df["close"].to_numpy()
    return (n, int(dt_i8[0]), int(dt_i8[-1]), float(cl_arr[-1]))


def install_memoizer() -> None:
    if getattr(btlp, "_BTC_RND_MEMO", False):
        return
    caches: dict[str, dict[Any, Any]] = {
        "bias": {},
        "poi": {},
        "mss": {},
        "ctx": {},
        "ipoi": {},
        "ob": {},
        "sw": {},
        "bliq": {},
        "liq_pools": {},
        "adx_last": {},
    }
    orig_bias = btlp.determine_structure_bias
    orig_poi = btlp.detect_poi_zones_by_kind
    orig_mss = btlp.has_mss_displacement
    orig_ctx = btlp._passes_market_context_gate
    orig_ipoi = btlp.find_institutional_pois
    orig_ob = smc_st.find_order_blocks
    orig_sw = smc_st.confirmed_swings
    orig_bliq = btlp._scan_broken_liq_pools_fast
    orig_liq_pools = smc_st.find_liquidity_pools
    orig_exp_adx = exp_fl.adx

    def m_exp_adx(df: pd.DataFrame, period: int = 14) -> pd.Series:
        k = (df_sig(df), int(period))
        c = caches["adx_last"]
        if k in c:
            return c[k]
        r = orig_exp_adx(df, period=period)
        if len(c) > 30000:
            c.clear()
        c[k] = r
        return r

    def m_bias(frame: pd.DataFrame, left: int = 2, right: int | None = None) -> Any:
        k = (df_sig(frame), int(left), -1 if right is None else int(right))
        c = caches["bias"]
        if k in c:
            return c[k]
        r = orig_bias(frame, left=left, right=right)
        if len(c) > 60000:
            c.clear()
        c[k] = r
        return r

    def m_poi(frame: pd.DataFrame, side: Any, poi_kind: str, left: int = 2) -> Any:
        k = (df_sig(frame), str(side), str(poi_kind), int(left))
        c = caches["poi"]
        if k in c:
            return list(c[k])
        r = orig_poi(frame, side, poi_kind, left=left)
        c[k] = tuple(r)
        return r

    def m_mss(frame: pd.DataFrame, side: Any, displacement_atr: float = 0.5, swing_window: int = 2) -> bool:
        k = (df_sig(frame), str(side), round(float(displacement_atr), 6), int(swing_window))
        c = caches["mss"]
        if k in c:
            return bool(c[k])
        r = bool(orig_mss(frame, side, displacement_atr=displacement_atr, swing_window=swing_window))
        c[k] = r
        return r

    def m_ipoi(
        frame: pd.DataFrame,
        side: Any,
        left: int = 2,
        *,
        strong_ob_only: bool = True,
        composite_poi: bool = False,
        max_prior_touches: int = 2,
        reject_deep_mitigated: bool = False,
        is_counter_local: bool = False,
        discount_pullback_cap: float = 0.55,
    ) -> list[Any]:
        k = (
            df_sig(frame),
            str(side),
            int(left),
            bool(strong_ob_only),
            bool(composite_poi),
            int(max_prior_touches),
            bool(reject_deep_mitigated),
            bool(is_counter_local),
            round(float(discount_pullback_cap), 6),
        )
        c = caches["ipoi"]
        if k in c:
            return list(c[k])
        r = orig_ipoi(
            frame,
            side,
            left=left,
            strong_ob_only=strong_ob_only,
            composite_poi=composite_poi,
            max_prior_touches=max_prior_touches,
            reject_deep_mitigated=reject_deep_mitigated,
            is_counter_local=is_counter_local,
            discount_pullback_cap=discount_pullback_cap,
        )
        c[k] = tuple(r)
        return r

    def m_ob(frame: pd.DataFrame, side: Any, left: int = 2, right: int | None = None) -> list[Any]:
        k = (df_sig(frame), str(side), int(left), -1 if right is None else int(right))
        c = caches["ob"]
        if k in c:
            return list(c[k])
        r = orig_ob(frame, side, left=left, right=right)
        if len(c) > 60000:
            c.clear()
        c[k] = tuple(r)
        return r

    def m_sw(frame: pd.DataFrame, left: int = 2, right: int = 2) -> list[Any]:
        k = (df_sig(frame), int(left), int(right))
        c = caches["sw"]
        if k in c:
            return list(c[k])
        r = orig_sw(frame, left=left, right=right)
        if len(c) > 80000:
            c.clear()
        c[k] = tuple(r)
        return r

    def m_bliq(
        symbol: str,
        t_df: pd.DataFrame,
        s_df: pd.DataFrame,
        m_df: pd.DataFrame,
        t_cls: Any,
        s_cls: Any,
        m_cls: Any,
        t_atr_arr: Any,
        i0: int,
        *,
        swing_left: int,
        macro_swing_left: int | None = None,
        eqh_tol: float,
        exclude_htf_swing: bool,
        min_disp_prefilter: float,
    ) -> dict[int, dict[str, Any]]:
        k = (
            str(symbol),
            df_sig(t_df),
            df_sig(s_df),
            df_sig(m_df),
            int(i0),
            int(swing_left),
            int(macro_swing_left or 0),
            round(float(eqh_tol), 6),
            bool(exclude_htf_swing),
            round(float(min_disp_prefilter), 6),
        )
        c = caches["bliq"]
        if k in c:
            return c[k]
        r = orig_bliq(
            symbol,
            t_df,
            s_df,
            m_df,
            t_cls,
            s_cls,
            m_cls,
            t_atr_arr,
            i0,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
            eqh_tol=eqh_tol,
            exclude_htf_swing=exclude_htf_swing,
            min_disp_prefilter=min_disp_prefilter,
        )
        c[k] = r
        return r

    def m_ctx(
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
            df_sig(trig_df),
            df_sig(setup_df),
            df_sig(macro_df),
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

    def m_liq_pools(
        frame_trigger: pd.DataFrame,
        setup_frame: pd.DataFrame | None = None,
        macro_frame: pd.DataFrame | None = None,
        swing_left: int = 2,
        eqh_tolerance_atr: float = 0.12,
        min_pool_distance_bars: int = 3,
        allowed_tiers: tuple[str, ...] = ("major", "internal", "micro"),
        external_pools: list[Any] | None = None,
    ) -> list[Any]:
        ext_sig = tuple((round(float(p.price), 4), str(p.side), str(p.name)) for p in (external_pools or ()))
        k = (
            df_sig(frame_trigger),
            df_sig(setup_frame) if setup_frame is not None else None,
            df_sig(macro_frame) if macro_frame is not None else None,
            int(swing_left),
            round(float(eqh_tolerance_atr), 6),
            int(min_pool_distance_bars),
            tuple(allowed_tiers),
            ext_sig,
        )
        c = caches["liq_pools"]
        if k in c:
            return list(c[k])
        r = orig_liq_pools(
            frame_trigger,
            setup_frame=setup_frame,
            macro_frame=macro_frame,
            swing_left=swing_left,
            eqh_tolerance_atr=eqh_tolerance_atr,
            min_pool_distance_bars=min_pool_distance_bars,
            allowed_tiers=allowed_tiers,
            external_pools=external_pools,
        )
        if len(c) > 60000:
            c.clear()
        c[k] = tuple(r)
        return r

    btlp.determine_structure_bias = m_bias
    smc_st.determine_structure_bias = m_bias
    btlp.detect_poi_zones_by_kind = m_poi
    btlp.has_mss_displacement = m_mss
    btlp._passes_market_context_gate = m_ctx
    btlp.find_institutional_pois = m_ipoi
    btlp.find_order_blocks = m_ob
    smc_st.find_order_blocks = m_ob
    btlp.confirmed_swings = m_sw
    smc_st.confirmed_swings = m_sw
    btlp.find_liquidity_pools = m_liq_pools
    smc_st.find_liquidity_pools = m_liq_pools
    exp_fl.adx = m_exp_adx
    btlp._scan_broken_liq_pools_fast = m_bliq
    setattr(btlp, "_BTC_RND_MEMO", True)


def export_btc_mmap(start_utc: pd.Timestamp, tag: str) -> Path:
    settings = get_settings()
    rp = get_risk_profile(SYM)
    base_load_tfs = [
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
    t_map, _, st_tensor = load_merged_symbol_tensors(
        SYM,
        base_load_tfs,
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
        {SYM.upper(): t_map},
        {SYM.upper(): st_tensor},
        start_utc_msc=int(start_utc.timestamp() * 1000),
    )
    return mmap_dir


def _fast_merge_ohlcv_from_ticks(
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    tfs: set[str],
) -> None:
    if len(stream.tick_msc) == 0:
        return
    last_tk_ms = int(stream.tick_msc[-1])
    min_needed_ms: int | None = None
    for tf in sorted(tfs):
        if tf not in btlp.TIMEFRAMES:
            continue
        cur = frames.get(tf, pd.DataFrame())
        tf_ms = int(btlp.TIMEFRAMES[tf].total_seconds() * 1000)
        if cur is not None and not cur.empty:
            cur_last_ms = int(pd.Timestamp(cur["datetime"].iloc[-1]).tz_convert("UTC").timestamp() * 1000) if pd.Timestamp(cur["datetime"].iloc[-1]).tzinfo is not None else int(pd.Timestamp(cur["datetime"].iloc[-1], tz="UTC").timestamp() * 1000)
            if last_tk_ms <= cur_last_ms + tf_ms:
                continue
            cand_ms = cur_last_ms - tf_ms
        else:
            cand_ms = int(stream.tick_msc[0])
        min_needed_ms = cand_ms if min_needed_ms is None else min(min_needed_ms, cand_ms)
    if min_needed_ms is None:
        return
    import numpy as np

    i0 = int(np.searchsorted(stream.tick_msc, min_needed_ms, side="left"))
    sub_msc = stream.tick_msc[i0:]
    sub_bid = stream.tick_bid[i0:]
    if len(sub_msc) == 0:
        return
    tk_idx = pd.to_datetime(sub_msc, unit="ms", utc=True)
    tk_ser = pd.Series(sub_bid, index=tk_idx)
    now_tk = tk_idx[-1]
    for tf in sorted(tfs):
        if tf not in btlp.TIMEFRAMES:
            continue
        cur = frames.get(tf, pd.DataFrame())
        cur_last = pd.to_datetime(cur["datetime"].iloc[-1], utc=True) if (cur is not None and not cur.empty) else None
        if cur_last is not None and now_tk <= cur_last + btlp.TIMEFRAMES[tf]:
            continue
        sub_ser = tk_ser[tk_idx >= (cur_last - btlp.TIMEFRAMES[tf] if cur_last is not None else tk_idx[0])]
        if sub_ser.empty:
            continue
        ohlc = sub_ser.resample(tf).ohlc().dropna(subset=["close"]).reset_index().rename(columns={"index": "datetime"})
        ohlc = ohlc[ohlc["datetime"] + btlp.TIMEFRAMES[tf] <= now_tk]
        if ohlc.empty:
            continue
        if cur is not None and not cur.empty:
            merged = pd.concat([cur.assign(datetime=pd.to_datetime(cur["datetime"], utc=True)), ohlc], ignore_index=True)
            frames[tf] = merged.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)
        else:
            frames[tf] = ohlc.reset_index(drop=True)


def attach_btc_env(mmap_dir: Path) -> tuple[dict[str, pd.DataFrame], btlp.SymbolPriceStream, list[tuple[int, int, str]]]:
    base_load_tfs = [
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
    att = MmapBundle.attach(mmap_dir)
    frames = att.get_symbol_frames(SYM, base_load_tfs)
    st = att.get_stream_tensor(SYM)
    assert st is not None
    stream = btlp.SymbolPriceStream.from_tensor(st)
    _fast_merge_ohlcv_from_ticks(frames, stream, TICK_MERGE_TFS)
    for tf in ALL_TFS:
        btlp._ensure_tf_frame(frames, tf)
    news_wins = btlp._merge_archived_news_windows(SYM, btlp._precompute_news_windows_msc(SYM))
    return frames, stream, news_wins


def dispatch_btc_cfg(
    cfg: ExperimentalFlowConfig,
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
) -> list[btlp.SimTrade]:
    for tf in (cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "15min"):
        btlp._ensure_tf_frame(frames, tf)
    if cfg.poi_kind in ("liq_breakout", "sfp_sweep", "key_liquidity_sfp") and cfg.htf_bias_tf:
        btlp._ensure_tf_frame(frames, cfg.htf_bias_tf)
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
    sym = cfg.symbol
    if cfg.poi_kind in ("sfp_sweep", "key_liquidity_sfp"):
        return btlp.backtest_sfp_flow(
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
            min_pen=cfg.min_penetration_atr,
            max_pen=cfg.max_penetration_atr,
            min_wick=cfg.min_wick_body_ratio,
            eqh_tol=cfg.eqh_tolerance_atr,
            buf_mult=cfg.buffer_atr_mult,
            primary_rr=cfg.primary_rr,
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
            apply_antitrap_shield=False,
            use_select_target=False,
            live_cent_mode=bool(cfg.live_mode),
            sl_tp_overrides=sl_tp_ov,
            carry_busy_until=None,
        )
    if cfg.poi_kind == "smc_poi_stack":
        return btlp.backtest_smc_poi_stack_flow(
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
            sl_tp_overrides=sl_tp_ov,
            carry_busy_until=None,
        )
    if cfg.poi_kind == "ema_pullback":
        return btlp.backtest_ema_flow(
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
            disp_mult=cfg.displacement_mult,
            max_body_mult=cfg.max_mss_body_atr,
            buf_mult=cfg.buffer_atr_mult,
            primary_rr=cfg.primary_rr,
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
            live_cent_mode=bool(cfg.live_mode),
            sl_tp_overrides=sl_tp_ov,
            carry_busy_until=None,
        )
    if cfg.poi_kind == "range_breakout":
        return btlp.backtest_breakout_flow(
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
            lookback=cfg.breakout_lookback,
            max_box_width_atr=cfg.max_box_width_atr,
            disp_mult=cfg.displacement_mult,
            max_chase=cfg.max_chase_atr,
            buf_mult=cfg.buffer_atr_mult,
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
            sl_tp_overrides=sl_tp_ov,
            carry_busy_until=None,
        )
    if cfg.poi_kind == "range_mean_reversion":
        btlp._ensure_tf_frame(frames, "1d")
        return btlp.backtest_range_mean_reversion_flow(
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
            sl_tp_overrides=sl_tp_ov,
            carry_busy_until=None,
        )
    if cfg.poi_kind == "v_reversal_breakout":
        return btlp.backtest_v_reversal_breakout_flow(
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
            lookback=cfg.breakout_lookback,
            disp_mult=cfg.displacement_mult,
            max_chase=cfg.max_chase_atr,
            buf_mult=cfg.buffer_atr_mult,
            primary_rr=cfg.primary_rr,
            min_stretch_atr=cfg.min_stretch_atr,
            max_macro_e21_overshoot_atr=cfg.max_macro_e21_overshoot_atr,
            min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
            london_ny_only=cfg.london_ny_only,
            asia_weekend_only=cfg.asia_weekend_only,
            same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
            session_start_utc=cfg.session_start_utc,
            session_end_utc=cfg.session_end_utc,
            live_cent_mode=bool(cfg.live_mode),
            sl_tp_overrides=sl_tp_ov,
            carry_busy_until=None,
        )
    if cfg.poi_kind == "swing_sweep_div":
        return btlp.backtest_swing_sweep_div_flow(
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
            sl_tp_overrides=sl_tp_ov,
            carry_busy_until=None,
        )
    if cfg.poi_kind == "liq_breakout":
        return btlp.backtest_liq_breakout_flow(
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
            sl_tp_overrides=sl_tp_ov,
            carry_busy_until=None,
        )
    if cfg.poi_kind == "liq_flip_retest":
        return btlp.backtest_liq_flip_retest_flow(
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
            sl_tp_overrides=sl_tp_ov,
            carry_busy_until=None,
        )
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
            sl_tp_overrides=sl_tp_ov,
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
        sl_tp_overrides=sl_tp_ov,
        carry_busy_until=None,
    )


def save_light_manifest(
    path: Path,
    start_utc: pd.Timestamp,
    cfg: ExperimentalFlowConfig,
    trades: list[btlp.SimTrade],
    end_utc: pd.Timestamp | None = None,
    grid_meta: dict[str, Any] | None = None,
) -> Path:
    filtered = [
        t
        for t in trades
        if t.entry_utc >= start_utc and (end_utc is None or t.entry_utc <= end_utc)
    ]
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
            for t in filtered
        ],
    }
    if grid_meta is not None:
        payload["grid_point"] = grid_meta
    atomic_write_json(path, payload)
    return path


def summarize_window(
    trades: list[btlp.SimTrade],
    start_utc: pd.Timestamp,
    end_utc: pd.Timestamp,
    stream: btlp.SymbolPriceStream | None = None,
) -> dict[str, Any]:
    closed = [t for t in trades if t.outcome != "OPEN" and start_utc <= t.entry_utc <= end_utc]
    n = len(closed)
    if n == 0:
        return {
            "n": 0,
            "net_r": 0.0,
            "pf": 0.0,
            "wr_pct": 0.0,
            "tp_pct": 0.0,
            "sl_pct": 0.0,
            "mdd_r": 0.0,
            "tick_n": 0,
            "tick_cov_pct": 0.0,
            "buy_n": 0,
            "buy_r": 0.0,
            "sell_n": 0,
            "sell_r": 0.0,
            "h1_n": 0,
            "h1_r": 0.0,
            "h2_n": 0,
            "h2_r": 0.0,
            "sl_drift_status": "INSUFFICIENT_SAMPLE",
            "sl_drift_alert": False,
            "sl_pathologies": {},
        }
    gw = sum(float(t.r_mult) for t in closed if t.r_mult > 0)
    gl = -sum(float(t.r_mult) for t in closed if t.r_mult < 0)
    pf = round(gw / gl, 2) if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
    eq = 0.0
    pk = 0.0
    mdd = 0.0
    for t in closed:
        eq += float(t.r_mult)
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    wins = sum(1 for t in closed if t.outcome in ("TP", "TRAIL"))
    tps = sum(1 for t in closed if t.outcome == "TP")
    sls = sum(1 for t in closed if t.outcome == "SL")
    tick_n = sum(1 for t in closed if t.tick_exact)
    buys = [t for t in closed if t.side.lower() == "buy"]
    sells = [t for t in closed if t.side.lower() == "sell"]
    mid = start_utc + (end_utc - start_utc) / 2
    h1 = [t for t in closed if t.entry_utc < mid]
    h2 = [t for t in closed if t.entry_utc >= mid]
    dr = compute_rolling_sl_drift(
        [{"exit_utc": t.exit_utc, "outcome": t.outcome} for t in closed]
    )
    path_cnt: Counter[str] = Counter()
    if stream is not None:
        for t in closed:
            if t.outcome == "SL":
                ex = _compute_trade_excursion(
                    {
                        "side": t.side,
                        "entry_utc": t.entry_utc,
                        "exit_utc": t.exit_utc,
                        "entry": t.entry,
                        "sl": t.sl,
                        "risk": t.risk,
                        "outcome": t.outcome,
                    },
                    stream,
                )
                path_cnt[str(ex.get("sl_pathology") or "UNKNOWN")] += 1
    return {
        "n": n,
        "net_r": round(sum(float(t.r_mult) for t in closed), 2),
        "pf": pf,
        "wr_pct": round(wins / n * 100.0, 1),
        "tp_pct": round(tps / n * 100.0, 1),
        "sl_pct": round(sls / n * 100.0, 1),
        "mdd_r": round(mdd, 2),
        "tick_n": tick_n,
        "tick_cov_pct": round(tick_n / n * 100.0, 1),
        "buy_n": len(buys),
        "buy_r": round(sum(float(t.r_mult) for t in buys), 2),
        "sell_n": len(sells),
        "sell_r": round(sum(float(t.r_mult) for t in sells), 2),
        "h1_n": len(h1),
        "h1_r": round(sum(float(t.r_mult) for t in h1), 2),
        "h2_n": len(h2),
        "h2_r": round(sum(float(t.r_mult) for t in h2), 2),
        "sl_drift_status": str(dr.get("drift_status", "")),
        "sl_drift_alert": bool(dr.get("alert", False)),
        "prior_sl_pct": float(dr.get("prior_sl_pct", 0.0)),
        "tail_sl_pct": float(dr.get("tail_sl_pct", 0.0)),
        "sl_slope": float(dr.get("daily_sl_slope_pct_per_day", 0.0)),
        "sl_pathologies": dict(path_cnt),
    }


def ab_gate_summary(base_manifest: Path, cand_manifest: Path, flow_id: str) -> dict[str, Any]:
    rep = compare_manifests_programmatic(base_manifest, cand_manifest, flows={flow_id})
    return {
        "all_gates_passed": bool(rep["all_gates_passed"]),
        "net_r_improved": bool(rep["net_r_improved"]),
        "max_dd_ok": bool(rep["max_dd_ok"]),
        "rejected_expectancy_negative": bool(rep["rejected_expectancy_negative"]),
        "walk_forward_stable": bool(rep["walk_forward_stable"]),
        "no_new_tail_sl_creep": bool(rep["no_new_tail_sl_creep"]),
        "saved_sl": int(rep["removed"]["saved_sl"]),
        "clipped_win": int(rep["removed"]["clipped_win"]),
        "rejected_exp_r": float(rep["removed"]["expectancy_r"]),
        "added_n": int(rep["added"]["n"]),
        "added_exp_r": float(rep["added"]["expectancy_r"]),
        "d_net_r": round(float(rep["candidate"]["net_r"]) - float(rep["baseline"]["net_r"]), 2),
        "d_mdd_r": round(float(rep["candidate"]["mdd_r"]) - float(rep["baseline"]["mdd_r"]), 2),
    }

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
import sys
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import backtest_live_parity as blp
from app.config import get_settings
from app.experimental_flows import ExperimentalFlowConfig
from app.vector_core import load_merged_symbol_frames

SYM = "XAUUSDc"
START_UTC = pd.Timestamp("2026-01-15 00:00:00", tz="UTC")
MID_UTC = pd.Timestamp("2026-07-05 00:00:00", tz="UTC")


def run_cfg(cfg: ExperimentalFlowConfig, frames, stream, news_wins):
    for tf in (cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "15min"):
        blp._ensure_tf_frame(frames, tf)
    if cfg.poi_kind in ("liq_breakout", "sfp_sweep", "key_liquidity_sfp") and cfg.htf_bias_tf:
        blp._ensure_tf_frame(frames, cfg.htf_bias_tf)
    if cfg.min_opposing_htf_ob_room_r is not None and cfg.min_opposing_htf_ob_room_r > 0:
        blp._ensure_tf_frame(frames, "1h")
        blp._ensure_tf_frame(frames, "4h")

    ov = {
        "buffer_cap_atr": cfg.buffer_cap_atr,
        "sl_min_dist": cfg.sl_min_dist,
        "sl_max_dist": cfg.sl_max_dist,
        "max_sl_atr": cfg.max_sl_atr,
        "max_sl_chase_atr": cfg.max_sl_chase_atr,
        "tp_floor_override": cfg.tp_floor,
        "tp_ceiling_override": cfg.tp_ceiling,
    }
    if cfg.poi_kind in ("sfp_sweep", "key_liquidity_sfp"):
        return blp.backtest_sfp_flow(
            SYM, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, START_UTC,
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
            apply_antitrap_shield=False, use_select_target=False,
            live_cent_mode=bool(cfg.live_mode),
            sl_tp_overrides=ov,
        )
    if cfg.poi_kind == "smc_poi_stack":
        return blp.backtest_smc_poi_stack_flow(
            SYM, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, START_UTC,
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
            sl_tp_overrides=ov,
        )
    if cfg.poi_kind == "ema_pullback":
        return blp.backtest_ema_flow(
            SYM, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, START_UTC,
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
            live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=ov,
        )
    if cfg.poi_kind == "range_breakout":
        return blp.backtest_breakout_flow(
            SYM, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, START_UTC,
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
            sl_tp_overrides=ov,
        )
    if cfg.poi_kind == "range_mean_reversion":
        blp._ensure_tf_frame(frames, "1d")
        return blp.backtest_range_mean_reversion_flow(
            SYM, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, START_UTC,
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
            sl_tp_overrides=ov,
        )
    if cfg.poi_kind == "v_reversal_breakout":
        return blp.backtest_v_reversal_breakout_flow(
            SYM, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, START_UTC,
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
            sl_tp_overrides=ov,
        )
    if cfg.poi_kind == "swing_sweep_div":
        return blp.backtest_swing_sweep_div_flow(
            SYM, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, START_UTC,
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
            sl_tp_overrides=ov,
        )
    if cfg.poi_kind == "liq_breakout":
        return blp.backtest_liq_breakout_flow(
            SYM, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, START_UTC,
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
            sl_tp_overrides=ov,
        )
    if cfg.poi_kind == "liq_flip_retest":
        return blp.backtest_liq_flip_retest_flow(
            SYM, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, START_UTC,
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
            sl_tp_overrides=ov,
        )
    if cfg.poi_kind == "ict_2022":
        return blp.backtest_ict_2022_flow(
            SYM, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, START_UTC,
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
            sl_tp_overrides=ov,
        )
    return blp.backtest_experimental_poi_flow(
        SYM, cfg.flow_id, cfg.poi_kind, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
        frames, stream, news_wins, START_UTC,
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
        sl_tp_overrides=ov,
    )


def stats(trs):
    cl = [x for x in trs if x.outcome != "OPEN"]
    n = len(cl)
    if n == 0:
        return dict(n=0, net=0.0, pf=0.0, wr=0.0, tp=0.0, dd=0.0, h1=0.0, h2=0.0, sl=0.0, avg_sl=0.0)
    net = sum(x.r_mult for x in cl)
    gw = sum(x.r_mult for x in cl if x.r_mult > 0)
    gl = abs(sum(x.r_mult for x in cl if x.r_mult < 0))
    pf = gw / gl if gl > 1e-9 else (99.9 if gw > 0 else 0.0)
    wr = sum(1 for x in cl if x.outcome in ("TP", "TRAIL")) / n * 100.0
    tp = sum(1 for x in cl if x.outcome == "TP") / n * 100.0
    sl = sum(1 for x in cl if x.outcome == "SL")
    eq = pk = dd = 0.0
    for x in cl:
        eq += x.r_mult
        pk = max(pk, eq)
        dd = max(dd, pk - eq)
    h1 = sum(x.r_mult for x in cl if x.entry_utc < MID_UTC)
    h2 = sum(x.r_mult for x in cl if x.entry_utc >= MID_UTC)
    avg_sl = float(np.mean([x.risk for x in cl]))
    return dict(n=n, net=net, pf=pf, wr=wr, tp=tp, dd=dd, h1=h1, h2=h2, sl=sl, avg_sl=avg_sl)


def fmt(s):
    return (
        f"n={s['n']:3d} Net={s['net']:+6.2f}R PF={s['pf']:4.2f} "
        f"Win={s['wr']:4.1f}% DD={s['dd']:5.2f}R "
        f"H1={s['h1']:+6.2f}R H2={s['h2']:+6.2f}R AvgSL={s['avg_sl']:5.2f}"
    )


def main():
    settings = get_settings()
    all_tfs = ["3min", "5min", "9min", "15min", "45min", "1h", "2h", "4h", "1d"]
    frames = load_merged_symbol_frames(
        SYM,
        all_tfs,
        main_ohlcv_dir=ROOT / settings.ohlcv_dir,
        tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
    )
    parquet_dir = ROOT / "data" / "parquet_ticks"
    stream = blp.SymbolPriceStream(SYM, frames, START_UTC, parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, set(all_tfs))
    news_wins = blp._merge_archived_news_windows(SYM, blp._precompute_news_windows_msc(SYM))
    print(f"Loaded {SYM} ticks={len(stream.tick_msc):,} | window={START_UTC.date()} -> 2026-12-23 | mid={MID_UTC.date()}\n", flush=True)

    exp_cfgs = [c for c in blp._load_experimental_configs() if c.symbol.upper() == SYM.upper()]
    print("=== PART 1: EXISTING X1..X10 BASELINE vs 3m/9m/1h ===", flush=True)
    for cfg in exp_cfgs:
        b_trs = run_cfg(cfg, frames, stream, news_wins)
        sb = stats(b_trs)
        cfg_3 = replace(cfg, trigger_tf="3min", setup_tf="9min", macro_tf="1h", htf_bias_tf=None)
        t_trs = run_cfg(cfg_3, frames, stream, news_wins)
        st = stats(t_trs)
        base_tf = f"{cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf}"
        print(f"[{cfg.flow_id:3s}] {cfg.poi_kind:18s} | BASE ({base_tf:14s}): {fmt(sb)}", flush=True)
        print(f"      {'':18s} | 3/9/1h             : {fmt(st)} | dNet={st['net']-sb['net']:+6.2f}R", flush=True)

    print("\n=== PART 2: CANDIDATE NEW STRATEGIES ON 3m/9m/1h (London-NY 06-20 UTC & 24h) ===", flush=True)
    base_template = ExperimentalFlowConfig(
        flow_id="CAND",
        name="candidate",
        poi_kind="ifvg",
        symbol=SYM,
        enabled=True,
        trigger_tf="3min",
        setup_tf="9min",
        macro_tf="1h",
        displacement_mult=0.55,
        buffer_atr_mult=0.80,
        swing_left=3,
        primary_rr=1.5,
        max_chase_atr=2.0,
        max_mss_body_atr=1.65,
        zone_ttl_bars=48,
        retest_window_bars=12,
        min_penetration_atr=0.04,
        max_penetration_atr=0.85,
        min_wick_body_ratio=1.25,
        min_body_ratio=0.55,
        retest_tol_atr=0.25,
        eqh_tolerance_atr=0.12,
        allow_counter_setup=True,
        min_pool_score=0.0,
        exclude_htf_swing=False,
        breakout_lookback=20,
        london_ny_only=True,
        align_setup_bias=True,
        sl_min_dist=10.0,
        sl_max_dist=22.0,
        tp_floor=15.0,
        tp_ceiling=34.0,
        live_mode=False,
    )
    candidates = [
        ("ifvg", {"flow_id": "C_IFVG", "poi_kind": "ifvg", "primary_rr": 1.6, "swing_left": 2}),
        ("bpr_fvg", {"flow_id": "C_BPR", "poi_kind": "bpr_fvg", "primary_rr": 1.6, "swing_left": 2}),
        ("displacement_ob", {"flow_id": "C_DOB", "poi_kind": "displacement_ob", "primary_rr": 1.6, "swing_left": 2}),
        ("displacement_fvg", {"flow_id": "C_DFVG", "poi_kind": "displacement_fvg", "primary_rr": 1.6, "swing_left": 2}),
        ("swing_sweep_div (LNY)", {"flow_id": "C_SSD1", "poi_kind": "swing_sweep_div", "primary_rr": 1.5, "swing_left": 3, "align_setup_bias": False, "buffer_atr_mult": 0.9, "max_sl_atr": 4.0}),
        ("swing_sweep_div (24h)", {"flow_id": "C_SSD2", "poi_kind": "swing_sweep_div", "primary_rr": 1.5, "swing_left": 3, "align_setup_bias": False, "london_ny_only": False, "buffer_atr_mult": 0.9, "max_sl_atr": 4.0}),
        ("v_rev_bo (LNY)", {"flow_id": "C_VREV", "poi_kind": "v_reversal_breakout", "primary_rr": 1.5, "swing_left": 3, "align_setup_bias": False, "min_stretch_atr": 1.5}),
        ("range_mr (24h)", {"flow_id": "C_RMR1", "poi_kind": "range_mean_reversion", "primary_rr": 1.4, "swing_left": 3, "align_setup_bias": False, "london_ny_only": False, "max_macro_adx": 25.0, "max_setup_adx": 32.0}),
        ("range_mr (LNY)", {"flow_id": "C_RMR2", "poi_kind": "range_mean_reversion", "primary_rr": 1.4, "swing_left": 3, "align_setup_bias": False, "london_ny_only": True, "max_macro_adx": 25.0, "max_setup_adx": 32.0}),
    ]
    for label, kwargs in candidates:
        c = replace(base_template, **kwargs)
        trs = run_cfg(c, frames, stream, news_wins)
        sc = stats(trs)
        print(f"[{c.flow_id:6s}] {label:22s}: {fmt(sc)}", flush=True)


if __name__ == "__main__":
    main()

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import get_settings
from app.configs.strategy_constants import L1_MAX_CHASE_ATR, L1_MAX_MSS_BODY_ATR, PRIMARY_RR
from app.configs.symbol_profiles import get_symbol_profile
from app.ohlcv_store import ParquetOHLCVStore
from scripts import backtest_live_parity as blp
from scratch.market_context import analyze_market_context, evaluate_flow_context_gate


def _compute_metrics(trades: list[blp.SimTrade]) -> dict[str, Any]:
    closed = [t for t in trades if t.outcome != "OPEN"]
    n = len(closed)
    if n == 0:
        return {"n": 0, "net_r": 0.0, "pf": 0.0, "win_pct": 0.0, "max_dd": 0.0, "exp": 0.0}
    net_r = sum(t.r_mult for t in closed)
    wins = sum(1 for t in closed if t.r_mult > 0)
    gw = sum(t.r_mult for t in closed if t.r_mult > 0)
    gl = abs(sum(t.r_mult for t in closed if t.r_mult < 0))
    pf = (gw / gl) if gl > 1e-9 else (99.9 if gw > 0 else 0.0)
    eq = pk = mdd = 0.0
    for t in closed:
        eq += t.r_mult
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    return {
        "n": n,
        "net_r": round(net_r, 2),
        "pf": round(pf, 2),
        "win_pct": round(100.0 * wins / n, 1),
        "max_dd": round(mdd, 2),
        "exp": round(net_r / n, 3),
    }


def _slice_causal(df: pd.DataFrame, tf: str, entry_utc: pd.Timestamp) -> pd.DataFrame:
    if df.empty or "datetime" not in df.columns:
        return df
    dt_col = pd.to_datetime(df["datetime"], utc=True)
    tf_delta = blp.TIMEFRAMES.get(tf, pd.Timedelta(minutes=15))
    mask = (dt_col + tf_delta) <= entry_utc
    return df.loc[mask].reset_index(drop=True)


def run_symbol_audit(sym: str, start_utc: pd.Timestamp) -> list[dict[str, Any]]:
    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    parquet_dir = ROOT / settings.parquet_dir
    prof = get_symbol_profile(sym)
    exp_configs = blp._load_experimental_configs()

    all_tfs: set[str] = {"1min", "3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h", "1d"}
    frames: dict[str, pd.DataFrame] = {}
    for tf in all_tfs:
        df_main = store.load_frame(tf, sym)
        df_tune = tuning_store.load_frame(tf, sym)
        if not df_main.empty and not df_tune.empty:
            m_df = pd.concat(
                [
                    df_tune.assign(datetime=pd.to_datetime(df_tune["datetime"], utc=True)),
                    df_main.assign(datetime=pd.to_datetime(df_main["datetime"], utc=True)),
                ],
                ignore_index=True,
            )
            frames[tf] = m_df.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)
        elif not df_main.empty:
            frames[tf] = df_main
        else:
            frames[tf] = df_tune

    stream = blp.SymbolPriceStream(sym, frames, start_utc, parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h"})
    news_wins = blp._merge_archived_news_windows(sym, blp._precompute_news_windows_msc(sym))

    flow_runs: list[tuple[str, str, str, str, str, int, int | None, list[blp.SimTrade]]] = []

    if prof and prof.enable_luong_1:
        for _tf in (prof.trigger_tf, prof.setup_tf, prof.macro_tf, "15min"):
            blp._ensure_tf_frame(frames, _tf)
        l1_poi = "composite_poi" if getattr(prof, "l1_composite_poi", False) else "strong_ob"
        l1_ov = {
            "buffer_cap_atr": getattr(prof, "l1_buffer_cap_atr", None),
            "sl_min_dist": getattr(prof, "l1_sl_min_dist", None),
            "sl_max_dist": getattr(prof, "l1_sl_max_dist", None),
            "max_sl_atr": getattr(prof, "l1_max_sl_atr", None),
            "max_sl_chase_atr": getattr(prof, "l1_max_sl_chase_atr", None),
            "tp_floor_override": getattr(prof, "l1_tp_floor", None),
            "tp_ceiling_override": getattr(prof, "l1_tp_ceiling", None),
        }
        t1 = blp.backtest_l1_v2_flow(
            sym, prof.trigger_tf, prof.setup_tf, prof.macro_tf, frames, stream, news_wins, start_utc,
            ob_only=bool(prof.l1_ob_only), composite_poi=bool(getattr(prof, "l1_composite_poi", False)),
            swing_left=prof.default_swing_left, disp_mult=prof.default_displacement_mult,
            buf_mult=prof.default_buffer_atr_mult, primary_rr=float(getattr(prof, "default_primary_rr", PRIMARY_RR) or PRIMARY_RR),
            align_setup=bool(getattr(prof, "l1_align_setup", False)), london_ny_only=bool(getattr(prof, "l1_london_ny_only", False)),
            max_chase=float(getattr(prof, "l1_default_max_chase_atr", None) or L1_MAX_CHASE_ATR),
            max_mss_body=float(L1_MAX_MSS_BODY_ATR),
            max_macro_e21_counter_atr=getattr(prof, "l1_max_macro_e21_counter_atr", None),
            live_cent_mode=bool(getattr(prof, "l1_live_mode", False)),
            sl_tp_overrides=l1_ov,
        )
        flow_runs.append((blp.core_slot_flow_id(sym, 1), l1_poi, prof.trigger_tf, prof.setup_tf, prof.macro_tf, prof.default_swing_left, None, t1))

    if prof and prof.enable_luong_2:
        l2_trig = prof.l2_trigger_tf or prof.trigger_tf
        l2_setup = prof.l2_setup_tf or prof.setup_tf
        l2_macro = prof.l2_macro_tf or prof.macro_tf
        for _tf in (l2_trig, l2_setup, l2_macro, "15min"):
            blp._ensure_tf_frame(frames, _tf)
        l2_ov = {
            "buffer_cap_atr": getattr(prof, "l2_buffer_cap_atr", None),
            "sl_min_dist": getattr(prof, "l2_sl_min_dist", None),
            "sl_max_dist": getattr(prof, "l2_sl_max_dist", None),
            "max_sl_atr": getattr(prof, "l2_max_sl_atr", None),
            "max_sl_chase_atr": getattr(prof, "l2_max_sl_chase_atr", None),
            "tp_floor_override": getattr(prof, "l2_tp_floor", None),
            "tp_ceiling_override": getattr(prof, "l2_tp_ceiling", None),
        }
        t2 = blp.backtest_sfp_flow(
            sym, blp.core_slot_flow_id(sym, 2), l2_trig, l2_setup, l2_macro, frames, stream, news_wins, start_utc,
            swing_left=prof.l2_default_swing_left,
            min_pen=float(prof.l2_default_min_penetration_atr or 0.04),
            max_pen=prof.default_max_penetration_atr,
            min_wick=prof.default_min_wick_body_ratio,
            eqh_tol=prof.default_eqh_tolerance_atr,
            buf_mult=prof.l2_default_buffer_atr_mult,
            primary_rr=float(prof.l2_default_primary_rr or prof.default_primary_rr),
            allow_counter_setup=bool(prof.allow_l2_counter_setup),
            min_pool_score=float(prof.l2_default_min_pool_score or 2.5),
            exclude_htf_swing=bool(prof.l2_exclude_htf_swing),
            london_ny_only=bool(prof.l2_london_ny_only),
            live_cent_mode=bool(getattr(prof, "l2_live_mode", False)),
            sl_tp_overrides=l2_ov,
        )
        flow_runs.append((blp.core_slot_flow_id(sym, 2), "sfp_sweep", l2_trig, l2_setup, l2_macro, prof.l2_default_swing_left, None, t2))

    for cfg in exp_configs:
        if cfg.symbol.upper() != sym.upper() or not cfg.enabled:
            continue
        for _tf in (cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "15min"):
            blp._ensure_tf_frame(frames, _tf)
        cfg_ov = {
            "buffer_cap_atr": cfg.buffer_cap_atr,
            "sl_min_dist": cfg.sl_min_dist,
            "sl_max_dist": cfg.sl_max_dist,
            "max_sl_atr": cfg.max_sl_atr,
            "max_sl_chase_atr": cfg.max_sl_chase_atr,
            "tp_floor_override": cfg.tp_floor,
            "tp_ceiling_override": cfg.tp_ceiling,
        }
        tx: list[blp.SimTrade] = []
        if cfg.poi_kind == "sfp_sweep":
            tx = blp.backtest_sfp_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left, min_pen=cfg.min_penetration_atr, max_pen=cfg.max_penetration_atr,
                min_wick=cfg.min_wick_body_ratio, eqh_tol=cfg.eqh_tolerance_atr, buf_mult=cfg.buffer_atr_mult,
                primary_rr=cfg.primary_rr, allow_counter_setup=cfg.allow_counter_setup,
                min_pool_score=cfg.min_pool_score, exclude_htf_swing=cfg.exclude_htf_swing,
                london_ny_only=cfg.london_ny_only, session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc, apply_antitrap_shield=False, use_select_target=False,
                live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=cfg_ov,
            )
        elif cfg.poi_kind == "ema_pullback":
            tx = blp.backtest_ema_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left, disp_mult=cfg.displacement_mult, max_body_mult=cfg.max_mss_body_atr,
                buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr, london_ny_only=cfg.london_ny_only,
                session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
                align_setup=cfg.align_setup_bias, max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=cfg_ov,
            )
        elif cfg.poi_kind == "range_breakout":
            tx = blp.backtest_breakout_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left, lookback=cfg.breakout_lookback, disp_mult=cfg.displacement_mult,
                max_chase=cfg.max_chase_atr, buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                london_ny_only=cfg.london_ny_only, session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc, align_setup=cfg.align_setup_bias,
                live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=cfg_ov,
            )
        elif cfg.poi_kind == "range_mean_reversion":
            blp._ensure_tf_frame(frames, "1d")
            tx = blp.backtest_range_mean_reversion_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                max_macro_adx=float(cfg.max_macro_adx if cfg.max_macro_adx is not None else 25.0),
                max_setup_adx=float(cfg.max_setup_adx if cfg.max_setup_adx is not None else 32.0),
                bb_period=int(cfg.bb_period), bb_std=float(cfg.bb_std),
                min_setup_e21_stretch_atr=float(cfg.min_setup_e21_stretch_atr),
                d1_trend_align_adx=cfg.d1_trend_align_adx, rsi_period=int(cfg.rsi_period),
                london_ny_only=cfg.london_ny_only, session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc, live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=cfg_ov,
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
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                live_cent_mode=bool(cfg.live_mode),
                sl_tp_overrides=cfg_ov,
            )
        elif cfg.poi_kind == "swing_sweep_div":
            tx = blp.backtest_swing_sweep_div_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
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
                london_ny_only=cfg.london_ny_only,
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                live_cent_mode=bool(cfg.live_mode),
                sl_tp_overrides=cfg_ov,
            )
        elif cfg.poi_kind == "liq_breakout":
            if cfg.htf_bias_tf:
                blp._ensure_tf_frame(frames, cfg.htf_bias_tf)
            tx = blp.backtest_liq_breakout_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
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
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                max_setup_e21_stretch_atr=cfg.max_setup_e21_stretch_atr,
                failed_pool_cooldown_hours=cfg.failed_pool_cooldown_hours,
                htf_bias_tf=cfg.htf_bias_tf,
                live_cent_mode=bool(cfg.live_mode),
                sl_tp_overrides=cfg_ov,
            )
        elif cfg.poi_kind == "liq_flip_retest":
            tx = blp.backtest_liq_flip_retest_flow(
                sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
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
                session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc,
                min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                live_cent_mode=bool(cfg.live_mode),
                sl_tp_overrides=cfg_ov,
            )
        else:
            tx = blp.backtest_experimental_poi_flow(
                sym, cfg.flow_id, cfg.poi_kind, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc, swing_left=cfg.swing_left,
                disp_mult=cfg.displacement_mult, buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                max_chase=cfg.max_chase_atr, max_mss_body=cfg.max_mss_body_atr,
                zone_ttl_bars=cfg.zone_ttl_bars, retest_win=cfg.retest_window_bars,
                london_ny_only=cfg.london_ny_only, session_start_utc=cfg.session_start_utc,
                session_end_utc=cfg.session_end_utc, align_setup=cfg.align_setup_bias,
                max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=cfg_ov,
            )
        print(f"  done {cfg.flow_id} ({cfg.poi_kind}): {len(tx)} trades", flush=True)
        flow_runs.append((cfg.flow_id, cfg.poi_kind, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, cfg.swing_left, cfg.macro_swing_left, tx))

    records: list[dict[str, Any]] = []
    for fid, poi_kind, trig_tf, setup_tf, macro_tf, sw_l, m_sw_l, trs in flow_runs:
        for t in trs:
            if t.outcome == "OPEN":
                continue
            trig_c = _slice_causal(frames.get(trig_tf, pd.DataFrame()), trig_tf, t.entry_utc)
            setup_c = _slice_causal(frames.get(setup_tf, pd.DataFrame()), setup_tf, t.entry_utc)
            macro_c = _slice_causal(frames.get(macro_tf, pd.DataFrame()), macro_tf, t.entry_utc)
            snap = analyze_market_context(
                trig_c, setup_c, macro_c,
                trigger_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
                swing_left=sw_l, macro_swing_left=m_sw_l,
            )
            dec_all = evaluate_flow_context_gate(snap, poi_kind=poi_kind, side=t.side, trigger_tf=trig_tf)
            dec_orig = evaluate_flow_context_gate(snap, poi_kind=poi_kind, side=t.side, trigger_tf=trig_tf, enable_origin_gate=True, enable_phase_gate=False, enable_accum_gate=False)
            dec_phase = evaluate_flow_context_gate(snap, poi_kind=poi_kind, side=t.side, trigger_tf=trig_tf, enable_origin_gate=False, enable_phase_gate=True, enable_accum_gate=False)
            dec_accum = evaluate_flow_context_gate(snap, poi_kind=poi_kind, side=t.side, trigger_tf=trig_tf, enable_origin_gate=False, enable_phase_gate=False, enable_accum_gate=True)
            records.append({
                "symbol": sym,
                "flow_id": fid,
                "poi_kind": poi_kind,
                "trade": t,
                "phase": snap.phase,
                "leg_count": snap.origin.leg_count,
                "dist_origin_atr": snap.origin.dist_from_origin_atr,
                "largest_box_tf": snap.accumulation.largest_box.tf if snap.accumulation.largest_box else "-",
                "largest_box_status": snap.accumulation.largest_box.status if snap.accumulation.largest_box else "-",
                "allow_all": dec_all.allowed,
                "reason": dec_all.reason,
                "allow_orig": dec_orig.allowed,
                "allow_phase": dec_phase.allowed,
                "allow_accum": dec_accum.allowed,
            })
    return records


def _summarize(label: str, recs: list[dict[str, Any]], key: str | None) -> None:
    all_trs = [r["trade"] for r in recs]
    kept = [r["trade"] for r in recs] if key is None else [r["trade"] for r in recs if r[key]]
    rej = [] if key is None else [r["trade"] for r in recs if not r[key]]
    m = _compute_metrics(kept)
    saved_sl = sum(1 for t in rej if t.r_mult < 0)
    clipped_win = sum(1 for t in rej if t.r_mult > 0)
    rej_net = sum(t.r_mult for t in rej)
    rej_exp = (rej_net / len(rej)) if rej else 0.0
    print(
        f"{label:24s} | n={m['n']:4d} | Net={m['net_r']:+7.2f}R | PF={m['pf']:5.2f} | "
        f"Win%={m['win_pct']:5.1f}% | MaxDD={m['max_dd']:6.2f}R | "
        f"Rej={len(rej):3d} (SavedSL={saved_sl:2d}, ClipWin={clipped_win:2d}, RejExp={rej_exp:+.3f}R)",
        flush=True,
    )


def main() -> int:
    start_utc = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=60)
    syms = tuple(s.strip() for s in sys.argv[1:] if s.strip()) or ("XAUUSDc", "BTCUSDc")
    all_recs: list[dict[str, Any]] = []
    for sym in syms:
        print(f"\n=== RUNNING PARITY AUDIT: {sym} ===", flush=True)
        recs = run_symbol_audit(sym, start_utc)
        recs.sort(key=lambda r: r["trade"].entry_utc)
        all_recs.extend(recs)
        _summarize(f"{sym} Baseline", recs, None)
        _summarize(f"{sym} ALL_3_GATES", recs, "allow_all")
        _summarize(f"{sym} ORIGIN_ONLY", recs, "allow_orig")
        _summarize(f"{sym} PHASE_ONLY", recs, "allow_phase")
        _summarize(f"{sym} ACCUM_ONLY", recs, "allow_accum")

        mid = len(recs) // 2
        if mid >= 10:
            _summarize(f"{sym} H1 Baseline", recs[:mid], None)
            _summarize(f"{sym} H1 ALL_3", recs[:mid], "allow_all")
            _summarize(f"{sym} H2 Baseline", recs[mid:], None)
            _summarize(f"{sym} H2 ALL_3", recs[mid:], "allow_all")

    print("\n=== COMBINED XAU + BTC ===", flush=True)
    all_recs.sort(key=lambda r: r["trade"].entry_utc)
    _summarize("TOTAL Baseline", all_recs, None)
    _summarize("TOTAL ALL_3_GATES", all_recs, "allow_all")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

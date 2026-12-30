from __future__ import annotations

import math
import pickle
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.indicators import atr, rsi
from app.smc_strategy import Bias, confirmed_swings, determine_structure_bias
from scripts import backtest_live_parity as blp
from scratch.verify_market_context import _compute_metrics, _slice_causal, run_symbol_audit

CACHE_PATH = ROOT / "scratch" / "cache_baseline_60d.pkl"


def _load_or_build_cache() -> dict[str, Any]:
    if CACHE_PATH.exists():
        with open(CACHE_PATH, "rb") as f:
            return pickle.load(f)

    start_utc = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=60)
    data: dict[str, Any] = {"start_utc": start_utc, "symbols": {}}

    from app.config import get_settings
    from app.configs.strategy_constants import L1_MAX_CHASE_ATR, L1_MAX_MSS_BODY_ATR, PRIMARY_RR
    from app.configs.symbol_profiles import get_symbol_profile
    from app.ohlcv_store import ParquetOHLCVStore

    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    parquet_dir = ROOT / settings.parquet_dir
    exp_configs = blp._load_experimental_configs()
    all_tfs: set[str] = {"1min", "3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h", "1d"}

    for sym in ("XAUUSDc", "BTCUSDc"):
        print(f"Building baseline cache for {sym}...", flush=True)
        prof = get_symbol_profile(sym)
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

        trades_meta: list[dict[str, Any]] = []

        def _add_trades(fid: str, poi_kind: str, trig_tf: str, setup_tf: str, macro_tf: str, sw_l: int, m_sw_l: int | None, trs: list[blp.SimTrade]) -> None:
            print(f"  cached {sym} {fid} ({poi_kind}): {len(trs)} trades", flush=True)
            for t in trs:
                if t.outcome == "OPEN":
                    continue
                trades_meta.append({
                    "symbol": sym,
                    "flow_id": fid,
                    "poi_kind": poi_kind,
                    "trigger_tf": trig_tf,
                    "setup_tf": setup_tf,
                    "macro_tf": macro_tf,
                    "swing_left": sw_l,
                    "macro_swing_left": m_sw_l,
                    "trade": t,
                })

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
            _add_trades(blp.core_slot_flow_id(sym, 1), l1_poi, prof.trigger_tf, prof.setup_tf, prof.macro_tf, prof.default_swing_left, None, t1)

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
            _add_trades(blp.core_slot_flow_id(sym, 2), "sfp_sweep", l2_trig, l2_setup, l2_macro, prof.l2_default_swing_left, None, t2)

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
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
                    lookback=cfg.breakout_lookback, disp_mult=cfg.displacement_mult,
                    max_chase=cfg.max_chase_atr, buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                    min_stretch_atr=cfg.min_stretch_atr, max_macro_e21_overshoot_atr=cfg.max_macro_e21_overshoot_atr,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r, london_ny_only=cfg.london_ny_only,
                    session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
                    live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=cfg_ov,
                )
            elif cfg.poi_kind == "swing_sweep_div":
                tx = blp.backtest_swing_sweep_div_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left, div_lookback_bars=cfg.div_lookback_bars, rsi_period=cfg.rsi_period,
                    min_rsi_diff=cfg.min_rsi_diff, rsi_extreme_low=cfg.rsi_extreme_low, rsi_extreme_high=cfg.rsi_extreme_high,
                    min_rsi_mid_cool=cfg.min_rsi_mid_cool, allow_double_sweep=bool(getattr(cfg, "allow_double_sweep", False)),
                    min_pen=cfg.min_penetration_atr, max_pen=cfg.max_penetration_atr, min_wick=cfg.min_wick_body_ratio,
                    buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                    counter_htf_min_macro_stretch_atr=cfg.counter_htf_min_macro_stretch_atr,
                    london_ny_only=cfg.london_ny_only, session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc, live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=cfg_ov,
                )
            elif cfg.poi_kind == "liq_breakout":
                if cfg.htf_bias_tf:
                    blp._ensure_tf_frame(frames, cfg.htf_bias_tf)
                tx = blp.backtest_liq_breakout_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left, disp_mult=cfg.displacement_mult, min_body_ratio=cfg.min_body_ratio,
                    min_pen=cfg.min_penetration_atr, max_chase=cfg.max_chase_atr, eqh_tol=cfg.eqh_tolerance_atr,
                    min_pool_score=cfg.min_pool_score, exclude_htf_swing=cfg.exclude_htf_swing,
                    buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr, align_setup=cfg.align_setup_bias,
                    london_ny_only=cfg.london_ny_only, session_start_utc=cfg.session_start_utc,
                    session_end_utc=cfg.session_end_utc, max_setup_e21_stretch_atr=cfg.max_setup_e21_stretch_atr,
                    failed_pool_cooldown_hours=cfg.failed_pool_cooldown_hours, htf_bias_tf=cfg.htf_bias_tf,
                    live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=cfg_ov,
                )
            elif cfg.poi_kind == "liq_flip_retest":
                tx = blp.backtest_liq_flip_retest_flow(
                    sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, frames, stream, news_wins, start_utc,
                    swing_left=cfg.swing_left, disp_mult=cfg.displacement_mult, retest_win=cfg.retest_window_bars,
                    min_pen=cfg.min_penetration_atr, retest_tol=cfg.retest_tol_atr, max_pen=cfg.max_penetration_atr,
                    max_chase=cfg.max_chase_atr, eqh_tol=cfg.eqh_tolerance_atr, min_pool_score=cfg.min_pool_score,
                    exclude_htf_swing=cfg.exclude_htf_swing, buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                    align_setup=cfg.align_setup_bias, london_ny_only=cfg.london_ny_only,
                    session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=cfg_ov,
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
            _add_trades(cfg.flow_id, cfg.poi_kind, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, cfg.swing_left, cfg.macro_swing_left, tx)

        trades_meta.sort(key=lambda r: r["trade"].entry_utc)
        data["symbols"][sym] = {"frames": frames, "trades": trades_meta}

    with open(CACHE_PATH, "wb") as f:
        pickle.dump(data, f)
    print(f"Saved baseline cache to {CACHE_PATH}", flush=True)
    return data


def _extract_features(data: dict[str, Any]) -> list[dict[str, Any]]:
    from scratch.market_context import _detect_accumulation_box_on_frame, _detect_trend_origin

    rows: list[dict[str, Any]] = []
    for sym, payload in data["symbols"].items():
        frames = payload["frames"]
        for item in payload["trades"]:
            t: blp.SimTrade = item["trade"]
            trig_tf = item["trigger_tf"]
            setup_tf = item["setup_tf"]
            macro_tf = item["macro_tf"]
            sw_l = int(item["swing_left"])
            m_sw_l = int(item["macro_swing_left"] or sw_l)

            trig_c = _slice_causal(frames.get(trig_tf, pd.DataFrame()), trig_tf, t.entry_utc)
            setup_c = _slice_causal(frames.get(setup_tf, pd.DataFrame()), setup_tf, t.entry_utc)
            macro_c = _slice_causal(frames.get(macro_tf, pd.DataFrame()), macro_tf, t.entry_utc)

            macro_bias = determine_structure_bias(macro_c.tail(80).reset_index(drop=True), left=m_sw_l)
            setup_bias = determine_structure_bias(setup_c.tail(80).reset_index(drop=True), left=sw_l)
            origin = _detect_trend_origin(macro_c, macro_bias, swing_left=max(3, m_sw_l))

            closes = macro_c["close"].astype(float)
            e21 = float(closes.ewm(span=21, adjust=False).mean().iloc[-1]) if len(closes) >= 21 else float(closes.iloc[-1])
            atr_val = float(atr(macro_c, period=14).iloc[-1]) if len(macro_c) >= 14 else 1.0
            if not math.isfinite(atr_val) or atr_val <= 0:
                atr_val = 1.0

            stretch_dir = 0.0
            if macro_bias == "buy":
                stretch_dir = (float(closes.iloc[-1]) - e21) / atr_val
            elif macro_bias == "sell":
                stretch_dir = (e21 - float(closes.iloc[-1])) / atr_val

            has_div = False
            if len(macro_c) >= 35 and macro_bias in ("buy", "sell"):
                r_tail = rsi(closes, period=14).to_numpy(dtype=float)[-30:]
                h_arr = macro_c["high"].tail(30).to_numpy(dtype=float)
                l_arr = macro_c["low"].tail(30).to_numpy(dtype=float)
                if np.all(np.isfinite(r_tail)):
                    mid = len(r_tail) // 2
                    if macro_bias == "buy" and np.max(h_arr[mid:]) > np.max(h_arr[:mid]) and np.max(r_tail[mid:]) < np.max(r_tail[:mid]) - 3.0:
                        has_div = True
                    elif macro_bias == "sell" and np.min(l_arr[mid:]) < np.min(l_arr[:mid]) and np.min(r_tail[mid:]) > np.min(r_tail[:mid]) + 3.0:
                        has_div = True

            cur_px = float(trig_c["close"].iloc[-1]) if not trig_c.empty else float(t.entry)
            boxes_tight: dict[float, Any] = {}
            for max_b_atr in (1.8, 2.2, 2.6):
                found = []
                for tf_n, fr in ((macro_tf, macro_c), (setup_tf, setup_c)):
                    b = _detect_accumulation_box_on_frame(fr, tf_n, min_bars=14, max_box_atr=max_b_atr)
                    if b is not None:
                        found.append(b)
                found.sort(key=lambda x: x.duration_minutes, reverse=True)
                boxes_tight[max_b_atr] = found[0] if found else None

            rows.append({
                "symbol": sym,
                "flow_id": item["flow_id"],
                "poi_kind": item["poi_kind"],
                "trigger_tf": trig_tf,
                "trade": t,
                "macro_bias": macro_bias,
                "setup_bias": setup_bias,
                "dist_origin_atr": origin.dist_from_origin_atr,
                "origin_price": origin.origin_price,
                "leg_count": origin.leg_count,
                "stretch_dir": stretch_dir,
                "has_div": has_div,
                "cur_px": cur_px,
                "boxes": boxes_tight,
            })
    return rows


def _eval_rule(rows: list[dict[str, Any]], fn: Any, label: str) -> tuple[float, float, float]:
    kept = [r["trade"] for r in rows if fn(r)]
    rej = [r["trade"] for r in rows if not fn(r)]
    m = _compute_metrics(kept)
    saved_sl = sum(1 for t in rej if t.r_mult < 0)
    clip_win = sum(1 for t in rej if t.r_mult > 0)
    rej_exp = (sum(t.r_mult for t in rej) / len(rej)) if rej else 0.0
    print(
        f"{label:34s} | n={m['n']:3d} Net={m['net_r']:+7.2f}R PF={m['pf']:4.2f} Win={m['win_pct']:5.1f}% DD={m['max_dd']:5.2f}R | "
        f"Rej={len(rej):2d} (SL={saved_sl:2d}/W={clip_win:2d}, RejExp={rej_exp:+.3f}R)",
        flush=True,
    )
    return m["net_r"], m["pf"], rej_exp


def main() -> int:
    data = _load_or_build_cache()
    rows = _extract_features(data)

    for sym in ("XAUUSDc", "BTCUSDc"):
        s_rows = [r for r in rows if r["symbol"] == sym]
        print(f"\n=== OPTIMIZATION SCAN: {sym} (n={len(s_rows)}) ===", flush=True)
        _eval_rule(s_rows, lambda r: True, "Baseline")

        for thr in (7.0, 8.5, 10.0, 12.0):
            _eval_rule(
                s_rows,
                lambda r, th=thr: not (
                    r["poi_kind"] in ("range_breakout", "liq_breakout")
                    and r["origin_price"] is not None
                    and r["dist_origin_atr"] > th
                ),
                f"OriginBreakout(dist>{thr})",
            )

        for st_thr in (2.2, 2.8, 3.2):
            _eval_rule(
                s_rows,
                lambda r, st=st_thr: not (
                    r["poi_kind"] in ("range_breakout", "liq_breakout")
                    and r["leg_count"] >= 3
                    and r["has_div"]
                    and r["stretch_dir"] > st
                ),
                f"PhaseExhaustBreakout(div+st>{st_thr})",
            )

        for b_atr in (1.8, 2.2, 2.6):
            def _accum_fn(r: dict[str, Any], ba: float = b_atr) -> bool:
                lbox = r["boxes"][ba]
                if lbox is None:
                    return True
                if lbox.status in ("BROKEN_UP", "BROKEN_DOWN") and lbox.elapsed_since_breakout_mins <= lbox.effect_window_mins:
                    brk_side = "buy" if lbox.status == "BROKEN_UP" else "sell"
                    if r["poi_kind"] in ("ema_pullback", "liq_breakout", "range_breakout", "strong_ob", "composite_poi") and r["trade"].side != brk_side:
                        return False
                return True

            _eval_rule(s_rows, _accum_fn, f"AccumCounterBreak(box<={b_atr}ATR)")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

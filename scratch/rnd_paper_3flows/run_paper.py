from __future__ import annotations

import copy
from dataclasses import replace
import gc
import json
from pathlib import Path
import sys
import time
from typing import Any

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import Settings
from app.experimental_flows import ExperimentalFlowConfig
from app import liquidity_context
from app.vector_core import load_merged_symbol_frames
import scripts.backtest_live_parity as blp


def build_sl_tp_ov(cfg: ExperimentalFlowConfig, frames: dict[str, pd.DataFrame]) -> dict[str, Any]:
    ov = {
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
    }
    if cfg.tp_mode != "legacy_rr":
        ov = blp._ensure_dol_htf_overrides(frames, ov)
    return ov


def run_one_cfg(
    cfg: ExperimentalFlowConfig,
    frames: dict[str, pd.DataFrame],
    stream: blp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
) -> list[blp.SimTrade]:
    sym = cfg.symbol
    for tf in (cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "15min", "1h", "4h"):
        if tf:
            blp._ensure_tf_frame(frames, tf)
    if cfg.htf_bias_tf:
        blp._ensure_tf_frame(frames, cfg.htf_bias_tf)
    if cfg.poi_kind == "range_mean_reversion":
        blp._ensure_tf_frame(frames, "1d")
    ov = build_sl_tp_ov(cfg, frames)
    if cfg.poi_kind == "range_mean_reversion":
        trs = blp.backtest_range_mean_reversion_flow(
            sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, start_utc,
            swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
            buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
            max_macro_adx=float(cfg.max_macro_adx if cfg.max_macro_adx is not None else 25.0),
            max_setup_adx=float(cfg.max_setup_adx if cfg.max_setup_adx is not None else 32.0),
            bb_period=int(cfg.bb_period), bb_std=float(cfg.bb_std),
            min_setup_e21_stretch_atr=float(cfg.min_setup_e21_stretch_atr),
            d1_trend_align_adx=cfg.d1_trend_align_adx,
            rsi_period=int(cfg.rsi_period),
            min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
            london_ny_only=cfg.london_ny_only, asia_weekend_only=cfg.asia_weekend_only,
            require_sweep_confirm=cfg.require_sweep_confirm,
            sweep_lookback_bars=int(cfg.sweep_lookback_bars),
            same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
            session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
            live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=ov,
        )
    elif cfg.poi_kind == "swing_sweep_div":
        trs = blp.backtest_swing_sweep_div_flow(
            sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, start_utc,
            swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
            div_lookback_bars=cfg.div_lookback_bars, rsi_period=cfg.rsi_period,
            min_rsi_diff=cfg.min_rsi_diff,
            rsi_extreme_low=cfg.rsi_extreme_low, rsi_extreme_high=cfg.rsi_extreme_high,
            min_rsi_mid_cool=cfg.min_rsi_mid_cool,
            allow_double_sweep=bool(cfg.allow_double_sweep),
            min_pen=cfg.min_penetration_atr, max_pen=cfg.max_penetration_atr,
            min_wick=cfg.min_wick_body_ratio, buf_mult=cfg.buffer_atr_mult,
            primary_rr=cfg.primary_rr,
            counter_htf_min_macro_stretch_atr=cfg.counter_htf_min_macro_stretch_atr,
            min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
            same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
            london_ny_only=cfg.london_ny_only, asia_weekend_only=cfg.asia_weekend_only,
            session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
            live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=ov,
        )
    elif cfg.poi_kind == "liq_breakout":
        trs = blp.backtest_liq_breakout_flow(
            sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, start_utc,
            swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
            disp_mult=cfg.displacement_mult, min_body_ratio=cfg.min_body_ratio,
            min_pen=cfg.min_penetration_atr, max_chase=cfg.max_chase_atr,
            eqh_tol=cfg.eqh_tolerance_atr, min_pool_score=cfg.min_pool_score,
            exclude_htf_swing=cfg.exclude_htf_swing, buf_mult=cfg.buffer_atr_mult,
            primary_rr=cfg.primary_rr, align_setup=cfg.align_setup_bias,
            london_ny_only=cfg.london_ny_only, asia_weekend_only=cfg.asia_weekend_only,
            session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
            max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
            max_setup_e21_stretch_atr=cfg.max_setup_e21_stretch_atr,
            failed_pool_cooldown_hours=cfg.failed_pool_cooldown_hours,
            same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
            min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
            htf_bias_tf=cfg.htf_bias_tf,
            live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=ov,
        )
    else:
        raise ValueError(cfg.poi_kind)
    return [t for t in trs if t.entry_utc < pd.Timestamp("2027-01-01T00:00:00+00:00")]


def calc_metrics(trs: list[blp.SimTrade]) -> dict[str, Any]:
    closed = [t for t in trs if t.outcome != "OPEN"]
    n = len(closed)
    net_r = sum(t.r_mult for t in closed)
    gw = sum(t.r_mult for t in closed if t.r_mult > 0)
    gl = abs(sum(t.r_mult for t in closed if t.r_mult < 0))
    pf = round(gw / gl, 2) if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
    wr = round(sum(1 for t in closed if t.r_mult > 0) / n * 100.0, 1) if n else 0.0
    eq = pk = dd = 0.0
    for t in closed:
        eq += t.r_mult
        pk = max(pk, eq)
        dd = max(dd, pk - eq)
    h1 = [t for t in closed if t.entry_utc < pd.Timestamp("2026-07-01T00:00:00+00:00")]
    h2 = [t for t in closed if t.entry_utc >= pd.Timestamp("2026-07-01T00:00:00+00:00")]
    tk = [t for t in closed if t.tick_exact]
    tk_gw = sum(t.r_mult for t in tk if t.r_mult > 0)
    tk_gl = abs(sum(t.r_mult for t in tk if t.r_mult < 0))
    tk_pf = round(tk_gw / tk_gl, 2) if tk_gl > 1e-9 else (99.0 if tk_gw > 0 else 0.0)
    tk_h1 = sum(t.r_mult for t in tk if t.entry_utc < pd.Timestamp("2026-07-01T00:00:00+00:00"))
    tk_h2 = sum(t.r_mult for t in tk if t.entry_utc >= pd.Timestamp("2026-07-01T00:00:00+00:00"))
    sl_drift = sum(max(0.0, -t.r_mult - 1.0) for t in closed if t.outcome == "SL")
    return {
        "n": n, "wr": wr, "pf": pf, "net_r": round(net_r, 2), "dd": round(dd, 2),
        "h1_r": round(sum(t.r_mult for t in h1), 2), "h2_r": round(sum(t.r_mult for t in h2), 2),
        "tk_n": len(tk), "tk_pf": tk_pf, "tk_r": round(sum(t.r_mult for t in tk), 2),
        "tk_h1": round(tk_h1, 2), "tk_h2": round(tk_h2, 2), "sl_drift": round(sl_drift, 2),
    }


def _load_stream_low_mem(sym: str, frames: dict[str, pd.DataFrame], start_utc: pd.Timestamp, parquet_dir: Path) -> blp.SymbolPriceStream:
    if sym != "BTCUSDc":
        return blp.SymbolPriceStream(sym, frames, start_utc, parquet_dir)
    files = sorted((parquet_dir / sym).glob("*.parquet"))
    start_msc = int((start_utc - pd.Timedelta(hours=2)).timestamp() * 1000)
    msc_parts, bid_parts, ask_parts = [], [], []
    for f in files:
        tbl = pq.read_table(f, columns=["time_msc", "bid", "ask"])
        m = tbl["time_msc"].to_numpy(zero_copy_only=False).astype(np.int64, copy=False)
        mask = m >= start_msc
        if not np.any(mask):
            continue
        m = m[mask]
        b = tbl["bid"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)[mask]
        a = tbl["ask"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)[mask]
        if len(m) > 1 and np.any(m[1:] < m[:-1]):
            order = np.argsort(m, kind="mergesort")
            m, b, a = m[order], b[order], a[order]
        msc_parts.append(m)
        bid_parts.append(b)
        ask_parts.append(a)
    tensor = blp.PriceStreamTensor(
        symbol=sym,
        tick_msc=np.concatenate(msc_parts) if msc_parts else np.array([], dtype=np.int64),
        tick_bid=np.concatenate(bid_parts) if bid_parts else np.array([], dtype=np.float64),
        tick_ask=np.concatenate(ask_parts) if ask_parts else np.array([], dtype=np.float64),
        sub_msc=np.array([], dtype=np.int64),
        sub_bid=np.array([], dtype=np.float64),
        sub_ask=np.array([], dtype=np.float64),
        spread_cost=6.4,
        slippage_cost=3.6,
    )
    return blp.SymbolPriceStream.from_tensor(tensor)


def run_batch(sym: str, flow_id: str, variants: list[tuple[str, dict[str, Any]]], tfs: set[str], out_name: str) -> None:
    start_utc = pd.Timestamp("2026-01-01T00:00:00+00:00")
    t0 = time.time()
    settings = Settings()
    parquet_dir = ROOT / "data" / "parquet_ticks"
    gc.collect()
    stream = _load_stream_low_mem(sym, {}, start_utc, parquet_dir)
    gc.collect()
    frames = load_merged_symbol_frames(
        sym, sorted(tfs),
        main_ohlcv_dir=ROOT / settings.ohlcv_dir,
        tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
    )
    blp._merge_ohlcv_from_ticks(frames, stream, {"5min", "15min", "30min", "1h", "2h", "4h"})
    news_wins = blp._merge_archived_news_windows(sym, blp._precompute_news_windows_msc(sym))
    print(f"Loaded {sym} in {time.time() - t0:.1f}s (ticks={len(stream.tick_msc):,})", flush=True)
    all_cfgs = {c.flow_id: c for c in blp._load_experimental_configs()}
    base_cfg = all_cfgs[flow_id]
    print(f"\n================ {flow_id} ({sym} | {base_cfg.poi_kind}) ================", flush=True)
    print(f"{'Variant':30s} | {'n':>3s} {'WR%':>5s} {'PF':>5s} {'NetR':>7s} {'DD':>6s} | {'H1':>7s} {'H2':>7s} | {'TkN':>3s} {'TkPF':>5s} {'TkR':>7s} {'TkH1':>7s} {'TkH2':>7s} | {'Drift':>5s} {'Sec':>4s}", flush=True)
    rows = []
    for label, overrides in variants:
        tv0 = time.time()
        cfg = replace(base_cfg, **overrides) if overrides else copy.deepcopy(base_cfg)
        trs = run_one_cfg(cfg, frames, stream, news_wins, start_utc)
        m = calc_metrics(trs)
        m["label"] = label
        m["overrides"] = overrides
        m["sec"] = round(time.time() - tv0, 1)
        rows.append(m)
        print(
            f"{label:30s} | {m['n']:3d} {m['wr']:5.1f} {m['pf']:5.2f} {m['net_r']:+7.2f} {m['dd']:6.2f} | "
            f"{m['h1_r']:+7.2f} {m['h2_r']:+7.2f} | {m['tk_n']:3d} {m['tk_pf']:5.2f} {m['tk_r']:+7.2f} "
            f"{m['tk_h1']:+7.2f} {m['tk_h2']:+7.2f} | {m['sl_drift']:5.2f} {m['sec']:4.1f}",
            flush=True,
        )
    out_dir = Path("scratch/rnd_paper_3flows")
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"parity_{out_name}.json"
    out_path.write_text(json.dumps({flow_id: rows}, indent=2), encoding="utf-8")
    print(f"Saved: {out_path}", flush=True)


def main() -> int:
    tag = sys.argv[1] if len(sys.argv) > 1 else "btc"
    if tag == "btc":
        b5_vars = [
            ("tf_5m_15m_1h", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h"}),
            ("tf_5m_15m_1h+ds", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "allow_double_sweep": True}),
            ("tf_5m_15m_1h+ds+rr1.4", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "allow_double_sweep": True, "primary_rr": 1.4}),
            ("tf_5m_15m_1h+ob0.85", {"trigger_tf": "5min", "setup_tf": "15min", "macro_tf": "1h", "min_opposing_htf_ob_room_r": 0.85}),
            ("rsi_diff=4.0", {"min_rsi_diff": 4.0}),
            ("rsi_diff=5.0", {"min_rsi_diff": 5.0}),
            ("rsi_diff=6.0", {"min_rsi_diff": 6.0}),
            ("rsi_ext=32/68", {"rsi_extreme_low": 32.0, "rsi_extreme_high": 68.0}),
            ("rsi_ext=30/70", {"rsi_extreme_low": 30.0, "rsi_extreme_high": 70.0}),
            ("wick=1.5", {"min_wick_body_ratio": 1.5}),
            ("wick=1.8", {"min_wick_body_ratio": 1.8}),
        ]
        run_batch("BTCUSDc", "B5", b5_vars, {"5min", "15min", "1h", "4h"}, "btc")
    elif tag == "btc_plateau":
        b5_p = [
            ("rsi_ext=31/69", {"rsi_extreme_low": 31.0, "rsi_extreme_high": 69.0}),
            ("rsi_ext=30/70", {"rsi_extreme_low": 30.0, "rsi_extreme_high": 70.0}),
            ("rsi_ext=29/71", {"rsi_extreme_low": 29.0, "rsi_extreme_high": 71.0}),
            ("rsi_ext=28/72", {"rsi_extreme_low": 28.0, "rsi_extreme_high": 72.0}),
            ("rsi_ext=26/74", {"rsi_extreme_low": 26.0, "rsi_extreme_high": 74.0}),
        ]
        run_batch("BTCUSDc", "B5", b5_p, {"15min", "1h", "4h"}, "btc_plateau")
    elif tag == "jpy_plateau":
        j1_vars = [
            ("d1_adx=16", {"d1_trend_align_adx": 16.0}),
            ("d1_adx=18", {"d1_trend_align_adx": 18.0}),
            ("d1_adx=22", {"d1_trend_align_adx": 22.0}),
        ]
        run_batch("USDJPYc", "J1", j1_vars, {"15min", "30min", "1h", "4h", "1d"}, "jpy_plateau")
    elif tag == "jpy":
        j1_vars = [
            ("sweep_lb3", {"require_sweep_confirm": True, "sweep_lookback_bars": 3}),
            ("sweep_lb4", {"require_sweep_confirm": True, "sweep_lookback_bars": 4}),
            ("sweep_lb5", {"require_sweep_confirm": True, "sweep_lookback_bars": 5}),
            ("d1_adx=20", {"d1_trend_align_adx": 20.0}),
            ("sweep_lb4+d1_20", {"require_sweep_confirm": True, "sweep_lookback_bars": 4, "d1_trend_align_adx": 20.0}),
        ]
        run_batch("USDJPYc", "J1", j1_vars, {"1min", "15min", "30min", "1h", "4h", "1d"}, "jpy")
    elif tag == "gbp":
        g2_vars = [
            ("macro4h_no_htf", {"macro_tf": "4h", "htf_bias_tf": None}),
            ("macro4h+tiered_dol", {"macro_tf": "4h", "htf_bias_tf": None, "tp_mode": "tiered_clear_path_dol"}),
            ("macro4h+body0.65", {"macro_tf": "4h", "htf_bias_tf": None, "min_body_ratio": 0.65}),
            ("macro4h+ob0.85", {"macro_tf": "4h", "htf_bias_tf": None, "min_opposing_htf_ob_room_r": 0.85}),
        ]
        run_batch("GBPUSDc", "G2", g2_vars, {"1min", "15min", "1h", "2h", "4h"}, "gbp")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

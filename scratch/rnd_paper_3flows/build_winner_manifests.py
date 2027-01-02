from __future__ import annotations

from dataclasses import replace
import gc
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
from app.configs import get_risk_profile, get_symbol_profile
from app.vector_core import load_merged_symbol_frames
import scripts.backtest_live_parity as blp
from scratch.rnd_paper_3flows.run_paper import build_sl_tp_ov


def _load_stream_fast(sym: str, frames: dict[str, pd.DataFrame], start_utc: pd.Timestamp, parquet_dir: Path) -> blp.SymbolPriceStream:
    if sym not in ("BTCUSDc", "XAUUSDc"):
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
    rp = get_risk_profile(sym)
    tensor = blp.PriceStreamTensor(
        symbol=sym,
        tick_msc=np.concatenate(msc_parts) if msc_parts else np.array([], dtype=np.int64),
        tick_bid=np.concatenate(bid_parts) if bid_parts else np.array([], dtype=np.float64),
        tick_ask=np.concatenate(ask_parts) if ask_parts else np.array([], dtype=np.float64),
        sub_msc=np.array([], dtype=np.int64),
        sub_bid=np.array([], dtype=np.float64),
        sub_ask=np.array([], dtype=np.float64),
        spread_cost=float(rp.spread_cost),
        slippage_cost=float(rp.slippage_cost),
    )
    return blp.SymbolPriceStream.from_tensor(tensor)


def _run_cfg(cfg: Any, frames: dict[str, pd.DataFrame], stream: blp.SymbolPriceStream, news_wins: list[tuple[int, int, str]], start_utc: pd.Timestamp) -> list[blp.SimTrade]:
    sym = cfg.symbol
    for tf in (cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "15min", "1h", "4h"):
        if tf:
            blp._ensure_tf_frame(frames, tf)
    if cfg.poi_kind == "range_mean_reversion":
        blp._ensure_tf_frame(frames, "1d")
    ov = build_sl_tp_ov(cfg, frames)
    if cfg.poi_kind == "key_liquidity_sfp":
        return blp.backtest_sfp_flow(
            sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, start_utc,
            swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
            min_pen=cfg.min_penetration_atr, max_pen=cfg.max_penetration_atr,
            min_wick=cfg.min_wick_body_ratio, eqh_tol=cfg.eqh_tolerance_atr,
            buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
            poi_kind=cfg.poi_kind, allow_counter_setup=cfg.allow_counter_setup,
            min_pool_score=cfg.min_pool_score, exclude_htf_swing=cfg.exclude_htf_swing,
            london_ny_only=cfg.london_ny_only, asia_weekend_only=cfg.asia_weekend_only,
            session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
            align_setup=cfg.align_setup_bias,
            max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
            min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
            max_macro_adx=cfg.max_macro_adx, max_setup_adx=cfg.max_setup_adx,
            htf_bias_tf=cfg.htf_bias_tf,
            same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
            apply_antitrap_shield=False, use_select_target=False,
            live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=ov,
        )
    if cfg.poi_kind == "ict_2022":
        return blp.backtest_ict_2022_flow(
            sym, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, start_utc,
            swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
            buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
            max_chase=cfg.max_chase_atr, max_mss_body=cfg.max_mss_body_atr,
            london_ny_only=cfg.london_ny_only, asia_weekend_only=cfg.asia_weekend_only,
            session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
            align_setup=cfg.align_setup_bias,
            max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
            min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
            same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
            live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=ov,
        )
    if cfg.poi_kind == "breaker_ob":
        return blp.backtest_experimental_poi_flow(
            sym, cfg.flow_id, cfg.poi_kind, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_wins, start_utc,
            swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
            disp_mult=cfg.displacement_mult, buf_mult=cfg.buffer_atr_mult,
            primary_rr=cfg.primary_rr, max_chase=cfg.max_chase_atr,
            max_mss_body=cfg.max_mss_body_atr, zone_ttl_bars=cfg.zone_ttl_bars,
            retest_win=cfg.retest_window_bars,
            london_ny_only=cfg.london_ny_only, asia_weekend_only=cfg.asia_weekend_only,
            trigger_invalidation=bool(cfg.trigger_invalidation),
            session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
            align_setup=cfg.align_setup_bias,
            max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
            min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
            same_side_sl_cooldown_hours=float(cfg.same_side_sl_cooldown_hours),
            live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=ov,
        )
    if cfg.poi_kind == "swing_sweep_div":
        return blp.backtest_swing_sweep_div_flow(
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
    if cfg.poi_kind == "range_mean_reversion":
        return blp.backtest_range_mean_reversion_flow(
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
    raise ValueError(cfg.poi_kind)


def build_group(sym: str, patches: dict[str, dict[str, Any]], tfs: set[str], out_dir: Path) -> Path:
    start_utc = pd.Timestamp("2026-01-01T00:00:00+00:00")
    settings = Settings()
    parquet_dir = ROOT / "data" / "parquet_ticks"
    gc.collect()
    if sym in ("BTCUSDc", "XAUUSDc"):
        stream = _load_stream_fast(sym, {}, start_utc, parquet_dir)
        gc.collect()
        frames = load_merged_symbol_frames(
            sym, sorted(tfs),
            main_ohlcv_dir=ROOT / settings.ohlcv_dir,
            tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
        )
        if "1min" in frames and not frames["1min"].empty:
            sub_df = frames["1min"].sort_values("datetime")
            sub_t = pd.to_datetime(sub_df["datetime"], utc=True)
            sub_mask = sub_t >= (start_utc - pd.Timedelta(hours=2))
            sub_df = sub_df.loc[sub_mask]
            if not sub_df.empty:
                m_o = (pd.to_datetime(sub_df["datetime"], utc=True).astype("int64") // 10**6).to_numpy(dtype=np.int64)
                o = sub_df["open"].to_numpy(dtype=np.float64)
                h = sub_df["high"].to_numpy(dtype=np.float64)
                l = sub_df["low"].to_numpy(dtype=np.float64)
                c = sub_df["close"].to_numpy(dtype=np.float64)
                rp_s = get_risk_profile(sym)
                sp = float(rp_s.spread_cost)
                stream.sub_msc = np.repeat(m_o, 4) + np.tile(np.array([0, 15000, 30000, 59000], dtype=np.int64), len(m_o))
                px = np.column_stack([o, h, l, c]).reshape(-1)
                stream.sub_bid = px
                stream.sub_ask = px + sp
    else:
        frames = load_merged_symbol_frames(
            sym, sorted(tfs),
            main_ohlcv_dir=ROOT / settings.ohlcv_dir,
            tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
        )
        stream = _load_stream_fast(sym, frames, start_utc, parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "9min", "15min", "30min", "45min", "1h", "4h"})
    news_wins = blp._merge_archived_news_windows(sym, blp._precompute_news_windows_msc(sym))
    all_cfgs = {c.flow_id: c for c in blp._load_experimental_configs()}
    prof = get_symbol_profile(sym)
    rp = get_risk_profile(sym)
    trades: list[blp.SimTrade] = []
    cfg_snap: dict[str, Any] = {"symbols": {}, "experimental_flows": {}}
    for fid, patch in patches.items():
        cfg = replace(all_cfgs[fid], **patch)
        trs = _run_cfg(cfg, frames, stream, news_wins, start_utc)
        trades.extend(trs)
        cfg_snap["experimental_flows"][fid] = patch
        print(f"  [{fid}] n={len(trs)} Net={sum(t.r_mult for t in trs):+.2f}R", flush=True)
    dq = {sym: stream.data_quality_summary(start_utc, is_24_7=bool(getattr(prof, "is_24_7", False)))}
    cost = {sym: {"spread_cost_fallback": float(rp.spread_cost), "slippage_cost_fallback": float(rp.slippage_cost)}}
    manifest = blp.build_backtest_run_manifest(
        cli_args=f"candidate_winners_{sym}",
        start_utc=start_utc,
        config_snapshot=cfg_snap,
        cost_model=cost,
        data_quality_by_symbol=dq,
        trades=trades,
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    saved = blp.save_backtest_run_manifest(manifest, manifest_dir=out_dir)
    print(f"Saved manifest: {saved}", flush=True)
    return saved


def main() -> int:
    tag = sys.argv[1]
    out_root = Path("scratch/rnd_paper_3flows/winner_manifests")
    if tag == "xau":
        build_group(
            "XAUUSDc",
            {
                "X4": {"min_opposing_htf_ob_room_r": 0.90},
                "X5": {"max_macro_adx": 25.0},
                "X10": {"session_start_utc": 6, "session_end_utc": 14},
            },
            {"1min", "3min", "5min", "9min", "15min", "45min", "1h", "4h"},
            out_root / "xau",
        )
    elif tag == "btc":
        build_group(
            "BTCUSDc",
            {"B5": {"rsi_extreme_low": 30.0, "rsi_extreme_high": 70.0}},
            {"15min", "1h", "4h"},
            out_root / "btc",
        )
    elif tag == "jpy":
        build_group(
            "USDJPYc",
            {"J1": {"d1_trend_align_adx": 18.0}},
            {"1min", "15min", "30min", "1h", "4h", "1d"},
            out_root / "jpy",
        )
    elif tag == "xau_base":
        build_group(
            "XAUUSDc",
            {"X4": {}, "X5": {}, "X10": {}},
            {"1min", "3min", "5min", "9min", "15min", "45min", "1h", "4h"},
            out_root / "xau_base",
        )
    elif tag == "btc_base":
        build_group(
            "BTCUSDc",
            {"B5": {}},
            {"15min", "1h", "4h"},
            out_root / "btc_base",
        )
    elif tag == "jpy_base":
        build_group(
            "USDJPYc",
            {"J1": {}},
            {"1min", "15min", "30min", "1h", "4h", "1d"},
            out_root / "jpy_base",
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

from pathlib import Path
import inspect
import sys
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import app.experimental_flows as ef
from app.config import get_settings
from app.ohlcv_store import ParquetOHLCVStore
import scripts.backtest_live_parity as blp


def make_ov(cfg):
    return {
        "buffer_cap_atr": cfg.buffer_cap_atr,
        "sl_min_dist": cfg.sl_min_dist,
        "sl_max_dist": cfg.sl_max_dist,
        "max_sl_atr": cfg.max_sl_atr,
        "max_sl_chase_atr": cfg.max_sl_chase_atr,
        "tp_floor_override": cfg.tp_floor,
        "tp_ceiling_override": cfg.tp_ceiling,
    }


def load_frames(symbol: str, tfs: set[str]) -> dict[str, pd.DataFrame]:
    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    frames: dict[str, pd.DataFrame] = {}
    for tf in tfs:
        df_main = store.load_frame(tf, symbol)
        df_tune = tuning_store.load_frame(tf, symbol)
        if not df_main.empty and not df_tune.empty:
            m_df = pd.concat(
                [
                    df_tune.assign(datetime=pd.to_datetime(df_tune["datetime"], utc=True)),
                    df_main.assign(datetime=pd.to_datetime(df_main["datetime"], utc=True)),
                ],
                ignore_index=True,
            ).drop_duplicates(subset=["datetime"], keep="last").sort_values("datetime").reset_index(drop=True)
            frames[tf] = m_df
        else:
            frames[tf] = df_main if not df_main.empty else df_tune
    return frames


def summarize(trades):
    closed = [t for t in trades if t.outcome != "OPEN"]
    n = len(closed)
    wins = sum(1 for t in closed if t.r_mult > 0)
    gross_w = sum(t.r_mult for t in closed if t.r_mult > 0)
    gross_l = abs(sum(t.r_mult for t in closed if t.r_mult < 0))
    net_r = sum(t.r_mult for t in closed)
    pf = gross_w / gross_l if gross_l > 0 else float("inf")
    wr = (wins / n * 100.0) if n > 0 else 0.0
    eq = 0.0
    peak = 0.0
    dd = 0.0
    for t in closed:
        eq += t.r_mult
        if eq > peak:
            peak = eq
        if peak - eq > dd:
            dd = peak - eq
    return {"n": len(trades), "closed": n, "wr": round(wr, 1), "pf": round(pf, 2), "net_r": round(net_r, 2), "dd": round(dd, 2)}


def run_x10_ab():
    settings = get_settings()
    parquet_dir = ROOT / settings.parquet_dir
    flows = {f.flow_id: f for f in ef.resolve_effective_flow_configs()}
    cfg = flows["X10"]
    tfs = {cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "1min", "3min", "15min"}
    frames = load_frames("XAUUSDc", tfs)
    start_utc = pd.Timestamp("2026-08-17T00:00:00Z")
    stream = blp.SymbolPriceStream("XAUUSDc", frames, start_utc, parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, tfs)
    news_msc = blp._merge_archived_news_windows("XAUUSDc", blp._precompute_news_windows_msc("XAUUSDc"))
    sl_tp_ov = make_ov(cfg)
    with_seen = blp.backtest_ict_2022_flow(
        "XAUUSDc", "X10", cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
        frames, stream, news_msc, start_utc,
        swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult,
        primary_rr=cfg.primary_rr, max_chase=cfg.max_chase_atr,
        max_mss_body=cfg.max_mss_body_atr, london_ny_only=cfg.london_ny_only,
        session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
        align_setup=cfg.align_setup_bias, live_cent_mode=bool(cfg.live_mode),
        sl_tp_overrides=sl_tp_ov,
    )
    src = inspect.getsource(blp.backtest_ict_2022_flow)
    src_no_seen = src.replace("if z_key in seen_zones:\n            continue", "if False:\n            continue")
    ns = dict(blp.backtest_ict_2022_flow.__globals__)
    exec(src_no_seen, ns)
    no_seen = ns["backtest_ict_2022_flow"](
        "XAUUSDc", "X10", cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
        frames, stream, news_msc, start_utc,
        swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult,
        primary_rr=cfg.primary_rr, max_chase=cfg.max_chase_atr,
        max_mss_body=cfg.max_mss_body_atr, london_ny_only=cfg.london_ny_only,
        session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
        align_setup=cfg.align_setup_bias, live_cent_mode=bool(cfg.live_mode),
        sl_tp_overrides=sl_tp_ov,
    )
    print("X10 WITHOUT seen_zones (Runtime current):", summarize(no_seen))
    print("X10 WITH    seen_zones (Parity 1:1):     ", summarize(with_seen))


def run_mr_ab():
    settings = get_settings()
    parquet_dir = ROOT / settings.parquet_dir
    flows = {f.flow_id: f for f in ef.resolve_effective_flow_configs()}
    start_utc = pd.Timestamp("2026-08-17T00:00:00Z")
    orig_fn = blp.evaluate_range_mean_reversion_signal
    src = inspect.getsource(orig_fn)
    src_fc = src.replace(
        "if math.isfinite(s_adx) and s_adx > float(max_setup_adx):",
        "if not math.isfinite(s_adx) or s_adx > float(max_setup_adx):",
    )
    ns = dict(orig_fn.__globals__)
    exec(src_fc, ns)
    fc_fn = ns["evaluate_range_mean_reversion_signal"]
    for fid in ("J1", "B10"):
        cfg = flows[fid]
        tfs = {cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "1min", "3min", "15min", "1d"}
        frames = load_frames(cfg.symbol, tfs)
        stream = blp.SymbolPriceStream(cfg.symbol, frames, start_utc, parquet_dir)
        blp._merge_ohlcv_from_ticks(frames, stream, tfs)
        news_msc = blp._merge_archived_news_windows(cfg.symbol, blp._precompute_news_windows_msc(cfg.symbol))
        sl_tp_ov = make_ov(cfg)
        blp.evaluate_range_mean_reversion_signal = orig_fn
        base = blp.backtest_range_mean_reversion_flow(
            cfg.symbol, fid, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_msc, start_utc,
            swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult,
            primary_rr=cfg.primary_rr, london_ny_only=cfg.london_ny_only,
            session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
            max_macro_adx=float(cfg.max_macro_adx if cfg.max_macro_adx is not None else 25.0),
            max_setup_adx=float(cfg.max_setup_adx if cfg.max_setup_adx is not None else 32.0),
            bb_period=int(cfg.bb_period), bb_std=float(cfg.bb_std),
            min_setup_e21_stretch_atr=float(cfg.min_setup_e21_stretch_atr),
            d1_trend_align_adx=cfg.d1_trend_align_adx, rsi_period=int(cfg.rsi_period),
            min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
            live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=sl_tp_ov,
        )
        blp.evaluate_range_mean_reversion_signal = fc_fn
        fc = blp.backtest_range_mean_reversion_flow(
            cfg.symbol, fid, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
            frames, stream, news_msc, start_utc,
            swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult,
            primary_rr=cfg.primary_rr, london_ny_only=cfg.london_ny_only,
            session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
            max_macro_adx=float(cfg.max_macro_adx if cfg.max_macro_adx is not None else 25.0),
            max_setup_adx=float(cfg.max_setup_adx if cfg.max_setup_adx is not None else 32.0),
            bb_period=int(cfg.bb_period), bb_std=float(cfg.bb_std),
            min_setup_e21_stretch_atr=float(cfg.min_setup_e21_stretch_atr),
            d1_trend_align_adx=cfg.d1_trend_align_adx, rsi_period=int(cfg.rsi_period),
            min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
            live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=sl_tp_ov,
        )
        blp.evaluate_range_mean_reversion_signal = orig_fn
        print(f"{fid} MR baseline (s_adx fail-open):   ", summarize(base))
        print(f"{fid} MR proposed (s_adx fail-closed): ", summarize(fc))


if __name__ == "__main__":
    run_x10_ab()
    run_mr_ab()

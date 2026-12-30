from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import get_settings
from app.ohlcv_store import ParquetOHLCVStore
import scripts.backtest_live_parity as blp


def summarize(label: str, trs: list[blp.SimTrade], base_map: dict[pd.Timestamp, blp.SimTrade] | None = None) -> None:
    cl = [t for t in trs if t.outcome != "OPEN"]
    n = len(cl)
    net = sum(t.r_mult for t in cl)
    gw = sum(t.r_mult for t in cl if t.r_mult > 0)
    gl = abs(sum(t.r_mult for t in cl if t.r_mult < 0))
    pf = (gw / gl) if gl > 1e-6 else (99.0 if gw > 0 else 0.0)
    wr = (sum(1 for t in cl if t.r_mult > 0.1) / n * 100.0) if n else 0.0
    sl_cnt = sum(1 for t in cl if t.outcome == "SL")
    eq = pk = dd = 0.0
    for t in cl:
        eq += t.r_mult
        pk = max(pk, eq)
        dd = max(dd, pk - eq)
    mid = n // 2
    h1 = sum(t.r_mult for t in cl[:mid])
    h2 = sum(t.r_mult for t in cl[mid:])
    rej_txt = ""
    if base_map is not None:
        cur_keys = {t.entry_utc for t in cl}
        rej = [t for k, t in base_map.items() if k not in cur_keys]
        rej_r = sum(t.r_mult for t in rej)
        saved_sl = sum(1 for t in rej if t.outcome == "SL")
        clipped_win = sum(1 for t in rej if t.r_mult > 0.1)
        rej_txt = f" | Rej={len(rej)} (Net={rej_r:+.2f}R, SavedSL={saved_sl}, ClipWin={clipped_win})"
    print(f"{label:38s} | n={n:2d} SL={sl_cnt:2d} | WR={wr:5.1f}% PF={pf:4.2f} Net={net:+6.2f}R DD={dd:4.2f}R | H1={h1:+5.2f}R H2={h2:+5.2f}R{rej_txt}", flush=True)


def run_b6(sym: str, cfg, frames, stream, news_wins, start_utc: pd.Timestamp, **kw) -> list[blp.SimTrade]:
    sl_tp_ov = {
        "buffer_cap_atr": cfg.buffer_cap_atr,
        "sl_min_dist": cfg.sl_min_dist,
        "sl_max_dist": cfg.sl_max_dist,
        "max_sl_atr": cfg.max_sl_atr,
        "max_sl_chase_atr": cfg.max_sl_chase_atr,
        "tp_floor_override": cfg.tp_floor,
        "tp_ceiling_override": cfg.tp_ceiling,
    }
    return blp.backtest_liq_breakout_flow(
        sym,
        cfg.flow_id,
        cfg.trigger_tf,
        kw.get("setup_tf", cfg.setup_tf),
        cfg.macro_tf,
        frames,
        stream,
        news_wins,
        start_utc,
        swing_left=cfg.swing_left,
        disp_mult=kw.get("disp_mult", cfg.displacement_mult),
        min_body_ratio=kw.get("min_body_ratio", cfg.min_body_ratio),
        min_pen=kw.get("min_pen", cfg.min_penetration_atr),
        max_chase=kw.get("max_chase", cfg.max_chase_atr),
        eqh_tol=cfg.eqh_tolerance_atr,
        min_pool_score=kw.get("min_pool_score", cfg.min_pool_score),
        exclude_htf_swing=cfg.exclude_htf_swing,
        buf_mult=cfg.buffer_atr_mult,
        primary_rr=cfg.primary_rr,
        align_setup=kw.get("align_setup", cfg.align_setup_bias),
        london_ny_only=cfg.london_ny_only,
        session_start_utc=cfg.session_start_utc,
        session_end_utc=cfg.session_end_utc,
        max_setup_e21_stretch_atr=kw.get("max_setup_e21_stretch_atr", cfg.max_setup_e21_stretch_atr),
        failed_pool_cooldown_hours=cfg.failed_pool_cooldown_hours,
        htf_bias_tf=kw.get("htf_bias_tf", cfg.htf_bias_tf),
        live_cent_mode=bool(cfg.live_mode),
        sl_tp_overrides=sl_tp_ov,
    )


def main() -> None:
    sym = "BTCUSDc"
    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    parquet_dir = ROOT / settings.parquet_dir
    start_utc = pd.Timestamp(datetime.now(timezone.utc) - timedelta(days=180))
    all_tfs = ("3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h")
    frames: dict[str, pd.DataFrame] = {}
    for tf in all_tfs:
        df_main = store.load_frame(tf, sym)
        df_tune = tuning_store.load_frame(tf, sym)
        if not df_main.empty and not df_tune.empty:
            m_df = pd.concat(
                [df_tune.assign(datetime=pd.to_datetime(df_tune["datetime"], utc=True)), df_main.assign(datetime=pd.to_datetime(df_main["datetime"], utc=True))],
                ignore_index=True,
            )
            frames[tf] = m_df.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)
        elif not df_main.empty:
            frames[tf] = df_main
        else:
            frames[tf] = df_tune
    stream = blp.SymbolPriceStream(sym, frames, start_utc, parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, set(all_tfs))
    news_wins = blp._merge_archived_news_windows(sym, blp._precompute_news_windows_msc(sym))
    b6 = {c.flow_id: c for c in blp._load_experimental_configs()}["B6"]

    base = run_b6(sym, b6, frames, stream, news_wins, start_utc)
    base_map = {t.entry_utc: t for t in base if t.outcome != "OPEN"}
    summarize(f"BASELINE ({b6.trigger_tf}/{b6.setup_tf}/{b6.macro_tf})", base)

    summarize("SETUP_TF = 1h (15min/1h/4h)", run_b6(sym, b6, frames, stream, news_wins, start_utc, setup_tf="1h"))
    summarize("H1: align_setup_bias = True", run_b6(sym, b6, frames, stream, news_wins, start_utc, align_setup=True), base_map)

    print("\n--- H2: max_setup_e21_stretch_atr ---", flush=True)
    for v in (1.2, 1.5, 1.8, 2.0, 2.5, None):
        summarize(f"max_setup_e21_stretch = {v}", run_b6(sym, b6, frames, stream, news_wins, start_utc, max_setup_e21_stretch_atr=v), base_map)

    print("\n--- H3: min_pool_score ---", flush=True)
    for v in (2.5, 2.75, 3.0, 3.5):
        summarize(f"min_pool_score = {v}", run_b6(sym, b6, frames, stream, news_wins, start_utc, min_pool_score=v), base_map)

    print("\n--- H4: max_chase_atr ---", flush=True)
    for v in (0.55, 0.70, 0.85, 1.0):
        summarize(f"max_chase_atr = {v}", run_b6(sym, b6, frames, stream, news_wins, start_utc, max_chase=v), base_map)

    print("\n--- H5: min_body_ratio ---", flush=True)
    for v in (0.45, 0.55, 0.65):
        summarize(f"min_body_ratio = {v}", run_b6(sym, b6, frames, stream, news_wins, start_utc, min_body_ratio=v), base_map)


if __name__ == "__main__":
    main()

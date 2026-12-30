from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.ohlcv_store import ParquetOHLCVStore
from scripts.backtest_live_parity import (
    SymbolPriceStream,
    _ensure_tf_frame,
    _merge_archived_news_windows,
    _merge_ohlcv_from_ticks,
    _precompute_news_windows_msc,
    backtest_experimental_poi_flow,
    backtest_swing_sweep_div_flow,
)


def _metrics(trs, split_utc: pd.Timestamp) -> dict:
    closed = [t for t in trs if t.outcome != "OPEN"]
    if not closed:
        return {"n": 0, "wr": 0.0, "net_r": 0.0, "pf": 0.0, "dd": 0.0, "h1_r": 0.0, "h1_pf": 0.0, "h2_r": 0.0, "h2_pf": 0.0, "tick_pct": 0.0}
    rs = [float(t.r_mult) for t in closed]
    wins = sum(1 for r in rs if r > 0)
    gp = sum(r for r in rs if r > 0)
    gl = abs(sum(r for r in rs if r < 0))
    pf = gp / gl if gl > 0 else (99.0 if gp > 0 else 0.0)
    eq = 0.0
    peak = 0.0
    dd = 0.0
    for r in rs:
        eq += r
        peak = max(peak, eq)
        dd = max(dd, peak - eq)

    def _half(sub):
        if not sub:
            return 0.0, 0.0
        srs = [float(x.r_mult) for x in sub]
        sgp = sum(r for r in srs if r > 0)
        sgl = abs(sum(r for r in srs if r < 0))
        spf = sgp / sgl if sgl > 0 else (99.0 if sgp > 0 else 0.0)
        return sum(srs), spf

    h1 = [t for t in closed if pd.to_datetime(t.entry_utc, utc=True) < split_utc]
    h2 = [t for t in closed if pd.to_datetime(t.entry_utc, utc=True) >= split_utc]
    h1_r, h1_pf = _half(h1)
    h2_r, h2_pf = _half(h2)
    tick_cnt = sum(1 for t in closed if getattr(t, "tick_exact", False))
    return {
        "n": len(closed),
        "wr": wins / len(closed) * 100.0,
        "net_r": sum(rs),
        "pf": pf,
        "dd": dd,
        "h1_r": h1_r,
        "h1_pf": h1_pf,
        "h2_r": h2_r,
        "h2_pf": h2_pf,
        "tick_pct": tick_cnt / len(closed) * 100.0,
    }


def _load_sym(sym: str, store, tuning_store, parquet_dir, start_utc):
    frames: dict[str, pd.DataFrame] = {}
    for tf in ("5min", "15min", "1h", "4h"):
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
    stream = SymbolPriceStream(sym, frames, start_utc, parquet_dir)
    _merge_ohlcv_from_ticks(frames, stream, {"5min", "15min", "1h", "4h"})
    for _tf in ("5min", "15min", "1h", "4h"):
        _ensure_tf_frame(frames, _tf)
    news_wins = _merge_archived_news_windows(sym, _precompute_news_windows_msc(sym))
    return frames, stream, news_wins


def _p(label: str, m: dict) -> None:
    print(
        f"  {label:26s} | n={m['n']:3d} WR={m['wr']:5.1f}% Net={m['net_r']:+6.2f}R PF={m['pf']:4.2f} DD={m['dd']:4.2f}R"
        f" | H1={m['h1_r']:+6.2f}R(PF={m['h1_pf']:.2f}) H2={m['h2_r']:+6.2f}R(PF={m['h2_pf']:.2f}) | Tick={m['tick_pct']:4.0f}%",
        flush=True,
    )


def main() -> None:
    start_utc = pd.Timestamp("2026-01-01T00:00:00Z")
    split_utc = pd.Timestamp("2026-06-25T00:00:00Z")
    store = ParquetOHLCVStore(ROOT / "data" / "ohlcv")
    tuning_store = ParquetOHLCVStore(ROOT / "data" / "tuning" / "ohlcv")
    parquet_dir = ROOT / "data" / "parquet_ticks"

    sym = "USDJPYc"
    ov_jpy = {"buffer_cap_atr": 1.0, "sl_min_dist": 0.12, "sl_max_dist": 0.30, "max_sl_atr": 3.5, "max_sl_chase_atr": 4.5, "tp_floor_override": 0.18, "tp_ceiling_override": 0.50}
    frames, stream, news_wins = _load_sym(sym, store, tuning_store, parquet_dir, start_utc)
    print("\n=== USDJPYc J2 (swing_sweep_div 15m/1h/4h) PLATEAU ===", flush=True)
    j2_cases = [
        ("base(rsi=4,buf=0.8,rr=1.35)", 2, 4.0, 0.80, 1.35, True, None, None),
        ("rsi_diff=2.0", 2, 2.0, 0.80, 1.35, True, None, None),
        ("rsi_diff=3.0", 2, 3.0, 0.80, 1.35, True, None, None),
        ("rsi_diff=5.0", 2, 5.0, 0.80, 1.35, True, None, None),
        ("buf=0.65", 2, 4.0, 0.65, 1.35, True, None, None),
        ("buf=0.95", 2, 4.0, 0.95, 1.35, True, None, None),
        ("rr=1.25", 2, 4.0, 0.80, 1.25, True, None, None),
        ("rr=1.50", 2, 4.0, 0.80, 1.50, True, None, None),
        ("swing_left=3", 3, 4.0, 0.80, 1.35, True, None, None),
        ("sess=00-20(TYO+LDN+NY)", 2, 4.0, 0.80, 1.35, True, 0, 20),
        ("sess=24h", 2, 4.0, 0.80, 1.35, False, None, None),
    ]
    for lbl, sw, rdiff, buf, rr, ldn, s0, s1 in j2_cases:
        trs = backtest_swing_sweep_div_flow(
            sym, "J2", "15min", "1h", "4h", frames, stream, news_wins, start_utc,
            swing_left=sw, div_lookback_bars=60, rsi_period=14, min_rsi_diff=rdiff,
            rsi_extreme_low=38.0, rsi_extreme_high=62.0, min_rsi_mid_cool=6.0,
            allow_double_sweep=True, min_pen=0.05, max_pen=0.90, min_wick=1.20,
            buf_mult=buf, primary_rr=rr, london_ny_only=ldn,
            session_start_utc=s0, session_end_utc=s1,
            live_cent_mode=False, sl_tp_overrides=ov_jpy,
        )
        _p(lbl, _metrics(trs, split_utc))

    sym = "GBPUSDc"
    ov_gbp = {"buffer_cap_atr": 1.0, "sl_min_dist": 0.0014, "sl_max_dist": 0.0036, "max_sl_atr": 3.2, "max_sl_chase_atr": 4.0, "tp_floor_override": 0.0020, "tp_ceiling_override": 0.0068}
    frames, stream, news_wins = _load_sym(sym, store, tuning_store, parquet_dir, start_utc)
    print("\n=== GBPUSDc G4 (breaker_ob) PLATEAU & 5m ===", flush=True)
    g4_cases = [
        ("15m_base(al=T,buf=0.7,rr=1.5)", "15min", True, 0.70, 1.50),
        ("15m_al=F", "15min", False, 0.70, 1.50),
        ("15m_buf=0.85,rr=1.4", "15min", True, 0.85, 1.40),
        ("5m_al=T,buf=0.7,rr=1.5", "5min", True, 0.70, 1.50),
        ("5m_al=F,buf=0.7,rr=1.5", "5min", False, 0.70, 1.50),
    ]
    for lbl, tf, al, buf, rr in g4_cases:
        trs = backtest_experimental_poi_flow(
            sym, "G4", "breaker_ob", tf, "1h", "4h", frames, stream, news_wins, start_utc,
            swing_left=2, disp_mult=0.50, buf_mult=buf, primary_rr=rr, max_chase=1.8,
            london_ny_only=True, align_setup=al, live_cent_mode=False, sl_tp_overrides=ov_gbp,
        )
        _p(lbl, _metrics(trs, split_utc))

    sym = "USOILc"
    ov_oil = {"buffer_cap_atr": 1.0, "sl_min_dist": 0.26, "sl_max_dist": 0.85, "max_sl_atr": 3.6, "max_sl_chase_atr": 4.2, "tp_floor_override": 0.38, "tp_ceiling_override": 1.65}
    frames, stream, news_wins = _load_sym(sym, store, tuning_store, parquet_dir, start_utc)
    print("\n=== USOILc O3 (breaker_ob) PLATEAU & 5m ===", flush=True)
    o3_cases = [
        ("15m_base(al=T,buf=0.7,rr=1.5)", "15min", True, 0.70, 1.50),
        ("15m_al=F", "15min", False, 0.70, 1.50),
        ("15m_buf=0.85,rr=1.4", "15min", True, 0.85, 1.40),
        ("5m_al=T,buf=0.7,rr=1.5", "5min", True, 0.70, 1.50),
        ("5m_al=F,buf=0.7,rr=1.5", "5min", False, 0.70, 1.50),
    ]
    for lbl, tf, al, buf, rr in o3_cases:
        trs = backtest_experimental_poi_flow(
            sym, "O3", "breaker_ob", tf, "1h", "4h", frames, stream, news_wins, start_utc,
            swing_left=2, disp_mult=0.50, buf_mult=buf, primary_rr=rr, max_chase=2.0,
            london_ny_only=True, align_setup=al, live_cent_mode=False, sl_tp_overrides=ov_oil,
        )
        _p(lbl, _metrics(trs, split_utc))


if __name__ == "__main__":
    main()

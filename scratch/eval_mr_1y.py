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
    backtest_range_mean_reversion_flow,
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


def main() -> None:
    start_utc = pd.Timestamp("2026-01-01T00:00:00Z")
    split_utc = pd.Timestamp("2026-06-25T00:00:00Z")
    store = ParquetOHLCVStore(ROOT / "data" / "ohlcv")
    tuning_store = ParquetOHLCVStore(ROOT / "data" / "tuning" / "ohlcv")
    parquet_dir = ROOT / "data" / "parquet_ticks"
    all_tfs = ("5min", "15min", "1h", "4h", "1d")

    configs = [
        ("GBPUSDc", {"buffer_cap_atr": 1.0, "sl_min_dist": 0.0014, "sl_max_dist": 0.0036, "max_sl_atr": 3.2, "max_sl_chase_atr": 4.0, "tp_floor_override": 0.0020, "tp_ceiling_override": 0.0068}),
        ("USDJPYc", {"buffer_cap_atr": 1.0, "sl_min_dist": 0.12, "sl_max_dist": 0.30, "max_sl_atr": 3.5, "max_sl_chase_atr": 4.5, "tp_floor_override": 0.18, "tp_ceiling_override": 0.50}),
        ("USOILc", {"buffer_cap_atr": 1.0, "sl_min_dist": 0.26, "sl_max_dist": 0.85, "max_sl_atr": 3.6, "max_sl_chase_atr": 4.2, "tp_floor_override": 0.38, "tp_ceiling_override": 1.65}),
    ]

    for sym, ov in configs:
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
        stream = SymbolPriceStream(sym, frames, start_utc, parquet_dir)
        _merge_ohlcv_from_ticks(frames, stream, {"5min", "15min", "1h", "4h"})
        for _tf in ("5min", "15min", "1h", "4h", "1d"):
            _ensure_tf_frame(frames, _tf)
        news_wins = _merge_archived_news_windows(sym, _precompute_news_windows_msc(sym))
        print(f"\n=== {sym} ===", flush=True)

        for label, ldn_ny, d1_adx in [
            ("MR_15m_LdnNY", True, 25.0),
        ]:
            trs = backtest_range_mean_reversion_flow(
                sym, label, "15min", "1h", "4h", frames, stream, news_wins, start_utc,
                swing_left=2, buf_mult=0.70, primary_rr=1.40,
                d1_trend_align_adx=d1_adx, london_ny_only=ldn_ny,
                live_cent_mode=False, sl_tp_overrides=ov,
            )
            m = _metrics(trs, split_utc)
            print(
                f"  {label:18s} | n={m['n']:3d} WR={m['wr']:5.1f}% Net={m['net_r']:+6.2f}R PF={m['pf']:4.2f} DD={m['dd']:4.2f}R"
                f" | H1={m['h1_r']:+6.2f}R(PF={m['h1_pf']:.2f}) H2={m['h2_r']:+6.2f}R(PF={m['h2_pf']:.2f}) | Tick={m['tick_pct']:4.0f}%",
                flush=True,
            )


if __name__ == "__main__":
    main()

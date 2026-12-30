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
    backtest_range_mean_reversion_flow,
    backtest_swing_sweep_div_flow,
    backtest_v_reversal_breakout_flow,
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
    all_tfs = ("5min", "15min", "30min", "1h", "4h", "1d")

    symbols = ["USTECc", "USOILc", "USDJPYc", "GBPUSDc", "EURUSDc"]

    for sym in symbols:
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
        _merge_ohlcv_from_ticks(frames, stream, {"5min", "15min", "30min", "1h", "4h"})
        for _tf in ("5min", "15min", "30min", "1h", "4h", "1d"):
            _ensure_tf_frame(frames, _tf)
        news_wins = _merge_archived_news_windows(sym, _precompute_news_windows_msc(sym))
        print(f"\n=== {sym} ===", flush=True)

        tests = []
        if sym == "USTECc":
            ov = {"buffer_cap_atr": 1.25, "sl_min_dist": 38.0, "sl_max_dist": 130.0, "max_sl_atr": 3.6, "max_sl_chase_atr": 5.2, "tp_floor_override": 50.0, "tp_ceiling_override": 220.0}
            tests = [
                ("T2_div(13-20)", lambda: backtest_swing_sweep_div_flow(sym, "T2_div", "5min", "15min", "1h", frames, stream, news_wins, start_utc, swing_left=2, div_lookback_bars=60, rsi_period=14, min_rsi_diff=4.0, rsi_extreme_low=38.0, rsi_extreme_high=62.0, min_rsi_mid_cool=6.0, allow_double_sweep=True, min_pen=0.05, max_pen=0.90, min_wick=1.20, buf_mult=1.10, primary_rr=1.35, london_ny_only=True, session_start_utc=13, session_end_utc=20, live_cent_mode=False, sl_tp_overrides=ov)),
                ("T2_vrev(13-20)", lambda: backtest_v_reversal_breakout_flow(sym, "T2_vrev", "5min", "15min", "1h", frames, stream, news_wins, start_utc, swing_left=2, macro_swing_left=3, lookback=18, disp_mult=0.50, max_chase=0.80, buf_mult=0.85, primary_rr=1.35, min_stretch_atr=1.0, max_macro_e21_overshoot_atr=0.45, london_ny_only=True, session_start_utc=13, session_end_utc=20, live_cent_mode=False, sl_tp_overrides=ov)),
                ("T2_brk(15m_13-20)", lambda: backtest_experimental_poi_flow(sym, "T2_brk", "breaker_ob", "15min", "1h", "4h", frames, stream, news_wins, start_utc, swing_left=2, disp_mult=0.50, buf_mult=0.80, primary_rr=1.50, max_chase=2.0, london_ny_only=True, session_start_utc=13, session_end_utc=20, align_setup=True, live_cent_mode=False, sl_tp_overrides=ov)),
                ("T2_brk(15m_LdnNY)", lambda: backtest_experimental_poi_flow(sym, "T2_brk2", "breaker_ob", "15min", "1h", "4h", frames, stream, news_wins, start_utc, swing_left=2, disp_mult=0.50, buf_mult=0.80, primary_rr=1.50, max_chase=2.0, london_ny_only=True, align_setup=True, live_cent_mode=False, sl_tp_overrides=ov)),
            ]
        elif sym == "USOILc":
            ov = {"buffer_cap_atr": 1.0, "sl_min_dist": 0.26, "sl_max_dist": 0.85, "max_sl_atr": 3.6, "max_sl_chase_atr": 4.2, "tp_floor_override": 0.38, "tp_ceiling_override": 1.65}
            tests = [
                ("O3_div(5m_06-13)", lambda: backtest_swing_sweep_div_flow(sym, "O3_div", "5min", "15min", "1h", frames, stream, news_wins, start_utc, swing_left=2, div_lookback_bars=60, rsi_period=14, min_rsi_diff=4.0, rsi_extreme_low=38.0, rsi_extreme_high=62.0, min_rsi_mid_cool=6.0, allow_double_sweep=True, min_pen=0.05, max_pen=0.90, min_wick=1.20, buf_mult=0.90, primary_rr=1.35, london_ny_only=True, session_start_utc=6, session_end_utc=13, live_cent_mode=False, sl_tp_overrides=ov)),
                ("O3_brk(15m)", lambda: backtest_experimental_poi_flow(sym, "O3_brk", "breaker_ob", "15min", "1h", "4h", frames, stream, news_wins, start_utc, swing_left=2, disp_mult=0.50, buf_mult=0.70, primary_rr=1.50, max_chase=2.0, london_ny_only=True, align_setup=True, live_cent_mode=False, sl_tp_overrides=ov)),
            ]
        elif sym == "USDJPYc":
            ov = {"buffer_cap_atr": 1.0, "sl_min_dist": 0.12, "sl_max_dist": 0.30, "max_sl_atr": 3.5, "max_sl_chase_atr": 4.5, "tp_floor_override": 0.18, "tp_ceiling_override": 0.50}
            tests = [
                ("J2_div(15m)", lambda: backtest_swing_sweep_div_flow(sym, "J2_div", "15min", "1h", "4h", frames, stream, news_wins, start_utc, swing_left=2, div_lookback_bars=60, rsi_period=14, min_rsi_diff=4.0, rsi_extreme_low=38.0, rsi_extreme_high=62.0, min_rsi_mid_cool=6.0, allow_double_sweep=True, min_pen=0.05, max_pen=0.90, min_wick=1.20, buf_mult=0.80, primary_rr=1.35, london_ny_only=True, live_cent_mode=False, sl_tp_overrides=ov)),
                ("J2_vrev(15m)", lambda: backtest_v_reversal_breakout_flow(sym, "J2_vrev", "15min", "1h", "4h", frames, stream, news_wins, start_utc, swing_left=2, macro_swing_left=3, lookback=18, disp_mult=0.50, max_chase=0.80, buf_mult=0.70, primary_rr=1.35, min_stretch_atr=1.0, max_macro_e21_overshoot_atr=0.45, london_ny_only=True, live_cent_mode=False, sl_tp_overrides=ov)),
                ("J2_brk(15m)", lambda: backtest_experimental_poi_flow(sym, "J2_brk", "breaker_ob", "15min", "1h", "4h", frames, stream, news_wins, start_utc, swing_left=2, disp_mult=0.50, buf_mult=0.70, primary_rr=1.50, max_chase=1.8, london_ny_only=True, align_setup=True, live_cent_mode=False, sl_tp_overrides=ov)),
            ]
        elif sym == "GBPUSDc":
            ov = {"buffer_cap_atr": 1.0, "sl_min_dist": 0.0014, "sl_max_dist": 0.0036, "max_sl_atr": 3.2, "max_sl_chase_atr": 4.0, "tp_floor_override": 0.0020, "tp_ceiling_override": 0.0068}
            tests = [
                ("G3_div(15m)", lambda: backtest_swing_sweep_div_flow(sym, "G3_div", "15min", "1h", "4h", frames, stream, news_wins, start_utc, swing_left=2, div_lookback_bars=60, rsi_period=14, min_rsi_diff=4.0, rsi_extreme_low=38.0, rsi_extreme_high=62.0, min_rsi_mid_cool=6.0, allow_double_sweep=True, min_pen=0.05, max_pen=0.90, min_wick=1.20, buf_mult=0.75, primary_rr=1.35, london_ny_only=True, live_cent_mode=False, sl_tp_overrides=ov)),
                ("G3_vrev(15m)", lambda: backtest_v_reversal_breakout_flow(sym, "G3_vrev", "15min", "1h", "4h", frames, stream, news_wins, start_utc, swing_left=2, macro_swing_left=3, lookback=18, disp_mult=0.50, max_chase=0.80, buf_mult=0.65, primary_rr=1.35, min_stretch_atr=1.0, max_macro_e21_overshoot_atr=0.45, london_ny_only=True, live_cent_mode=False, sl_tp_overrides=ov)),
            ]
        elif sym == "EURUSDc":
            ov = {"buffer_cap_atr": 1.0, "sl_min_dist": 0.0012, "sl_max_dist": 0.0030, "max_sl_atr": 3.2, "max_sl_chase_atr": 4.0, "tp_floor_override": 0.0016, "tp_ceiling_override": 0.0056}
            tests = [
                ("E4_div(15m)", lambda: backtest_swing_sweep_div_flow(sym, "E4_div", "15min", "1h", "4h", frames, stream, news_wins, start_utc, swing_left=2, div_lookback_bars=60, rsi_period=14, min_rsi_diff=4.0, rsi_extreme_low=38.0, rsi_extreme_high=62.0, min_rsi_mid_cool=6.0, allow_double_sweep=True, min_pen=0.05, max_pen=0.90, min_wick=1.20, buf_mult=0.70, primary_rr=1.35, london_ny_only=True, live_cent_mode=False, sl_tp_overrides=ov)),
                ("E4_vrev(15m)", lambda: backtest_v_reversal_breakout_flow(sym, "E4_vrev", "15min", "1h", "4h", frames, stream, news_wins, start_utc, swing_left=2, macro_swing_left=3, lookback=18, disp_mult=0.50, max_chase=0.80, buf_mult=0.65, primary_rr=1.35, min_stretch_atr=1.0, max_macro_e21_overshoot_atr=0.45, london_ny_only=True, live_cent_mode=False, sl_tp_overrides=ov)),
            ]

        for label, fn in tests:
            trs = fn()
            m = _metrics(trs, split_utc)
            print(
                f"  {label:18s} | n={m['n']:3d} WR={m['wr']:5.1f}% Net={m['net_r']:+6.2f}R PF={m['pf']:4.2f} DD={m['dd']:4.2f}R"
                f" | H1={m['h1_r']:+6.2f}R(PF={m['h1_pf']:.2f}) H2={m['h2_r']:+6.2f}R(PF={m['h2_pf']:.2f}) | Tick={m['tick_pct']:4.0f}%",
                flush=True,
            )


if __name__ == "__main__":
    main()

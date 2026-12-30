from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd
import scripts.backtest_live_parity as blp


def _metrics(trades: list[blp.SimTrade], mid: pd.Timestamp) -> dict:
    if not trades:
        return {"n": 0, "net_r": 0.0, "pf": 0.0, "wr": 0.0, "dd": 0.0, "h1": 0.0, "h2": 0.0, "buy_r": 0.0, "sell_r": 0.0}
    rs = [float(t.r_mult) for t in trades]
    wins = sum(1 for r in rs if r > 0)
    gp = sum(r for r in rs if r > 0)
    gl = -sum(r for r in rs if r < 0)
    pf = (gp / gl) if gl > 0 else (99.0 if gp > 0 else 0.0)
    eq = 0.0
    pk = 0.0
    mdd = 0.0
    for r in rs:
        eq += r
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    h1 = sum(float(t.r_mult) for t in trades if t.entry_utc < mid)
    h2 = sum(float(t.r_mult) for t in trades if t.entry_utc >= mid)
    buy_r = sum(float(t.r_mult) for t in trades if t.side == "buy")
    sell_r = sum(float(t.r_mult) for t in trades if t.side == "sell")
    return {
        "n": len(rs),
        "net_r": round(sum(rs), 2),
        "pf": round(pf, 2),
        "wr": round(wins / len(rs) * 100.0, 1),
        "dd": round(mdd, 2),
        "h1": round(h1, 2),
        "h2": round(h2, 2),
        "buy_r": round(buy_r, 2),
        "sell_r": round(sell_r, 2),
    }


def main() -> None:
    sym = "USDJPYc"
    sym_u = sym.upper()
    frames: dict[str, pd.DataFrame] = {}
    for tf in ("5min", "15min", "30min", "1h", "4h", "1d"):
        p = ROOT / "data" / "ohlcv" / tf / sym_u / "data.parquet"
        if p.exists():
            frames[tf] = pd.read_parquet(p).sort_values("datetime").reset_index(drop=True)
    start_utc = pd.to_datetime(frames["30min"]["datetime"].iloc[0], utc=True) + pd.Timedelta(days=10)
    end_utc = pd.to_datetime(frames["30min"]["datetime"].iloc[-1], utc=True)
    mid = start_utc + (end_utc - start_utc) / 2
    stream = blp.SymbolPriceStream(sym, frames, start_utc, ROOT / "data" / "parquet_ticks")
    news_wins = blp._precompute_news_windows_msc(sym)

    print(f"=== ALTERNATIVE FLOW ARCHETYPES ON USDJPYc ({start_utc.date()} -> {end_utc.date()}) ===", flush=True)
    alts = [
        ("SFP 15m/1h/4h LDN", lambda: blp.backtest_sfp_flow(sym, "J_SFP15", "15min", "1h", "4h", frames, stream, news_wins, start_utc, swing_left=2, min_pen=0.05, max_pen=1.0, min_wick=1.2, eqh_tol=0.12, buf_mult=0.8, london_ny_only=True, live_cent_mode=False)),
        ("SFP 15m/1h/4h 24h", lambda: blp.backtest_sfp_flow(sym, "J_SFP15_24", "15min", "1h", "4h", frames, stream, news_wins, start_utc, swing_left=2, min_pen=0.05, max_pen=1.0, min_wick=1.2, eqh_tol=0.12, buf_mult=0.8, london_ny_only=False, live_cent_mode=False)),
        ("SFP 30m/1h/4h LDN", lambda: blp.backtest_sfp_flow(sym, "J_SFP30", "30min", "1h", "4h", frames, stream, news_wins, start_utc, swing_left=2, min_pen=0.05, max_pen=1.0, min_wick=1.2, eqh_tol=0.12, buf_mult=0.8, london_ny_only=True, live_cent_mode=False)),
        ("BREAKOUT 15m/1h/4h", lambda: blp.backtest_breakout_flow(sym, "J_BO15", "15min", "1h", "4h", frames, stream, news_wins, start_utc, london_ny_only=True, live_cent_mode=False)),
        ("RANGE_MR 15m/1h/4h", lambda: blp.backtest_range_mean_reversion_flow(sym, "J_MR15", "15min", "1h", "4h", frames, stream, news_wins, start_utc, london_ny_only=True, live_cent_mode=False)),
        ("RANGE_MR 15m/1h/4h 24h", lambda: blp.backtest_range_mean_reversion_flow(sym, "J_MR15_24", "15min", "1h", "4h", frames, stream, news_wins, start_utc, london_ny_only=False, live_cent_mode=False)),
        ("V_REV 15m/1h/4h", lambda: blp.backtest_v_reversal_breakout_flow(sym, "J_VREV15", "15min", "1h", "4h", frames, stream, news_wins, start_utc, london_ny_only=True, live_cent_mode=False)),
        ("SW_DIV 5m/15m/1h", lambda: blp.backtest_swing_sweep_div_flow(sym, "J_DIV5", "5min", "15min", "1h", frames, stream, news_wins, start_utc, london_ny_only=True, live_cent_mode=False)),
        ("SW_DIV 15m/1h/4h", lambda: blp.backtest_swing_sweep_div_flow(sym, "J_DIV15", "15min", "1h", "4h", frames, stream, news_wins, start_utc, london_ny_only=True, live_cent_mode=False)),
        ("LIQ_BO 5m/15m/1h", lambda: blp.backtest_liq_breakout_flow(sym, "J_LBO5", "5min", "15min", "1h", frames, stream, news_wins, start_utc, london_ny_only=True, live_cent_mode=False)),
        ("LIQ_BO 15m/1h/4h", lambda: blp.backtest_liq_breakout_flow(sym, "J_LBO15", "15min", "1h", "4h", frames, stream, news_wins, start_utc, london_ny_only=True, live_cent_mode=False)),
        ("LIQ_FLIP 15m/1h/4h", lambda: blp.backtest_liq_flip_retest_flow(sym, "J_LFR15", "15min", "1h", "4h", frames, stream, news_wins, start_utc, london_ny_only=True, live_cent_mode=False)),
    ]
    for name, fn in alts:
        try:
            tr = fn()
            m = _metrics(tr, mid)
            print(f"  {name:24s} | n={m['n']:3d} | Net={m['net_r']:+6.2f}R | PF={m['pf']:4.2f} | WR={m['wr']:4.1f}% | DD={m['dd']:5.2f}R | H1={m['h1']:+6.2f} H2={m['h2']:+6.2f} | B={m['buy_r']:+6.2f} S={m['sell_r']:+6.2f}", flush=True)
        except Exception as exc:
            print(f"  {name:24s} | ERR: {exc}", flush=True)


if __name__ == "__main__":
    main()

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd
from app.configs.symbol_profiles import get_symbol_profile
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
    prof = get_symbol_profile(sym)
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
    sl_tp_ov = {
        "sl_min_dist": prof.l1_sl_min_dist,
        "sl_max_dist": prof.l1_sl_max_dist,
        "max_sl_atr": prof.l1_max_sl_atr,
        "max_sl_chase_atr": prof.l1_max_sl_chase_atr,
        "tp_floor_override": prof.l1_tp_floor,
        "tp_ceiling_override": prof.l1_tp_ceiling,
    }

    print("=== A. RANGE_MR PLATEAU ON USDJPYc ===", flush=True)
    mr_grid = [
        ("MR 15m/1h/4h base", "15min", "1h", "4h", False, 1.4, 25.0, 1.2),
        ("MR 15m/1h/4h rr=1.2", "15min", "1h", "4h", False, 1.2, 25.0, 1.2),
        ("MR 15m/1h/4h rr=1.6", "15min", "1h", "4h", False, 1.6, 25.0, 1.2),
        ("MR 15m/1h/4h adx=22", "15min", "1h", "4h", False, 1.4, 22.0, 1.2),
        ("MR 15m/1h/4h str=1.4", "15min", "1h", "4h", False, 1.4, 25.0, 1.4),
        ("MR 15m/1h/1d 24h", "15min", "1h", "1d", False, 1.4, 25.0, 1.2),
        ("MR 30m/1h/4h 24h", "30min", "1h", "4h", False, 1.4, 25.0, 1.2),
    ]
    for name, tf_t, tf_s, tf_m, lon_ny, rr, madx, stretch in mr_grid:
        tr = blp.backtest_range_mean_reversion_flow(
            sym, "J_MR", tf_t, tf_s, tf_m, frames, stream, news_wins, start_utc,
            primary_rr=rr, max_macro_adx=madx, min_setup_e21_stretch_atr=stretch,
            london_ny_only=lon_ny, live_cent_mode=False,
        )
        m = _metrics(tr, mid)
        print(f"  {name:24s} | n={m['n']:3d} | Net={m['net_r']:+6.2f}R | PF={m['pf']:4.2f} | WR={m['wr']:4.1f}% | DD={m['dd']:5.2f}R | H1={m['h1']:+6.2f} H2={m['h2']:+6.2f} | B={m['buy_r']:+6.2f} S={m['sell_r']:+6.2f}", flush=True)

    print("\n=== B. J1 30m/4h/1d PLATEAU ON USDJPYc ===", flush=True)
    j1_grid = [
        ("30m/4h/1d base", 2, 0.50, 1.5, None, False),
        ("30m/4h/1d sw=3", 3, 0.50, 1.5, None, False),
        ("30m/4h/1d disp=0.40", 2, 0.40, 1.5, None, False),
        ("30m/4h/1d e21=0.50", 2, 0.50, 1.5, 0.50, False),
        ("30m/4h/1d trigInv", 2, 0.50, 1.5, None, True),
    ]
    for name, sw, disp, rr, e21, tinv in j1_grid:
        tr = blp.backtest_l1_v2_flow(
            sym, "30min", "4h", "1d", frames, stream, news_wins, start_utc,
            ob_only=True, swing_left=sw, disp_mult=disp, buf_mult=0.90, primary_rr=rr,
            align_setup=True, london_ny_only=True, session_start_utc=6, session_end_utc=20,
            max_chase=1.75, max_macro_e21_counter_atr=e21, trigger_invalidation=tinv,
            live_cent_mode=False, sl_tp_overrides=sl_tp_ov,
        )
        m = _metrics(tr, mid)
        print(f"  {name:24s} | n={m['n']:3d} | Net={m['net_r']:+6.2f}R | PF={m['pf']:4.2f} | WR={m['wr']:4.1f}% | DD={m['dd']:5.2f}R | H1={m['h1']:+6.2f} H2={m['h2']:+6.2f} | B={m['buy_r']:+6.2f} S={m['sell_r']:+6.2f}", flush=True)


if __name__ == "__main__":
    main()

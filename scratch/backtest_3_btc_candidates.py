import math
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.indicators import atr as atr_series
from app.ohlcv_store import ParquetOHLCVStore
from app.smc_strategy import SMCZone
from scripts.backtest_live_parity import (
    SimTrade,
    SymbolPriceStream,
    _compute_live_sl_tp,
    _estimate_position_volume,
    _lookup_causal_regime_atr15,
    _merge_archived_news_windows,
    _merge_ohlcv_from_ticks,
    _opposing_macro_walls,
    _precompute_news_windows_msc,
    _sim_forward_live_parity,
    backtest_breakout_flow,
    backtest_sfp_flow,
)


def calc_adx(df: pd.DataFrame, period: int = 14) -> np.ndarray:
    h = df["high"].to_numpy(float)
    l = df["low"].to_numpy(float)
    c = df["close"].to_numpy(float)
    tr = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(l[1:] - c[:-1])))
    tr = np.concatenate([[h[0] - l[0]], tr])
    up = np.concatenate([[0.0], h[1:] - h[:-1]])
    dn = np.concatenate([[0.0], l[:-1] - l[1:]])
    pdm = np.where((up > dn) & (up > 0), up, 0.0)
    mdm = np.where((dn > up) & (dn > 0), dn, 0.0)
    alpha = 1.0 / period
    atr = pd.Series(tr).ewm(alpha=alpha, adjust=False).mean().to_numpy(float)
    pdi = 100.0 * pd.Series(pdm).ewm(alpha=alpha, adjust=False).mean().to_numpy(float) / np.where(atr > 0, atr, np.nan)
    mdi = 100.0 * pd.Series(mdm).ewm(alpha=alpha, adjust=False).mean().to_numpy(float) / np.where(atr > 0, atr, np.nan)
    dx = 100.0 * np.abs(pdi - mdi) / np.where((pdi + mdi) > 0, pdi + mdi, np.nan)
    return pd.Series(dx).ewm(alpha=alpha, adjust=False).mean().to_numpy(float)


def backtest_range_mean_reversion_proto(
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    max_macro_adx: float = 22.0,
    bb_period: int = 20,
    bb_std: float = 2.0,
    range_lookback_bars: int = 30,
    min_pos_premium: float = 0.65,
    max_pos_discount: float = 0.35,
    min_wick_body_ratio: float = 1.0,
    buf_mult: float = 0.75,
    primary_rr: float = 1.4,
    sl_tp_overrides: dict | None = None,
) -> list[SimTrade]:
    t_df = frames[trig_tf].sort_values("datetime").reset_index(drop=True)
    s_df = frames[setup_tf].sort_values("datetime").reset_index(drop=True)
    m_df = frames[macro_tf].sort_values("datetime").reset_index(drop=True)
    f15_sorted = frames["15min"].sort_values("datetime").reset_index(drop=True)
    f15_dt = pd.Timedelta(minutes=15)
    f15_msc = ((pd.to_datetime(f15_sorted["datetime"], utc=True) + f15_dt).astype("int64") // 10**6).to_numpy()
    f15_atr_arr = atr_series(f15_sorted).to_numpy(float)

    t_dt = pd.Timedelta(minutes=int(trig_tf.replace("min", "")))
    s_dt = pd.Timedelta(hours=1) if setup_tf == "1h" else pd.Timedelta(minutes=int(setup_tf.replace("min", "")))
    m_dt = pd.Timedelta(hours=4) if macro_tf == "4h" else pd.Timedelta(hours=1)

    t_close_ts = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_close_ts = pd.to_datetime(s_df["datetime"], utc=True) + s_dt
    m_close_ts = pd.to_datetime(m_df["datetime"], utc=True) + m_dt

    t_atr_arr = atr_series(t_df).to_numpy(float)
    m_adx_arr = calc_adx(m_df, 14)

    s_close = s_df["close"].astype(float)
    s_ma = s_close.rolling(bb_period).mean().to_numpy(float)
    s_sd = s_close.rolling(bb_period).std().to_numpy(float)
    s_bb_up = s_ma + bb_std * s_sd
    s_bb_lo = s_ma - bb_std * s_sd

    trades: list[SimTrade] = []
    in_pos_until = pd.Timestamp.min.tz_localize("UTC")

    s_idx_ptr = 0
    m_idx_ptr = 0
    for i in range(60, len(t_df)):
        bar_close = t_close_ts.iloc[i]
        if bar_close < start_utc or bar_close < in_pos_until:
            continue
        while s_idx_ptr < len(s_close_ts) and s_close_ts.iloc[s_idx_ptr] <= bar_close:
            s_idx_ptr += 1
        while m_idx_ptr < len(m_close_ts) and m_close_ts.iloc[m_idx_ptr] <= bar_close:
            m_idx_ptr += 1
        if s_idx_ptr < 30 or m_idx_ptr < range_lookback_bars:
            continue

        m_adx = float(m_adx_arr[m_idx_ptr - 1])
        if not math.isfinite(m_adx) or m_adx > max_macro_adx:
            continue

        m_win = m_df.iloc[m_idx_ptr - range_lookback_bars : m_idx_ptr]
        rng_hi = float(m_win["high"].max())
        rng_lo = float(m_win["low"].min())
        if rng_hi <= rng_lo:
            continue

        bb_u = float(s_bb_up[s_idx_ptr - 1])
        bb_l = float(s_bb_lo[s_idx_ptr - 1])
        bb_m = float(s_ma[s_idx_ptr - 1])
        if not (math.isfinite(bb_u) and math.isfinite(bb_l) and math.isfinite(bb_m)):
            continue

        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue

        row = t_df.iloc[i]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        body = abs(c - o)
        upper_wick = h - max(o, c)
        lower_wick = min(o, c) - l
        pos = (c - rng_lo) / (rng_hi - rng_lo)

        side = None
        if h >= bb_u and c < bb_u and pos >= min_pos_premium and upper_wick >= max(body * min_wick_body_ratio, 0.25 * cur_atr):
            if c <= o or upper_wick >= 0.4 * (h - l):
                side = "sell"
        elif l <= bb_l and c > bb_l and pos <= max_pos_discount and lower_wick >= max(body * min_wick_body_ratio, 0.25 * cur_atr):
            if c >= o or lower_wick >= 0.4 * (h - l):
                side = "buy"

        if side is None:
            continue

        entry, fill_msc, _ = stream.resolve_entry(side, bar_close, c)
        eq_target = 0.5 * (rng_hi + rng_lo)
        target_ref = min(bb_m, eq_target) if side == "sell" else max(bb_m, eq_target)
        room = (entry - target_ref) if side == "sell" else (target_ref - entry)
        if room < 1.0 * cur_atr:
            continue

        z = SMCZone(
            lower=min(l, c) if side == "buy" else min(o, c),
            upper=max(o, c) if side == "buy" else max(h, c),
            side=side,
            kind="range_mean_reversion",
            formed_at=t_df["datetime"].iloc[i],
        )
        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, s_idx_ptr - 120) : s_idx_ptr].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, m_idx_ptr - 80) : m_idx_ptr].reset_index(drop=True)

        reg_atr15 = _lookup_causal_regime_atr15(bar_close, f15_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=3, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        vol = _estimate_position_volume(symbol, side, entry, sl, live_cent_mode=False)
        opp_walls = _opposing_macro_walls(symbol, side, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=[],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bar_close, exit_utc=sim["exit_utc"],
                side=side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=z.kind, lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def summarize(label: str, trades: list[SimTrade], mid_ts: pd.Timestamp) -> None:
    if not trades:
        print(f"{label:38s} | n=  0")
        return
    n = len(trades)
    rs = [t.r_mult for t in trades]
    wins = sum(1 for r in rs if r > 0)
    gross_w = sum(r for r in rs if r > 0)
    gross_l = abs(sum(r for r in rs if r < 0))
    pf = gross_w / gross_l if gross_l > 0 else 99.0
    net_r = sum(rs)
    eq = 0.0
    pk = 0.0
    mdd = 0.0
    for r in rs:
        eq += r
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    h1 = [t.r_mult for t in trades if t.entry_utc < mid_ts]
    h2 = [t.r_mult for t in trades if t.entry_utc >= mid_ts]
    print(
        f"{label:38s} | n={n:3d} | WR={wins/n*100:5.1f}% | PF={pf:5.2f} | "
        f"Net={net_r:+6.2f}R | Exp={net_r/n:+.2f}R | MaxDD={mdd:4.2f}R | "
        f"H1={sum(h1):+.2f}R({len(h1)}) H2={sum(h2):+.2f}R({len(h2)})"
    )


def main() -> None:
    sym = "BTCUSDc"
    store = ParquetOHLCVStore(ROOT / "data" / "ohlcv")
    tfs = ["1min", "3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "4h", "1d"]
    frames = {tf: store.load_frame(tf, sym) for tf in tfs}
    end_ts = pd.to_datetime(frames["15min"]["datetime"], utc=True).max()
    start_ts = end_ts - pd.Timedelta(days=45)
    mid_ts = start_ts + pd.Timedelta(days=22.5)
    stream = SymbolPriceStream(sym, frames, start_ts, ROOT / "data" / "parquet_ticks")
    _merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "4h"})
    news_wins = _merge_archived_news_windows(sym, _precompute_news_windows_msc(sym))
    print(f"Window: {start_ts} -> {end_ts} (45 days, mid={mid_ts}, ticks={len(stream.tick_msc):,})")

    b8_ov_5m = {
        "buffer_cap_atr": 1.35, "sl_min_dist": 380.0, "sl_max_dist": 950.0,
        "max_sl_atr": 4.2, "max_sl_chase_atr": 5.0, "tp_floor_override": 520.0, "tp_ceiling_override": 1550.0,
    }
    tx_b8_3m = backtest_sfp_flow(
        sym, "B8_3M", "3min", "9min", "45min", frames, stream, news_wins, start_ts,
        swing_left=3, min_pen=0.04, max_pen=0.85, min_wick=1.25, eqh_tol=0.12,
        buf_mult=1.0, primary_rr=1.35, allow_counter_setup=True, min_pool_score=2.75,
        exclude_htf_swing=True, london_ny_only=False, apply_antitrap_shield=False,
        use_select_target=False, live_cent_mode=False, sl_tp_overrides=b8_ov_5m,
    )
    tx_b8_5m = backtest_sfp_flow(
        sym, "B8_5M", "5min", "15min", "1h", frames, stream, news_wins, start_ts,
        swing_left=3, min_pen=0.04, max_pen=0.85, min_wick=1.25, eqh_tol=0.12,
        buf_mult=1.0, primary_rr=1.35, allow_counter_setup=True, min_pool_score=2.75,
        exclude_htf_swing=True, london_ny_only=False, apply_antitrap_shield=False,
        use_select_target=False, live_cent_mode=False, sl_tp_overrides=b8_ov_5m,
    )

    b9_ov = {
        "buffer_cap_atr": 0.85, "sl_min_dist": 420.0, "sl_max_dist": 1150.0,
        "max_sl_atr": 2.8, "max_sl_chase_atr": 4.2, "tp_floor_override": 650.0, "tp_ceiling_override": 1850.0,
    }
    tx_b9 = backtest_breakout_flow(
        sym, "B9", "15min", "1h", "4h", frames, stream, news_wins, start_ts,
        swing_left=3, lookback=20, disp_mult=0.50, max_chase=1.0, buf_mult=0.65,
        primary_rr=1.5, london_ny_only=False, align_setup=True, live_cent_mode=False,
        sl_tp_overrides=b9_ov,
    )

    b10_ov = {
        "buffer_cap_atr": 0.85, "sl_min_dist": 420.0, "sl_max_dist": 1150.0,
        "max_sl_atr": 2.8, "max_sl_chase_atr": 4.2, "tp_floor_override": 600.0, "tp_ceiling_override": 1700.0,
    }
    tx_b10 = backtest_range_mean_reversion_proto(
        sym, "B10", "15min", "1h", "4h", frames, stream, news_wins, start_ts,
        max_macro_adx=22.0, primary_rr=1.4, sl_tp_overrides=b10_ov,
    )

    summarize("B8_3M sfp_sweep (3m/9m/45m)", tx_b8_3m, mid_ts)
    summarize("B8_5M sfp_sweep (5m/15m/1h)", tx_b8_5m, mid_ts)
    summarize("B9 range_breakout (15m/1h/4h)", tx_b9, mid_ts)
    summarize("B10 range_mean_reversion (15m/1h/4h)", tx_b10, mid_ts)


if __name__ == "__main__":
    main()

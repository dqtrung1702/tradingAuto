import math
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.indicators import atr as atr_series, ema as ema_series
from app.ohlcv_store import ParquetOHLCVStore
from app.smc_strategy import SMCZone, has_mss_displacement
from scripts.backtest_live_parity import (
    SimTrade,
    SymbolPriceStream,
    _compute_live_sl_tp,
    _estimate_position_volume,
    _lookup_causal_regime_atr15,
    _merge_ohlcv_from_ticks,
    _opposing_macro_walls,
    _sim_forward_live_parity,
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


def calc_rsi(close: pd.Series, period: int = 14) -> np.ndarray:
    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1.0 / period, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1.0 / period, adjust=False).mean()
    rs = gain / loss.replace(0, np.nan)
    return (100.0 - (100.0 / (1.0 + rs))).to_numpy(float)


def run_b10_grid(
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    start_ts: pd.Timestamp,
    *,
    trig_tf: str = "15min",
    max_macro_adx: float = 25.0,
    max_setup_adx: float = 99.0,
    bb_std: float = 1.8,
    min_stretch_1h_atr: float = 1.2,
    use_mss: bool = False,
    use_engulf_or_div: bool = True,
    d1_mode: str = "none",
    primary_rr: float = 1.4,
) -> list[SimTrade]:
    sym = "BTCUSDc"
    t_df = frames[trig_tf].sort_values("datetime").reset_index(drop=True)
    s_df = frames["1h"].sort_values("datetime").reset_index(drop=True)
    m_df = frames["4h"].sort_values("datetime").reset_index(drop=True)
    d_df = frames["1d"].sort_values("datetime").reset_index(drop=True)
    f15_sorted = frames["15min"].sort_values("datetime").reset_index(drop=True)
    f15_dt = pd.Timedelta(minutes=15)
    f15_msc = ((pd.to_datetime(f15_sorted["datetime"], utc=True) + f15_dt).astype("int64") // 10**6).to_numpy()
    f15_atr_arr = atr_series(f15_sorted).to_numpy(float)

    t_mins = int(trig_tf.replace("min", ""))
    t_close_ts = pd.to_datetime(t_df["datetime"], utc=True) + pd.Timedelta(minutes=t_mins)
    s_close_ts = pd.to_datetime(s_df["datetime"], utc=True) + pd.Timedelta(hours=1)
    m_close_ts = pd.to_datetime(m_df["datetime"], utc=True) + pd.Timedelta(hours=4)
    d_close_ts = pd.to_datetime(d_df["datetime"], utc=True) + pd.Timedelta(days=1)

    t_atr_arr = atr_series(t_df).to_numpy(float)
    t_rsi_arr = calc_rsi(t_df["close"].astype(float), 14)
    s_atr_arr = atr_series(s_df).to_numpy(float)
    s_e21_arr = ema_series(s_df["close"].astype(float), 21).to_numpy(float)
    s_adx_arr = calc_adx(s_df, 14)
    m_adx_arr = calc_adx(m_df, 14)
    d_adx_arr = calc_adx(d_df, 14)
    d_e21_arr = ema_series(d_df["close"].astype(float), 21).to_numpy(float)
    d_close_arr = d_df["close"].to_numpy(float)

    s_close = s_df["close"].astype(float)
    s_ma = s_close.rolling(20).mean().to_numpy(float)
    s_sd = s_close.rolling(20).std().to_numpy(float)
    s_bb_up = s_ma + bb_std * s_sd
    s_bb_lo = s_ma - bb_std * s_sd

    sl_tp_ov = {
        "buffer_cap_atr": 0.95, "sl_min_dist": 400.0, "sl_max_dist": 1100.0,
        "max_sl_atr": 3.2, "max_sl_chase_atr": 4.5, "tp_floor_override": 560.0, "tp_ceiling_override": 1700.0,
    }

    trades: list[SimTrade] = []
    in_pos_until = pd.Timestamp.min.tz_localize("UTC")
    s_idx = 0
    m_idx = 0
    d_idx = 0

    for i in range(60, len(t_df)):
        bar_close = t_close_ts.iloc[i]
        if bar_close < start_ts or bar_close < in_pos_until:
            continue
        while s_idx < len(s_close_ts) and s_close_ts.iloc[s_idx] <= bar_close:
            s_idx += 1
        while m_idx < len(m_close_ts) and m_close_ts.iloc[m_idx] <= bar_close:
            m_idx += 1
        while d_idx < len(d_close_ts) and d_close_ts.iloc[d_idx] <= bar_close:
            d_idx += 1
        if s_idx < 30 or m_idx < 30 or d_idx < 30:
            continue

        m_adx = float(m_adx_arr[m_idx - 1])
        s_adx = float(s_adx_arr[s_idx - 1])
        d_adx = float(d_adx_arr[d_idx - 1])
        d_c = float(d_close_arr[d_idx - 1])
        d_e21 = float(d_e21_arr[d_idx - 1])
        if not math.isfinite(m_adx) or m_adx > max_macro_adx:
            continue
        if math.isfinite(s_adx) and s_adx > max_setup_adx:
            continue
        if d1_mode == "range_only" and math.isfinite(d_adx) and d_adx > 28.0:
            continue

        s_e21 = float(s_e21_arr[s_idx - 1])
        s_atr = float(s_atr_arr[s_idx - 1])
        bb_u, bb_l, bb_m = float(s_bb_up[s_idx - 1]), float(s_bb_lo[s_idx - 1]), float(s_ma[s_idx - 1])
        if not (math.isfinite(s_e21) and math.isfinite(s_atr) and s_atr > 0 and math.isfinite(bb_u)):
            continue

        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue

        row = t_df.iloc[i]
        prev = t_df.iloc[i - 1]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        po, ph, pl, pc = float(prev["open"]), float(prev["high"]), float(prev["low"]), float(prev["close"])

        recent_hi = float(t_df["high"].iloc[i - 3 : i + 1].max())
        recent_lo = float(t_df["low"].iloc[i - 3 : i + 1].min())
        stretch_up = (recent_hi - s_e21) / s_atr
        stretch_dn = (s_e21 - recent_lo) / s_atr
        rsi_now = float(t_rsi_arr[i])

        side = None
        if recent_hi >= bb_u and stretch_up >= min_stretch_1h_atr and c < bb_u and c < o:
            if not use_engulf_or_div or (c < min(po, pc) and (o - c) >= 0.45 * cur_atr) or (math.isfinite(rsi_now) and rsi_now >= 60.0 and (o - c) >= 0.5 * cur_atr):
                side = "sell"
        elif recent_lo <= bb_l and stretch_dn >= min_stretch_1h_atr and c > bb_l and c > o:
            if not use_engulf_or_div or (c > max(po, pc) and (c - o) >= 0.45 * cur_atr) or (math.isfinite(rsi_now) and rsi_now <= 40.0 and (c - o) >= 0.5 * cur_atr):
                side = "buy"

        if side is None:
            continue
        if d1_mode == "trend_align" and math.isfinite(d_adx) and d_adx > 25.0:
            if side == "buy" and d_c < d_e21:
                continue
            if side == "sell" and d_c > d_e21:
                continue

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        if use_mss and not has_mss_displacement(t_sub.tail(45).reset_index(drop=True), side, displacement_atr=0.45, swing_window=2):
            continue

        entry, fill_msc, _ = stream.resolve_entry(side, bar_close, c)
        room = (entry - s_e21) if side == "sell" else (s_e21 - entry)
        if room < 1.2 * cur_atr:
            continue

        z = SMCZone(
            lower=min(l, pl) if side == "buy" else min(o, c),
            upper=max(o, c) if side == "buy" else max(h, ph),
            side=side,
            kind="range_mean_reversion",
            formed_at=t_df["datetime"].iloc[i],
        )
        s_sub = s_df.iloc[max(0, s_idx - 120) : s_idx].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, m_idx - 80) : m_idx].reset_index(drop=True)
        reg_atr15 = _lookup_causal_regime_atr15(bar_close, f15_msc, f15_atr_arr, sym, entry)
        sl_tp = _compute_live_sl_tp(
            sym, "B10", side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf="1h", macro_tf="4h",
            swing_left=3, buf_mult=0.75, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15, **sl_tp_ov,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        vol = _estimate_position_volume(sym, side, entry, sl, live_cent_mode=False)
        opp_walls = _opposing_macro_walls(sym, side, s_sub)
        sim = _sim_forward_live_parity(
            sym, stream, fill_msc, side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=[],
        )
        trades.append(
            SimTrade(
                symbol=sym, flow_id="B10", entry_utc=bar_close, exit_utc=sim["exit_utc"],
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
        print(f"{label:44s} | n=  0")
        return
    n = len(trades)
    rs = [t.r_mult for t in trades]
    wins = sum(1 for r in rs if r > 0)
    gw = sum(r for r in rs if r > 0)
    gl = abs(sum(r for r in rs if r < 0))
    pf = gw / gl if gl > 0 else 99.0
    net_r = sum(rs)
    eq = pk = mdd = 0.0
    for r in rs:
        eq += r
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    h1 = [t.r_mult for t in trades if t.entry_utc < mid_ts]
    h2 = [t.r_mult for t in trades if t.entry_utc >= mid_ts]
    print(
        f"{label:44s} | n={n:3d} | WR={wins/n*100:5.1f}% | PF={pf:5.2f} | "
        f"Net={net_r:+6.2f}R | Exp={net_r/n:+.2f}R | DD={mdd:4.2f}R | "
        f"H1={sum(h1):+.2f}R({len(h1)}) H2={sum(h2):+.2f}R({len(h2)})"
    )


def main() -> None:
    sym = "BTCUSDc"
    store = ParquetOHLCVStore(ROOT / "data" / "ohlcv")
    frames = {tf: store.load_frame(tf, sym) for tf in ["1min", "5min", "15min", "1h", "4h", "1d"]}
    end_ts = pd.to_datetime(frames["15min"]["datetime"], utc=True).max()
    start_ts = end_ts - pd.Timedelta(days=60)
    mid_ts = start_ts + pd.Timedelta(days=30)
    stream = SymbolPriceStream(sym, frames, start_ts, ROOT / "data" / "parquet_ticks")
    _merge_ohlcv_from_ticks(frames, stream, {"5min", "15min", "1h", "4h"})
    print(f"Window 60d: {start_ts} -> {end_ts} (ticks={len(stream.tick_msc):,})")

    configs = [
        ("15m BB2.0 ADX4<=25 ADX1<=32 (D1 align)", dict(trig_tf="15min", max_macro_adx=25.0, max_setup_adx=32.0, bb_std=2.0, min_stretch_1h_atr=1.2, use_mss=False, d1_mode="trend_align")),
        ("5m  BB2.0 ADX4<=25 MSS (D1 align)", dict(trig_tf="5min", max_macro_adx=25.0, max_setup_adx=99.0, bb_std=2.0, min_stretch_1h_atr=1.0, use_mss=True, d1_mode="trend_align")),
        ("5m  BB1.8 ADX4<=25 MSS (D1 align)", dict(trig_tf="5min", max_macro_adx=25.0, max_setup_adx=99.0, bb_std=1.8, min_stretch_1h_atr=1.0, use_mss=True, d1_mode="trend_align")),
        ("15m BB2.0 ADX4<=25 MSS (D1 align)", dict(trig_tf="15min", max_macro_adx=25.0, max_setup_adx=99.0, bb_std=2.0, min_stretch_1h_atr=1.0, use_mss=True, d1_mode="trend_align")),
        ("5m  BB2.0 ADX4<=25 MSS (D1 range<=28)", dict(trig_tf="5min", max_macro_adx=25.0, max_setup_adx=99.0, bb_std=2.0, min_stretch_1h_atr=1.0, use_mss=True, d1_mode="range_only")),
    ]
    for label, kw in configs:
        tx = run_b10_grid(frames, stream, start_ts, **kw)
        summarize(label, tx, mid_ts)


if __name__ == "__main__":
    main()

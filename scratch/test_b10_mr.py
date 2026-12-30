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
from scratch.backtest_3_btc_candidates import calc_adx, summarize


def run_b10_variant(
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    start_ts: pd.Timestamp,
    *,
    mode: str,
    max_macro_adx: float = 25.0,
    primary_rr: float = 1.4,
) -> list[SimTrade]:
    sym = "BTCUSDc"
    t_df = frames["15min"].sort_values("datetime").reset_index(drop=True)
    s_df = frames["1h"].sort_values("datetime").reset_index(drop=True)
    m_df = frames["4h"].sort_values("datetime").reset_index(drop=True)
    f15_sorted = t_df
    f15_dt = pd.Timedelta(minutes=15)
    f15_msc = ((pd.to_datetime(f15_sorted["datetime"], utc=True) + f15_dt).astype("int64") // 10**6).to_numpy()
    f15_atr_arr = atr_series(f15_sorted).to_numpy(float)

    t_close_ts = pd.to_datetime(t_df["datetime"], utc=True) + pd.Timedelta(minutes=15)
    s_close_ts = pd.to_datetime(s_df["datetime"], utc=True) + pd.Timedelta(hours=1)
    m_close_ts = pd.to_datetime(m_df["datetime"], utc=True) + pd.Timedelta(hours=4)

    t_atr_arr = f15_atr_arr
    m_adx_arr = calc_adx(m_df, 14)

    s_close = s_df["close"].astype(float)
    s_ma = s_close.rolling(20).mean().to_numpy(float)
    s_sd = s_close.rolling(20).std().to_numpy(float)
    s_bb_up = s_ma + 2.0 * s_sd
    s_bb_lo = s_ma - 2.0 * s_sd

    t_close = t_df["close"].astype(float)
    t_ma = t_close.rolling(20).mean().to_numpy(float)
    t_sd = t_close.rolling(20).std().to_numpy(float)
    t_bb_up = t_ma + 2.0 * t_sd
    t_bb_lo = t_ma - 2.0 * t_sd

    sl_tp_ov = {
        "buffer_cap_atr": 0.85, "sl_min_dist": 420.0, "sl_max_dist": 1150.0,
        "max_sl_atr": 2.8, "max_sl_chase_atr": 4.2, "tp_floor_override": 600.0, "tp_ceiling_override": 1700.0,
    }

    trades: list[SimTrade] = []
    in_pos_until = pd.Timestamp.min.tz_localize("UTC")
    s_idx = 0
    m_idx = 0

    for i in range(60, len(t_df)):
        bar_close = t_close_ts.iloc[i]
        if bar_close < start_ts or bar_close < in_pos_until:
            continue
        while s_idx < len(s_close_ts) and s_close_ts.iloc[s_idx] <= bar_close:
            s_idx += 1
        while m_idx < len(m_close_ts) and m_close_ts.iloc[m_idx] <= bar_close:
            m_idx += 1
        if s_idx < 30 or m_idx < 30:
            continue

        m_adx = float(m_adx_arr[m_idx - 1])
        if not math.isfinite(m_adx) or m_adx > max_macro_adx:
            continue

        m_win = m_df.iloc[m_idx - 30 : m_idx]
        rng_hi = float(m_win["high"].max())
        rng_lo = float(m_win["low"].min())
        if rng_hi <= rng_lo:
            continue

        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue

        row = t_df.iloc[i]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        pos = (c - rng_lo) / (rng_hi - rng_lo)
        s_row = s_df.iloc[s_idx - 1]
        s_h, s_l, s_c = float(s_row["high"]), float(s_row["low"]), float(s_row["close"])
        bb_u, bb_l, bb_m = float(s_bb_up[s_idx - 1]), float(s_bb_lo[s_idx - 1]), float(s_ma[s_idx - 1])
        if not (math.isfinite(bb_u) and math.isfinite(bb_l) and math.isfinite(bb_m)):
            continue

        side = None
        if mode == "1h_bb_mss":
            if s_h >= bb_u and s_c < bb_u and pos >= 0.60 and c < o and (o - c) >= 0.4 * cur_atr:
                side = "sell"
            elif s_l <= bb_l and s_c > bb_l and pos <= 0.40 and c > o and (c - o) >= 0.4 * cur_atr:
                side = "buy"
        elif mode == "15m_bb_mss":
            recent_hi = float(t_df["high"].iloc[i - 4 : i + 1].max())
            recent_lo = float(t_df["low"].iloc[i - 4 : i + 1].min())
            if recent_hi >= float(t_bb_up[i]) and pos >= 0.60 and c < o and (o - c) >= 0.45 * cur_atr:
                side = "sell"
            elif recent_lo <= float(t_bb_lo[i]) and pos <= 0.40 and c > o and (c - o) >= 0.45 * cur_atr:
                side = "buy"

        if side is None:
            continue

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        if not has_mss_displacement(t_sub.tail(45).reset_index(drop=True), side, displacement_atr=0.45, swing_window=2):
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
        s_sub = s_df.iloc[max(0, s_idx - 120) : s_idx].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, m_idx - 80) : m_idx].reset_index(drop=True)
        reg_atr15 = _lookup_causal_regime_atr15(bar_close, f15_msc, f15_atr_arr, sym, entry)
        sl_tp = _compute_live_sl_tp(
            sym, "B10", side, entry, z, t_sub, s_sub, m_sub,
            trig_tf="15min", setup_tf="1h", macro_tf="4h",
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


def main() -> None:
    sym = "BTCUSDc"
    store = ParquetOHLCVStore(ROOT / "data" / "ohlcv")
    frames = {tf: store.load_frame(tf, sym) for tf in ["1min", "15min", "1h", "4h"]}
    end_ts = pd.to_datetime(frames["15min"]["datetime"], utc=True).max()
    start_ts = end_ts - pd.Timedelta(days=45)
    mid_ts = start_ts + pd.Timedelta(days=22.5)
    stream = SymbolPriceStream(sym, frames, start_ts, ROOT / "data" / "parquet_ticks")
    _merge_ohlcv_from_ticks(frames, stream, {"15min", "1h", "4h"})

    for mode in ["1h_bb_mss", "15m_bb_mss"]:
        tx = run_b10_variant(frames, stream, start_ts, mode=mode, max_macro_adx=25.0, primary_rr=1.4)
        summarize(f"B10 {mode} (ADX<=25)", tx, mid_ts)


if __name__ == "__main__":
    main()

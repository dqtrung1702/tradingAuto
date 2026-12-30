import sys
from decimal import Decimal
from pathlib import Path
import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from app.indicators import atr
from app.smc_strategy import (
    confirmed_swings,
    determine_structure_bias,
    find_bpr_fvgs,
    find_breaker_blocks,
    find_fvgs,
)
import scripts.backtest_live_parity as blp


def load_df(symbol: str, tf: str) -> pd.DataFrame:
    path = Path("data/ohlcv") / tf / symbol.upper() / "data.parquet"
    df = pd.read_parquet(path)
    df["datetime"] = pd.to_datetime(df["datetime"], utc=True)
    return df.sort_values("datetime").reset_index(drop=True)


def precompute_macro_bias(m_df: pd.DataFrame) -> list:
    biases = [None] * len(m_df)
    for idx in range(30, len(m_df) + 1):
        biases[idx - 1] = determine_structure_bias(m_df.iloc[max(0, idx - 60) : idx].reset_index(drop=True), left=2)
    return biases


def sim_tick_zone(
    symbol: str,
    stream: blp.SymbolPriceStream,
    l_df: pd.DataFrame,
    l_times_ns: np.ndarray,
    t_5m_close_msc: np.ndarray,
    start_ns: int,
    side: str,
    lower: float,
    upper: float,
    atr_val: float,
    buf_mult: float,
    rr: float,
    max_wait_hours: int = 36,
):
    entry_px = upper if side == "buy" else lower
    sl_px = (lower - buf_mult * atr_val) if side == "buy" else (upper + buf_mult * atr_val)
    risk = abs(entry_px - sl_px)
    if risk <= 1e-9:
        return None
    tp_px = (entry_px + rr * risk) if side == "buy" else (entry_px - rr * risk)

    i0 = int(np.searchsorted(l_times_ns, start_ns, side="right"))
    i1 = min(len(l_times_ns), int(np.searchsorted(l_times_ns, start_ns + int(max_wait_hours * 3600 * 1e9), side="right")))
    if i0 >= i1:
        return None

    highs = l_df["high"].to_numpy(float)
    lows = l_df["low"].to_numpy(float)

    for idx in range(i0, i1):
        hit = (lows[idx] <= entry_px and lows[idx] > sl_px) if side == "buy" else (highs[idx] >= entry_px and highs[idx] < sl_px)
        if not hit:
            continue
        bar_start_msc = int(l_times_ns[idx] // 1_000_000)
        bar_end_msc = bar_start_msc + 300_000
        t_msc, bids, asks, is_tick = stream.slice_after(bar_start_msc)
        if len(t_msc) == 0:
            return None
        mask = t_msc <= bar_end_msc
        if not mask.any():
            continue
        sub_t = t_msc[mask]
        sub_px = asks[mask] if side == "buy" else bids[mask]
        hit_rel = blp._first_true_offset(sub_px <= entry_px if side == "buy" else sub_px >= entry_px)
        if hit_rel is None:
            continue
        fill_msc = int(sub_t[hit_rel])
        fill_px = float(sub_px[hit_rel])
        real_risk = abs(fill_px - sl_px)
        if real_risk <= 1e-9:
            return None
        real_tp = (fill_px + rr * real_risk) if side == "buy" else (fill_px - rr * real_risk)
        vol = Decimal("0.05")
        sim = blp._sim_forward_live_parity(
            symbol,
            stream,
            fill_msc,
            side,
            fill_px,
            sl_px,
            real_tp,
            real_risk,
            vol,
            momentum_df=l_df,
            momentum_close_msc=t_5m_close_msc,
            opposing_walls=[],
            news_windows_msc=[],
        )
        if sim["outcome"] == "OPEN":
            return None
        exit_msc = int(pd.Timestamp(sim["exit_utc"]).value // 1_000_000)
        return (fill_msc, exit_msc, float(sim["r_mult"]), bool(sim["tick_exact"]), sim["outcome"])
    return None


def summarize(name: str, trades: list[tuple[int, int, float, bool, str]]):
    if not trades:
        print(f"  {name}: n=0", flush=True)
        return
    trades = sorted(trades, key=lambda x: x[0])
    vals = [t[2] for t in trades]
    wins = [v for v in vals if v > 0]
    losses = [v for v in vals if v < 0]
    pf = sum(wins) / abs(sum(losses)) if losses else 99.0
    wr = 100.0 * sum(1 for v in vals if v > 0.05) / len(vals)
    net_r = sum(vals)
    eq = 0.0
    pk = 0.0
    dd = 0.0
    for v in vals:
        eq += v
        if eq > pk:
            pk = eq
        if pk - eq > dd:
            dd = pk - eq
    mid = len(vals) // 2
    tick_n = sum(1 for t in trades if t[3])
    print(
        f"  {name:42s} | n={len(vals):3d} (Tick={tick_n}) | WR={wr:5.1f}% | PF={pf:4.2f} | DD={dd:5.2f}R | Net={net_r:+6.2f}R | H1={sum(vals[:mid]):+5.1f}R H2={sum(vals[mid:]):+5.1f}R",
        flush=True,
    )


STREAM_CACHE: dict[str, blp.SymbolPriceStream] = {}


def get_stream(symbol: str, l_df: pd.DataFrame, cutoff: pd.Timestamp) -> blp.SymbolPriceStream:
    if symbol not in STREAM_CACHE:
        STREAM_CACHE[symbol] = blp.SymbolPriceStream(symbol, {"5min": l_df}, cutoff, Path("data/parquet_ticks"))
    return STREAM_CACHE[symbol]


def test_zone_tick(symbol: str, setup_tf: str, kind: str, align_macro: bool, rr: float, days: int = 365):
    s_df = load_df(symbol, setup_tf)
    m_df = load_df(symbol, "4h")
    l_df = load_df(symbol, "5min")
    cutoff = s_df["datetime"].max() - pd.Timedelta(days=days)
    stream = get_stream(symbol, l_df, cutoff)

    s_atr = atr(s_df, period=14).to_numpy(float)
    l_times_ns = l_df["datetime"].astype("int64").to_numpy()
    t_5m_close_msc = (l_times_ns // 1_000_000) + 300_000
    m_times = m_df["datetime"].astype("int64").to_numpy()
    s_times = s_df["datetime"].astype("int64").to_numpy()
    m_biases = precompute_macro_bias(m_df)

    start_i = int(np.searchsorted(s_times, cutoff.value, side="left"))
    trades = []
    seen = set()
    last_exit_msc = 0

    for i in range(max(80, start_i), len(s_df) - 2):
        cur_ns = int(s_times[i])
        if cur_ns // 1_000_000 < last_exit_msc:
            continue
        win = s_df.iloc[i - 80 : i + 1].reset_index(drop=True)
        m_idx = int(np.searchsorted(m_times, cur_ns, side="right"))
        if m_idx < 30:
            continue
        macro_bias = m_biases[m_idx - 1]
        if align_macro and macro_bias is None:
            continue
        sides = [macro_bias] if align_macro else ["buy", "sell"]
        local_atr = float(s_atr[i]) if np.isfinite(s_atr[i]) and s_atr[i] > 0 else float(win["high"].iloc[-1] - win["low"].iloc[-1])

        for side in sides:
            if kind == "unicorn":
                breakers = find_breaker_blocks(win, side, left=2)
                fvgs = find_fvgs(win, side)
                if not breakers or not fvgs:
                    continue
                for br in reversed(breakers):
                    key = (side, pd.Timestamp(br.formed_at))
                    if key in seen:
                        continue
                    ov = next((fg for fg in reversed(fvgs) if fg.lower <= br.upper and fg.upper >= br.lower), None)
                    if ov is None:
                        continue
                    seen.add(key)
                    z_lo = max(br.lower, ov.lower) if (min(br.upper, ov.upper) - max(br.lower, ov.lower)) >= 0.15 * local_atr else br.lower
                    z_hi = min(br.upper, ov.upper) if (min(br.upper, ov.upper) - max(br.lower, ov.lower)) >= 0.15 * local_atr else br.upper
                    res = sim_tick_zone(symbol, stream, l_df, l_times_ns, t_5m_close_msc, cur_ns, side, z_lo, z_hi, local_atr, 0.5, rr)
                    if res is not None:
                        trades.append(res)
                        last_exit_msc = res[1]
                        break
            elif kind == "bpr":
                bprs = find_bpr_fvgs(win, side)
                if not bprs:
                    continue
                bz = bprs[-1]
                key = (side, pd.Timestamp(bz.formed_at))
                if key in seen:
                    continue
                seen.add(key)
                res = sim_tick_zone(symbol, stream, l_df, l_times_ns, t_5m_close_msc, cur_ns, side, bz.lower, bz.upper, local_atr, 0.5, rr)
                if res is not None:
                    trades.append(res)
                    last_exit_msc = res[1]
                    break
    return trades


def test_2022_ict_tick(symbol: str, trig_tf: str, align_macro: bool, rr: float, days: int = 365):
    h_df = load_df(symbol, "1h")
    m_df = load_df(symbol, "4h")
    t_df = load_df(symbol, trig_tf)
    l_df = load_df(symbol, "5min")
    cutoff = t_df["datetime"].max() - pd.Timedelta(days=days)
    stream = get_stream(symbol, l_df, cutoff)

    h_times = h_df["datetime"].astype("int64").to_numpy()
    m_times = m_df["datetime"].astype("int64").to_numpy()
    t_times = t_df["datetime"].astype("int64").to_numpy()
    l_times_ns = l_df["datetime"].astype("int64").to_numpy()
    t_5m_close_msc = (l_times_ns // 1_000_000) + 300_000
    t_atr = atr(t_df, period=14).to_numpy(float)
    m_biases = precompute_macro_bias(m_df)

    start_i = int(np.searchsorted(t_times, cutoff.value, side="left"))
    t_highs = t_df["high"].to_numpy(float)
    t_lows = t_df["low"].to_numpy(float)
    t_closes = t_df["close"].to_numpy(float)

    cached_h_idx = -1
    cached_h_sw = []
    trades = []
    seen = set()
    last_exit_msc = 0

    for i in range(max(60, start_i), len(t_df) - 2):
        cur_ns = int(t_times[i])
        if cur_ns // 1_000_000 < last_exit_msc:
            continue
        h_idx = int(np.searchsorted(h_times, cur_ns, side="right"))
        m_idx = int(np.searchsorted(m_times, cur_ns, side="right"))
        if h_idx < 30 or m_idx < 30:
            continue
        macro_bias = m_biases[m_idx - 1]
        if align_macro and macro_bias is None:
            continue
        sides = [macro_bias] if align_macro else ["buy", "sell"]

        if h_idx != cached_h_idx:
            cached_h_idx = h_idx
            cached_h_sw = confirmed_swings(h_df.iloc[h_idx - 48 : h_idx].reset_index(drop=True), left=3, right=3)
        if not cached_h_sw:
            continue

        local_atr = float(t_atr[i]) if np.isfinite(t_atr[i]) and t_atr[i] > 0 else float(t_highs[i] - t_lows[i])
        t_win = t_df.iloc[i - 20 : i + 1].reset_index(drop=True)

        for side in sides:
            sw_kind = "low" if side == "buy" else "high"
            rel_sw = [s for s in cached_h_sw if s.kind == sw_kind]
            if not rel_sw:
                continue
            target_lvl = rel_sw[-1].price
            if side == "buy":
                if not (np.min(t_lows[i - 10 : i]) < target_lvl and t_closes[i] > target_lvl):
                    continue
            else:
                if not (np.max(t_highs[i - 10 : i]) > target_lvl and t_closes[i] < target_lvl):
                    continue
            fvgs = find_fvgs(t_win, side)
            if not fvgs:
                continue
            last_fvg = fvgs[-1]
            if pd.Timestamp(last_fvg.formed_at) < pd.Timestamp(t_df.iloc[i - 6]["datetime"]):
                continue
            key = (side, pd.Timestamp(last_fvg.formed_at))
            if key in seen:
                continue
            seen.add(key)
            res = sim_tick_zone(symbol, stream, l_df, l_times_ns, t_5m_close_msc, cur_ns, side, last_fvg.lower, last_fvg.upper, local_atr, 0.5, rr, max_wait_hours=12)
            if res is not None:
                trades.append(res)
                last_exit_msc = res[1]
                break
    return trades


def main():
    print("=== TICK-EXACT LIVE-PARITY VERIFICATION (365 DAYS) ===", flush=True)
    summarize("XAU #1: Unicorn (1h, align=True, rr=1.8)", test_zone_tick("XAUUSDc", "1h", "unicorn", True, 1.8))
    summarize("XAU #2: 2022 ICT (5m, align=True, rr=1.8)", test_2022_ict_tick("XAUUSDc", "5min", True, 1.8))
    summarize("BTC #1a: BPR (1h, align=False, rr=1.8)", test_zone_tick("BTCUSDc", "1h", "bpr", False, 1.8))
    summarize("BTC #1b: Unicorn (1h, align=True, rr=1.8)", test_zone_tick("BTCUSDc", "1h", "unicorn", True, 1.8))


if __name__ == "__main__":
    main()

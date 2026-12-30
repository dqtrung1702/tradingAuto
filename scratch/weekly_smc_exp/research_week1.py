import sys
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

DF_CACHE: dict[tuple[str, str], pd.DataFrame] = {}


def load_df(symbol: str, tf: str) -> pd.DataFrame:
    key = (symbol, tf)
    if key not in DF_CACHE:
        path = Path("data/ohlcv") / tf / symbol.upper() / "data.parquet"
        df = pd.read_parquet(path)
        df["datetime"] = pd.to_datetime(df["datetime"], utc=True)
        DF_CACHE[key] = df.sort_values("datetime").reset_index(drop=True)
    return DF_CACHE[key]


def sim_trade_5m(
    l_highs: np.ndarray,
    l_lows: np.ndarray,
    l_times: np.ndarray,
    entry_ns: int,
    side: str,
    entry_px: float,
    sl_px: float,
    rr: float,
    max_hold_hours: int = 72,
):
    risk = abs(entry_px - sl_px)
    if risk <= 1e-9:
        return None
    tp_px = (entry_px + rr * risk) if side == "buy" else (entry_px - rr * risk)
    be_trigger = (entry_px + 1.2 * risk) if side == "buy" else (entry_px - 1.2 * risk)
    part_trigger = (entry_px + 0.85 * rr * risk) if side == "buy" else (entry_px - 0.85 * rr * risk)

    i0 = int(np.searchsorted(l_times, entry_ns, side="right"))
    i1 = min(len(l_times), int(np.searchsorted(l_times, entry_ns + int(max_hold_hours * 3600 * 1e9), side="right")))
    if i0 >= i1:
        return None

    cur_sl = sl_px
    be_done = False
    part_done = False
    realized_r = 0.0
    rem_w = 1.0

    for idx in range(i0, i1):
        h = l_highs[idx]
        l = l_lows[idx]
        if side == "buy":
            if l <= cur_sl:
                return realized_r + rem_w * ((cur_sl - entry_px) / risk)
            if not be_done and h >= be_trigger:
                cur_sl = entry_px + 0.05 * risk
                be_done = True
            if not part_done and h >= part_trigger:
                realized_r += 0.5 * ((part_trigger - entry_px) / risk)
                rem_w = 0.5
                part_done = True
                cur_sl = max(cur_sl, entry_px + 0.35 * risk)
            if h >= tp_px:
                return realized_r + rem_w * rr
        else:
            if h >= cur_sl:
                return realized_r + rem_w * ((entry_px - cur_sl) / risk)
            if not be_done and l <= be_trigger:
                cur_sl = entry_px - 0.05 * risk
                be_done = True
            if not part_done and l <= part_trigger:
                realized_r += 0.5 * ((entry_px - part_trigger) / risk)
                rem_w = 0.5
                part_done = True
                cur_sl = min(cur_sl, entry_px - 0.35 * risk)
            if l <= tp_px:
                return realized_r + rem_w * rr
    return None


def sim_limit_5m(
    l_highs: np.ndarray,
    l_lows: np.ndarray,
    l_times: np.ndarray,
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
    i0 = int(np.searchsorted(l_times, start_ns, side="right"))
    i1 = min(len(l_times), int(np.searchsorted(l_times, start_ns + int(max_wait_hours * 3600 * 1e9), side="right")))
    if i0 >= i1:
        return None
    for idx in range(i0, i1):
        if side == "buy":
            if l_lows[idx] <= entry_px:
                if l_lows[idx] <= sl_px:
                    return None
                r = sim_trade_5m(l_highs, l_lows, l_times, int(l_times[idx]), side, entry_px, sl_px, rr)
                return (int(l_times[idx]), r) if r is not None else None
        else:
            if l_highs[idx] >= entry_px:
                if l_highs[idx] >= sl_px:
                    return None
                r = sim_trade_5m(l_highs, l_lows, l_times, int(l_times[idx]), side, entry_px, sl_px, rr)
                return (int(l_times[idx]), r) if r is not None else None
    return None


def eval_trades(trades: list[tuple[int, float]]) -> dict:
    if not trades:
        return {"n": 0, "wr": 0.0, "pf": 0.0, "net_r": 0.0, "dd_r": 0.0, "h1": 0.0, "h2": 0.0}
    trades = sorted(trades, key=lambda x: x[0])
    vals = [x[1] for x in trades]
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
    return {"n": len(vals), "wr": wr, "pf": pf, "net_r": net_r, "dd_r": dd, "h1": sum(vals[:mid]), "h2": sum(vals[mid:])}


def precompute_macro_bias(m_df: pd.DataFrame) -> list:
    biases = [None] * len(m_df)
    for idx in range(30, len(m_df) + 1):
        biases[idx - 1] = determine_structure_bias(m_df.iloc[max(0, idx - 60) : idx].reset_index(drop=True), left=2)
    return biases


def run_zone_strategy(symbol: str, setup_tf: str, kind: str, rrs: list[float], buf_mult: float, align_macro: bool, days: int = 365):
    s_df = load_df(symbol, setup_tf)
    m_df = load_df(symbol, "4h")
    l_df = load_df(symbol, "5min")
    cutoff = s_df["datetime"].max() - pd.Timedelta(days=days)
    s_atr = atr(s_df, period=14).to_numpy(float)
    l_times = l_df["datetime"].astype("int64").to_numpy()
    l_highs = l_df["high"].to_numpy(float)
    l_lows = l_df["low"].to_numpy(float)
    m_times = m_df["datetime"].astype("int64").to_numpy()
    s_times = s_df["datetime"].astype("int64").to_numpy()
    m_biases = precompute_macro_bias(m_df)

    start_i = int(np.searchsorted(s_times, cutoff.value, side="left"))
    step = 4 if setup_tf == "15min" else 1
    cands = []
    seen = set()

    for i in range(max(80, start_i), len(s_df) - 2, step):
        win = s_df.iloc[i - 80 : i + 1].reset_index(drop=True)
        cur_ns = int(s_times[i])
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
                    cands.append((cur_ns, side, z_lo, z_hi, local_atr))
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
                cands.append((cur_ns, side, bz.lower, bz.upper, local_atr))

    out = {}
    for rr in rrs:
        trades = []
        last_exit_ns = 0
        for cur_ns, side, z_lo, z_hi, local_atr in cands:
            if cur_ns < last_exit_ns:
                continue
            res = sim_limit_5m(l_highs, l_lows, l_times, cur_ns, side, z_lo, z_hi, local_atr, buf_mult, rr)
            if res is not None:
                trades.append(res)
                last_exit_ns = res[0] + int(4 * 3600 * 1e9)
        out[rr] = eval_trades(trades)
    return out


def run_2022_ict(symbol: str, trig_tf: str, rrs: list[float], buf_mult: float, align_macro: bool, days: int = 365):
    h_df = load_df(symbol, "1h")
    m_df = load_df(symbol, "4h")
    t_df = load_df(symbol, trig_tf)
    l_df = load_df(symbol, "5min")
    cutoff = t_df["datetime"].max() - pd.Timedelta(days=days)

    h_times = h_df["datetime"].astype("int64").to_numpy()
    m_times = m_df["datetime"].astype("int64").to_numpy()
    t_times = t_df["datetime"].astype("int64").to_numpy()
    l_times = l_df["datetime"].astype("int64").to_numpy()
    l_highs = l_df["high"].to_numpy(float)
    l_lows = l_df["low"].to_numpy(float)
    t_atr = atr(t_df, period=14).to_numpy(float)
    m_biases = precompute_macro_bias(m_df)

    start_i = int(np.searchsorted(t_times, cutoff.value, side="left"))
    t_highs = t_df["high"].to_numpy(float)
    t_lows = t_df["low"].to_numpy(float)
    t_closes = t_df["close"].to_numpy(float)

    cached_h_idx = -1
    cached_h_sw = []
    cands = []
    seen = set()

    for i in range(max(60, start_i), len(t_df) - 2):
        cur_ns = int(t_times[i])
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
            cands.append((cur_ns, side, last_fvg.lower, last_fvg.upper, local_atr))

    out = {}
    for rr in rrs:
        trades = []
        last_exit_ns = 0
        for cur_ns, side, z_lo, z_hi, local_atr in cands:
            if cur_ns < last_exit_ns:
                continue
            res = sim_limit_5m(l_highs, l_lows, l_times, cur_ns, side, z_lo, z_hi, local_atr, buf_mult, rr, max_wait_hours=12)
            if res is not None:
                trades.append(res)
                last_exit_ns = res[0] + int(4 * 3600 * 1e9)
        out[rr] = eval_trades(trades)
    return out


def run_amd_judas(symbol: str, trig_tf: str, rrs: list[float], max_asia_atr: float, days: int = 365):
    t_df = load_df(symbol, trig_tf).copy()
    h_df = load_df(symbol, "1h").copy()
    l_df = load_df(symbol, "5min")
    cutoff = t_df["datetime"].max() - pd.Timedelta(days=days)
    t_df = t_df[t_df["datetime"] >= cutoff - pd.Timedelta(days=5)].reset_index(drop=True)
    h_df["atr"] = atr(h_df, period=14)
    l_times = l_df["datetime"].astype("int64").to_numpy()
    l_highs = l_df["high"].to_numpy(float)
    l_lows = l_df["low"].to_numpy(float)

    t_df["date"] = t_df["datetime"].dt.date
    t_df["hour"] = t_df["datetime"].dt.hour
    cands = []

    for d, day_df in t_df.groupby("date"):
        if pd.Timestamp(d, tz="UTC") < cutoff:
            continue
        asia = day_df[(day_df["hour"] >= 0) & (day_df["hour"] < 6)]
        if len(asia) < 6:
            continue
        a_hi = float(asia["high"].max())
        a_lo = float(asia["low"].min())
        a_rng = a_hi - a_lo
        h_row = h_df[h_df["datetime"] <= asia["datetime"].iloc[-1]].tail(1)
        if h_row.empty or not np.isfinite(float(h_row["atr"].iloc[0])):
            continue
        ref_atr = float(h_row["atr"].iloc[0])
        if a_rng > max_asia_atr * ref_atr or a_rng <= 1e-9:
            continue
        ldn = day_df[(day_df["hour"] >= 6) & (day_df["hour"] <= 14)].reset_index(drop=True)
        for idx in range(len(ldn)):
            row = ldn.iloc[idx]
            h, l, c = float(row["high"]), float(row["low"]), float(row["close"])
            if l < a_lo and c > a_lo:
                cands.append((pd.Timestamp(row["datetime"]).value, "buy", c, l - 0.15 * a_rng))
                break
            if h > a_hi and c < a_hi:
                cands.append((pd.Timestamp(row["datetime"]).value, "sell", c, h + 0.15 * a_rng))
                break

    out = {}
    for rr in rrs:
        trades = []
        for cur_ns, side, c, sl in cands:
            r = sim_trade_5m(l_highs, l_lows, l_times, cur_ns, side, c, sl, rr)
            if r is not None:
                trades.append((cur_ns, r))
        out[rr] = eval_trades(trades)
    return out


def main():
    rrs = [1.4, 1.6, 1.8, 2.0]
    print("=== DEEP RESEARCH SMC WEEK 1 (365 DAYS, 5M LIFECYCLE SIM) ===", flush=True)

    print("\n--- XAUUSDc: Unicorn (Breaker n FVG) ---", flush=True)
    for tf in ["15min", "1h"]:
        for align in [True, False]:
            res = run_zone_strategy("XAUUSDc", tf, "unicorn", rrs, buf_mult=0.5, align_macro=align)
            for rr, st in res.items():
                print(f"  tf={tf:5s} align={str(align):5s} rr={rr:.1f} | n={st['n']:3d} WR={st['wr']:5.1f}% PF={st['pf']:4.2f} DD={st['dd_r']:5.2f}R Net={st['net_r']:+6.2f}R (H1={st['h1']:+5.1f} H2={st['h2']:+5.1f})", flush=True)

    print("\n--- XAUUSDc: 2022 ICT Model (1H Sweep -> LTF FVG) ---", flush=True)
    for tf in ["5min", "15min"]:
        for align in [True, False]:
            res = run_2022_ict("XAUUSDc", tf, rrs, buf_mult=0.5, align_macro=align)
            for rr, st in res.items():
                print(f"  tf={tf:5s} align={str(align):5s} rr={rr:.1f} | n={st['n']:3d} WR={st['wr']:5.1f}% PF={st['pf']:4.2f} DD={st['dd_r']:5.2f}R Net={st['net_r']:+6.2f}R (H1={st['h1']:+5.1f} H2={st['h2']:+5.1f})", flush=True)

    print("\n--- XAUUSDc: AMD / Judas Swing (Asia Range -> London Sweep) ---", flush=True)
    for tf in ["5min", "15min"]:
        for mx in [2.5, 3.5, 4.5]:
            res = run_amd_judas("XAUUSDc", tf, [1.4, 1.6, 1.8], max_asia_atr=mx)
            for rr, st in res.items():
                print(f"  tf={tf:5s} maxAsia={mx:.1f} rr={rr:.1f} | n={st['n']:3d} WR={st['wr']:5.1f}% PF={st['pf']:4.2f} DD={st['dd_r']:5.2f}R Net={st['net_r']:+6.2f}R (H1={st['h1']:+5.1f} H2={st['h2']:+5.1f})", flush=True)

    print("\n--- BTCUSDc: BPR (Balanced Price Range) ---", flush=True)
    for tf in ["15min", "1h"]:
        for align in [True, False]:
            res = run_zone_strategy("BTCUSDc", tf, "bpr", rrs, buf_mult=0.5, align_macro=align)
            for rr, st in res.items():
                print(f"  tf={tf:5s} align={str(align):5s} rr={rr:.1f} | n={st['n']:3d} WR={st['wr']:5.1f}% PF={st['pf']:4.2f} DD={st['dd_r']:5.2f}R Net={st['net_r']:+6.2f}R (H1={st['h1']:+5.1f} H2={st['h2']:+5.1f})", flush=True)

    print("\n--- BTCUSDc: Unicorn (Breaker n FVG) ---", flush=True)
    for tf in ["15min", "1h"]:
        for align in [True, False]:
            res = run_zone_strategy("BTCUSDc", tf, "unicorn", rrs, buf_mult=0.5, align_macro=align)
            for rr, st in res.items():
                print(f"  tf={tf:5s} align={str(align):5s} rr={rr:.1f} | n={st['n']:3d} WR={st['wr']:5.1f}% PF={st['pf']:4.2f} DD={st['dd_r']:5.2f}R Net={st['net_r']:+6.2f}R (H1={st['h1']:+5.1f} H2={st['h2']:+5.1f})", flush=True)

    print("\n--- BTCUSDc: 2022 ICT Model (1H Sweep -> LTF FVG) ---", flush=True)
    for tf in ["5min", "15min"]:
        for align in [True, False]:
            res = run_2022_ict("BTCUSDc", tf, rrs, buf_mult=0.5, align_macro=align)
            for rr, st in res.items():
                print(f"  tf={tf:5s} align={str(align):5s} rr={rr:.1f} | n={st['n']:3d} WR={st['wr']:5.1f}% PF={st['pf']:4.2f} DD={st['dd_r']:5.2f}R Net={st['net_r']:+6.2f}R (H1={st['h1']:+5.1f} H2={st['h2']:+5.1f})", flush=True)


if __name__ == "__main__":
    main()

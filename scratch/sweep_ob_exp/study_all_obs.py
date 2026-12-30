import sys
from pathlib import Path
import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from app.indicators import atr
from app.smc_strategy import confirmed_swings, find_institutional_pois


def load_df(symbol: str, tf: str) -> pd.DataFrame:
    path = Path("data/ohlcv") / tf / symbol.upper() / "data.parquet"
    df = pd.read_parquet(path)
    df["datetime"] = pd.to_datetime(df["datetime"], utc=True)
    return df.sort_values("datetime").reset_index(drop=True)


def simulate_ob_touch(
    l_df: pd.DataFrame,
    l_times: np.ndarray,
    formed_at: pd.Timestamp,
    break_at: pd.Timestamp,
    side: str,
    lower: float,
    upper: float,
    atr_val: float,
    entry_mode: str = "edge",
    rr: float = 1.6,
    max_wait_hours: int = 48,
    max_hold_hours: int = 72,
):
    start_ns = pd.Timestamp(break_at).value
    end_wait_ns = start_ns + int(max_wait_hours * 3600 * 1e9)
    i0 = int(np.searchsorted(l_times, start_ns, side="right"))
    i1 = int(np.searchsorted(l_times, end_wait_ns, side="right"))
    if i0 >= len(l_df):
        return None

    if entry_mode == "edge":
        entry_px = upper if side == "buy" else lower
    else:
        entry_px = 0.5 * (lower + upper)

    buf = 0.25 * atr_val
    sl_px = (lower - buf) if side == "buy" else (upper + buf)
    risk = abs(entry_px - sl_px)
    if risk <= 1e-9:
        return None
    tp_px = (entry_px + rr * risk) if side == "buy" else (entry_px - rr * risk)

    highs = l_df["high"].to_numpy(float)
    lows = l_df["low"].to_numpy(float)

    fill_idx = None
    for idx in range(i0, min(i1, len(l_df))):
        if side == "buy":
            if lows[idx] <= entry_px:
                if lows[idx] <= sl_px:
                    return None
                fill_idx = idx
                break
        else:
            if highs[idx] >= entry_px:
                if highs[idx] >= sl_px:
                    return None
                fill_idx = idx
                break

    if fill_idx is None:
        return None

    end_hold_ns = int(l_times[fill_idx]) + int(max_hold_hours * 3600 * 1e9)
    i_end = int(np.searchsorted(l_times, end_hold_ns, side="right"))
    for idx in range(fill_idx + 1, min(i_end, len(l_df))):
        if side == "buy":
            if lows[idx] <= sl_px:
                return -1.0
            if highs[idx] >= tp_px:
                return rr
        else:
            if highs[idx] >= sl_px:
                return -1.0
            if lows[idx] <= tp_px:
                return rr
    return None


def analyze_symbol(symbol: str, tf: str = "1h", days: int = 365, swing_left: int = 2):
    s_df = load_df(symbol, tf)
    l_df = load_df(symbol, "5min")

    cutoff = s_df["datetime"].max() - pd.Timedelta(days=days)
    s_df = s_df[s_df["datetime"] >= cutoff - pd.Timedelta(days=15)].reset_index(drop=True)
    l_df = l_df[l_df["datetime"] >= cutoff - pd.Timedelta(days=15)].reset_index(drop=True)

    s_atr = atr(s_df, period=14).to_numpy(float)
    l_times = l_df["datetime"].astype("int64").to_numpy()

    opens = s_df["open"].to_numpy(float)
    highs = s_df["high"].to_numpy(float)
    lows = s_df["low"].to_numpy(float)
    closes = s_df["close"].to_numpy(float)
    dts = list(s_df["datetime"])

    swings = confirmed_swings(s_df, left=swing_left, right=swing_left)

    seen_obs = set()
    results = []

    for side in ("buy", "sell"):
        break_kind = "high" if side == "buy" else "low"
        rel_swings = [s for s in swings if s.kind == break_kind]
        processed_sw = set()
        sw_ptr = 0

        for b_idx in range(20, len(s_df) - 5):
            while sw_ptr < len(rel_swings) and rel_swings[sw_ptr].index + swing_left <= b_idx:
                sw_ptr += 1
            if sw_ptr == 0:
                continue
            bsw = rel_swings[sw_ptr - 1]
            if bsw.index in processed_sw:
                continue
            cl = closes[b_idx]
            if (side == "buy" and cl <= bsw.price) or (side == "sell" and cl >= bsw.price):
                continue
            processed_sw.add(bsw.index)
            if pd.Timestamp(dts[b_idx]) < cutoff:
                continue

            src_idx = None
            for j in range(b_idx - 1, bsw.index, -1):
                is_opp = (closes[j] < opens[j]) if side == "buy" else (closes[j] > opens[j])
                if is_opp:
                    src_idx = j
                    break
            if src_idx is None or src_idx < 10:
                continue

            key = (side, pd.Timestamp(dts[src_idx]))
            if key in seen_obs:
                continue
            seen_obs.add(key)

            local_atr = float(s_atr[b_idx]) if np.isfinite(s_atr[b_idx]) and s_atr[b_idx] > 0 else float(highs[b_idx] - lows[b_idx])
            max_body_atr = max(abs(closes[k] - opens[k]) / local_atr for k in range(src_idx + 1, b_idx + 1))
            has_fvg = False
            for k in range(max(0, src_idx), min(len(s_df) - 2, b_idx)):
                if side == "buy" and lows[k + 2] > highs[k] + 0.10 * local_atr:
                    has_fvg = True
                    break
                if side == "sell" and highs[k + 2] < lows[k] - 0.10 * local_atr:
                    has_fvg = True
                    break
            is_strong = bool(has_fvg or max_body_atr >= 1.05)
            if not is_strong:
                continue

            o_s, h_s, l_s, c_s = opens[src_idx], highs[src_idx], lows[src_idx], closes[src_idx]
            rng = max(h_s - l_s, 1e-9)
            if side == "buy":
                wick = min(o_s, c_s) - l_s
                prev_sweep = l_s < lows[src_idx - 1] and c_s > lows[src_idx - 1]
                lb5_min = float(np.min(lows[src_idx - 5 : src_idx]))
                lb5_sweep = l_s < lb5_min and c_s > lb5_min
                swing_sweep = any(
                    sw.kind == "low" and sw.index < src_idx - 1 and l_s < sw.price and c_s > sw.price
                    for sw in swings
                    if sw.index >= src_idx - 40
                )
            else:
                wick = h_s - max(o_s, c_s)
                prev_sweep = h_s > highs[src_idx - 1] and c_s < highs[src_idx - 1]
                lb5_max = float(np.max(highs[src_idx - 5 : src_idx]))
                lb5_sweep = h_s > lb5_max and c_s < lb5_max
                swing_sweep = any(
                    sw.kind == "high" and sw.index < src_idx - 1 and h_s > sw.price and c_s < sw.price
                    for sw in swings
                    if sw.index >= src_idx - 40
                )

            wick_ratio = wick / rng
            r_edge = simulate_ob_touch(
                l_df, l_times, dts[src_idx], dts[b_idx], side, lows[src_idx], highs[src_idx], local_atr, entry_mode="edge", rr=1.6
            )
            r_mid = simulate_ob_touch(
                l_df, l_times, dts[src_idx], dts[b_idx], side, lows[src_idx], highs[src_idx], local_atr, entry_mode="mid", rr=1.6
            )
            results.append({
                "prev_sweep": prev_sweep,
                "lb5_sweep": lb5_sweep,
                "swing_sweep": swing_sweep,
                "wick_ge_30": wick_ratio >= 0.30,
                "r_edge": r_edge,
                "r_mid": r_mid,
            })

    print(f"\n================ {symbol} | TF={tf} | Strong OBs={len(results)} ================")
    for mode_col, mode_name in [("r_edge", "Retest Edge (RR 1.6)"), ("r_mid", "Retest 50% Mid (RR 1.6)")]:
        valid = [r for r in results if r[mode_col] is not None]
        if not valid:
            continue
        print(f"  -- {mode_name} (Filled={len(valid)}) --")
        def show(name, grp):
            if not grp:
                print(f"    {name:24s}: n=  0")
                return
            vals = [x[mode_col] for x in grp]
            wins = [x for x in vals if x > 0]
            losses = [x for x in vals if x < 0]
            pf = sum(wins) / abs(sum(losses)) if losses else 99.0
            wr = 100.0 * len(wins) / len(vals)
            net = sum(vals)
            print(f"    {name:24s}: n={len(vals):3d} | WR={wr:5.1f}% | PF={pf:4.2f} | AvgR={net/len(vals):+5.2f}R | Net={net:+6.2f}R")

        show("ALL Strong OB", valid)
        for col in ["prev_sweep", "lb5_sweep", "swing_sweep", "wick_ge_30"]:
            show(f"{col} = TRUE", [r for r in valid if r[col]])
            show(f"{col} = FALSE", [r for r in valid if not r[col]])


if __name__ == "__main__":
    analyze_symbol("XAUUSDc", "1h", days=365, swing_left=2)
    analyze_symbol("BTCUSDc", "1h", days=365, swing_left=3)
    analyze_symbol("XAUUSDc", "15min", days=365, swing_left=2)
    analyze_symbol("BTCUSDc", "15min", days=365, swing_left=3)

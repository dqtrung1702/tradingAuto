import json
import sys
from pathlib import Path
import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from app.configs.symbol_profiles import SYMBOL_STRATEGY_PROFILES
from app.smc_strategy import confirmed_swings, find_institutional_pois


def load_setup_df(symbol: str, tf: str) -> pd.DataFrame:
    sym_dir = symbol.upper()
    path = Path("data/ohlcv") / tf / sym_dir / "data.parquet"
    df = pd.read_parquet(path)
    df["datetime"] = pd.to_datetime(df["datetime"], utc=True)
    return df.sort_values("datetime").reset_index(drop=True)


def match_ob_zone(
    setup_df: pd.DataFrame,
    entry_utc: pd.Timestamp,
    side: str,
    entry_px: float,
    sl_px: float,
    swing_left: int,
    ob_only: bool,
    composite_poi: bool,
):
    sub = setup_df[setup_df["datetime"] <= entry_utc - pd.Timedelta(hours=1)].tail(120).reset_index(drop=True)
    if len(sub) < 10:
        return None, None
    s_zone_win = sub.tail(80).reset_index(drop=True)
    eps = find_institutional_pois(
        s_zone_win,
        side,
        left=swing_left,
        strong_ob_only=True,
        composite_poi=composite_poi,
    )
    obs = [ep for ep in eps if ep.zone.kind == "order_block"]
    if not obs:
        return None, None
    best_ep = None
    best_dist = 1e18
    for ep in obs:
        z = ep.zone
        if z.lower <= entry_px <= z.upper:
            return s_zone_win, ep
        d = min(abs(entry_px - z.lower), abs(entry_px - z.upper))
        if d < best_dist:
            best_dist = d
            best_ep = ep
    return s_zone_win, best_ep


def classify_sweep(s_df: pd.DataFrame, formed_at: pd.Timestamp, side: str) -> dict:
    times = pd.to_datetime(s_df["datetime"], utc=True)
    idx_list = s_df.index[times == pd.Timestamp(formed_at, tz="UTC") if pd.Timestamp(formed_at).tzinfo is None else times == pd.Timestamp(formed_at)].tolist()
    if not idx_list:
        return {}
    idx = idx_list[0]
    if idx < 2:
        return {}

    o = float(s_df.loc[idx, "open"])
    h = float(s_df.loc[idx, "high"])
    l = float(s_df.loc[idx, "low"])
    c = float(s_df.loc[idx, "close"])
    rng = max(h - l, 1e-9)

    if side == "buy":
        wick = min(o, c) - l
        prev_lvl = float(s_df.loc[idx - 1, "low"])
        prev_sweep = l < prev_lvl and c > prev_lvl
        lb5_lvl = float(s_df.iloc[max(0, idx - 5):idx]["low"].min())
        lb5_sweep = l < lb5_lvl and c > lb5_lvl
        lb10_lvl = float(s_df.iloc[max(0, idx - 10):idx]["low"].min())
        lb10_sweep = l < lb10_lvl and c > lb10_lvl
    else:
        wick = h - max(o, c)
        prev_lvl = float(s_df.loc[idx - 1, "high"])
        prev_sweep = h > prev_lvl and c < prev_lvl
        lb5_lvl = float(s_df.iloc[max(0, idx - 5):idx]["high"].max())
        lb5_sweep = h > lb5_lvl and c < lb5_lvl
        lb10_lvl = float(s_df.iloc[max(0, idx - 10):idx]["high"].max())
        lb10_sweep = h > lb10_lvl and c < lb10_lvl

    swings = confirmed_swings(s_df.iloc[: idx + 1].reset_index(drop=True), left=2, right=2)
    swing_sweep = False
    for sw in swings:
        if sw.index >= idx - 1:
            continue
        if side == "buy" and sw.kind == "low":
            if l < sw.price and c > sw.price:
                swing_sweep = True
                break
        if side == "sell" and sw.kind == "high":
            if h > sw.price and c < sw.price:
                swing_sweep = True
                break

    cluster_sweep_5 = lb5_sweep
    if not cluster_sweep_5 and idx + 1 < len(s_df):
        h1 = float(s_df.loc[idx + 1, "high"])
        l1 = float(s_df.loc[idx + 1, "low"])
        c1 = float(s_df.loc[idx + 1, "close"])
        if side == "buy":
            cluster_sweep_5 = l1 < float(s_df.iloc[max(0, idx - 5):idx + 1]["low"].min()) and c1 > float(s_df.iloc[max(0, idx - 5):idx + 1]["low"].min())
        else:
            cluster_sweep_5 = h1 > float(s_df.iloc[max(0, idx - 5):idx + 1]["high"].max()) and c1 < float(s_df.iloc[max(0, idx - 5):idx + 1]["high"].max())

    wick_ratio = wick / rng
    return {
        "prev_sweep": prev_sweep,
        "lb5_sweep": lb5_sweep,
        "lb10_sweep": lb10_sweep,
        "swing_sweep": swing_sweep,
        "cluster_sweep_5": cluster_sweep_5,
        "wick_ratio": wick_ratio,
    }


def calc_stats(rows: list[dict]) -> dict:
    if not rows:
        return {"n": 0, "win_pct": 0.0, "pf": 0.0, "net_r": 0.0, "avg_r": 0.0}
    r_vals = [r["r_mult"] for r in rows]
    wins = [x for x in r_vals if x > 0]
    losses = [x for x in r_vals if x < 0]
    gross_win = sum(wins)
    gross_loss = abs(sum(losses))
    pf = gross_win / gross_loss if gross_loss > 0 else (99.0 if gross_win > 0 else 0.0)
    win_pct = 100.0 * sum(1 for x in r_vals if x > 0.05) / len(r_vals)
    net_r = sum(r_vals)
    return {
        "n": len(r_vals),
        "win_pct": win_pct,
        "pf": pf,
        "net_r": net_r,
        "avg_r": net_r / len(r_vals),
    }


def main():
    manifest = json.loads(Path("scratch/sweep_ob_exp/baseline_365d/run_20261221T065900Z_9810c681.json").read_text(encoding="utf-8"))
    trades = manifest["trades"]

    setup_dfs = {
        "XAUUSDc": load_setup_df("XAUUSDc", "1h"),
        "BTCUSDc": load_setup_df("BTCUSDc", "1h"),
    }

    records = []
    for t in trades:
        if t.get("note") != "order_block":
            continue
        sym = t["symbol"]
        prof = SYMBOL_STRATEGY_PROFILES[sym]
        entry_utc = pd.Timestamp(t["entry_utc"])
        s_df, ep = match_ob_zone(
            setup_dfs[sym],
            entry_utc,
            t["side"],
            float(t["entry"]),
            float(t["sl"]),
            prof.default_swing_left,
            prof.l1_ob_only,
            prof.l1_composite_poi,
        )
        if ep is None:
            continue
        feats = classify_sweep(s_df, ep.zone.formed_at, t["side"])
        if not feats:
            continue
        rec = {
            "symbol": sym,
            "flow_id": t["flow_id"],
            "side": t["side"],
            "entry_utc": entry_utc,
            "r_mult": float(t["r_mult"]),
            "outcome": t["outcome"],
            **feats,
        }
        records.append(rec)

    for sym, label in [("XAUUSDc", "XAUUSDc (X1)"), ("BTCUSDc", "BTCUSDc (B1 - OB trades)")]:
        sub = [r for r in records if r["symbol"] == sym]
        print(f"\n=== {label} | Total OB trades matched: {len(sub)} ===")
        st_all = calc_stats(sub)
        print(f"  ALL OB       : n={st_all['n']:3d} | Win%={st_all['win_pct']:5.1f}% | PF={st_all['pf']:4.2f} | AvgR={st_all['avg_r']:+5.2f}R | Net={st_all['net_r']:+6.2f}R")
        for key in ["prev_sweep", "lb5_sweep", "lb10_sweep", "swing_sweep", "cluster_sweep_5"]:
            g_true = [r for r in sub if r[key]]
            g_false = [r for r in sub if not r[key]]
            s1 = calc_stats(g_true)
            s0 = calc_stats(g_false)
            print(f"  [{key:15s} = TRUE ] n={s1['n']:3d} | Win%={s1['win_pct']:5.1f}% | PF={s1['pf']:4.2f} | AvgR={s1['avg_r']:+5.2f}R | Net={s1['net_r']:+6.2f}R")
            print(f"  [{key:15s} = FALSE] n={s0['n']:3d} | Win%={s0['win_pct']:5.1f}% | PF={s0['pf']:4.2f} | AvgR={s0['avg_r']:+5.2f}R | Net={s0['net_r']:+6.2f}R")
        for thr in [0.25, 0.35, 0.45]:
            g_true = [r for r in sub if r["wick_ratio"] >= thr]
            g_false = [r for r in sub if r["wick_ratio"] < thr]
            s1 = calc_stats(g_true)
            s0 = calc_stats(g_false)
            print(f"  [wick>={thr:.2f}      = TRUE ] n={s1['n']:3d} | Win%={s1['win_pct']:5.1f}% | PF={s1['pf']:4.2f} | AvgR={s1['avg_r']:+5.2f}R | Net={s1['net_r']:+6.2f}R")
            print(f"  [wick>={thr:.2f}      = FALSE] n={s0['n']:3d} | Win%={s0['win_pct']:5.1f}% | PF={s0['pf']:4.2f} | AvgR={s0['avg_r']:+5.2f}R | Net={s0['net_r']:+6.2f}R")


if __name__ == "__main__":
    main()

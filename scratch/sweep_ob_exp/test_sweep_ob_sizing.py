import json
import sys
from pathlib import Path
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from app.configs.symbol_profiles import SYMBOL_STRATEGY_PROFILES
from app.smc_strategy import confirmed_swings, find_institutional_pois


def load_setup_df(symbol: str, tf: str) -> pd.DataFrame:
    path = Path("data/ohlcv") / tf / symbol.upper() / "data.parquet"
    df = pd.read_parquet(path)
    df["datetime"] = pd.to_datetime(df["datetime"], utc=True)
    return df.sort_values("datetime").reset_index(drop=True)


def has_sweep_wick(frame: pd.DataFrame, formed_at: pd.Timestamp, side: str) -> bool:
    if frame.empty or "datetime" not in frame.columns:
        return False
    times = pd.to_datetime(frame["datetime"], utc=True)
    f_ts = pd.Timestamp(formed_at)
    if f_ts.tzinfo is None:
        f_ts = f_ts.tz_localize("UTC")
    matches = frame.index[times == f_ts].tolist()
    if not matches:
        return False
    idx = matches[0]
    if idx < 2:
        return False
    highs = frame["high"].to_numpy(float)
    lows = frame["low"].to_numpy(float)
    closes = frame["close"].to_numpy(float)
    h, l, c = highs[idx], lows[idx], closes[idx]
    if side == "buy":
        if l < lows[idx - 1] and c > lows[idx - 1]:
            return True
        lb5 = float(lows[max(0, idx - 5):idx].min())
        if l < lb5 and c > lb5:
            return True
    else:
        if h > highs[idx - 1] and c < highs[idx - 1]:
            return True
        hb5 = float(highs[max(0, idx - 5):idx].max())
        if h > hb5 and c < hb5:
            return True
    swings = confirmed_swings(frame.iloc[: idx + 1].reset_index(drop=True), left=2, right=2)
    for sw in swings:
        if sw.index >= idx - 1:
            continue
        if side == "buy" and sw.kind == "low" and l < sw.price and c > sw.price:
            return True
        if side == "sell" and sw.kind == "high" and h > sw.price and c < sw.price:
            return True
    return False


def tag_trades(trades: list[dict], cand_trades: list[dict]) -> list[dict]:
    cand_keys = {(t["flow_id"], t["entry_utc"], t["side"]) for t in cand_trades}
    out = []
    for t in trades:
        is_ob = t.get("note") == "order_block"
        is_sweep = is_ob and ((t["flow_id"], t["entry_utc"], t["side"]) in cand_keys)
        out.append({**t, "is_ob": is_ob, "is_sweep_ob": is_sweep})
    return out


def compute_metrics(trades: list[dict], sweep_mult: float, non_sweep_ob_mult: float = 1.0) -> dict:
    r_vals = []
    eq = 4000.0
    peak_eq = 4000.0
    max_dd_pct = 0.0
    eq_r = 0.0
    peak_r = 0.0
    max_dd_r = 0.0

    for t in sorted(trades, key=lambda x: x["exit_utc"]):
        mult = 1.0
        if t["is_sweep_ob"]:
            mult = sweep_mult
        elif t["is_ob"]:
            mult = non_sweep_ob_mult
        r = float(t["r_mult"]) * mult
        r_vals.append(r)

        eq_r += r
        if eq_r > peak_r:
            peak_r = eq_r
        dd_r = peak_r - eq_r
        if dd_r > max_dd_r:
            max_dd_r = dd_r

        eq = eq * (1.0 + 0.02 * r)
        if eq > peak_eq:
            peak_eq = eq
        dd_pct = 100.0 * (peak_eq - eq) / peak_eq if peak_eq > 0 else 0.0
        if dd_pct > max_dd_pct:
            max_dd_pct = dd_pct

    wins = [x for x in r_vals if x > 0]
    losses = [x for x in r_vals if x < 0]
    pf = sum(wins) / abs(sum(losses)) if losses else 99.0
    wr = 100.0 * sum(1 for x in r_vals if x > 0.05) / len(r_vals) if r_vals else 0.0
    net_r = sum(r_vals)
    ret_pct = 100.0 * (eq - 4000.0) / 4000.0
    return {
        "n": len(r_vals),
        "net_r": net_r,
        "pf": pf,
        "wr": wr,
        "max_dd_r": max_dd_r,
        "ret_pct": ret_pct,
        "max_dd_pct": max_dd_pct,
    }


def eval_suite(trades: list[dict], title: str):
    print(f"\n=== {title} (n={len(trades)}, SweepOB={sum(1 for t in trades if t['is_sweep_ob'])}) ===")
    sorted_t = sorted(trades, key=lambda x: x["entry_utc"])
    mid = len(sorted_t) // 2
    h1 = sorted_t[:mid]
    h2 = sorted_t[mid:]

    configs = [
        ("Baseline (1.00 / 1.00)", 1.00, 1.00),
        ("Boost 1.15x (1.15 / 1.00)", 1.15, 1.00),
        ("Boost 1.25x (1.25 / 1.00)", 1.25, 1.00),
        ("Boost 1.35x (1.35 / 1.00)", 1.35, 1.00),
        ("Boost 1.50x (1.50 / 1.00)", 1.50, 1.00),
        ("Split (1.25 / 0.85)", 1.25, 0.85),
    ]
    print(f"  {'Phuong an':28s} | {'NetR':>8s} | {'PF':>5s} | {'MaxDDR':>7s} | {'Ret%':>7s} | {'DD%':>6s} | {'H1 NetR':>8s} | {'H2 NetR':>8s}")
    print("  " + "-" * 96)
    for name, sm, nsm in configs:
        m_all = compute_metrics(trades, sm, nsm)
        m_h1 = compute_metrics(h1, sm, nsm)
        m_h2 = compute_metrics(h2, sm, nsm)
        print(
            f"  {name:28s} | {m_all['net_r']:+7.2f}R | {m_all['pf']:5.2f} | {m_all['max_dd_r']:6.2f}R | "
            f"{m_all['ret_pct']:+6.1f}% | {m_all['max_dd_pct']:5.1f}% | {m_h1['net_r']:+7.2f}R | {m_h2['net_r']:+7.2f}R"
        )


def main():
    base = json.loads(Path("scratch/sweep_ob_exp/baseline_365d/run_20261221T065900Z_9810c681.json").read_text(encoding="utf-8"))["trades"]
    cand = json.loads(Path("scratch/sweep_ob_exp/candidate_sweep_ob/run_20261221T070238Z_9810c681.json").read_text(encoding="utf-8"))["trades"]
    tagged = tag_trades(base, cand)

    eval_suite([t for t in tagged if t["flow_id"] == "X1"], "X1 (XAUUSDc)")
    eval_suite([t for t in tagged if t["flow_id"] == "B1"], "B1 (BTCUSDc)")
    eval_suite(tagged, "X1 + B1 Combined")


if __name__ == "__main__":
    main()

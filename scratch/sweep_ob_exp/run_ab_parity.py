import sys
from pathlib import Path
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import app.smc_strategy as smc_strat
import scripts.backtest_live_parity as blp

_orig_find_institutional_pois = smc_strat.find_institutional_pois


def _has_sweep_wick(frame: pd.DataFrame, formed_at: pd.Timestamp, side: str) -> bool:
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

    h = highs[idx]
    l = lows[idx]
    c = closes[idx]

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

    swings = smc_strat.confirmed_swings(frame.iloc[: idx + 1].reset_index(drop=True), left=2, right=2)
    for sw in swings:
        if sw.index >= idx - 1:
            continue
        if side == "buy" and sw.kind == "low" and l < sw.price and c > sw.price:
            return True
        if side == "sell" and sw.kind == "high" and h > sw.price and c < sw.price:
            return True
    return False


def _filtered_find_institutional_pois(frame: pd.DataFrame, side, left: int = 2, **kwargs):
    eps = _orig_find_institutional_pois(frame, side, left=left, **kwargs)
    out = []
    for ep in eps:
        if ep.zone.kind == "order_block":
            if not _has_sweep_wick(frame, ep.zone.formed_at, side):
                continue
        out.append(ep)
    return out


smc_strat.find_institutional_pois = _filtered_find_institutional_pois
blp.find_institutional_pois = _filtered_find_institutional_pois


if __name__ == "__main__":
    sys.argv = [
        "scripts/backtest_live_parity.py",
        "--flows",
        "X1,B1",
        "--days",
        "365",
        "--manifest-dir",
        "scratch/sweep_ob_exp/candidate_sweep_ob",
    ]
    blp.main()

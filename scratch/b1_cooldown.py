import json
import sys
from pathlib import Path
from types import SimpleNamespace as NS

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
from portfolio_replay import replay_portfolio

d = json.load(open(next((ROOT / "scratch" / "sweep_runs" / "rr1.6").glob("run_*.json")), encoding="utf-8"))
raw = d["trades"]


def mk(x):
    y = dict(x)
    y["entry_utc"] = pd.Timestamp(x["entry_utc"]).tz_convert("UTC")
    y["exit_utc"] = pd.Timestamp(x["exit_utc"]).tz_convert("UTC")
    return NS(**y)


trs = [mk(x) for x in raw]
mid = pd.Timestamp(sorted(t.entry_utc for t in trs)[len(trs) // 2])


def st(rs):
    w = sum(r for r in rs if r > 0)
    l = -sum(r for r in rs if r < 0)
    return len(rs), round(sum(rs), 2), round(w / l if l else 9, 2)


print("CD_h | acc n/Net/PF | rej n/Net/PF | H1 net | H2 net | Equity | MaxDD% | tick acc")
for cd in [0, 1, 2, 3, 4, 6, 8]:
    r = replay_portfolio(trs, btc_sl_cooldown_hours=cd)
    ar = [float(t.r_mult) for t in r.accepted]
    rj = [float(t.r_mult) for t, _ in r.rejected]
    h1 = sum(float(t.r_mult) for t in r.accepted if t.entry_utc < mid)
    h2 = sum(float(t.r_mult) for t in r.accepted if t.entry_utc >= mid)
    tk = st([float(t.r_mult) for t in r.accepted if t.tick_exact])
    print(cd, st(ar), st(rj), round(h1, 1), round(h2, 1), round(r.final_equity), round(r.max_drawdown_pct, 1), tk)
rej = replay_portfolio(trs, btc_sl_cooldown_hours=4).rejected
rows = [(t.entry_utc, t.side, t.outcome, round(float(t.r_mult), 2), why) for t, why in rej]
for x in rows:
    print(x)

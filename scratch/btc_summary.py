import glob
import json
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace as NS

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
from portfolio_replay import replay_portfolio

f = sorted(glob.glob(str(ROOT / "scratch" / "btc_all" / "run_*.json")))[0]
d = json.load(open(f, encoding="utf-8"))
df = pd.DataFrame(d["trades"])
df["entry_utc"] = pd.to_datetime(df["entry_utc"], utc=True)
mid = pd.Timestamp("2026-07-01", tz="UTC")


def st(x):
    if len(x) == 0:
        return (0, 0.0, 0.0, 0.0, 0.0)
    r = x["r_mult"]
    w = r[r > 0].sum()
    l = -r[r < 0].sum()
    eq = r.cumsum()
    dd = (eq.cummax() - eq).max()
    return (len(x), round(float(r.sum()), 2), round(float(w / l) if l else 9.9, 2), round(float((r > 0).mean() * 100), 1), round(float(dd), 2))


print("=== PER-FLOW (n, NetR, PF, WR%, MaxDD_R) ===")
for fid in sorted(df["flow_id"].unique()):
    g = df[df["flow_id"] == fid].sort_values("entry_utc")
    print(f"{fid}: ALL={st(g)} | H1={st(g[g.entry_utc < mid])} | H2={st(g[g.entry_utc >= mid])} | TICK={st(g[g.tick_exact == True])}")

def mk(x):
    y = dict(x)
    y["entry_utc"] = pd.Timestamp(x["entry_utc"]).tz_convert("UTC")
    y["exit_utc"] = pd.Timestamp(x["exit_utc"]).tz_convert("UTC")
    return NS(**y)

for subset_name, keep in [("ALL_6", {"B1","B3","B6","B7","B8","B9"}), ("NO_B7", {"B1","B3","B6","B8","B9"}), ("B8_B9_ONLY", {"B8","B9"}), ("B1_B8_B9", {"B1","B8","B9"})]:
    trs = [mk(x) for x in d["trades"] if x["flow_id"] in keep]
    rep = replay_portfolio(trs)
    print(f"PORTFOLIO {subset_name}: acc={len(rep.accepted)} NetR={rep.net_r_accepted:.2f} Eq={rep.final_equity:.0f} MaxDD%={rep.max_drawdown_pct:.1f}% PeakOpen={rep.peak_open}")

con = sqlite3.connect(str(ROOT / "data" / "paper_trading.sqlite3"))
for tbl in [r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]:
    if "auto" in tbl or "flow" in tbl or "trade" in tbl:
        cols = [c[1] for c in con.execute(f"PRAGMA table_info({tbl})").fetchall()]
        print("TABLE", tbl, cols[:12])
print("AUTO_STATE:", con.execute("SELECT symbol, enable_luong_1, l1_live_mode, enable_luong_2, l2_live_mode FROM paper_symbol_auto_state WHERE symbol LIKE '%BTC%'").fetchall())
print("EXP_FLOWS:", con.execute("SELECT flow_id, enabled, live_mode FROM experimental_flow_configs WHERE symbol LIKE '%BTC%'").fetchall())

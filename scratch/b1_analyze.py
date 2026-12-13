import json, glob, os
import pandas as pd

rows = []
for f in sorted(glob.glob("scratch/sweep_runs/rr*/run_*.json")):
    rr = float(os.path.basename(os.path.dirname(f))[2:])
    d = json.load(open(f, encoding="utf-8"))
    t = pd.DataFrame(d["trades"])
    if rr == 1.2:
        print(t.columns.tolist())
    rcol = [c for c in t.columns if c in ("r_mult", "r", "net_r")][0]
    tcol = [c for c in t.columns if "entry" in c and ("time" in c or "utc" in c)][0]
    t[tcol] = pd.to_datetime(t[tcol], utc=True)
    t = t.sort_values(tcol).reset_index(drop=True)
    mid = len(t) // 2

    def stats(x):
        r = x[rcol]
        w = r[r > 0].sum(); l = -r[r < 0].sum()
        eq = r.cumsum()
        dd = (eq.cummax() - eq).max()
        return len(x), round(r.sum(), 2), round(w / l if l else 9, 2), round((r > 0).mean() * 100, 1), round(dd, 2)

    full = stats(t)
    h1 = stats(t.iloc[:mid]); h2 = stats(t.iloc[mid:])
    tk = [c for c in t.columns if "tick" in c]
    tkc = tk[0] if tk else None
    tick = stats(t[t[tkc] == True]) if tkc else None
    rows.append((rr, full, h1, h2, tick))
for r in rows:
    print(r)

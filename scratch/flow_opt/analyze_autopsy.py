import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

p = Path(sys.argv[1])
d = json.loads(p.read_text(encoding="utf-8"))
df = pd.DataFrame(d["trades_enriched"])
df["entry_utc"] = pd.to_datetime(df["entry_utc"], utc=True)


def st(g):
    r = g["r_mult"].astype(float)
    w = r[r > 0].sum()
    l = -r[r < 0].sum()
    pf = w / l if l > 1e-9 else 99.0
    eq = r.cumsum()
    dd = float((eq.cummax() - eq).max()) if len(eq) else 0.0
    return pd.Series({"n": len(g), "net": round(r.sum(), 2), "pf": round(pf, 2), "exp": round(r.mean(), 3), "dd": round(dd, 2)})


pd.set_option("display.width", 250)
pd.set_option("display.max_rows", 500)
print("=== FLOW x SIDE ===")
print(df.groupby(["flow_id", "side"]).apply(st).unstack("side"))
print("\n=== SYMBOL x SIDE ===")
print(df.groupby(["symbol", "side"]).apply(st))
df["wf"] = np.where(df["entry_utc"] < pd.Timestamp("2026-10-31", tz="UTC"), "H1", "H2")
print("\n=== FLOW x WF (split 31/10) ===")
print(df.groupby(["flow_id", "wf"]).apply(st).unstack("wf"))
sl = df[df["outcome"].str.upper() == "SL"]
print("\n=== SL PATHOLOGY per FLOW ===")
print(pd.crosstab(sl["flow_id"], sl["sl_pathology"], margins=True))
print("\n=== FLOW x SESSION ===")
print(df.groupby(["flow_id", "session_utc"]).apply(st)[["n", "net", "pf"]].unstack("session_utc"))
print("\n=== MFE distribution per flow (all trades) ===")
print(df.groupby("flow_id")["mfe_r"].describe(percentiles=[0.25, 0.5, 0.75])[["count", "25%", "50%", "75%"]])
print("\n=== Lifecycle per flow ===")
df["lc"] = df["lifecycle_stage"].str.replace(r"Ext\d.*", "Ext", regex=True)
print(df.groupby(["flow_id", "outcome"]).apply(st)[["n", "net"]].unstack("outcome"))

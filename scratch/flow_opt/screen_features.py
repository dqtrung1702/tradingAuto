import sys

import numpy as np
import pandas as pd

FAM = {
    "B1": "ob", "X1": "ob", "G1": "ob", "J1": "ob",
    "X5": "sfp", "X6": "sfp", "E1": "sfp",
    "X4": "breaker", "B3": "breaker",
    "X2": "liq_bo", "B6": "liq_bo", "E2": "liq_bo", "G2": "liq_bo", "O2": "liq_bo",
    "X3": "liq_flip", "B7": "liq_flip", "E3": "liq_flip",
    "X7": "ema", "B2": "ema", "X8": "range_bo", "B4": "v_rev", "O1": "v_rev", "B5": "div", "T1": "div",
}

df = pd.read_json(sys.argv[1])
df["entry_utc"] = pd.to_datetime(df["entry_utc"], utc=True)
df["fam"] = df["flow_id"].map(FAM)
df["wf"] = np.where(df["entry_utc"] < pd.Timestamp("2026-10-31", tz="UTC"), "H1", "H2")
pd.set_option("display.width", 250)
pd.set_option("display.max_rows", 400)


def st(g):
    r = g["r_mult"].astype(float)
    w = r[r > 0].sum()
    l = -r[r < 0].sum()
    return pd.Series({"n": len(g), "net": round(r.sum(), 2), "exp": round(r.mean(), 3), "pf": round(w / l, 2) if l > 0 else 99.0})


df["room_b"] = pd.cut(df["ob_room_r"].replace(np.inf, 99), [-1, 0.5, 0.9, 1.2, 1.6, 2.5, 100], labels=["<0.5", "0.5-0.9", "0.9-1.2", "1.2-1.6", "1.6-2.5", ">2.5/none"])
df["pd_b"] = pd.cut(df["pd_pos"], [-1, 0.25, 0.5, 0.75, 0.9, 2], labels=["<.25", ".25-.5", ".5-.75", ".75-.9", ">.9"])
df["str_b"] = pd.cut(df["stretch_1h"], [-99, -1, 0, 1, 2, 3, 99], labels=["<-1", "-1-0", "0-1", "1-2", "2-3", ">3"])

for col in ("room_b", "pd_b", "str_b", "macro4h", "setup1h"):
    print(f"\n######## {col} (ALL) ########")
    print(df.groupby(col, observed=True).apply(st).to_string())
    print(df.groupby([col, "wf"], observed=True).apply(st)[["n", "exp"]].unstack("wf").to_string())
    print(df.groupby(["fam", col], observed=True).apply(st)[["n", "net", "exp"]].unstack(col).to_string())

sl = df[df["outcome"].str.upper() == "SL"]
print("\n######## SL pathology vs features (medians) ########")
print(sl.groupby("sl_pathology")[["ob_room_r", "pd_pos", "stretch_1h"]].median().to_string())
print(pd.crosstab(sl["sl_pathology"], sl["macro4h"]))

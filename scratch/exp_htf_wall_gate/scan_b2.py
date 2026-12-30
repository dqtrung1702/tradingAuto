import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd
from app.indicators import atr

data = json.loads(Path("scratch/autopsy_runs/run_20261222T015646Z_7cbeb137.json").read_text(encoding="utf-8"))
b2 = data["trades"]

h1_df = pd.read_parquet("data/ohlcv/1h/BTCUSDC/data.parquet")
h1_df["datetime"] = pd.to_datetime(h1_df["datetime"], utc=True)

feats = []
for t in b2:
    dt = pd.Timestamp(t["entry_utc"])
    side = str(t["side"]).lower()
    entry = float(t["entry"])
    s1 = h1_df[h1_df["datetime"] + pd.Timedelta(hours=1) <= dt].tail(120).reset_index(drop=True)
    e21 = float(s1["close"].astype(float).ewm(span=21, adjust=False).mean().iloc[-1])
    a1 = float(atr(s1, 14).iloc[-1])
    st1h = ((e21 - entry) / a1) if side == "sell" else ((entry - e21) / a1)
    feats.append({"dt": t["entry_utc"][5:16], "hr": dt.hour, "side": side, "r": float(t["r_mult"]), "st1h": st1h})

def eval_f(name, pred):
    kept = [f for f in feats if not pred(f)]
    rej = [f for f in feats if pred(f)]
    base = sum(f["r"] for f in feats)
    kn = sum(f["r"] for f in kept)
    rn = sum(f["r"] for f in rej)
    sl = sum(1 for f in rej if f["r"] < 0)
    w = sum(1 for f in rej if f["r"] > 0)
    h1 = sum(f["r"] for f in kept[:len(kept)//2])
    h2 = sum(f["r"] for f in kept[len(kept)//2:])
    print(f"{name:35s} | n={len(kept):2d}/33 | Net={kn:+6.2f}R (d={kn-base:+5.2f}R) | Rej={len(rej):2d} (SL={sl},W={w},Net={rn:+5.2f}R) | H1={h1:+5.2f} H2={h2:+5.2f}")

print("=== B2: Late Session (hr >= 15) & st1h > th ===")
for hr in [13, 15, 16]:
    for th in [1.2, 1.4, 1.5, 1.6, 1.8, 2.0]:
        eval_f(f"hr>={hr} & st1h>{th:.1f}", lambda f, h=hr, s=th: f["hr"] >= h and f["st1h"] > s)

print("\n=== B2: Global st1h > th (24/7) ===")
for th in [1.4, 1.6, 1.8, 2.0, 2.2, 2.4]:
    eval_f(f"all_hrs & st1h>{th:.1f}", lambda f, s=th: f["st1h"] > s)

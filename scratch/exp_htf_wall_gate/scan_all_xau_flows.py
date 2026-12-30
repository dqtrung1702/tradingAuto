import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd
from app.indicators import atr
from app.map_plan_archive import MapPlanArchiveIndex

data = json.loads(Path("scratch/autopsy_runs/run_20261222T011411Z_082d5d28.json").read_text(encoding="utf-8"))
trades = data["trades"]

h1_df = pd.read_parquet("data/ohlcv/1h/XAUUSDC/data.parquet")
h1_df["datetime"] = pd.to_datetime(h1_df["datetime"], utc=True)
h4_df = pd.read_parquet("data/ohlcv/4h/XAUUSDC/data.parquet")
h4_df["datetime"] = pd.to_datetime(h4_df["datetime"], utc=True)
arch = MapPlanArchiveIndex("XAUUSDc", archive_dir=Path("data/map_plan_history"))

feats = []
for t in trades:
    dt = pd.Timestamp(t["entry_utc"])
    side = str(t["side"]).lower()
    entry = float(t["entry"])
    risk = float(t["risk"])
    s1 = h1_df[h1_df["datetime"] + pd.Timedelta(hours=1) <= dt].tail(120).reset_index(drop=True)
    s4 = h4_df[h4_df["datetime"] + pd.Timedelta(hours=4) <= dt].tail(120).reset_index(drop=True)
    e21_1h = float(s1["close"].astype(float).ewm(span=21, adjust=False).mean().iloc[-1])
    atr_1h = float(atr(s1, 14).iloc[-1])
    st_1h = ((e21_1h - entry) / atr_1h) if side == "sell" else ((entry - e21_1h) / atr_1h)
    dr4_hi = float(s4["high"].tail(42).max())
    dr4_lo = float(s4["low"].tail(42).min())
    rm4h_r = ((entry - dr4_lo) / risk) if side == "sell" else ((dr4_hi - entry) / risk)
    pools = arch.get_pools_at(dt, htf_frame=s1) or []
    opp_side = "sell" if side == "buy" else "buy"
    wall_r = 99.0
    for p in pools:
        if p.side != opp_side:
            continue
        sc = float(getattr(p, "score", 0.0) or 0.0)
        tc = int(getattr(p, "touch_count", 1) or 1)
        if (sc >= 3.8 or tc >= 3) or str(p.kind).lower() in ("pmh", "pml", "pwh", "pwl"):
            dist = (float(p.price) - entry) if side == "buy" else (entry - float(p.price))
            if dist > 0 and dist / risk < wall_r:
                wall_r = dist / risk
    feats.append({
        "flow": t["flow_id"],
        "r": float(t["r_mult"]),
        "hr": dt.hour,
        "st1h": st_1h,
        "rm4h_r": rm4h_r,
        "wall_r": wall_r,
        "dt": t["entry_utc"][5:16],
        "side": side,
    })

print("=== EFFECT OF (hr >= 15 AND st1h > 1.5) BY FLOW ===")
for fid in sorted(set(f["flow"] for f in feats)):
    sub = [f for f in feats if f["flow"] == fid]
    rej = [f for f in sub if f["hr"] >= 15 and f["st1h"] > 1.5]
    if rej:
        sl = sum(1 for f in rej if f["r"] < 0)
        w = sum(1 for f in rej if f["r"] > 0)
        rn = sum(f["r"] for f in rej)
        print(f"  {fid:3s} (n={len(sub):2d}) | rej={len(rej):2d} (SL={sl}, W={w}, RejNet={rn:+5.2f}R) -> Gain={-rn:+5.2f}R | details={[(f['dt'], f['side'], round(f['r'],2), round(f['st1h'],2)) for f in rej]}")
    else:
        print(f"  {fid:3s} (n={len(sub):2d}) | rej= 0")

print("\n=== EFFECT OF (hr >= 15 AND (wall_r < 0.8 OR rm4h_r < 0.8)) BY FLOW ===")
for fid in sorted(set(f["flow"] for f in feats)):
    sub = [f for f in feats if f["flow"] == fid]
    rej = [f for f in sub if f["hr"] >= 15 and (f["wall_r"] < 0.8 or f["rm4h_r"] < 0.8)]
    if rej:
        sl = sum(1 for f in rej if f["r"] < 0)
        w = sum(1 for f in rej if f["r"] > 0)
        rn = sum(f["r"] for f in rej)
        print(f"  {fid:3s} (n={len(sub):2d}) | rej={len(rej):2d} (SL={sl}, W={w}, RejNet={rn:+5.2f}R) -> Gain={-rn:+5.2f}R | details={[(f['dt'], f['side'], round(f['r'],2), round(f['wall_r'],2), round(f['rm4h_r'],2)) for f in rej]}")

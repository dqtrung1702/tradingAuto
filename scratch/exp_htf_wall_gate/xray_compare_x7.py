import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np
import pandas as pd
from app.indicators import atr
from app.map_plan_archive import MapPlanArchiveIndex

data = json.loads(Path("scratch/autopsy_runs/run_20261222T011411Z_082d5d28.json").read_text(encoding="utf-8"))
x7 = [t for t in data["trades"] if t["flow_id"] == "X7"]

h1_df = pd.read_parquet("data/ohlcv/1h/XAUUSDC/data.parquet")
h1_df["datetime"] = pd.to_datetime(h1_df["datetime"], utc=True)
h4_df = pd.read_parquet("data/ohlcv/4h/XAUUSDC/data.parquet")
h4_df["datetime"] = pd.to_datetime(h4_df["datetime"], utc=True)
m15_df = pd.read_parquet("data/ohlcv/15min/XAUUSDC/data.parquet")
m15_df["datetime"] = pd.to_datetime(m15_df["datetime"], utc=True)

arch = MapPlanArchiveIndex("XAUUSDc", archive_dir=Path("data/map_plan_history"))

def rsi_last(closes, period=14):
    d = closes.diff()
    up = d.clip(lower=0.0).ewm(alpha=1/period, adjust=False).mean()
    dn = (-d.clip(upper=0.0)).ewm(alpha=1/period, adjust=False).mean()
    rs = up / dn.replace(0, np.nan)
    return float((100.0 - 100.0 / (1.0 + rs)).iloc[-1])

rows = []
for t in x7:
    dt = pd.Timestamp(t["entry_utc"])
    side = str(t["side"]).lower()
    entry = float(t["entry"])
    risk = float(t["risk"])

    s1 = h1_df[h1_df["datetime"] + pd.Timedelta(hours=1) <= dt].tail(120).reset_index(drop=True)
    s4 = h4_df[h4_df["datetime"] + pd.Timedelta(hours=4) <= dt].tail(120).reset_index(drop=True)
    s15 = m15_df[m15_df["datetime"] + pd.Timedelta(minutes=15) <= dt].tail(120).reset_index(drop=True)

    e21_1h = float(s1["close"].astype(float).ewm(span=21, adjust=False).mean().iloc[-1])
    atr_1h = float(atr(s1, 14).iloc[-1])
    e21_4h = float(s4["close"].astype(float).ewm(span=21, adjust=False).mean().iloc[-1])
    atr_4h = float(atr(s4, 14).iloc[-1])

    st_1h = ((e21_1h - entry) / atr_1h) if side == "sell" else ((entry - e21_1h) / atr_1h)
    st_4h = ((e21_4h - entry) / atr_4h) if side == "sell" else ((entry - e21_4h) / atr_4h)

    dr4_hi = float(s4["high"].tail(42).max())
    dr4_lo = float(s4["low"].tail(42).min())
    pos_4h = (entry - dr4_lo) / max(1e-9, dr4_hi - dr4_lo)
    room_4h_r = ((entry - dr4_lo) / risk) if side == "sell" else ((dr4_hi - entry) / risk)

    dr1_hi = float(s1["high"].tail(24).max())
    dr1_lo = float(s1["low"].tail(24).min())
    pos_1h = (entry - dr1_lo) / max(1e-9, dr1_hi - dr1_lo)

    r15 = rsi_last(s15["close"].astype(float))
    r1h = rsi_last(s1["close"].astype(float))

    pools = arch.get_pools_at(dt, htf_frame=s1) or []
    opp_side = "sell" if side == "buy" else "buy"
    best_wall_r = 99.0
    best_wall_lbl = "-"
    for p in pools:
        if p.side != opp_side:
            continue
        sc = float(getattr(p, "score", 0.0) or 0.0)
        tc = int(getattr(p, "touch_count", 1) or 1)
        if sc >= 3.8 or tc >= 3 or str(p.kind).lower() in ("pmh", "pml", "pwh", "pwl"):
            dist = (float(p.price) - entry) if side == "buy" else (entry - float(p.price))
            if dist > 0 and dist / risk < best_wall_r:
                best_wall_r = dist / risk
                best_wall_lbl = f"{p.kind}@{p.price:.1f}(sc={sc},tc={tc})"

    rows.append({
        "dt": t["entry_utc"][5:16],
        "hr": dt.hour,
        "side": side,
        "r": round(float(t["r_mult"]), 2),
        "st1h": round(st_1h, 2),
        "st4h": round(st_4h, 2),
        "pos4h": round(pos_4h, 2),
        "pos1h": round(pos_1h, 2),
        "rm4hR": round(room_4h_r, 2),
        "rsi15": round(r15, 1),
        "rsi1h": round(r1h, 1),
        "wallR": round(best_wall_r, 2) if best_wall_r < 90 else 9.99,
        "wall": best_wall_lbl,
    })

df = pd.DataFrame(rows)
print(df.sort_values("r").to_string(index=False))

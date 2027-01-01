import sys
sys.path.insert(0, ".")
import bisect
import glob
import json
import pandas as pd
import numpy as np
from app.ohlcv_store import ParquetOHLCVStore
from app.indicators import atr, ema, rsi
from app.smc_strategy import (
    find_silver_bullet_zones,
    find_order_blocks,
)
from scripts.backtest_live_parity import TIMEFRAMES

mpath = sorted(glob.glob("scratch/x11_1y/run_*.json"))[-1]
with open(mpath, encoding="utf-8") as f:
    man = json.load(f)
trades = [t for t in man.get("trades", []) if t.get("flow_id") == "X11" and t.get("outcome") != "OPEN"]

st = ParquetOHLCVStore("data/ohlcv")
t_df = st.load_frame("5min", "XAUUSDc").sort_values("datetime").reset_index(drop=True)
s_df = st.load_frame("1h", "XAUUSDc").sort_values("datetime").reset_index(drop=True)
m_df = st.load_frame("4h", "XAUUSDc").sort_values("datetime").reset_index(drop=True)
t_cls = pd.to_datetime(t_df["datetime"], utc=True) + TIMEFRAMES["5min"]
s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + TIMEFRAMES["1h"]).tolist()
m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + TIMEFRAMES["4h"]).tolist()
t_atr = atr(t_df, 14).to_numpy(float)
t_rsi = rsi(t_df["close"], 14).to_numpy(float)
s_atr = atr(s_df, 14).to_numpy(float)
s_e21 = ema(s_df["close"], 21).to_numpy(float)

rows = []
for tr in trades:
    bc = pd.to_datetime(tr["entry_utc"], utc=True)
    i = int(t_cls.searchsorted(bc, side="right")) - 1
    idx_s = bisect.bisect_right(s_cls, bc)
    idx_m = bisect.bisect_right(m_cls, bc)
    t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
    s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
    m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
    side = tr["side"]
    zones, kz, _ = find_silver_bullet_zones(
        t_sub, s_sub, side, bar_close_utc=bc, trigger_delta=TIMEFRAMES["5min"], swing_left=2, disp_mult=0.45
    )
    z = zones[-1] if zones else None
    cur_atr = float(t_atr[i])
    last_c = float(t_df.iloc[i]["close"])
    chase = ((last_c - z.upper) / cur_atr if side == "buy" else (z.lower - last_c) / cur_atr) if z else float("nan")
    fvg_age = int((pd.to_datetime(t_df.iloc[i]["datetime"], utc=True) - pd.to_datetime(z.formed_at, utc=True)).total_seconds() // 300) if z else -1
    r5 = float(t_rsi[i])
    fav_rsi5 = r5 if side == "sell" else (100.0 - r5)
    win_1h = s_sub.tail(24)
    dr1h = (last_c - float(win_1h["low"].min())) / max(1e-9, float(win_1h["high"].max()) - float(win_1h["low"].min()))
    fav_dr1h = dr1h if side == "sell" else (1.0 - dr1h)
    win_4h = m_sub.tail(24)
    dr4h = (last_c - float(win_4h["low"].min())) / max(1e-9, float(win_4h["high"].max()) - float(win_4h["low"].min()))
    fav_dr4h = dr4h if side == "sell" else (1.0 - dr4h)
    ep = float(tr["entry"])
    risk = abs(ep - float(tr["sl"]))
    opp_side = "buy" if side == "sell" else "sell"
    opp_obs_1h = find_order_blocks(s_sub, opp_side)
    min_ob_room = 99.0
    for ob in opp_obs_1h:
        if side == "sell" and ob.upper < ep:
            min_ob_room = min(min_ob_room, (ep - ob.upper) / max(1e-9, risk))
        elif side == "buy" and ob.lower > ep:
            min_ob_room = min(min_ob_room, (ob.lower - ep) / max(1e-9, risk))
    bar_low = float(t_df.iloc[i]["low"])
    bar_high = float(t_df.iloc[i]["high"])
    day_lo = float(t_sub.tail(144)["low"].min())
    day_hi = float(t_sub.tail(144)["high"].max())
    room_day_ext_r = ((ep - day_lo) / risk) if side == "sell" else ((day_hi - ep) / risk)
    rows.append({
        "dt": bc.strftime("%Y-%m-%d %H:%M"),
        "side": side,
        "r": round(float(tr["r_mult"]), 2),
        "chase": round(chase, 2),
        "age": fvg_age,
        "fav_rsi5": round(fav_rsi5, 1),
        "fav_dr1h": round(fav_dr1h, 2),
        "fav_dr4h": round(fav_dr4h, 2),
        "ob1h_r": round(min_ob_room, 2) if min_ob_room < 90 else 9.99,
        "day_ext_r": round(room_day_ext_r, 2),
    })

rdf = pd.DataFrame(rows)
print("=== LAST 10 TRADES ===")
print(rdf.tail(10).to_string(index=False))

def check_both(name, fn):
    h1 = rdf[rdf["dt"] < "2026-07-01"]
    h2 = rdf[rdf["dt"] >= "2026-07-01"]
    parts = []
    for lbl, sub in [("ALL", rdf), ("H1", h1), ("H2", h2)]:
        m = fn(sub)
        k, rj = sub[m], sub[~m]
        kw = k[k["r"] > 0]["r"].sum()
        kl = abs(k[k["r"] < 0]["r"].sum())
        kpf = kw / kl if kl > 0 else 99.0
        rj_net = rj["r"].sum()
        rj_exp = rj_net / len(rj) if len(rj) else 0.0
        parts.append(f"{lbl}: n={len(k):2d} Net={k['r'].sum():+6.2f}R PF={kpf:4.2f} (Rej={len(rj):2d}, {rj_net:+5.2f}R, Exp={rj_exp:+.2f})")
    print(f"{name:22s} | " + " | ".join(parts))

print("\n=== FULL / H1 / H2 COMPARISON ===")
check_both("BASELINE", lambda d: pd.Series(True, index=d.index))
for c in (1.50, 1.65, 1.75, 1.85):
    check_both(f"chase <= {c:.2f}", lambda d, c=c: d["chase"] <= c)
for a in (4, 5, 6, 7):
    check_both(f"fvg_age <= {a}", lambda d, a=a: d["age"] <= a)
for r5 in (25, 30, 35, 40):
    check_both(f"fav_rsi5 >= {r5}", lambda d, r5=r5: d["fav_rsi5"] >= r5)
for dr1 in (0.20, 0.30, 0.40):
    check_both(f"fav_dr1h >= {dr1:.2f}", lambda d, dr1=dr1: d["fav_dr1h"] >= dr1)
for dr4 in (0.15, 0.25, 0.35):
    check_both(f"fav_dr4h >= {dr4:.2f}", lambda d, dr4=dr4: d["fav_dr4h"] >= dr4)
for obr in (0.40, 0.55, 0.65, 0.80, 1.00):
    check_both(f"ob1h_r >= {obr:.2f}", lambda d, obr=obr: d["ob1h_r"] >= obr)
for dex in (0.60, 0.80, 1.00, 1.20):
    check_both(f"day_ext_r >= {dex:.2f}", lambda d, dex=dex: d["day_ext_r"] >= dex)

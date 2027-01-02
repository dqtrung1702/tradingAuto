import sys
sys.path.insert(0, ".")
import bisect
import glob
import json
import pandas as pd
from app.ohlcv_store import ParquetOHLCVStore
from app.indicators import atr, ema
from app.smc_strategy import (
    determine_structure_bias,
    find_silver_bullet_zones,
    find_order_blocks,
)
from scripts.backtest_live_parity import TIMEFRAMES

mfiles = sorted(glob.glob("scratch/x11_1y/run_*.json"))
if not mfiles:
    print("NO MANIFEST")
    sys.exit(1)
mpath = mfiles[-1]
print("MANIFEST:", mpath)
with open(mpath, encoding="utf-8") as f:
    man = json.load(f)

trades = [t for t in man.get("trades", []) if t.get("flow_id") == "X11" and t.get("outcome") != "OPEN"]
print(f"Total X11 closed trades: {len(trades)}")

st = ParquetOHLCVStore("data/ohlcv")
t_df = st.load_frame("5min", "XAUUSDc").sort_values("datetime").reset_index(drop=True)
s_df = st.load_frame("1h", "XAUUSDc").sort_values("datetime").reset_index(drop=True)
m_df = st.load_frame("4h", "XAUUSDc").sort_values("datetime").reset_index(drop=True)
t_cls = pd.to_datetime(t_df["datetime"], utc=True) + TIMEFRAMES["5min"]
s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + TIMEFRAMES["1h"]).tolist()
m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + TIMEFRAMES["4h"]).tolist()
t_atr = atr(t_df, 14).to_numpy(float)
t_e21 = ema(t_df["close"], 21).to_numpy(float)
s_atr = atr(s_df, 14).to_numpy(float)
s_e21 = ema(s_df["close"], 21).to_numpy(float)

rows = []
for tr in trades:
    bc = pd.Timestamp(tr["entry_utc"])
    if bc.tzinfo is None:
        bc = bc.tz_localize("UTC")
    else:
        bc = bc.tz_convert("UTC")
    i = int(t_cls.searchsorted(bc, side="right")) - 1
    if i < 30:
        continue
    idx_s = bisect.bisect_right(s_cls, bc)
    idx_m = bisect.bisect_right(m_cls, bc)
    t_sub = t_df.iloc[max(0, i - 299) : i + 1].reset_index(drop=True)
    s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
    m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
    sb = determine_structure_bias(s_sub, left=2)
    side = tr["side"]
    zones, kz, _ = find_silver_bullet_zones(
        t_sub, s_sub, side, bar_close_utc=bc, trigger_delta=TIMEFRAMES["5min"], swing_left=2, disp_mult=0.45
    )
    z = zones[-1] if zones else None
    cur_atr = float(t_atr[i])
    last_c = float(t_df.iloc[i]["close"])
    chase = ((last_c - z.upper) / cur_atr if side == "buy" else (z.lower - last_c) / cur_atr) if z else float("nan")
    fvg_age = int((pd.to_datetime(t_df.iloc[i]["datetime"], utc=True) - pd.to_datetime(z.formed_at, utc=True)).total_seconds() // 300) if z else -1
    recent16_hi = float(t_sub["high"].tail(17).max())
    recent16_lo = float(t_sub["low"].tail(17).min())
    dist_from_raid = ((recent16_hi - last_c) / cur_atr) if side == "sell" else ((last_c - recent16_lo) / cur_atr)
    e21_stretch_5m = ((t_e21[i] - last_c) / cur_atr) if side == "sell" else ((last_c - t_e21[i]) / cur_atr)
    s_last_c = float(s_df.iloc[idx_s - 1]["close"])
    s_a = float(s_atr[idx_s - 1])
    e21_stretch_1h = ((s_e21[idx_s - 1] - s_last_c) / s_a) if side == "sell" else ((s_last_c - s_e21[idx_s - 1]) / s_a)
    win_5m = t_sub.tail(36)
    dr5 = (last_c - float(win_5m["low"].min())) / max(1e-9, float(win_5m["high"].max()) - float(win_5m["low"].min()))
    fav_dr5 = dr5 if side == "sell" else (1.0 - dr5)
    opp_side = "buy" if side == "sell" else "sell"
    opp_obs = find_order_blocks(s_sub, opp_side)
    min_ob_room = 99.0
    ep = float(tr["entry"])
    sl = float(tr["sl"])
    risk = abs(ep - sl)
    for ob in opp_obs:
        if side == "sell" and ob.upper < ep:
            room = (ep - ob.upper) / max(1e-9, risk)
            if room < min_ob_room:
                min_ob_room = room
        elif side == "buy" and ob.lower > ep:
            room = (ob.lower - ep) / max(1e-9, risk)
            if room < min_ob_room:
                min_ob_room = room
    rows.append({
        "dt": bc.strftime("%Y-%m-%d %H:%M"),
        "side": side,
        "res": tr["outcome"],
        "r": round(float(tr["r_mult"]), 2),
        "tick": int(bool(tr.get("tick_exact"))),
        "align_1h": int(sb == side),
        "chase": round(chase, 2),
        "age": fvg_age,
        "raid_d": round(dist_from_raid, 2),
        "e21_5m": round(e21_stretch_5m, 2),
        "e21_1h": round(e21_stretch_1h, 2),
        "fav_dr5": round(fav_dr5, 2),
        "ob1h_r": round(min_ob_room, 2) if min_ob_room < 90 else 9.99,
    })

rdf = pd.DataFrame(rows)
print(rdf.to_string(index=False))

def eval_filter(name, mask):
    kept = rdf[mask]
    rej = rdf[~mask]
    def stats(d):
        if len(d) == 0:
            return "n=0"
        net = d["r"].sum()
        wins = d[d["r"] > 0]["r"].sum()
        loss = abs(d[d["r"] < 0]["r"].sum())
        pf = wins / loss if loss > 0 else 99.0
        wr = (d["r"] > 0).mean() * 100
        return f"n={len(d):2d} Net={net:+6.2f}R PF={pf:5.2f} WR={wr:5.1f}% Exp={net/len(d):+.3f}R"
    print(f"{name:24s} | KEPT: {stats(kept)} | REJ: {stats(rej)}")

print("\n=== FULL 1Y (2026) FILTER SWEEP ===")
eval_filter("BASELINE", pd.Series(True, index=rdf.index))
for c in (0.5, 0.75, 1.0, 1.25, 1.5, 1.75):
    eval_filter(f"chase <= {c}", rdf["chase"] <= c)
for a in (1, 2, 3, 4, 5, 6):
    eval_filter(f"fvg_age <= {a}", rdf["age"] <= a)
for rd in (1.5, 2.0, 2.5, 3.0):
    eval_filter(f"raid_dist <= {rd}", rdf["raid_d"] <= rd)
eval_filter("align_1h == 1", rdf["align_1h"] == 1)
for e5 in (0.5, 0.75, 1.0, 1.25):
    eval_filter(f"e21_5m <= {e5}", rdf["e21_5m"] <= e5)
for dr in (0.20, 0.30, 0.40):
    eval_filter(f"fav_dr5 >= {dr}", rdf["fav_dr5"] >= dr)
for obr in (0.6, 0.8, 1.0):
    eval_filter(f"ob1h_room >= {obr}R", rdf["ob1h_r"] >= obr)

print("\n=== HALF-1 (Jan-Jun) vs HALF-2 (Jul-Dec) ===")
h1 = rdf[rdf["dt"] < "2026-07-01"]
h2 = rdf[rdf["dt"] >= "2026-07-01"]
for label, sub in [("H1 (Jan-Jun)", h1), ("H2 (Jul-Dec)", h2)]:
    print(f"--- {label} (n={len(sub)}) ---")
    for name, fn in [
        ("BASELINE", lambda d: pd.Series(True, index=d.index)),
        ("chase <= 0.75", lambda d: d["chase"] <= 0.75),
        ("chase <= 1.00", lambda d: d["chase"] <= 1.00),
        ("chase <= 1.25", lambda d: d["chase"] <= 1.25),
        ("chase <= 1.50", lambda d: d["chase"] <= 1.50),
        ("fvg_age <= 3", lambda d: d["age"] <= 3),
        ("fvg_age <= 4", lambda d: d["age"] <= 4),
        ("fvg_age <= 5", lambda d: d["age"] <= 5),
        ("raid_d <= 2.0", lambda d: d["raid_d"] <= 2.0),
        ("raid_d <= 2.5", lambda d: d["raid_d"] <= 2.5),
        ("align_1h == 1", lambda d: d["align_1h"] == 1),
        ("e21_5m <= 0.75", lambda d: d["e21_5m"] <= 0.75),
        ("e21_5m <= 1.00", lambda d: d["e21_5m"] <= 1.00),
        ("fav_dr5 >= 0.30", lambda d: d["fav_dr5"] >= 0.30),
    ]:
        m = fn(sub)
        k = sub[m]
        rj = sub[~m]
        k_net = k["r"].sum()
        k_w = k[k["r"] > 0]["r"].sum()
        k_l = abs(k[k["r"] < 0]["r"].sum())
        k_pf = k_w / k_l if k_l > 0 else 99.0
        rj_net = rj["r"].sum()
        rj_exp = rj_net / len(rj) if len(rj) else 0.0
        print(f"  {name:18s} | KEPT n={len(k):2d} Net={k_net:+6.2f}R PF={k_pf:5.2f} | REJ n={len(rj):2d} Net={rj_net:+6.2f}R Exp={rj_exp:+.2f}R")

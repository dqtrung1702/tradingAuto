import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd
from app.indicators import atr
from app.map_plan_archive import MapPlanArchiveIndex

data = json.loads(Path("scratch/autopsy_runs/run_20261222T011411Z_082d5d28.json").read_text(encoding="utf-8"))
trades = data["trades"]
x7 = [t for t in trades if t["flow_id"] == "X7"]

h1_df = pd.read_parquet("data/ohlcv/1h/XAUUSDC/data.parquet")
h1_df["datetime"] = pd.to_datetime(h1_df["datetime"], utc=True)
h4_df = pd.read_parquet("data/ohlcv/4h/XAUUSDC/data.parquet")
h4_df["datetime"] = pd.to_datetime(h4_df["datetime"], utc=True)
arch = MapPlanArchiveIndex("XAUUSDc", archive_dir=Path("data/map_plan_history"))

feats = []
for t in x7:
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
    pos4h = (entry - dr4_lo) / max(1e-9, dr4_hi - dr4_lo)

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
        "t": t,
        "r": float(t["r_mult"]),
        "hr": dt.hour,
        "st1h": st_1h,
        "rm4h_r": rm4h_r,
        "pos4h": pos4h,
        "wall_r": wall_r,
        "extreme_dr4": (pos4h <= 0.10) if side == "sell" else (pos4h >= 0.90),
    })

def eval_filter(name, pred):
    kept = [f for f in feats if not pred(f)]
    rej = [f for f in feats if pred(f)]
    base_net = sum(f["r"] for f in feats)
    kept_net = sum(f["r"] for f in kept)
    rej_net = sum(f["r"] for f in rej)
    sl_saved = sum(1 for f in rej if f["r"] < 0)
    win_clip = sum(1 for f in rej if f["r"] > 0)
    h1_kept = sum(f["r"] for f in kept[:len(kept)//2])
    h2_kept = sum(f["r"] for f in kept[len(kept)//2:])
    print(f"{name:55s} | n={len(kept):2d}/{len(feats)} | Net={kept_net:+6.2f}R (d={kept_net-base_net:+5.2f}R) | Rej={len(rej):2d} (SL={sl_saved},W={win_clip},Net={rej_net:+5.2f}R) | H1={h1_kept:+5.2f} H2={h2_kept:+5.2f}")

print("=== H1: Setup EMA21 Stretch Cap (max_setup_e21_stretch_atr) ===")
for th in [1.6, 1.8, 2.0, 2.2, 2.4]:
    eval_filter(f"st1h > {th:.1f}", lambda f, th=th: f["st1h"] > th)

print("\n=== H2: Extreme 4H Dealing Range + Stretch (Exhaustion at Support/Resistance) ===")
for st in [1.4, 1.6, 1.8, 2.0]:
    for rm in [0.6, 0.8, 1.0, 1.2]:
        eval_filter(f"st1h > {st:.1f} AND (rm4h_r < {rm:.1f} OR wall_r < {rm:.1f})", lambda f, st=st, rm=rm: f["st1h"] > st and (f["rm4h_r"] < rm or f["wall_r"] < rm))

print("\n=== H3: Late NY Exhaustion (hr >= 15 and st1h > X) ===")
for hr_cut in [15, 16, 17, 18]:
    for st in [1.2, 1.4, 1.6, 1.8]:
        eval_filter(f"hr >= {hr_cut} AND st1h > {st:.1f}", lambda f, h=hr_cut, s=st: f["hr"] >= h and f["st1h"] > s)

print("\n=== H4: Session Cutoff (london_ny_cutoff hr < 18 or hr < 15) ===")
for hr_cut in [15, 16, 17, 18, 19]:
    eval_filter(f"hr >= {hr_cut}", lambda f, h=hr_cut: f["hr"] >= h)

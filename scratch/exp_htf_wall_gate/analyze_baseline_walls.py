import json
from decimal import Decimal
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd
from app import liquidity_context
from app.map_plan_archive import MapPlanArchiveIndex

manifest_path = Path("scratch/autopsy_runs/run_20261222T011411Z_082d5d28.json")
data = json.loads(manifest_path.read_text(encoding="utf-8"))
trades = data["trades"]

arch = MapPlanArchiveIndex("XAUUSDc", archive_dir=Path("data/map_plan_history"))
h1_df = pd.read_parquet("data/ohlcv/1h/XAUUSDC/data.parquet")
h1_df["datetime"] = pd.to_datetime(h1_df["datetime"], utc=True)

def is_strong_wall_v1(p):
    k = str(p.kind).lower()
    sc = float(getattr(p, "score", 0.0) or 0.0)
    tc = int(getattr(p, "touch_count", 1) or 1)
    if k in liquidity_context.MACRO_WALL_KINDS:
        return True
    if k in ("pwh", "pwl", "d1_high", "d1_low", "d1_order_block") and (sc >= 3.8 or tc >= 3):
        return True
    if sc >= 4.0 and tc >= 3:
        return True
    return False

def is_strong_wall_v2(p):
    k = str(p.kind).lower()
    sc = float(getattr(p, "score", 0.0) or 0.0)
    tc = int(getattr(p, "touch_count", 1) or 1)
    if k in liquidity_context.MACRO_WALL_KINDS:
        return True
    if sc >= 4.0 and tc >= 3:
        return True
    return False

def is_strong_wall_v3(p):
    k = str(p.kind).lower()
    if k in liquidity_context.MACRO_WALL_KINDS:
        return True
    if k in ("pwh", "pwl", "d1_high", "d1_low"):
        return True
    return False

rules = {
    "V1_strong_confluence": is_strong_wall_v1,
    "V2_score4_touch3": is_strong_wall_v2,
    "V3_all_pwh_pwl_d1": is_strong_wall_v3,
}

non_sfp = [t for t in trades if t["flow_id"] != "X5"]

for rname, rfn in rules.items():
    print(f"\n=== RULE: {rname} ===")
    for rr in [0.5, 0.6, 0.7, 0.8, 0.9, 1.0]:
        blocked = []
        for t in non_sfp:
            dt = pd.Timestamp(t["entry_utc"])
            h1_sub = h1_df[h1_df["datetime"] + pd.Timedelta(hours=1) <= dt].tail(120).reset_index(drop=True)
            pools = arch.get_pools_at(dt, htf_frame=h1_sub) or []
            side = str(t["side"]).lower()
            opp_side = "sell" if side == "buy" else "buy"
            entry = float(t["entry"])
            risk = float(t["risk"])
            if risk <= 0:
                continue
            min_dist = risk * rr
            hit = None
            for p in pools:
                if p.side != opp_side or not rfn(p):
                    continue
                dist = (float(p.price) - entry) if side == "buy" else (entry - float(p.price))
                if 0 < dist < min_dist:
                    if hit is None or dist < hit[0]:
                        hit = (dist, p)
            if hit is not None:
                blocked.append((t, hit[0] / risk, hit[1]))
        saved_sl = sum(1 for t, _, _ in blocked if t["r_mult"] < 0)
        clipped_win = sum(1 for t, _, _ in blocked if t["r_mult"] > 0)
        rej_net_r = sum(float(t["r_mult"]) for t, _, _ in blocked)
        rej_exp = (rej_net_r / len(blocked)) if blocked else 0.0
        delta_net_r = -rej_net_r
        print(f"  min_rr={rr:.1f} | blocked={len(blocked):2d} | saved_SL={saved_sl:2d} clipped_WIN={clipped_win:2d} | rej_NetR={rej_net_r:+6.2f}R (Exp={rej_exp:+.2f}R) | NetR_Gain={delta_net_r:+6.2f}R")
        if rr == 0.7:
            for t, room_r, p in blocked:
                print(f"     -> {t['flow_id']:3s} {t['entry_utc'][:16]} {t['side']:4s} @ {t['entry']:.2f} r={t['r_mult']:+.2f}R | wall={p.kind}@{p.price:.2f}(sc={p.score},tc={p.touch_count}) room={room_r:.2f}R")

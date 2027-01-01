import sys
sys.path.insert(0, ".")
from pathlib import Path
from types import SimpleNamespace
import json
import pandas as pd
from app.ohlcv_store import ParquetOHLCVStore
from app import liquidity_context
import app.smc_strategy as smc_mod
import scripts.backtest_live_parity as bt

with open("configs/flows_seed.json", encoding="utf-8") as f:
    seed = json.load(f)
flows = seed["flows"] if isinstance(seed, dict) and "flows" in seed else list(seed.values())
x11 = SimpleNamespace(**next(c for c in flows if c["flow_id"] == "X11"))

st = ParquetOHLCVStore("data/ohlcv")
frames = {}
for tf in ("5min", "15min", "1h", "4h", "1d"):
    df = st.load_frame(tf, "XAUUSDc")
    if df is not None and not df.empty:
        frames[tf] = df.sort_values("datetime").reset_index(drop=True)

start_utc = pd.Timestamp("2026-01-01T00:00:00Z")
stream = bt.SymbolPriceStream("XAUUSDc", frames, start_utc, Path("data/parquet_ticks"))
news_wins = bt._merge_archived_news_windows("XAUUSDc", bt._precompute_news_windows_msc("XAUUSDc"))

base_ov = {
    "sl_min_dist": x11.sl_min_dist,
    "sl_max_dist": x11.sl_max_dist,
    "max_sl_atr": x11.max_sl_atr,
    "max_sl_chase_atr": x11.max_sl_chase_atr,
    "tp_floor_override": x11.tp_floor,
    "tp_ceiling_override": x11.tp_ceiling,
    "tp_mode": x11.tp_mode,
    "poi_kind": x11.poi_kind,
    "eqh_tolerance_atr": float(x11.eqh_tolerance_atr),
    "dol_params": liquidity_context.TieredDOLParams(
        min_effective_rr=float(x11.min_effective_rr),
        max_dol_rr_cap=float(x11.max_dol_rr_cap),
        outward_extra_rr=float(x11.outward_extra_rr),
        dol_front_run_atr=float(x11.dol_front_run_atr),
        wall_front_pad_atr=float(x11.wall_front_pad_atr),
        inward_min_score=float(x11.inward_min_score),
        outward_min_score=float(x11.outward_min_score),
        hard_wall_min_rr=float(x11.hard_wall_min_rr),
        block_on_4h_ob_wall=bool(x11.block_on_4h_ob_wall),
    ),
}
base_ov = bt._ensure_dol_htf_overrides(frames, base_ov)

orig_find_sb = bt.find_silver_bullet_zones
sb_cache = {}

def cached_find_sb(trigger_frame, setup_frame, side, **kwargs):
    bc = kwargs.get("bar_close_utc")
    key = (bc, side)
    if key not in sb_cache:
        sb_cache[key] = orig_find_sb(trigger_frame, setup_frame, side, **kwargs)
    return sb_cache[key]

def run_variant(ob_room=None, max_fvg_age=None):
    if max_fvg_age is None:
        bt.find_silver_bullet_zones = cached_find_sb
    else:
        def _wrapped(trigger_frame, setup_frame, side, **kwargs):
            zones, kz, day_id = cached_find_sb(trigger_frame, setup_frame, side, **kwargs)
            if not zones:
                return zones, kz, day_id
            last_open = pd.to_datetime(trigger_frame["datetime"].iloc[-1], utc=True)
            td = kwargs.get("trigger_delta") or pd.Timedelta("5min")
            sec = max(1.0, td.total_seconds())
            kept = [
                z for z in zones
                if (last_open - pd.to_datetime(z.formed_at, utc=True)).total_seconds() / sec <= float(max_fvg_age) + 1e-6
            ]
            return kept, kz, day_id
        bt.find_silver_bullet_zones = _wrapped
    try:
        tx = bt.backtest_silver_bullet_flow(
            "XAUUSDc", "X11", "5min", "1h", "4h",
            frames, stream, news_wins, start_utc,
            swing_left=x11.swing_left,
            disp_mult=x11.displacement_mult,
            buf_mult=x11.buffer_atr_mult,
            primary_rr=x11.primary_rr,
            max_chase=x11.max_chase_atr,
            max_mss_body=x11.max_mss_body_atr,
            london_ny_only=x11.london_ny_only,
            align_setup=x11.align_setup_bias,
            min_opposing_htf_ob_room_r=ob_room,
            live_cent_mode=True,
            sl_tp_overrides=base_ov,
        )
    finally:
        bt.find_silver_bullet_zones = orig_find_sb
    return [t for t in tx if t.outcome != "OPEN"]

def metrics(closed):
    if not closed:
        return dict(n=0, net=0.0, pf=0.0, wr=0.0, dd=0.0, h1=0.0, h2=0.0, aug15=0.0, tick_net=0.0, sl_tail=0)
    net = sum(t.r_mult for t in closed)
    w = sum(t.r_mult for t in closed if t.r_mult > 0)
    l = abs(sum(t.r_mult for t in closed if t.r_mult < 0))
    pf = w / l if l > 0 else 99.0
    wr = sum(1 for t in closed if t.r_mult > 0) / len(closed) * 100.0
    eq = pk = dd = 0.0
    for t in closed:
        eq += t.r_mult
        if eq > pk:
            pk = eq
        if pk - eq > dd:
            dd = pk - eq
    h1 = sum(t.r_mult for t in closed if pd.to_datetime(t.entry_utc, utc=True) < pd.Timestamp("2026-07-01T00:00:00Z"))
    h2 = sum(t.r_mult for t in closed if pd.to_datetime(t.entry_utc, utc=True) >= pd.Timestamp("2026-07-01T00:00:00Z"))
    aug15 = sum(t.r_mult for t in closed if pd.to_datetime(t.entry_utc, utc=True) >= pd.Timestamp("2026-08-15T00:00:00Z"))
    tick_net = sum(t.r_mult for t in closed if t.tick_exact)
    sl_tail = 0
    for t in reversed(closed):
        if t.outcome == "SL":
            sl_tail += 1
        else:
            break
    return dict(n=len(closed), net=net, pf=pf, wr=wr, dd=dd, h1=h1, h2=h2, aug15=aug15, tick_net=tick_net, sl_tail=sl_tail)

base_tx = run_variant(None, None)
base_keys = {(pd.to_datetime(t.entry_utc, utc=True), t.side): t for t in base_tx}
bm = metrics(base_tx)

def report(label, tx):
    m = metrics(tx)
    cur_keys = {(pd.to_datetime(t.entry_utc, utc=True), t.side) for t in tx}
    rej = [t for k, t in base_keys.items() if k not in cur_keys]
    saved_sl = sum(1 for t in rej if t.r_mult < 0)
    clip_win = sum(1 for t in rej if t.r_mult > 0)
    rej_net = sum(t.r_mult for t in rej)
    rej_exp = rej_net / len(rej) if rej else 0.0
    print(
        f"{label:22s} | n={m['n']:2d} Net={m['net']:+6.2f}R (d={m['net']-bm['net']:+5.2f}R) "
        f"PF={m['pf']:4.2f} WR={m['wr']:4.1f}% DD={m['dd']:4.2f}R | "
        f"H1={m['h1']:+5.2f} H2={m['h2']:+5.2f} Aug15={m['aug15']:+5.2f} | "
        f"Rej={len(rej):2d} (SL={saved_sl}/W={clip_win} Exp={rej_exp:+.2f}R) TailSL={m['sl_tail']}",
        flush=True,
    )
    return m, rej

print("=== 1. BASELINE ===", flush=True)
report("BASELINE", base_tx)

print("\n=== 2. PLATEAU A: min_opposing_htf_ob_room_r ===", flush=True)
best_a = None
for r in (0.35, 0.45, 0.55, 0.65, 0.75, 0.85):
    tx = run_variant(ob_room=r, max_fvg_age=None)
    m, _ = report(f"ob_room={r:.2f}", tx)
    if best_a is None or m["net"] > best_a[1]["net"]:
        best_a = (r, m)

print("\n=== 3. PLATEAU B: max_fvg_age_bars ===", flush=True)
best_b = None
for a in (4, 5, 6, 7, 8):
    tx = run_variant(ob_room=None, max_fvg_age=a)
    m, _ = report(f"fvg_age<={a}", tx)
    if best_b is None or m["net"] > best_b[1]["net"]:
        best_b = (a, m)

print("\n=== 4. COMBINATION A + B (MARGINAL VALUE) ===", flush=True)
for r in (0.45, 0.55, 0.65):
    for a in (6, 7):
        tx = run_variant(ob_room=r, max_fvg_age=a)
        report(f"ob={r:.2f} + age<={a}", tx)

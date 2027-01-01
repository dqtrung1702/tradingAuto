import sys
sys.path.insert(0, ".")
from pathlib import Path
import pandas as pd
import json
from types import SimpleNamespace
from app.ohlcv_store import ParquetOHLCVStore
from app import liquidity_context
from scripts.backtest_live_parity import (
    SymbolPriceStream,
    backtest_silver_bullet_flow,
)

with open("configs/flows_seed.json", encoding="utf-8") as f:
    seed = json.load(f)
flows = seed["flows"] if isinstance(seed, dict) and "flows" in seed else list(seed.values())
x11 = SimpleNamespace(**next(c for c in flows if c["flow_id"] == "X11"))

ov = {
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

st = ParquetOHLCVStore("data/ohlcv")
frames = {}
for tf in ("5min", "15min", "1h", "4h", "1d"):
    df = st.load_frame(tf, "XAUUSDc")
    if df is not None and not df.empty:
        frames[tf] = df.sort_values("datetime").reset_index(drop=True)

start_utc = pd.Timestamp("2026-01-01T00:00:00Z")
stream = SymbolPriceStream("XAUUSDc", frames, start_utc, Path("data/parquet_ticks"))

def summarize(trades, label):
    closed = [t for t in trades if t.outcome != "OPEN"]
    if not closed:
        return f"{label:12s} | n=0"
    net = sum(t.r_mult for t in closed)
    wins = sum(t.r_mult for t in closed if t.r_mult > 0)
    loss = abs(sum(t.r_mult for t in closed if t.r_mult < 0))
    pf = wins / loss if loss > 0 else 99.0
    wr = sum(1 for t in closed if t.r_mult > 0) / len(closed) * 100.0
    eq = 0.0
    pk = 0.0
    mdd = 0.0
    for t in closed:
        eq += t.r_mult
        if eq > pk:
            pk = eq
        if pk - eq > mdd:
            mdd = pk - eq
    h1 = [t for t in closed if pd.to_datetime(t.entry_utc, utc=True) < pd.Timestamp("2026-07-01T00:00:00Z")]
    h2 = [t for t in closed if pd.to_datetime(t.entry_utc, utc=True) >= pd.Timestamp("2026-07-01T00:00:00Z")]
    h1_net = sum(t.r_mult for t in h1)
    h2_net = sum(t.r_mult for t in h2)
    last3 = [f"{pd.to_datetime(t.entry_utc, utc=True).strftime('%m-%d')}:{t.outcome}({t.r_mult:+.2f})" for t in closed[-3:]]
    return f"{label:12s} | n={len(closed):2d} Net={net:+6.2f}R PF={pf:5.2f} WR={wr:5.1f}% DD={mdd:4.2f}R | H1={h1_net:+5.2f}R H2={h2_net:+5.2f}R | last3={last3}"

for room in (None, 0.40, 0.50, 0.60, 0.70, 0.80, 0.90):
    tx = backtest_silver_bullet_flow(
        "XAUUSDc", "X11", "5min", "1h", "4h",
        frames, stream, [], start_utc,
        swing_left=x11.swing_left,
        disp_mult=x11.displacement_mult,
        buf_mult=x11.buffer_atr_mult,
        primary_rr=x11.primary_rr,
        max_chase=x11.max_chase_atr,
        max_mss_body=x11.max_mss_body_atr,
        london_ny_only=x11.london_ny_only,
        align_setup=x11.align_setup_bias,
        min_opposing_htf_ob_room_r=room,
        live_cent_mode=True,
        sl_tp_overrides=ov,
    )
    lbl = "BASELINE" if room is None else f"ob_room={room:.2f}"
    print(summarize(tx, lbl))

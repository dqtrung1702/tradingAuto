import sys
from pathlib import Path
import pandas as pd

sys.path.insert(0, ".")
from app.config import get_settings
from app.ohlcv_store import ParquetOHLCVStore
from scripts.backtest_live_parity import (
    SymbolPriceStream,
    backtest_range_mean_reversion_flow,
    _merge_ohlcv_from_ticks,
)

ROOT = Path(".")
settings = get_settings()
store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
parquet_dir = ROOT / settings.parquet_dir

all_tfs = ("15min", "1h", "4h", "1d")
frames = {}
for tf in all_tfs:
    df_m = store.load_frame(tf, "BTCUSDc")
    df_t = tuning_store.load_frame(tf, "BTCUSDc")
    if not df_m.empty and not df_t.empty:
        frames[tf] = pd.concat([df_t, df_m], ignore_index=True).drop_duplicates(subset=["datetime"]).sort_values("datetime").reset_index(drop=True)
    else:
        frames[tf] = df_m if not df_m.empty else df_t

start_utc = pd.Timestamp("2026-08-15 00:00:00+00:00")
mid_utc = pd.Timestamp("2026-10-18 07:30:00+00:00")
stream = SymbolPriceStream("BTCUSDc", frames, start_utc, parquet_dir)
_merge_ohlcv_from_ticks(frames, stream, set(all_tfs))

sl_tp_ov = {
    "buffer_cap_atr": 0.95,
    "sl_min_dist": 400.0,
    "sl_max_dist": 1100.0,
    "max_sl_atr": 3.2,
    "max_sl_chase_atr": 4.5,
}

def summarize(label, trades):
    n = len(trades)
    if n == 0:
        print(f"{label:32s} | n= 0")
        return
    net = sum(t.r_mult for t in trades)
    gp = sum(t.r_mult for t in trades if t.r_mult > 0)
    gl = abs(sum(t.r_mult for t in trades if t.r_mult < 0))
    pf = gp / gl if gl > 0 else 99.0
    wr = sum(1 for t in trades if t.r_mult > 0) / n * 100.0
    h1 = sum(t.r_mult for t in trades if t.entry_utc < mid_utc)
    h2 = sum(t.r_mult for t in trades if t.entry_utc >= mid_utc)
    eq = 0.0
    pk = 0.0
    mdd = 0.0
    for t in trades:
        eq += t.r_mult
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    print(f"{label:32s} | n={n:2d} | Net={net:+6.2f}R | PF={pf:4.2f} | WR={wr:5.1f}% | MDD={mdd:5.2f}R | H1={h1:+6.2f}R | H2={h2:+6.2f}R")

cases = [
    ("Baseline", {}),
    ("opp_ob_room=0.8", {"min_opposing_htf_ob_room_r": 0.8}),
    ("opp_ob_room=1.0", {"min_opposing_htf_ob_room_r": 1.0}),
    ("opp_ob_room=1.2", {"min_opposing_htf_ob_room_r": 1.2}),
    ("max_macro_adx=20", {"max_macro_adx": 20.0}),
    ("max_macro_adx=22", {"max_macro_adx": 22.0}),
    ("max_setup_adx=24", {"max_setup_adx": 24.0}),
    ("max_setup_adx=26", {"max_setup_adx": 26.0}),
    ("Asia 00-06 UTC", {"session_start_utc": 0, "session_end_utc": 6}),
    ("Asia+Rollover 22-07 UTC", {"session_start_utc": 22, "session_end_utc": 7}),
]

for label, kw in cases:
    params = dict(
        swing_left=3,
        buf_mult=0.75,
        primary_rr=1.40,
        max_macro_adx=25.0,
        max_setup_adx=32.0,
        bb_period=20,
        bb_std=2.0,
        min_setup_e21_stretch_atr=1.2,
        d1_trend_align_adx=25.0,
        rsi_period=14,
        sl_tp_overrides=sl_tp_ov,
    )
    params.update(kw)
    tr = backtest_range_mean_reversion_flow(
        "BTCUSDc", "B10", "15min", "1h", "4h",
        frames, stream, [], start_utc, **params
    )
    summarize(label, tr)

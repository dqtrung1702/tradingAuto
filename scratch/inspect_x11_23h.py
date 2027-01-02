import sys
sys.path.insert(0, ".")
import pandas as pd
from app.ohlcv_store import ParquetOHLCVStore
from app.indicators import atr, ema
from app.smc_strategy import (
    determine_structure_bias,
    find_silver_bullet_zones,
    find_order_blocks,
)

st = ParquetOHLCVStore("data/ohlcv")
cutoff = pd.Timestamp("2026-12-31T16:00:00Z")
frames = {}
for tf in ("5min", "15min", "1h", "4h", "1d"):
    df = st.load_frame(tf, "XAUUSDc")
    if df is None or df.empty:
        print(tf, "EMPTY")
        continue
    df = df.copy()
    df["dt"] = pd.to_datetime(df["datetime"], utc=True)
    delta = pd.Timedelta(tf)
    closed = df[(df["dt"] + delta) <= cutoff].reset_index(drop=True)
    frames[tf] = closed
    after = df[(df["dt"] + delta) > cutoff]
    after = after[after["dt"] <= pd.Timestamp("2026-12-31T19:00:00Z")]
    a14 = float(atr(closed, period=14).iloc[-1]) if len(closed) >= 20 else float("nan")
    e21 = float(ema(closed["close"], period=21).iloc[-1]) if len(closed) >= 25 else float("nan")
    b = determine_structure_bias(closed) if len(closed) >= 20 else None
    last_c = float(closed["close"].iloc[-1])
    dist_e21 = (last_c - e21) / a14 if a14 > 0 else float("nan")
    win = closed.tail(48)
    rng_hi = float(win["high"].max())
    rng_lo = float(win["low"].min())
    dr_pct = (last_c - rng_lo) / (rng_hi - rng_lo) * 100.0 if rng_hi > rng_lo else float("nan")
    print(f"\n=== {tf} (closed<=16:00Z: {len(closed)}) bias={b} ATR14={a14:.2f} EMA21={e21:.2f} dist_e21={dist_e21:+.2f}ATR DR48={dr_pct:.1f}% [{rng_lo:.2f}-{rng_hi:.2f}] ===")
    for _, r in closed.tail(12).iterrows():
        print(f"  {r['dt'].strftime('%m-%d %H:%M UTC')} | O={r['open']:.2f} H={r['high']:.2f} L={r['low']:.2f} C={r['close']:.2f}")
    if tf in ("5min", "1h") and not after.empty:
        print(f"  --- AFTER 16:00 UTC ({tf}) ---")
        for _, r in after.head(10).iterrows():
            print(f"  {r['dt'].strftime('%m-%d %H:%M UTC')} | O={r['open']:.2f} H={r['high']:.2f} L={r['low']:.2f} C={r['close']:.2f}")

if "5min" in frames and "1h" in frames and "4h" in frames:
    macro_bias = determine_structure_bias(frames["4h"])
    setup_bias = determine_structure_bias(frames["1h"])
    zones, kz, day_id = find_silver_bullet_zones(
        frames["5min"],
        frames["1h"],
        macro_bias,
        bar_close_utc=cutoff,
        trigger_delta=pd.Timedelta("5min"),
        swing_left=2,
        disp_mult=0.45,
    )
    print(f"\n=== SILVER BULLET AT 16:00 UTC ===")
    print(f"macro_bias(4h)={macro_bias}, setup_bias(1h)={setup_bias}, kz={kz}, day_id={day_id}")
    for z in zones:
        print("  ZONE:", z)
    for tf in ("1h", "4h"):
        obs = find_order_blocks(frames[tf].tail(120).reset_index(drop=True), "buy")
        print(f"Bullish OBs ({tf}, tail 120): {len(obs)}")
        for ob in obs[-5:]:
            print("  BULL OB:", ob)

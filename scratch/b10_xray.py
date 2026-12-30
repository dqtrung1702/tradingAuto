import json
import sys
from pathlib import Path
import math
import pandas as pd

sys.path.insert(0, ".")
from app.config import get_settings
from app.indicators import adx, atr, ema, wilder_rsi
from app.ohlcv_store import ParquetOHLCVStore
from app.smc_strategy import (
    analyze_market_context,
    determine_structure_bias,
    find_unbroken_order_blocks,
)

TIMEFRAMES = {
    "15min": pd.Timedelta(minutes=15),
    "1h": pd.Timedelta(hours=1),
    "4h": pd.Timedelta(hours=4),
    "1d": pd.Timedelta(days=1),
}

ROOT = Path(".")
settings = get_settings()
store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))

frames = {}
for tf in ("15min", "1h", "4h", "1d"):
    df_m = store.load_frame(tf, "BTCUSDc")
    df_t = tuning_store.load_frame(tf, "BTCUSDc")
    if not df_m.empty and not df_t.empty:
        df = pd.concat([df_t, df_m], ignore_index=True).drop_duplicates(subset=["datetime"]).sort_values("datetime").reset_index(drop=True)
    else:
        df = df_m if not df_m.empty else df_t
    df["close_utc"] = pd.to_datetime(df["datetime"], utc=True) + TIMEFRAMES[tf]
    frames[tf] = df

with open("data/backtest_runs/run_20261221T151420Z_8cee3833.json", encoding="utf-8") as f:
    d = json.load(f)

b10 = [t for t in d["trades"] if t.get("flow_id") == "B10"]

rows = []
for idx, t in enumerate(b10, 1):
    bc = pd.Timestamp(t["entry_utc"])
    side = t["side"]
    entry = float(t["entry"])
    risk = float(t["risk"])
    r_mult = float(t["r_mult"])
    win = 1 if r_mult > 0 else 0

    t_sub = frames["15min"][frames["15min"]["close_utc"] <= bc].tail(120).reset_index(drop=True)
    s_sub = frames["1h"][frames["1h"]["close_utc"] <= bc].tail(120).reset_index(drop=True)
    m_sub = frames["4h"][frames["4h"]["close_utc"] <= bc].tail(320).reset_index(drop=True)
    d_sub = frames["1d"][frames["1d"]["close_utc"] <= bc].tail(60).reset_index(drop=True)

    m_adx = float(adx(m_sub, 14).iloc[-1])
    s_adx = float(adx(s_sub, 14).iloc[-1])
    d_adx = float(adx(d_sub, 14).iloc[-1]) if len(d_sub) >= 20 else float("nan")
    d_c = float(d_sub["close"].iloc[-1])
    d_e21 = float(ema(d_sub["close"].astype(float), 21).iloc[-1])
    d_bias = "buy" if d_c > d_e21 else "sell"

    s_e21 = float(ema(s_sub["close"].astype(float), 21).iloc[-1])
    s_atr = float(atr(s_sub, 14).iloc[-1])
    t_atr = float(atr(t_sub, 14).iloc[-1])
    rsi_15 = float(wilder_rsi(t_sub["close"].astype(float), 14).iloc[-1])

    recent_hi = float(t_sub["high"].tail(4).max())
    recent_lo = float(t_sub["low"].tail(4).min())
    stretch = (recent_hi - s_e21) / s_atr if side == "sell" else (s_e21 - recent_lo) / s_atr
    room_e21_r = ((entry - s_e21) if side == "sell" else (s_e21 - entry)) / risk

    t_bias = determine_structure_bias(t_sub, left=3)
    s_bias = determine_structure_bias(s_sub, left=3)
    m_bias = determine_structure_bias(m_sub, left=3)

    opp_s = "buy" if side == "sell" else "sell"
    min_ob_r = 99.0
    for df_gh in (s_sub.tail(61), m_sub.tail(61)):
        for ob_z in find_unbroken_order_blocks(df_gh.reset_index(drop=True), opp_s, left=2):
            edge_px = float(ob_z.upper) if side == "sell" else float(ob_z.lower)
            dist_px = (entry - edge_px) if side == "sell" else (edge_px - entry)
            if dist_px > 0:
                min_ob_r = min(min_ob_r, dist_px / risk)

    snap = analyze_market_context(t_sub, s_sub, m_sub.tail(320), trigger_tf="15min", setup_tf="1h", macro_tf="4h", swing_left=3)

    rows.append({
        "idx": idx,
        "utc": t["entry_utc"][:16],
        "side": side,
        "win": win,
        "R": r_mult,
        "risk": risk,
        "sl_atr15": risk / t_atr if t_atr > 0 else 0,
        "m_adx": m_adx,
        "s_adx": s_adx,
        "d_adx": d_adx,
        "d_align": 1 if d_bias == side else 0,
        "stretch": stretch,
        "room_e21_r": room_e21_r,
        "rsi": rsi_15,
        "t_bias": t_bias or "-",
        "s_bias": s_bias or "-",
        "m_bias": m_bias or "-",
        "opp_ob_r": min_ob_r if min_ob_r < 90 else -1.0,
        "phase": snap.phase,
        "legs": snap.origin.leg_count,
        "hr": bc.hour,
        "wknd": 1 if bc.weekday() >= 5 else 0,
    })

df = pd.DataFrame(rows)
pd.set_option("display.max_columns", 30)
pd.set_option("display.width", 220)
print(df.to_string(index=False))

print("\n--- SUMMARY STATS: WIN vs LOSS ---")
for col in ["m_adx", "s_adx", "d_adx", "d_align", "stretch", "room_e21_r", "rsi", "sl_atr15", "risk", "legs", "wknd"]:
    w_m = df[df["win"] == 1][col].mean()
    l_m = df[df["win"] == 0][col].mean()
    print(f"{col:12s} | Win mean={w_m:7.2f} | Loss mean={l_m:7.2f}")

print("\n--- BREAKDOWN BY BIAS ALIGNMENT ---")
for name, mask in [
    ("D1_align==1", df["d_align"] == 1),
    ("D1_align==0", df["d_align"] == 0),
    ("4h_bias==side", df["m_bias"] == df["side"]),
    ("4h_bias!=side", df["m_bias"] != df["side"]),
    ("1h_bias==side", df["s_bias"] == df["side"]),
    ("1h_bias!=side", df["s_bias"] != df["side"]),
    ("All 3 TF counter", (df["t_bias"] != df["side"]) & (df["s_bias"] != df["side"]) & (df["m_bias"] != df["side"])),
    ("opp_ob_r in (0, 0.9)", (df["opp_ob_r"] > 0) & (df["opp_ob_r"] < 0.9)),
    ("opp_ob_r in (0, 1.2)", (df["opp_ob_r"] > 0) & (df["opp_ob_r"] < 1.2)),
    ("wknd==1", df["wknd"] == 1),
    ("wknd==0", df["wknd"] == 0),
    ("Asia 00-06", (df["hr"] >= 0) & (df["hr"] < 6)),
    ("London/NY 06-21", (df["hr"] >= 6) & (df["hr"] < 21)),
]:
    sub = df[mask]
    n = len(sub)
    net = sub["R"].sum()
    wr = sub["win"].mean() * 100 if n else 0
    print(f"{name:22s} | n={n:2d} | Net={net:+6.2f}R | WR={wr:5.1f}%")

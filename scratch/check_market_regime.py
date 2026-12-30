import glob
import os
import pandas as pd

dirs = sorted([d for d in glob.glob("data/ohlcv/1h/*") if os.path.isdir(d)])
print(f"Found {len(dirs)} symbol dirs in data/ohlcv/1h")
for d in dirs:
    sym = os.path.basename(d)
    df = pd.read_parquet(d)
    if "datetime" in df.columns:
        df["time"] = pd.to_datetime(df["datetime"], utc=True)
        df = df.sort_values("time")
    elif "time" in df.columns:
        df["time"] = pd.to_datetime(df["time"], utc=True)
        df = df.sort_values("time")
    elif "ts_utc" in df.columns:
        df["time"] = pd.to_datetime(df["ts_utc"], utc=True)
        df = df.sort_values("time")
    elif "time_msc" in df.columns:
        df["time"] = pd.to_datetime(df["time_msc"], unit="ms", utc=True)
        df = df.sort_values("time")
    elif isinstance(df.index, pd.DatetimeIndex):
        df = df.sort_index()
        df["time"] = df.index
    else:
        print(sym, df.columns.tolist()[:8])
        continue
    last_t = df["time"].iloc[-1]
    cut_7d = last_t - pd.Timedelta(days=7)
    cut_37d = last_t - pd.Timedelta(days=37)
    
    h = df["high"]
    l = df["low"]
    c = df["close"]
    tr = pd.concat([h - l, (h - c.shift(1)).abs(), (l - c.shift(1)).abs()], axis=1).max(axis=1)
    df["tr_pct"] = tr / c * 100.0
    df["ret"] = c.diff()
    
    w7 = df[df["time"] >= cut_7d]
    w30 = df[(df["time"] >= cut_37d) & (df["time"] < cut_7d)]
    if len(w7) < 10 or len(w30) < 24:
        continue
    atr7 = w7["tr_pct"].mean()
    atr30 = w30["tr_pct"].mean()
    
    eff7 = abs(w7["close"].iloc[-1] - w7["close"].iloc[0]) / max(w7["ret"].abs().sum(), 1e-9)
    eff30 = abs(w30["close"].iloc[-1] - w30["close"].iloc[0]) / max(w30["ret"].abs().sum(), 1e-9)
    
    rng7 = (w7["high"].max() - w7["low"].min()) / w7["close"].mean() * 100.0
    print(f"{sym:8s} | last={str(last_t)[:16]} | 1h_ATR% 7d={atr7:.3f}% vs 30d={atr30:.3f}% ({(atr7/atr30-1)*100:+5.1f}%) | 7d_Rng={rng7:5.2f}% | Eff 7d={eff7:.3f} vs 30d={eff30:.3f}")

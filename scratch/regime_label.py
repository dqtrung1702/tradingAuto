import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.ohlcv_store import ParquetOHLCVStore

ER_N = 20
ADX_N = 14
ATR_N = 14
PCT_WIN = 480


def _norm_index(df):
    df = df.copy()
    df.index = pd.to_datetime(df["datetime"], utc=True)
    df = df.sort_index()
    g = df.resample("1h", label="left", closed="left")
    out = g.agg({"open": "first", "high": "max", "low": "min", "close": "last"})
    out["n"] = g["close"].count()
    return out[out["n"] >= 10].drop(columns="n")


def features(df):
    c = df["close"].astype(float)
    h = df["high"].astype(float)
    l = df["low"].astype(float)
    pc = c.shift(1)
    tr = pd.concat([h - l, (h - pc).abs(), (l - pc).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / ATR_N, adjust=False).mean()
    atr_pct = atr / c
    net = (c - c.shift(ER_N)).abs()
    path = c.diff().abs().rolling(ER_N).sum()
    er = net / path.replace(0, np.nan)
    up = h.diff()
    dn = -l.diff()
    pdm = np.where((up > dn) & (up > 0), up, 0.0)
    mdm = np.where((dn > up) & (dn > 0), dn, 0.0)
    pdm = pd.Series(pdm, index=df.index).ewm(alpha=1 / ADX_N, adjust=False).mean()
    mdm = pd.Series(mdm, index=df.index).ewm(alpha=1 / ADX_N, adjust=False).mean()
    pdi = 100 * pdm / atr
    mdi = 100 * mdm / atr
    dx = 100 * (pdi - mdi).abs() / (pdi + mdi).replace(0, np.nan)
    adx = dx.ewm(alpha=1 / ADX_N, adjust=False).mean()
    atr_rank = atr_pct.rolling(PCT_WIN, min_periods=120).apply(lambda w: (w[:-1] < w[-1]).mean(), raw=True)
    out = pd.DataFrame({"er": er, "adx": adx, "atr_pct": atr_pct, "atr_rank": atr_rank})
    out["close_time"] = out.index + pd.Timedelta(hours=1)
    return out


def load_features(store, symbol):
    df = _norm_index(store.load_frame("5min", symbol))
    return features(df)


def label_trades(trades, store):
    cache = {}
    rows = []
    for t in trades:
        sym = t["symbol"]
        if sym not in cache:
            cache[sym] = load_features(store, sym)
        f = cache[sym]
        ts = pd.Timestamp(t["entry_utc"])
        if ts.tzinfo is None:
            ts = ts.tz_localize("UTC")
        pos = f["close_time"].values.searchsorted(ts.to_datetime64().astype("datetime64[ns]"), side="right") - 1
        if pos < 0:
            continue
        r = f.iloc[pos]
        if (ts - r["close_time"]) > pd.Timedelta(hours=3):
            continue
        rows.append({**t, "er": r["er"], "adx": r["adx"], "atr_pct": r["atr_pct"], "atr_rank": r["atr_rank"]})
    return pd.DataFrame(rows)


def stats(g):
    r = g["r_mult"].astype(float)
    w = r[r > 0].sum()
    lo = -r[r < 0].sum()
    eq = r.cumsum()
    dd = (eq.cummax() - eq).max() if len(eq) else 0.0
    return pd.Series({
        "n": len(r),
        "netR": round(r.sum(), 2),
        "avgR": round(r.mean(), 3) if len(r) else 0.0,
        "PF": round(w / lo, 2) if lo > 0 else float("inf"),
        "win%": round(100 * (r > 0).mean(), 1) if len(r) else 0.0,
        "maxDD": round(dd, 2),
    })


def table(df, col, bins, labels):
    d = df.dropna(subset=[col]).copy()
    d["bucket"] = pd.cut(d[col], bins=bins, labels=labels, include_lowest=True)
    return d.groupby("bucket", observed=True).apply(stats)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--manifest", required=True)
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    d = json.load(open(a.manifest, encoding="utf-8"))
    store = ParquetOHLCVStore(str(ROOT / "data" / "ohlcv"))
    df = label_trades(d["trades"], store)
    df = df.sort_values("entry_utc").reset_index(drop=True)
    pd.set_option("display.width", 200)
    print("labelled", len(df), "of", len(d["trades"]))
    print("\nALL");
    print(stats(df).to_frame().T)
    print("\nER(20,1h) buckets")
    print(table(df, "er", [0, 0.15, 0.25, 0.35, 1.0], ["<.15", ".15-.25", ".25-.35", ">.35"]))
    print("\nADX(14,1h) buckets")
    print(table(df, "adx", [0, 15, 20, 25, 100], ["<15", "15-20", "20-25", ">25"]))
    print("\nATR% rank (30d) buckets")
    print(table(df, "atr_rank", [0, 0.2, 0.4, 0.6, 0.8, 1.0], ["<.2", ".2-.4", ".4-.6", ".6-.8", ">.8"]))
    mid = len(df) // 2
    for name, part in (("Half-1", df.iloc[:mid]), ("Half-2", df.iloc[mid:])):
        print("\n" + name, "ER buckets")
        print(table(part, "er", [0, 0.15, 0.25, 0.35, 1.0], ["<.15", ".15-.25", ".25-.35", ">.35"]))
        print(name, "ATR rank buckets")
        print(table(part, "atr_rank", [0, 0.2, 0.4, 0.6, 0.8, 1.0], ["<.2", ".2-.4", ".4-.6", ".6-.8", ">.8"]))
    print("\nPer symbol x ER bucket")
    d2 = df.dropna(subset=["er"]).copy()
    d2["bucket"] = pd.cut(d2["er"], bins=[0, 0.15, 0.25, 0.35, 1.0], labels=["<.15", ".15-.25", ".25-.35", ">.35"], include_lowest=True)
    print(d2.groupby(["symbol", "bucket"], observed=True).apply(stats))
    if a.out:
        df.to_csv(a.out, index=False)


main()

import glob
import os
import sqlite3
import numpy as np
import pandas as pd

print("=== 1. BTC PAPER TRADING DBs ===")
for p in sorted(glob.glob("data/*btc*paper_trading.sqlite3") + ["data/paper_trading.sqlite3"]):
    con = sqlite3.connect(p)
    cur = con.cursor()
    tables = [r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
    if "closed_trades" in tables:
        cols = [d[1] for d in cur.execute("PRAGMA table_info(closed_trades)").fetchall()]
        pnl_col = "pnl" if "pnl" in cols else ("realized_pnl" if "realized_pnl" in cols else None)
        origin_col = "origin" if "origin" in cols else ("owner" if "owner" in cols else None)
        r_col = "r_multiple" if "r_multiple" in cols else None
        open_count = cur.execute("SELECT COUNT(*) FROM open_positions WHERE symbol LIKE '%BTC%'").fetchone()[0] if "open_positions" in tables else 0
        time_col = "close_time" if "close_time" in cols else ("exit_time" if "exit_time" in cols else "NULL")
        q = f"""
        SELECT
            COALESCE({origin_col or "'?'"}, '?'),
            COUNT(*),
            SUM(CASE WHEN COALESCE({pnl_col or '0'}, 0) > 0 THEN 1 ELSE 0 END),
            ROUND(SUM(COALESCE({pnl_col or '0'}, 0)), 2),
            ROUND(SUM(COALESCE({r_col or '0'}, 0)), 2),
            MAX({time_col})
        FROM closed_trades
        WHERE symbol LIKE '%BTC%'
        GROUP BY COALESCE({origin_col or "'?'"}, '?')
        """
        rows = cur.execute(q).fetchall()
        if rows or open_count:
            print(f"{os.path.basename(p)} (open={open_count}): {rows}")
    con.close()

print("\n=== 2. BTC OHLCV DATA ===")
tfs = ["1M", "1w", "1d", "4h", "1h", "15min", "5min"]
for tf in tfs:
    path = f"data/ohlcv/{tf}/BTCUSDC/data.parquet"
    if not os.path.exists(path):
        print(f"{tf}: missing")
        continue
    df = pd.read_parquet(path)
    df = df.sort_values("time") if "time" in df.columns else df.sort_index()
    last_t = df["time"].iloc[-1] if "time" in df.columns else df.index[-1]
    c = df["close"].astype(float)
    h = df["high"].astype(float)
    l = df["low"].astype(float)

    e21 = c.ewm(span=21, adjust=False).mean()
    e50 = c.ewm(span=50, adjust=False).mean()
    e200 = c.ewm(span=200, adjust=False).mean()

    tr = pd.concat([(h - l), (h - c.shift(1)).abs(), (l - c.shift(1)).abs()], axis=1).max(axis=1)
    atr14 = tr.ewm(alpha=1/14, adjust=False).mean()

    delta = c.diff()
    gain = delta.clip(lower=0).ewm(alpha=1/14, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1/14, adjust=False).mean()
    rs = gain / loss.replace(0, np.nan)
    rsi14 = 100 - (100 / (1 + rs))

    up_move = h.diff()
    down_move = -l.diff()
    plus_dm = np.where((up_move > down_move) & (up_move > 0), up_move, 0.0)
    minus_dm = np.where((down_move > up_move) & (down_move > 0), down_move, 0.0)
    plus_di = 100 * pd.Series(plus_dm, index=df.index).ewm(alpha=1/14, adjust=False).mean() / atr14
    minus_di = 100 * pd.Series(minus_dm, index=df.index).ewm(alpha=1/14, adjust=False).mean() / atr14
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, np.nan)
    adx14 = dx.ewm(alpha=1/14, adjust=False).mean()

    ma20 = c.rolling(20).mean()
    std20 = c.rolling(20).std()
    bb_width = (4 * std20) / ma20 * 100

    atr_pct = (atr14.iloc[-1] / c.iloc[-1]) * 100
    atr_rank = (atr14.tail(200) <= atr14.iloc[-1]).mean() * 100 if len(atr14) >= 50 else np.nan
    bb_rank = (bb_width.tail(200) <= bb_width.iloc[-1]).mean() * 100 if len(bb_width.dropna()) >= 50 else np.nan

    print(
        f"{tf:5s} | rows={len(df):6d} | last={last_t} | close={c.iloc[-1]:.2f} | "
        f"E21={e21.iloc[-1]:.2f} E50={e50.iloc[-1]:.2f} E200={e200.iloc[-1]:.2f} | "
        f"RSI={rsi14.iloc[-1]:.1f} | ADX={adx14.iloc[-1]:.1f} (+DI={plus_di.iloc[-1]:.1f}, -DI={minus_di.iloc[-1]:.1f}) | "
        f"ATR={atr14.iloc[-1]:.2f} ({atr_pct:.2f}%, p{atr_rank:.0f}) | BBw={bb_width.iloc[-1]:.2f}% (p{bb_rank:.0f})"
    )

print("\n=== 3. RECENT 1D & 4H BARS ===")
for tf, n in [("1d", 14), ("4h", 18)]:
    df = pd.read_parquet(f"data/ohlcv/{tf}/BTCUSDC/data.parquet")
    df = df.sort_values("time") if "time" in df.columns else df.sort_index()
    print(f"--- {tf} last {n} ---")
    sub = df.tail(n)
    for idx, r in sub.iterrows():
        t = r["time"] if "time" in df.columns else idx
        print(f"  {t} | O={r['open']:.1f} H={r['high']:.1f} L={r['low']:.1f} C={r['close']:.1f}")

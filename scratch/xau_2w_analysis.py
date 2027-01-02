import glob
import json
import os
import sqlite3
import numpy as np
import pandas as pd


def analyze_ohlcv():
    print("=== OHLCV XAUUSDC (LAST 14 DAYS & 30 DAYS COMPARISON) ===")
    for tf in ["1d", "4h", "1h", "15min", "5min"]:
        files = sorted(glob.glob(f"data/ohlcv/{tf}/XAUUSDC/*.parquet"))
        if not files:
            print(tf, "NO FILES")
            continue
        dfs = [pd.read_parquet(f) for f in files[-4:]]
        df = pd.concat(dfs, ignore_index=True)
        ts_col = [c for c in df.columns if "time" in c.lower() or "ts" in c.lower() or "date" in c.lower()][0]
        df[ts_col] = pd.to_datetime(df[ts_col], utc=True)
        df = df.sort_values(ts_col).drop_duplicates(subset=[ts_col]).reset_index(drop=True)
        end_ts = df[ts_col].max()
        s14 = end_ts - pd.Timedelta(days=14)
        s28 = end_ts - pd.Timedelta(days=28)

        tr = np.maximum(
            df["high"] - df["low"],
            np.maximum((df["high"] - df["close"].shift(1)).abs(), (df["low"] - df["close"].shift(1)).abs()),
        )
        df["tr"] = tr
        df["atr14"] = tr.rolling(14).mean()
        df["rng"] = df["high"] - df["low"]
        df["body"] = (df["close"] - df["open"]).abs()
        df["wick"] = df["rng"] - df["body"]

        sub14 = df[df[ts_col] >= s14]
        prev14 = df[(df[ts_col] >= s28) & (df[ts_col] < s14)]

        print(f"\n--- TF {tf} | 14d: {len(sub14)} bars ({sub14[ts_col].min()} -> {end_ts}) ---")
        o0 = float(sub14.iloc[0]["open"])
        c1 = float(sub14.iloc[-1]["close"])
        hi = float(sub14["high"].max())
        lo = float(sub14["low"].min())
        print(f"  Price 14d: O={o0:.2f} H={hi:.2f} L={lo:.2f} C={c1:.2f} Net={c1-o0:+.2f} Span={hi-lo:.2f}")
        print(
            f"  Range 14d: med={sub14['rng'].median():.2f} p75={sub14['rng'].quantile(0.75):.2f} "
            f"p90={sub14['rng'].quantile(0.90):.2f} p95={sub14['rng'].quantile(0.95):.2f} max={sub14['rng'].max():.2f}"
        )
        print(
            f"  ATR14 14d: med={sub14['atr14'].median():.2f} p75={sub14['atr14'].quantile(0.75):.2f} "
            f"p90={sub14['atr14'].quantile(0.90):.2f} last={sub14['atr14'].iloc[-1]:.2f}"
        )
        if not prev14.empty:
            print(
                f"  Prev 14d : Range med={prev14['rng'].median():.2f} p90={prev14['rng'].quantile(0.90):.2f} "
                f"| ATR14 med={prev14['atr14'].median():.2f} p90={prev14['atr14'].quantile(0.90):.2f}"
            )
        wb = (sub14["wick"] / sub14["rng"].replace(0, np.nan)).median()
        print(f"  Wick/Range med={wb:.2f}")
        if tf == "1d":
            print("  Daily breakdown (last 14d):")
            for _, r in sub14.iterrows():
                dr = float(r["high"] - r["low"])
                dc = float(r["close"] - r["open"])
                wb_d = (dr - abs(dc)) / dr if dr > 0 else 0.0
                print(
                    f"    {str(r[ts_col])[:10]}: O={r['open']:.2f} H={r['high']:.2f} L={r['low']:.2f} "
                    f"C={r['close']:.2f} Chg={dc:+.2f} Rng={dr:.2f} Wick%={wb_d*100:.0f}%"
                )


def analyze_sqlite_trades():
    print("\n=== SQLITE LIVE/PAPER TRADES XAUUSDC (LAST 14 DAYS) ===")
    dbs = sorted(set(glob.glob("data/*xau*.sqlite3") + ["data/paper_trading.sqlite3"]))
    all_rows = []
    for db in dbs:
        if not os.path.exists(db):
            continue
        con = sqlite3.connect(db)
        tbls = [r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
        for t in ["positions", "paper_positions", "trades", "live_trades", "closed_positions"]:
            if t not in tbls:
                continue
            df = pd.read_sql_query(f"SELECT * FROM {t}", con)
            if df.empty:
                continue
            if "symbol" in df.columns:
                df = df[df["symbol"].astype(str).str.upper().str.contains("XAU")]
            if df.empty:
                continue
            df["_db"] = os.path.basename(db)
            df["_tbl"] = t
            all_rows.append(df)
        con.close()
    if not all_rows:
        print("No SQLite trades found.")
        return
    full = pd.concat(all_rows, ignore_index=True)
    ts_candidates = [c for c in ["opened_at", "entry_time", "created_at", "closed_at"] if c in full.columns]
    ts_col = ts_candidates[0] if ts_candidates else None
    if ts_col:
        full["_ts"] = pd.to_datetime(full[ts_col], utc=True, errors="coerce")
        cutoff = pd.Timestamp("2026-12-17T00:00:00Z")
        recent = full[full["_ts"] >= cutoff].copy()
    else:
        recent = full.copy()
    print(f"Total XAU rows across DBs: {len(full)}, since 2026-12-17: {len(recent)}")
    if recent.empty:
        return
    cols_show = [
        c
        for c in [
            "_db",
            "origin",
            "side",
            "status",
            "entry_price",
            "sl_price",
            "tp_price",
            "close_price",
            "pnl",
            "pnl_r",
            "close_reason",
            "opened_at",
            "closed_at",
        ]
        if c in recent.columns
    ]
    if "entry_price" in recent.columns and "sl_price" in recent.columns:
        recent["sl_dist"] = (pd.to_numeric(recent["entry_price"], errors="coerce") - pd.to_numeric(recent["sl_price"], errors="coerce")).abs()
        cols_show.append("sl_dist")
    recent = recent.sort_values("_ts" if "_ts" in recent.columns else cols_show[0])
    print("Columns available:", list(recent.columns))
    print(recent[cols_show].to_string(index=False))
    if "sl_dist" in recent.columns:
        s = recent["sl_dist"].dropna()
        print(
            f"\nSL dist stats (n={len(s)}): min={s.min():.2f} p25={s.quantile(0.25):.2f} "
            f"med={s.median():.2f} mean={s.mean():.2f} p75={s.quantile(0.75):.2f} max={s.max():.2f}"
        )


def analyze_journal_sl():
    print("\n=== RESEARCH JOURNAL ENTRIES MENTIONING SL / XAU (RECENT) ===")
    lines = [json.loads(l) for l in open("data/research/research_journal.jsonl", encoding="utf-8") if l.strip()]
    for x in lines[-12:]:
        print(
            f"- {x.get('id')} | {x.get('created_at') or x.get('ts_utc')} | {x.get('kind')} | {x.get('verdict')} | {x.get('flows')}\n"
            f"  title: {x.get('title')}\n"
            f"  summary: {x.get('summary')}"
        )


if __name__ == "__main__":
    analyze_ohlcv()
    analyze_sqlite_trades()
    analyze_journal_sl()

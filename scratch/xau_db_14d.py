import glob
import os
import sqlite3
import pandas as pd


def main():
    dbs = sorted(set(glob.glob("data/*xau*.sqlite3") + ["data/paper_trading.sqlite3"]))
    rows = []
    for db in dbs:
        if not os.path.exists(db):
            continue
        con = sqlite3.connect(db)
        tbls = [r[0] for r in con.execute("SELECT name FROM sqlite_master").fetchall()]
        for t in ["closed_trades", "open_positions"]:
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
            rows.append(df)
        con.close()
    if not rows:
        print("No XAU rows.")
        return
    full = pd.concat(rows, ignore_index=True)
    ts_col = "opened_at_msc" if "opened_at_msc" in full.columns else ("opened_at" if "opened_at" in full.columns else None)
    print("Columns:", list(full.columns))
    if ts_col == "opened_at_msc":
        full["_dt"] = pd.to_datetime(pd.to_numeric(full[ts_col], errors="coerce"), unit="ms", utc=True)
    elif ts_col:
        full["_dt"] = pd.to_datetime(full[ts_col], utc=True, errors="coerce")
    else:
        full["_dt"] = pd.NaT
    cutoff = pd.Timestamp("2026-12-17T00:00:00Z")
    rec = full[full["_dt"] >= cutoff].copy().sort_values("_dt")
    print(f"Total XAU trades all-time={len(full)}, last 14d (>=2026-12-17)={len(rec)}")
    if rec.empty:
        return
    ep = pd.to_numeric(rec.get("entry_price"), errors="coerce")
    sl = pd.to_numeric(rec.get("stop_loss", rec.get("initial_stop_loss")), errors="coerce")
    tp = pd.to_numeric(rec.get("take_profit"), errors="coerce")
    rec["sl_dist"] = (ep - sl).abs()
    rec["tp_dist"] = (tp - ep).abs()
    rec["rr"] = rec["tp_dist"] / rec["sl_dist"]
    cols = [c for c in ["_db", "_tbl", "_dt", "origin", "side", "entry_price", "stop_loss", "sl_dist", "tp_dist", "rr", "close_price", "realized_pnl", "close_reason"] if c in rec.columns]
    print(rec[cols].to_string(index=False))
    s = rec["sl_dist"].dropna()
    if not s.empty:
        print(f"\nActual SL dist 14d (n={len(s)}): min={s.min():.2f}, p25={s.quantile(0.25):.2f}, med={s.median():.2f}, mean={s.mean():.2f}, p75={s.quantile(0.75):.2f}, max={s.max():.2f}")
    if "close_reason" in rec.columns:
        print("\nClose reasons 14d:")
        print(rec["close_reason"].value_counts(dropna=False).to_string())


if __name__ == "__main__":
    main()

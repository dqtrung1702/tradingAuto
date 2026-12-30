import glob
import sqlite3

dbs = sorted(glob.glob("data/*xau*paper_trading.sqlite3") + ["data/paper_trading.sqlite3"])
for p in dbs:
    con = sqlite3.connect(p)
    con.row_factory = sqlite3.Row
    for tbl in ["open_positions", "closed_trades"]:
        cols = [r[1] for r in con.execute(f"PRAGMA table_info({tbl})").fetchall()]
        order_col = "opened_at" if "opened_at" in cols else ("open_time" if "open_time" in cols else "rowid")
        rows = con.execute(f"SELECT * FROM {tbl} WHERE symbol LIKE ? ORDER BY {order_col} DESC LIMIT 5", ("%XAU%",)).fetchall()
        for r in rows:
            d = dict(r)
            ts = str(d.get("opened_at") or d.get("open_time") or d.get("created_at") or "")
            if ts >= "2026-12-20":
                print(p, tbl, {k: d.get(k) for k in ["id", "symbol", "side", "entry_price", "sl_price", "tp_price", "opened_at", "open_time", "closed_at", "close_time", "realized_r", "pnl", "close_reason", "origin", "flow_id", "note"] if k in d})

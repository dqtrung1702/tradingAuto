import glob
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

def fmt_ts(msc):
    if not msc:
        return "-"
    return datetime.fromtimestamp(msc / 1000.0, tz=timezone.utc).strftime("%m-%d %H:%M")

dbs = ["data/paper_trading.sqlite3"] + sorted(glob.glob("data/*_paper_trading.sqlite3"))
for dbp in dbs:
    p = Path(dbp)
    if not p.exists():
        continue
    conn = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
    cur = conn.cursor()
    tables = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    if "closed_trades" not in tables:
        conn.close()
        continue
    rows = cur.execute(
        "SELECT COALESCE(o.origin, '?'), COUNT(*), "
        "SUM(CASE WHEN c.realized_pnl > 0 THEN 1 ELSE 0 END), "
        "SUM(CASE WHEN c.realized_pnl < 0 THEN 1 ELSE 0 END), "
        "ROUND(SUM(c.realized_pnl), 2), "
        "MIN(c.opened_at_msc), MAX(c.closed_at_msc) "
        "FROM closed_trades c "
        "LEFT JOIN paper_position_owners o ON c.position_id = o.position_id "
        "GROUP BY COALESCE(o.origin, '?') ORDER BY COALESCE(o.origin, '?')"
    ).fetchall()
    open_rows = cur.execute(
        "SELECT COALESCE(o.origin, '?'), COUNT(*), p.symbol, p.side "
        "FROM open_positions p "
        "LEFT JOIN paper_position_owners o ON p.position_id = o.position_id "
        "GROUP BY COALESCE(o.origin, '?'), p.symbol, p.side"
    ).fetchall()
    if rows or open_rows:
        print(f"DB: {p.name}")
        for r in rows:
            print(f"  CLOSED {r[0]:6s} n={r[1]:3d} W={r[2]:2d} L={r[3]:2d} PnL={r[4]:8.2f} [{fmt_ts(r[5])} .. {fmt_ts(r[6])}]")
        for r in open_rows:
            print(f"  OPEN   {r[0]:6s} n={r[1]} {r[2]} {r[3]}")
    conn.close()

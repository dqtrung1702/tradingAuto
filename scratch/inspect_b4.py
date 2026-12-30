import json
from pathlib import Path
import sqlite3

raw = Path(
    r"C:\Users\trung\.gemini\antigravity\brain\4c9d2245-2442-4ee3-ac6e-713136c58f9d\.system_generated\steps\84\output.txt"
).read_text(encoding="utf-8")
data = json.loads(raw[raw.index("{") :])
for t in data["trades"]:
    opp = [(o["timeframe"], round(o["distance_r"], 2)) for o in t["opposing_order_blocks"][:3]]
    print(
        t["entry_utc"][:16],
        f"{t['side']:4s}",
        f"{t['sl_pathology']:26s}",
        f"MFE={t['mfe_r']:.2f}R",
        f"e21={t['ema21_distance_atr']}",
        f"opp={opp}",
    )

conn = sqlite3.connect("data/btc_b4_paper_trading.sqlite3")
tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
print("B4 DB tables:", tables)
for tbl in tables:
    if "config" in tbl or "setting" in tbl or "state" in tbl:
        print(tbl, conn.execute(f"SELECT * FROM {tbl}").fetchall())

import json
import os
import sqlite3

db_path = "data/btc_b10_paper_trading.sqlite3"
print("DB exists:", os.path.exists(db_path))
if os.path.exists(db_path):
    con = sqlite3.connect(db_path)
    tabs = [r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
    print("Tables:", tabs)
    for t in tabs:
        cnt = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        print(f"  {t}: {cnt}")
    if "positions" in tabs:
        rows = con.execute("SELECT * FROM positions").fetchall()
        print("Positions:", len(rows))
        for r in rows[:10]:
            print(" ", r)

with open("data/backtest_runs/run_20261221T151420Z_8cee3833.json", encoding="utf-8") as f:
    d = json.load(f)

b10 = [t for t in d["trades"] if t.get("flow_id") == "B10"]
print(f"\nManifest B10 trades: {len(b10)}")
for idx, t in enumerate(b10, 1):
    print(
        f"{idx:2d} | {t['entry_utc'][:16]} -> {t['exit_utc'][:16]} | {t['side']:4s} | "
        f"entry={t['entry']:8.1f} sl={t['sl']:8.1f} tp={t['tp']:8.1f} risk={t['risk']:6.1f} | "
        f"{t['outcome']:8s} | R={t['r_mult']:+5.2f} | MFE={t.get('mfe_r',0):4.2f} | MAE={t.get('mae_r',0):4.2f} | "
        f"{t.get('lifecycle_note','')}"
    )

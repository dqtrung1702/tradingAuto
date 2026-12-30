from __future__ import annotations

import glob
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.analyzer import load_ticks_window
from app.config import get_settings
from app.indicators import resample_ticks
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperStore
from app.smc_auto import SMCAutoEngine


def main() -> None:
    print("=== SQLITE TABLES & RECENT ROWS ===")
    paths = [str(ROOT / "data" / "paper_trading.sqlite3")] + sorted(glob.glob(str(ROOT / "data" / "btc_b*_paper_trading.sqlite3")))
    for p in paths:
        con = sqlite3.connect(p)
        cur = con.cursor()
        tables = [r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
        print(Path(p).name, "->", tables)
        for t in tables:
            if t == "sqlite_sequence":
                continue
            cnt = cur.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
            if cnt > 0:
                rows = cur.execute(f"SELECT * FROM {t} ORDER BY rowid DESC LIMIT 2").fetchall()
                print(f"  {t} ({cnt}):", rows)
        con.close()

    print("Checking SQLite done.")


if __name__ == "__main__":
    main()

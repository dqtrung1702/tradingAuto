import json
import sqlite3
from pathlib import Path
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
SYMBOLS = ["XAUUSDc", "BTCUSDc", "GBPUSDc", "EURUSDc", "USDJPYc", "USTECc", "USOILc"]

out = {
    "ohlcv": {},
    "parquet_ticks": {},
    "journal_entries": [],
    "existing_manifests": [],
}

ohlcv_dir = ROOT / "data" / "ohlcv"
if ohlcv_dir.exists():
    for sym in SYMBOLS:
        sym_info = {}
        for p in sorted(ohlcv_dir.glob(f"*{sym}*")):
            if p.suffix.lower() == ".parquet":
                try:
                    t = pq.read_table(p, columns=["time"])
                    col = t.column("time")
                    if len(col) > 0:
                        sym_info[p.name] = {
                            "rows": len(col),
                            "min": str(col[0].as_py()),
                            "max": str(col[-1].as_py()),
                        }
                except Exception as e:
                    sym_info[p.name] = {"error": str(e)}
            elif p.suffix.lower() in (".csv", ".sqlite3", ".db"):
                sym_info[p.name] = {"size_bytes": p.stat().st_size}
        sym_subdir = ohlcv_dir / sym
        if sym_subdir.exists() and sym_subdir.is_dir():
            for p in sorted(sym_subdir.glob("*")):
                if p.suffix.lower() == ".parquet":
                    try:
                        pf = pq.ParquetFile(p)
                        cols = pf.schema.names
                        tcol = "time" if "time" in cols else ("timestamp" if "timestamp" in cols else cols[0])
                        t = pq.read_table(p, columns=[tcol])
                        col = t.column(tcol)
                        if len(col) > 0:
                            sym_info[f"{sym}/{p.name}"] = {
                                "rows": len(col),
                                "min": str(col[0].as_py()),
                                "max": str(col[-1].as_py()),
                                "col": tcol,
                            }
                    except Exception as e:
                        sym_info[f"{sym}/{p.name}"] = {"error": str(e)}
                else:
                    sym_info[f"{sym}/{p.name}"] = {"size_bytes": p.stat().st_size}
        out["ohlcv"][sym] = sym_info
    out["ohlcv_all_entries"] = [p.name for p in sorted(ohlcv_dir.iterdir())]

ticks_dir = ROOT / "data" / "parquet_ticks"
if ticks_dir.exists():
    out["ticks_all_entries"] = [p.name for p in sorted(ticks_dir.iterdir())]
    for sym in SYMBOLS:
        sym_dir = ticks_dir / sym
        files = []
        if sym_dir.exists() and sym_dir.is_dir():
            files = sorted(sym_dir.rglob("*.parquet"))
        else:
            files = sorted(ticks_dir.glob(f"*{sym}*.parquet"))
        if files:
            first_f = files[0]
            last_f = files[-1]
            info = {
                "file_count": len(files),
                "first_file": str(first_f.relative_to(ticks_dir)),
                "last_file": str(last_f.relative_to(ticks_dir)),
                "total_mb": round(sum(f.stat().st_size for f in files) / (1024 * 1024), 2),
            }
            for label, fp in [("first", first_f), ("last", last_f)]:
                try:
                    pf = pq.ParquetFile(fp)
                    cols = pf.schema.names
                    tcol = next((c for c in ("time_msc", "time", "timestamp", "ts") if c in cols), cols[0])
                    t = pq.read_table(fp, columns=[tcol])
                    col = t.column(tcol)
                    if len(col) > 0:
                        info[f"{label}_min"] = str(col[0].as_py())
                        info[f"{label}_max"] = str(col[-1].as_py())
                        info[f"{label}_col"] = tcol
                except Exception as e:
                    info[f"{label}_err"] = str(e)
            out["parquet_ticks"][sym] = info
        else:
            out["parquet_ticks"][sym] = {"file_count": 0}

rj_path = ROOT / "data" / "research" / "research_journal.jsonl"
if rj_path.exists():
    with rj_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            out["journal_entries"].append({
                "id": row.get("id"),
                "logged_at_utc": row.get("logged_at_utc"),
                "kind": row.get("kind"),
                "flows": row.get("flows"),
                "symbols": row.get("symbols"),
                "title": row.get("title"),
                "hypothesis": row.get("hypothesis"),
                "params_tested": row.get("params_tested"),
                "params_proven": row.get("params_proven"),
                "verdict": row.get("verdict"),
                "applied": row.get("applied"),
                "metrics": row.get("metrics"),
                "summary": row.get("summary"),
                "config_changed_keys": row.get("config_changed_keys"),
                "config_hash": row.get("config_hash"),
            })

for mdir in [ROOT / "data" / "backtest_runs", ROOT / "scratch"]:
    if mdir.exists():
        for mp in sorted(mdir.rglob("run_*.json")):
            try:
                st = mp.stat()
                with mp.open("r", encoding="utf-8") as mf:
                    hdr = mf.read(4096)
                out["existing_manifests"].append({
                    "path": str(mp.relative_to(ROOT)),
                    "size_kb": round(st.st_size / 1024, 1),
                    "mtime": st.st_mtime,
                })
            except Exception:
                pass

dest = ROOT / "scratch" / "wave1_audit" / "quant_data_inventory.json"
dest.parent.mkdir(parents=True, exist_ok=True)
dest.write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding="utf-8")
print("WROTE", dest)

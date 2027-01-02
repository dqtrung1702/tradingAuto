from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq


def check_parquet_dir(root: Path | str) -> dict[str, Any]:
    root_path = Path(root)
    if not root_path.exists() or not root_path.is_dir():
        return {"ok": False, "exists": False, "root": str(root_path), "scanned": 0, "bad": []}
    files = sorted(p for p in root_path.rglob("*.parquet") if p.is_file())
    bad: list[tuple[Path, Exception]] = []
    for f in files:
        try:
            pq.read_table(f)
            print("OK", f)
        except Exception as e:
            print("BAD", f, type(e).__name__, str(e)[:200])
            bad.append((f, e))
    return {
        "ok": len(bad) == 0,
        "exists": True,
        "root": str(root_path),
        "scanned": len(files),
        "bad": bad,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="check_parquet.py")
    default_dir = Path(__file__).resolve().parents[1] / "data" / "parquet_ticks"
    parser.add_argument("--dir", default=str(default_dir), dest="parquet_dir")
    args = parser.parse_args(argv)
    res = check_parquet_dir(args.parquet_dir)
    if not res["exists"]:
        print("No parquet dir", res["root"])
        return 1
    bad = res["bad"]
    print("\nSummary:")
    print("Total files scanned:", res["scanned"])
    print("Bad files:", len(bad))
    for f, _ in bad:
        print("-", f)
    return 0 if res["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

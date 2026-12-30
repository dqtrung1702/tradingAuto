from __future__ import annotations

import json
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
OUT_DIR = Path(__file__).resolve().parent
SYMBOLS = ["XAUUSDc", "BTCUSDc", "GBPUSDc", "EURUSDc", "USDJPYc", "USTECc", "USOILc"]
KEY_TFS = ["1min", "3min", "5min", "9min", "15min", "30min", "45min", "1h", "2h", "4h", "1d"]


def scan_store(base_dir: Path) -> dict[str, dict[str, dict]]:
    out: dict[str, dict[str, dict]] = {s: {} for s in SYMBOLS}
    if not base_dir.exists():
        return out
    for tf_dir in sorted(p for p in base_dir.iterdir() if p.is_dir()):
        tf = tf_dir.name
        for sym in SYMBOLS:
            fp = tf_dir / sym.upper() / "data.parquet"
            if not fp.exists():
                continue
            try:
                df = pd.read_parquet(fp, columns=["datetime"])
                if df.empty:
                    continue
                dts = pd.to_datetime(df["datetime"], utc=True, errors="coerce").dropna()
                if dts.empty:
                    continue
                lo = dts.min()
                hi = dts.max()
                out[sym][tf] = {
                    "rows": int(len(dts)),
                    "start_utc": lo.isoformat(),
                    "end_utc": hi.isoformat(),
                    "span_days": round((hi - lo).total_seconds() / 86400.0, 2),
                    "active_days": int(dts.dt.strftime("%Y-%m-%d").nunique()),
                }
            except Exception as exc:
                out[sym][tf] = {"error": str(exc)}
    return out


def scan_merged() -> dict[str, dict[str, dict]]:
    out: dict[str, dict[str, dict]] = {s: {} for s in SYMBOLS}
    d1 = ROOT / "data" / "ohlcv"
    d2 = ROOT / "data" / "tuning" / "ohlcv"
    for sym in SYMBOLS:
        for tf in KEY_TFS:
            parts = []
            for d in (d1, d2):
                fp = d / tf / sym.upper() / "data.parquet"
                if fp.exists():
                    try:
                        df = pd.read_parquet(fp, columns=["datetime"])
                        if not df.empty:
                            parts.append(pd.to_datetime(df["datetime"], utc=True, errors="coerce").dropna())
                    except Exception:
                        pass
            if not parts:
                continue
            s = pd.concat(parts, ignore_index=True).drop_duplicates().sort_values()
            lo = s.min()
            hi = s.max()
            out[sym][tf] = {
                "rows": int(len(s)),
                "start_utc": lo.isoformat(),
                "end_utc": hi.isoformat(),
                "span_days": round((hi - lo).total_seconds() / 86400.0, 2),
                "active_days": int(s.dt.strftime("%Y-%m-%d").nunique()),
            }
    return out


def main() -> None:
    res = {
        "live_ohlcv": scan_store(ROOT / "data" / "ohlcv"),
        "tuning_ohlcv": scan_store(ROOT / "data" / "tuning" / "ohlcv"),
        "merged_key_tfs": scan_merged(),
    }
    p = OUT_DIR / "ohlcv_coverage_exact.json"
    p.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"WROTE {p}")


if __name__ == "__main__":
    main()

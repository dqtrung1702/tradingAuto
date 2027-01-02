from __future__ import annotations

from pathlib import Path
import sys
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.configs.risk_profiles import get_risk_profile

TICKS_DIR = ROOT / "data" / "parquet_ticks"
SYMBOLS = ["XAUUSDc", "EURUSDc", "GBPUSDc", "USDJPYc", "BTCUSDc", "USOILc", "USTECc"]

for sym in SYMBOLS:
    pdir = TICKS_DIR / sym.upper()
    files = sorted(pdir.glob("*.parquet"))
    if not files:
        print(f"{sym}: no tick files")
        continue
    sample_files = files[::max(1, len(files) // 45)]
    spreads = []
    holiday_spreads = []
    holiday_dates = {"20260101", "20260403", "20261224", "20261225", "20261228", "20261231"}
    for f in files:
        if f.stem in holiday_dates:
            df = pd.read_parquet(f, columns=["bid", "ask"])
            if not df.empty:
                sp = (df["ask"] - df["bid"]).to_numpy(dtype=np.float64)
                sp = sp[np.isfinite(sp) & (sp >= 0)]
                if len(sp):
                    holiday_spreads.append(sp)
    for f in sample_files:
        df = pd.read_parquet(f, columns=["bid", "ask"])
        if not df.empty:
            sp = (df["ask"] - df["bid"]).to_numpy(dtype=np.float64)
            sp = sp[np.isfinite(sp) & (sp >= 0)]
            if len(sp):
                spreads.append(sp[::10])
    all_sp = np.concatenate(spreads) if spreads else np.empty(0)
    hol_sp = np.concatenate(holiday_spreads) if holiday_spreads else np.empty(0)
    rp = get_risk_profile(sym)
    if len(all_sp):
        p50, p75, p90, p95, p99, mx = np.percentile(all_sp, [50, 75, 90, 95, 99, 100])
        h_p50 = float(np.percentile(hol_sp, 50)) if len(hol_sp) else 0.0
        h_p95 = float(np.percentile(hol_sp, 95)) if len(hol_sp) else 0.0
        print(
            f"{sym:8s} | rp.spread={rp.spread_cost:7.4f} | "
            f"p50={p50:7.4f} p75={p75:7.4f} p90={p90:7.4f} p95={p95:7.4f} p99={p99:7.4f} max={mx:8.4f} | "
            f"hol_p50={h_p50:7.4f} hol_p95={h_p95:7.4f}"
        )

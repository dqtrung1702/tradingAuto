import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd

data = json.loads(Path("scratch/autopsy_runs/run_20261222T011411Z_082d5d28.json").read_text(encoding="utf-8"))
x7 = [t for t in data["trades"] if t["flow_id"] == "X7"]

print(f"X7 total={len(x7)} | NetR={sum(t['r_mult'] for t in x7):+.2f}R")
print("\n--- BY UTC HOUR ---")
by_hr = {}
for t in x7:
    hr = pd.Timestamp(t["entry_utc"]).hour
    by_hr.setdefault(hr, []).append(t)
for hr in sorted(by_hr):
    ts = by_hr[hr]
    net = sum(t["r_mult"] for t in ts)
    sl = sum(1 for t in ts if t["r_mult"] < 0)
    print(f"  UTC {hr:02d} (VN {(hr+7)%24:02d}): n={len(ts):2d} SL={sl:2d} Net={net:+6.2f}R | trades={[(t['entry_utc'][5:16], t['side'], round(t['r_mult'],2), round(t.get('mfe_r',0) or 0,2)) for t in ts]}")

print("\n--- ALL X7 SL TRADES ---")
for t in x7:
    if t["r_mult"] < 0:
        print(f"  {t['entry_utc'][:16]} UTC | {t['side']:4s} @ {t['entry']:.2f} SL={t['sl']:.2f} TP={t['tp']:.2f} | r={t['r_mult']:+.2f}R | mfe={t.get('mfe_r')} mae={t.get('mae_r')} | path={t.get('sl_pathology')}")

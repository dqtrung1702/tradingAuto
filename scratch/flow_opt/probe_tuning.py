import sys
from dataclasses import replace
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import tuning_build_dataset as tbd
import tuning_common as tc

cfgs = {c.flow_id: c for c in tc.load_specialized_flow_configs()}
print({k: (v.poi_kind, v.htf_bias_tf, v.trigger_tf, v.setup_tf, v.macro_tf) for k, v in cfgs.items() if v.poi_kind == "liq_breakout"})
rng = np.random.default_rng(7)
idx_t = pd.date_range("2026-11-01", periods=3000, freq="15min", tz="UTC")
steps = rng.normal(0, 3.0, len(idx_t)) + 0.8 * np.sin(np.arange(len(idx_t)) / 150.0)
close = 3500.0 + np.cumsum(steps)
open_ = np.r_[close[0], close[:-1]]
high = np.maximum(open_, close) + rng.uniform(0.5, 3.0, len(idx_t))
low = np.minimum(open_, close) - rng.uniform(0.5, 3.0, len(idx_t))
df_t = pd.DataFrame({"datetime": idx_t, "open": open_, "high": high, "low": low, "close": close, "volume": 100.0})
agg = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
df_s = df_t.set_index("datetime").resample("1h").agg(agg).dropna().reset_index()
df_m = df_t.set_index("datetime").resample("4h").agg(agg).dropna().reset_index()
df_d = df_t.set_index("datetime").resample("1d").agg(agg).dropna().reset_index()
cfg = replace(cfgs["X2"], trigger_tf="15min", setup_tf="1h", macro_tf="4h", london_ny_only=False, htf_bias_tf=None)
rows = tbd.replay_specialized_flow(cfg, (df_t, df_s, df_m), 2, [0.12], idx_t[300])
print("rows none", len(rows), sorted({r["side"] for r in rows}) if rows else None)
cfg2 = replace(cfg, htf_bias_tf="1d")
rows2 = tbd.replay_specialized_flow(cfg2, (df_t, df_s, df_m), 2, [0.12], idx_t[300], extra_htf={"1d": df_d})
print("rows 1d", len(rows2))
print(rows[0].keys() if rows else None)

import sys
sys.path.insert(0, ".")
import bisect
import pandas as pd
import numpy as np
from scripts.backtest_live_parity import load_frames, TIMEFRAMES, atr, determine_structure_bias, find_institutional_pois, allowed_l1_zone_kinds, L1_POI_STACK_SIZE, L1_MAX_PRIOR_TOUCHES, L1_REJECT_DEEP_MITIGATED, L1_DISCOUNT_PULLBACK_CAP

frames = load_frames("XAUUSDc")
t_df = frames["5min"].sort_values("datetime").reset_index(drop=True)
s_df = frames["1h"].sort_values("datetime").reset_index(drop=True)
m_df = frames["4h"].sort_values("datetime").reset_index(drop=True)

t_cls = pd.to_datetime(t_df["datetime"], utc=True) + TIMEFRAMES["5min"]
s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + TIMEFRAMES["1h"]).tolist()
m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + TIMEFRAMES["4h"]).tolist()
t_atr = atr(t_df, 14).to_numpy(dtype=np.float64)

targets = {
    pd.Timestamp("2026-12-15T08:20:00Z"),
    pd.Timestamp("2026-12-17T07:50:00Z"),
    pd.Timestamp("2026-12-17T14:05:00Z"),
    pd.Timestamp("2026-12-18T14:40:00Z"),
    pd.Timestamp("2026-12-18T19:20:00Z"),
}

for i in range(len(t_df)):
    bc = t_cls.iloc[i]
    if bc in targets:
        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        m_sub = m_df.iloc[max(0, idx_m - 80):idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 120):idx_s].reset_index(drop=True)
        m_bias = determine_structure_bias(m_sub, left=2)
        s_bias = determine_structure_bias(s_sub.tail(60).reset_index(drop=True), left=2)
        print(f"{bc.isoformat()} | idx_m={idx_m} m_last={m_sub.iloc[-1]['datetime']} m_bias={m_bias} | idx_s={idx_s} s_last={s_sub.iloc[-1]['datetime']} s_bias60={s_bias} | c5={t_df.iloc[i]['close']} atr5={t_atr[i]:.4f}")

import sys
sys.path.insert(0, ".")
import pandas as pd
import pandas as pd
from app.smc_strategy import (
    determine_structure_bias,
    find_institutional_pois,
    allowed_l1_zone_kinds,
)
from app.smc_auto import (
    L1_MAX_PRIOR_TOUCHES,
    L1_REJECT_DEEP_MITIGATED,
    L1_DISCOUNT_PULLBACK_CAP,
)
from app.configs.symbol_profiles import get_symbol_profile

sym = "XAUUSDc"
prof = get_symbol_profile(sym)
df_4h = pd.read_parquet("data/ohlcv/4h/XAUUSDC").sort_values("datetime").reset_index(drop=True)
df_1h = pd.read_parquet("data/ohlcv/1h/XAUUSDC").sort_values("datetime").reset_index(drop=True)
df_5m = pd.read_parquet("data/ohlcv/5min/XAUUSDC").sort_values("datetime").reset_index(drop=True)

df_4h["close_t"] = pd.to_datetime(df_4h["datetime"], utc=True) + pd.Timedelta(hours=4)
df_1h["close_t"] = pd.to_datetime(df_1h["datetime"], utc=True) + pd.Timedelta(hours=1)
df_5m["close_t"] = pd.to_datetime(df_5m["datetime"], utc=True) + pd.Timedelta(minutes=5)

targets = [
    "2026-12-15T08:20:00Z",
    "2026-12-17T07:50:00Z",
    "2026-12-17T14:05:00Z",
    "2026-12-18T14:40:00Z",
    "2026-12-18T14:45:00Z",
]

for ts_str in targets:
    ts = pd.Timestamp(ts_str)
    m_sub = df_4h[df_4h["close_t"] <= ts].tail(80).reset_index(drop=True)
    s_sub = df_1h[df_1h["close_t"] <= ts].tail(120).reset_index(drop=True)
    t_sub = df_5m[df_5m["close_t"] <= ts].tail(40).reset_index(drop=True)
    m_bias = determine_structure_bias(m_sub, left=2)
    s_bias = determine_structure_bias(s_sub.tail(60).reset_index(drop=True), left=2)
    s_win = s_sub.tail(80).reset_index(drop=True)
    local_bias = determine_structure_bias(s_win, left=2)
    is_counter = bool(local_bias is not None and m_bias is not None and local_bias != m_bias)
    eps = []
    if m_bias in ("buy", "sell"):
        allowed = allowed_l1_zone_kinds(ob_only=True, composite_poi=False)
        s_last = pd.Timestamp(s_win.iloc[-1]["datetime"])
        eps = [
            ep for ep in find_institutional_pois(
                s_win,
                m_bias,
                left=2,
                strong_ob_only=True,
                max_prior_touches=L1_MAX_PRIOR_TOUCHES,
                reject_deep_mitigated=L1_REJECT_DEEP_MITIGATED,
                is_counter_local=is_counter,
                discount_pullback_cap=L1_DISCOUNT_PULLBACK_CAP,
                composite_poi=False,
            )
            if pd.Timestamp(ep.zone.formed_at) < s_last and (allowed is None or ep.zone.kind in allowed)
        ]
    last_5m = t_sub.iloc[-1] if not t_sub.empty else None
    print(f"=== {ts_str} | 4h_bias={m_bias} | 1h_bias_60={s_bias} | 1h_local_80={local_bias} | POIs={len(eps)} ===")
    for ep in eps[-4:]:
        print(f"  POI {ep.zone.kind} {ep.zone.side} [{ep.zone.lower:.2f}, {ep.zone.upper:.2f}] formed={ep.zone.formed_at} dr={ep.dr_pos:.2f}")
    if last_5m is not None:
        print(f"  last_5m: {last_5m['datetime']} O={last_5m['open']} H={last_5m['high']} L={last_5m['low']} C={last_5m['close']}")

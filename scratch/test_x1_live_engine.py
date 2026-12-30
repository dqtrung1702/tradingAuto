import sys
sys.path.insert(0, ".")
import pandas as pd
from app.smc_auto import SMCAutoEngine
from app.paper_store import PaperStore
from app.smc_strategy import determine_structure_bias

store = PaperStore("data/paper_trading.sqlite3")
eng = SMCAutoEngine(store=store, settings=None, executor=None, market_data=None, symbol="XAUUSDc")
eng.initialize()
print(
    "Engine state:",
    "max_chase_atr=", eng._max_chase_atr,
    "align_setup=", eng._requires_l1_setup_alignment(),
    "ob_only=", eng._is_l1_ob_only_symbol(),
    "london_ny=", eng._requires_l1_london_ny_only(),
    "tfs=", (eng._trigger_tf, eng._setup_tf, eng._macro_tf),
)

df_4h = pd.read_parquet("data/ohlcv/4h/XAUUSDC").sort_values("datetime").reset_index(drop=True)
df_1h = pd.read_parquet("data/ohlcv/1h/XAUUSDC").sort_values("datetime").reset_index(drop=True)
df_5m = pd.read_parquet("data/ohlcv/5min/XAUUSDC").sort_values("datetime").reset_index(drop=True)

df_4h["close_t"] = pd.to_datetime(df_4h["datetime"], utc=True) + pd.Timedelta(hours=4)
df_1h["close_t"] = pd.to_datetime(df_1h["datetime"], utc=True) + pd.Timedelta(hours=1)
df_5m["close_t"] = pd.to_datetime(df_5m["datetime"], utc=True) + pd.Timedelta(minutes=5)

for ts_str in ["2026-12-15T08:20:00Z", "2026-12-17T07:50:00Z", "2026-12-17T14:05:00Z", "2026-12-18T14:40:00Z"]:
    ts = pd.Timestamp(ts_str)
    m_sub = df_4h[df_4h["close_t"] <= ts].tail(120).reset_index(drop=True)
    s_sub = df_1h[df_1h["close_t"] <= ts].tail(120).reset_index(drop=True)
    t_sub = df_5m[df_5m["close_t"] <= ts].tail(120).reset_index(drop=True)
    m_bias = determine_structure_bias(m_sub.tail(80).reset_index(drop=True), left=eng._swing_left)
    s_bias = determine_structure_bias(s_sub.tail(60).reset_index(drop=True), left=eng._swing_left)
    print(f"{ts_str} | m_bias={m_bias} | s_bias60={s_bias} | align_req={eng._requires_l1_setup_alignment()}")

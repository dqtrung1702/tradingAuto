from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.analyzer import load_ticks_window
from app.config import get_settings
from app.experimental_flows import ExperimentalFlowConfig, ExperimentalFlowRunner
from app.indicators import atr, resample_ticks
from app.ohlcv_store import ParquetOHLCVStore
from app.smc_strategy import determine_structure_bias


def main() -> None:
    settings = get_settings()
    df_ticks = load_ticks_window(settings, symbol="BTCUSDc", days=14)
    ohlcv_store = ParquetOHLCVStore(str(ROOT / "data" / "ohlcv"))
    now_ts = pd.Timestamp(df_ticks["datetime"].iloc[-1])

    tfs = ["5min", "9min", "15min", "20min", "1h", "2h", "4h"]
    full_frames: dict[str, pd.DataFrame] = {}
    for tf in tfs:
        df_store = ohlcv_store.load_frame(tf, "BTCUSDc")
        df_tick_tf = resample_ticks(df_ticks, timeframe=tf)
        if not df_store.empty and not df_tick_tf.empty:
            df_tf = pd.concat([df_store, df_tick_tf], ignore_index=True)
            df_tf = df_tf.drop_duplicates(subset=["datetime"], keep="last").sort_values("datetime").reset_index(drop=True)
        elif not df_tick_tf.empty:
            df_tf = df_tick_tf
        else:
            df_tf = df_store
        delta = pd.Timedelta(tf)
        if not df_tf.empty:
            last_open = pd.Timestamp(df_tf["datetime"].iloc[-1])
            if last_open + delta > now_ts:
                df_tf = df_tf.iloc[:-1].reset_index(drop=True)
        full_frames[tf] = df_tf.tail(400).reset_index(drop=True)

    print("=== 4H BIAS TIMELINE (Last 10 4h bars) ===")
    df_4h = full_frames["4h"]
    for idx in range(max(80, len(df_4h) - 10), len(df_4h) + 1):
        sub = df_4h.iloc[:idx].tail(80).reset_index(drop=True)
        b = determine_structure_bias(sub, left=3)
        row = df_4h.iloc[idx - 1]
        print(f"  4h {row['datetime']} O={row['open']:.1f} H={row['high']:.1f} L={row['low']:.1f} C={row['close']:.1f} -> bias(L3)={b}")

    print("\n=== 1H BIAS & EMA21 TIMELINE (Last 14 1h bars) ===")
    df_1h = full_frames["1h"]
    e21_1h = df_1h["close"].astype(float).ewm(span=21, adjust=False).mean()
    atr_1h = atr(df_1h, period=14)
    for idx in range(max(80, len(df_1h) - 14), len(df_1h) + 1):
        sub = df_1h.iloc[:idx].tail(80).reset_index(drop=True)
        b = determine_structure_bias(sub, left=3)
        row = df_1h.iloc[idx - 1]
        dist = (float(row["close"]) - float(e21_1h.iloc[idx - 1])) / float(atr_1h.iloc[idx - 1])
        print(f"  1h {row['datetime']} C={row['close']:.1f} E21={e21_1h.iloc[idx-1]:.1f} ({dist:+.2f} ATR) -> bias(L3)={b}")

    print("\n=== REPLAY LAST 12H (15min step) FOR B2..B10 ===")
    with open(ROOT / "configs" / "btc_flows_config.json", "r", encoding="utf-8") as f:
        btc_cfg = json.load(f)

    df_15m = full_frames["15min"]
    start_dt = now_ts - pd.Timedelta(hours=12)
    step_times = df_15m[df_15m["datetime"] >= start_dt]["datetime"].tolist()

    valid_fields = set(ExperimentalFlowConfig.__dataclass_fields__.keys())
    for fid, raw in btc_cfg.items():
        clean_raw = {k: v for k, v in raw.items() if k in valid_fields}
        clean_raw["live_mode"] = False
        cfg = ExperimentalFlowConfig(**clean_raw)
        runner = ExperimentalFlowRunner(cfg, market_data=None, settings=settings, live_executor=None)
        statuses = []
        for ts in step_times:
            sub_frames = {}
            for tf_name, df_all in full_frames.items():
                tf_delta = pd.Timedelta(tf_name)
                sub_frames[tf_name] = df_all[pd.to_datetime(df_all["datetime"], utc=True) + tf_delta <= pd.to_datetime(ts, utc=True) + pd.Timedelta(minutes=15)].reset_index(drop=True)
            runner.warm_up("BTCUSDc", sub_frames)
            st = runner._latest_status
            if not statuses or statuses[-1][1] != st:
                statuses.append((str(ts), st))
        print(f"\n  [{fid}] ({cfg.poi_kind} {cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf}):")
        for t_str, st in statuses[-6:]:
            print(f"    {t_str} -> {st}")


if __name__ == "__main__":
    main()

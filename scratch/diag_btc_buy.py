from __future__ import annotations

import glob
import json
import sqlite3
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
    print(f"Loaded BTCUSDc ticks: rows={len(df_ticks)}, first={df_ticks['datetime'].iloc[0]}, last={df_ticks['datetime'].iloc[-1]}")
    last_row = df_ticks.iloc[-1]
    print(f"Latest tick: dt={last_row['datetime']}, bid={last_row.get('bid')}, ask={last_row.get('ask')}, mid={last_row.get('mid')}")

    ohlcv_store = ParquetOHLCVStore(str(ROOT / "data" / "ohlcv"))
    tfs = ["5min", "9min", "15min", "20min", "1h", "2h", "4h", "1d"]
    closed_frames: dict[str, pd.DataFrame] = {}

    now_ts = pd.Timestamp(df_ticks["datetime"].iloc[-1])
    print("\n=== TIMEFRAME STRUCTURE & EMA21 SUMMARY (Closed bars) ===")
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
        delta = pd.Timedelta(tf.replace("min", "T") if tf.endswith("min") else tf)
        if not df_tf.empty:
            last_open = pd.Timestamp(df_tf["datetime"].iloc[-1])
            if last_open + delta > now_ts:
                df_tf = df_tf.iloc[:-1].reset_index(drop=True)
        closed_frames[tf] = df_tf
        if len(df_tf) < 25:
            print(f"  {tf:5s}: insufficient bars ({len(df_tf)})")
            continue
        bias_l3 = determine_structure_bias(df_tf.tail(80).reset_index(drop=True), left=3)
        bias_l2 = determine_structure_bias(df_tf.tail(80).reset_index(drop=True), left=2)
        closes = df_tf["close"].astype(float)
        e21 = float(closes.ewm(span=21, adjust=False).mean().iloc[-1])
        a14 = float(atr(df_tf, period=14).iloc[-1])
        c = float(closes.iloc[-1])
        dist_atr = (c - e21) / a14 if a14 > 0 else 0.0
        last_dt = df_tf["datetime"].iloc[-1]
        print(
            f"  {tf:5s}: bars={len(df_tf):4d} last_closed={last_dt} close={c:9.2f} "
            f"e21={e21:9.2f} ({dist_atr:+.2f} ATR) atr14={a14:7.2f} | bias(L3)={str(bias_l3):4s} bias(L2)={str(bias_l2):4s}"
        )

    print("\n=== BTC EXPERIMENTAL FLOWS (B2..B10) EVALUATION ===")
    with open(ROOT / "configs" / "btc_flows_config.json", "r", encoding="utf-8") as f:
        btc_cfg = json.load(f)

    for fid, raw in btc_cfg.items():
        cfg = ExperimentalFlowConfig(**{**raw, "live_mode": False})
        runner = ExperimentalFlowRunner(cfg, market_data=None, settings=settings, live_executor=None)
        orig_live = raw.get("live_mode")
        runner.warm_up("BTCUSDc", closed_frames)
        print(
            f"  {fid:3s} ({cfg.poi_kind:20s} {cfg.trigger_tf}/{cfg.setup_tf}/{cfg.macro_tf}, live={orig_live}): "
            f"macro={runner._bias}, setup={runner._setup_bias}, trig={runner._trigger_bias} -> {runner._latest_status}"
        )

    print("\n=== BTC SQLITE POSITIONS & TODAY ORDERS ===")
    for p in ["data/paper_trading.sqlite3"] + sorted(glob.glob(str(ROOT / "data" / "btc_b*_paper_trading.sqlite3"))):
        con = sqlite3.connect(p)
        cur = con.cursor()
        tables = [r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
        open_pos = []
        recent = []
        if "paper_positions" in tables:
            open_pos = cur.execute("SELECT id, symbol, side, entry_price, sl_price, tp_price, opened_at FROM paper_positions").fetchall()
        if "paper_orders" in tables:
            recent = cur.execute(
                "SELECT id, symbol, side, status, entry_price, realized_pnl_usd, opened_at, closed_at FROM paper_orders ORDER BY id DESC LIMIT 3"
            ).fetchall()
        if open_pos or recent:
            print(f"  {Path(p).name}: open={open_pos}")
            for r in recent:
                print(f"    order: {r}")
        con.close()


if __name__ == "__main__":
    main()

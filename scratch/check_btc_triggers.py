import glob
import json
import math
import sqlite3
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.experimental_flows import evaluate_range_mean_reversion_signal
from app.indicators import adx, atr, ema, wilder_rsi
from app.ohlcv_store import ParquetOHLCVStore
from app.smc_strategy import (
    detect_poi_zones_by_kind,
    determine_structure_bias,
    find_standalone_sfp_sweep,
)


def main() -> None:
    store = ParquetOHLCVStore(ROOT / "data" / "ohlcv")
    tfs = ["5min", "9min", "15min", "20min", "1h", "2h", "4h", "1d"]
    frames = {tf: store.load_frame(tf, "BTCUSDc").sort_values("datetime").reset_index(drop=True) for tf in tfs}

    print("=== LATEST BARS & BIAS ===")
    for tf in tfs:
        df = frames[tf]
        last_dt = df["datetime"].iloc[-1]
        c = float(df["close"].iloc[-1])
        h = float(df["high"].iloc[-1])
        l = float(df["low"].iloc[-1])
        e21 = float(ema(df["close"].astype(float), 21).iloc[-1])
        adx_v = float(adx(df, 14).iloc[-1])
        rsi_v = float(wilder_rsi(df["close"].astype(float), 14).iloc[-1])
        atr_v = float(atr(df, 14).iloc[-1])
        b2 = determine_structure_bias(df.tail(80).reset_index(drop=True), left=2)
        b3 = determine_structure_bias(df.tail(80).reset_index(drop=True), left=3)
        print(
            f"{tf:5s} | {last_dt} | C={c:.1f} H={h:.1f} L={l:.1f} | "
            f"E21={e21:.1f} ({(c-e21)/atr_v:+.2f}xATR) | ADX={adx_v:.1f} RSI={rsi_v:.1f} ATR={atr_v:.1f} | "
            f"Bias(L2/L3)={b2}/{b3}"
        )

    print("\n=== OPEN POSITIONS IN DBs ===")
    for p in sorted(glob.glob(str(ROOT / "data" / "*btc*paper_trading.sqlite3")) + [str(ROOT / "data" / "paper_trading.sqlite3")]):
        con = sqlite3.connect(p)
        try:
            rows = con.execute("SELECT symbol, side, entry_price, stop_loss, take_profit FROM open_positions WHERE symbol LIKE '%BTC%'").fetchall()
            if rows:
                print(f"  {Path(p).name}: {rows}")
        except Exception:
            pass
        finally:
            con.close()

    print("\n=== FLOW-BY-FLOW TRIGGER CHECK ===")
    with open(ROOT / "configs" / "btc_flows_config.json", encoding="utf-8") as f:
        cfgs = json.load(f)

    for fid, c in cfgs.items():
        t_df = frames[c["trigger_tf"]].tail(120).reset_index(drop=True)
        s_df = frames[c["setup_tf"]].tail(120).reset_index(drop=True)
        m_df = frames[c["macro_tf"]].tail(80).reset_index(drop=True)
        d1_df = frames["1d"].tail(60).reset_index(drop=True)
        left = int(c.get("swing_left", 3))
        m_left = int(c.get("macro_swing_left") or left)
        mb = determine_structure_bias(m_df, left=m_left)
        sb = determine_structure_bias(s_df, left=left)
        tb = determine_structure_bias(t_df, left=left)
        kind = c["poi_kind"]

        detail = ""
        if kind == "range_mean_reversion":
            side, z, reason = evaluate_range_mean_reversion_signal(
                trig_df=t_df, setup_df=s_df, macro_df=m_df, d1_df=d1_df,
                max_macro_adx=float(c.get("max_macro_adx", 25.0)),
                max_setup_adx=float(c.get("max_setup_adx", 32.0)),
                bb_period=int(c.get("bb_period", 20)),
                bb_std=float(c.get("bb_std", 2.0)),
                min_setup_e21_stretch_atr=float(c.get("min_setup_e21_stretch_atr", 1.2)),
                d1_trend_align_adx=c.get("d1_trend_align_adx", 25.0),
            )
            detail = f"MR={side or 'NONE'} ({reason})"
        elif kind == "range_breakout":
            lb = int(c.get("breakout_lookback", 20))
            win = t_df.iloc[-(lb + 1):-1]
            hi_b, lo_b = float(win["high"].max()), float(win["low"].min())
            cl = float(t_df["close"].iloc[-1])
            detail = f"Box{lb}=[{lo_b:.1f}, {hi_b:.1f}] C={cl:.1f} align={sb == mb}"
        elif kind == "sfp_sweep":
            sfp = find_standalone_sfp_sweep(
                t_df, mb or sb or "buy",
                min_penetration_atr=float(c.get("min_penetration_atr", 0.04)),
                max_penetration_atr=float(c.get("max_penetration_atr", 0.85)),
                min_wick_body_ratio=float(c.get("min_wick_body_ratio", 1.25)),
            )
            detail = f"SFP={sfp}"
        else:
            zones = detect_poi_zones_by_kind(s_df, mb or sb or "buy", kind, left=left) if (mb or sb) else []
            detail = f"zones={len(zones)}"
            if zones:
                z = zones[-1]
                detail += f" last=[{z.lower:.1f}, {z.upper:.1f}]({z.side})"

        print(f"  {fid:3s} ({kind:20s} {c['trigger_tf']}/{c['setup_tf']}/{c['macro_tf']}): T/S/M={tb}/{sb}/{mb} | {detail}")


if __name__ == "__main__":
    main()

import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.ohlcv_store import ParquetOHLCVStore
from scripts.backtest_live_parity import SymbolPriceStream, _merge_ohlcv_from_ticks
from scratch.optimize_b10_mr import run_b10_grid, summarize


def main() -> None:
    sym = "BTCUSDc"
    store = ParquetOHLCVStore(ROOT / "data" / "ohlcv")
    frames = {tf: store.load_frame(tf, sym) for tf in ["1min", "5min", "15min", "1h", "4h", "1d"]}
    end_ts = pd.to_datetime(frames["15min"]["datetime"], utc=True).max()
    start_ts = end_ts - pd.Timedelta(days=60)
    mid_ts = start_ts + pd.Timedelta(days=30)
    stream = SymbolPriceStream(sym, frames, start_ts, ROOT / "data" / "parquet_ticks")
    _merge_ohlcv_from_ticks(frames, stream, {"5min", "15min", "1h", "4h"})

    print("--- PLATEAU 15m (ADX4<=25, ADX1<=32, D1 align) ---")
    for bb in [1.8, 1.9, 2.0, 2.1]:
        tx = run_b10_grid(
            frames, stream, start_ts,
            trig_tf="15min", max_macro_adx=25.0, max_setup_adx=32.0,
            bb_std=bb, min_stretch_1h_atr=1.2, use_mss=False, d1_mode="trend_align",
        )
        summarize(f"15m bb={bb:.1f} adx4<=25 adx1<=32", tx, mid_ts)

    print("\n--- PLATEAU 5m MSS (ADX4<=25, D1 align) ---")
    for bb in [1.7, 1.8, 1.9, 2.0]:
        for adx4 in [22.0, 25.0, 28.0]:
            tx = run_b10_grid(
                frames, stream, start_ts,
                trig_tf="5min", max_macro_adx=adx4, max_setup_adx=99.0,
                bb_std=bb, min_stretch_1h_atr=1.0, use_mss=True, d1_mode="trend_align",
            )
            summarize(f"5m MSS bb={bb:.1f} adx4<={adx4:.0f}", tx, mid_ts)


if __name__ == "__main__":
    main()

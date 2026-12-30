from dataclasses import asdict
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import get_settings
from app.ohlcv_store import ParquetOHLCVStore
import scripts.backtest_live_parity as blp
from scratch.optimize_b4 import run_b4_variant, summarize


def to_manifest(trades: list[blp.SimTrade], start_utc: pd.Timestamp) -> dict:
    rows = []
    for t in trades:
        d = asdict(t)
        d["entry_utc"] = t.entry_utc.isoformat()
        d["exit_utc"] = t.exit_utc.isoformat()
        rows.append(d)
    return {
        "start_utc": start_utc.isoformat(),
        "symbols": ["BTCUSDc"],
        "flows": ["B4"],
        "trades": rows,
    }


def main() -> None:
    sym = "BTCUSDc"
    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    parquet_dir = ROOT / settings.parquet_dir
    start_utc = pd.Timestamp(datetime.now(timezone.utc) - timedelta(days=180))
    all_tfs = ("3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h")
    frames: dict[str, pd.DataFrame] = {}
    for tf in all_tfs:
        df_main = store.load_frame(tf, sym)
        df_tune = tuning_store.load_frame(tf, sym)
        if not df_main.empty and not df_tune.empty:
            m_df = pd.concat(
                [df_tune.assign(datetime=pd.to_datetime(df_tune["datetime"], utc=True)), df_main.assign(datetime=pd.to_datetime(df_main["datetime"], utc=True))],
                ignore_index=True,
            )
            frames[tf] = m_df.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)
        elif not df_main.empty:
            frames[tf] = df_main
        else:
            frames[tf] = df_tune
    stream = blp.SymbolPriceStream(sym, frames, start_utc, parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, set(all_tfs))
    news_wins = blp._merge_archived_news_windows(sym, blp._precompute_news_windows_msc(sym))
    cfgs = {c.flow_id: c for c in blp._load_experimental_configs()}
    b4 = cfgs["B4"]

    out_dir = ROOT / "scratch" / "b4_ob_room"
    out_dir.mkdir(parents=True, exist_ok=True)

    base = run_b4_variant(sym, b4, frames, stream, news_wins, start_utc)
    (out_dir / "baseline.json").write_text(json.dumps(to_manifest(base, start_utc), indent=2, default=float), encoding="utf-8")

    c06 = run_b4_variant(sym, b4, frames, stream, news_wins, start_utc, min_opp_ob_room_r=0.6, opp_ob_tfs=("1h", "4h"))
    (out_dir / "cand_06.json").write_text(json.dumps(to_manifest(c06, start_utc), indent=2, default=float), encoding="utf-8")

    c08 = run_b4_variant(sym, b4, frames, stream, news_wins, start_utc, min_opp_ob_room_r=0.8, opp_ob_tfs=("1h", "4h"))
    (out_dir / "cand_08.json").write_text(json.dumps(to_manifest(c08, start_utc), indent=2, default=float), encoding="utf-8")

    print("--- 15min/1h/4h + opp_ob_room_r (1h/4h) ---")
    b1h = run_b4_variant(sym, b4, frames, stream, news_wins, start_utc, setup_tf_override="1h")
    b1h_map = {t.entry_utc: t for t in b1h if t.outcome != "OPEN"}
    summarize("1h Baseline (15min/1h/4h)", b1h)
    for r in (0.6, 0.8, 1.0):
        t1h = run_b4_variant(sym, b4, frames, stream, news_wins, start_utc, setup_tf_override="1h", min_opp_ob_room_r=r, opp_ob_tfs=("1h", "4h"))
        summarize(f"1h + opp_ob_room_r >= {r:.1f}", t1h, b1h_map)


if __name__ == "__main__":
    main()

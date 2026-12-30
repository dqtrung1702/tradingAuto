from __future__ import annotations

from pathlib import Path
import sys
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import scripts.backtest_live_parity as btlp
from app.experimental_flows import resolve_effective_flow_configs
from app.vector_core import load_merged_symbol_frames
from scratch.b9_research.run_b9_experiments import precompute_candidate_events, replay_events, summarize


def main() -> None:
    cfgs = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    b9_cfg = cfgs["B9"]
    all_tfs = ("1min", "3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h", "1d")
    raw_frames = load_merged_symbol_frames(
        "BTCUSDc",
        all_tfs,
        main_ohlcv_dir=ROOT / "data" / "ohlcv",
        tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
    )
    start_1y = pd.Timestamp("2026-01-01T00:00:00Z")
    start_tick = pd.Timestamp("2026-08-15T00:00:00Z")
    end_utc = pd.Timestamp("2026-12-22T21:30:00Z")

    stream_1y = btlp.SymbolPriceStream("BTCUSDc", dict(raw_frames), start_1y, ROOT / "data" / "parquet_ticks")
    frames_1y = dict(raw_frames)
    btlp._merge_ohlcv_from_ticks(frames_1y, stream_1y, {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h"})
    news_wins = btlp._merge_archived_news_windows("BTCUSDc", btlp._precompute_news_windows_msc("BTCUSDc"))

    events_1y = precompute_candidate_events(b9_cfg, frames_1y, stream_1y, news_wins, start_1y, lookbacks=(20,))

    combos: list[tuple[str, dict[str, Any]]] = [
        ("0. BASELINE", {}),
        ("A1. box<=3.8", {"max_box_width_atr": 3.8}),
        ("A2. box<=4.0", {"max_box_width_atr": 4.0}),
        ("A3. box<=4.1", {"max_box_width_atr": 4.1}),
        ("A4. box<=4.2", {"max_box_width_atr": 4.2}),
        ("A5. box<=4.4", {"max_box_width_atr": 4.4}),
        ("B1. stretch<=2.0", {"max_setup_stretch": 2.0}),
        ("B2. stretch<=2.2", {"max_setup_stretch": 2.2}),
        ("B3. stretch<=2.3", {"max_setup_stretch": 2.3}),
        ("B4. stretch<=2.5", {"max_setup_stretch": 2.5}),
        ("AB1. box<=3.8 + stretch<=2.2", {"max_box_width_atr": 3.8, "max_setup_stretch": 2.2}),
        ("AB2. box<=4.0 + stretch<=2.0", {"max_box_width_atr": 4.0, "max_setup_stretch": 2.0}),
        ("AB3. box<=4.0 + stretch<=2.2", {"max_box_width_atr": 4.0, "max_setup_stretch": 2.2}),
        ("AB4. box<=4.0 + stretch<=2.3", {"max_box_width_atr": 4.0, "max_setup_stretch": 2.3}),
        ("AB5. box<=4.0 + stretch<=2.5", {"max_box_width_atr": 4.0, "max_setup_stretch": 2.5}),
        ("AB6. box<=4.2 + stretch<=2.2", {"max_box_width_atr": 4.2, "max_setup_stretch": 2.2}),
        ("AB7. box<=4.2 + stretch<=2.3", {"max_box_width_atr": 4.2, "max_setup_stretch": 2.3}),
        ("AB8. box<=4.2 + stretch<=2.5", {"max_box_width_atr": 4.2, "max_setup_stretch": 2.5}),
        ("AC1. box<=4.0 + ob>=0.60R", {"max_box_width_atr": 4.0, "min_ob_room_r": 0.60}),
        ("AC2. box<=4.0 + ob>=0.80R", {"max_box_width_atr": 4.0, "min_ob_room_r": 0.80}),
        ("AC3. box<=4.2 + ob>=0.80R", {"max_box_width_atr": 4.2, "min_ob_room_r": 0.80}),
        ("AD1. box<=4.0 + cd=6h", {"max_box_width_atr": 4.0, "sl_cd_hours": 6.0}),
        ("AD2. box<=4.0 + cd=8h", {"max_box_width_atr": 4.0, "sl_cd_hours": 8.0}),
        ("ABC1. box<=4.0 + stretch<=2.2 + ob>=0.80R", {"max_box_width_atr": 4.0, "max_setup_stretch": 2.2, "min_ob_room_r": 0.80}),
        ("ABC2. box<=4.0 + stretch<=2.3 + ob>=0.80R", {"max_box_width_atr": 4.0, "max_setup_stretch": 2.3, "min_ob_room_r": 0.80}),
        ("ABC3. box<=4.0 + stretch<=2.5 + ob>=0.80R", {"max_box_width_atr": 4.0, "max_setup_stretch": 2.5, "min_ob_room_r": 0.80}),
        ("ABC4. box<=4.2 + stretch<=2.3 + ob>=0.80R", {"max_box_width_atr": 4.2, "max_setup_stretch": 2.3, "min_ob_room_r": 0.80}),
        ("ABC5. box<=4.2 + stretch<=2.5 + ob>=0.80R", {"max_box_width_atr": 4.2, "max_setup_stretch": 2.5, "min_ob_room_r": 0.80}),
        ("ABCD. box<=4.0 + stretch<=2.3 + ob>=0.80R + cd=8h", {"max_box_width_atr": 4.0, "max_setup_stretch": 2.3, "min_ob_room_r": 0.80, "sl_cd_hours": 8.0}),
    ]

    print("=== 1. TICK-EXACT (2026-08-15 -> 2026-12-22, 4.2M) ===", flush=True)
    for lbl, kw in combos:
        summarize(lbl, replay_events(events_1y, start_utc=start_tick, **kw), start_tick, end_utc)

    print("\n=== 2. BLIND OUT-OF-SAMPLE (2026-01-01 -> 2026-08-15, 7.5M) ===", flush=True)
    for lbl, kw in combos:
        all_t = replay_events(events_1y, start_utc=start_1y, **kw)
        oos_t = [t for t in all_t if t["bc"] < start_tick]
        summarize(lbl, oos_t, start_1y, start_tick)

    print("\n=== 3. FULL 1-YEAR (2026-01-01 -> 2026-12-22, 12M) ===", flush=True)
    for lbl, kw in combos:
        summarize(lbl, replay_events(events_1y, start_utc=start_1y, **kw), start_1y, end_utc)


if __name__ == "__main__":
    main()

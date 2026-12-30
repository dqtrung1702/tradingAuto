from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.configs import SYMBOL_STRATEGY_PROFILES, core_slot_flow_id
import scripts.backtest_live_parity as blp
from scratch.deep_opt.common_ab import compare_ab, eval_metrics, load_symbol_bundle


def run_l1(sym: str, frames, stream, news_wins, start_utc, **overrides):
    prof = SYMBOL_STRATEGY_PROFILES[sym]
    fid = core_slot_flow_id(sym, 1)
    trs = blp.backtest_l1_v2_flow(
        sym,
        prof.trigger_tf,
        prof.setup_tf,
        prof.macro_tf,
        frames,
        stream,
        news_wins,
        start_utc,
        ob_only=bool(prof.l1_ob_only),
        composite_poi=bool(getattr(prof, "l1_composite_poi", False)),
        swing_left=prof.default_swing_left,
        disp_mult=prof.default_displacement_mult,
        buf_mult=prof.default_buffer_atr_mult,
        primary_rr=prof.default_primary_rr,
        align_setup=overrides.get("align_setup", bool(prof.l1_align_setup)),
        london_ny_only=overrides.get("london_ny_only", bool(prof.l1_london_ny_only)),
        trigger_invalidation=bool(prof.l1_trigger_invalidation),
        max_chase=float(prof.l1_default_max_chase_atr or blp.L1_MAX_CHASE_ATR),
        max_macro_e21_counter_atr=overrides.get("max_macro_e21_counter_atr", prof.l1_max_macro_e21_counter_atr),
        live_cent_mode=bool(prof.l1_live_mode),
    )
    for t in trs:
        t.flow_id = fid
    return trs


def main() -> None:
    start_utc = pd.Timestamp("2026-08-15T00:00:00+00:00")
    bundles = {
        "GBPUSDc": load_symbol_bundle("GBPUSDc", {"15min", "1h", "4h"}, start_utc),
        "XAUUSDc": load_symbol_bundle("XAUUSDc", {"5min", "1h", "4h"}, start_utc),
    }

    results = {}
    frames_g, stream_g, news_g = bundles["GBPUSDc"]
    base_g = run_l1("GBPUSDc", frames_g, stream_g, news_g, start_utc)
    res_g = {"baseline": eval_metrics(base_g)}
    res_g["london_ny_only=True"] = compare_ab(base_g, run_l1("GBPUSDc", frames_g, stream_g, news_g, start_utc, london_ny_only=True))
    res_g["align_setup=True"] = compare_ab(base_g, run_l1("GBPUSDc", frames_g, stream_g, news_g, start_utc, align_setup=True))
    for e21 in [0.25, 0.40, 0.60]:
        res_g[f"e21_counter={e21}"] = compare_ab(base_g, run_l1("GBPUSDc", frames_g, stream_g, news_g, start_utc, max_macro_e21_counter_atr=e21))
    res_g["london_ny+e21=0.40"] = compare_ab(base_g, run_l1("GBPUSDc", frames_g, stream_g, news_g, start_utc, london_ny_only=True, max_macro_e21_counter_atr=0.40))
    results["G1"] = res_g

    frames_x, stream_x, news_x = bundles["XAUUSDc"]
    base_x = run_l1("XAUUSDc", frames_x, stream_x, news_x, start_utc)
    res_x = {"baseline": eval_metrics(base_x)}
    for e21 in [0.25, 0.40, 0.60]:
        res_x[f"e21_counter={e21}"] = compare_ab(base_x, run_l1("XAUUSDc", frames_x, stream_x, news_x, start_utc, max_macro_e21_counter_atr=e21))
    results["X1"] = res_x

    out_path = ROOT / "scratch" / "deep_opt" / "res_h4_l1.json"
    out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()

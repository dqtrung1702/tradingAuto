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
from scratch.deep_opt.common_ab import compare_ab, eval_metrics, load_symbol_bundle, make_sl_tp_ov


def run_selected_flows(bundles, start_utc):
    cfgs = {c.flow_id: c for c in blp._load_experimental_configs()}
    all_trades = []
    for sym in ["BTCUSDc", "XAUUSDc", "GBPUSDc"]:
        prof = SYMBOL_STRATEGY_PROFILES[sym]
        frames, stream, news_wins = bundles[sym]
        if prof.enable_luong_1:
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
                align_setup=bool(prof.l1_align_setup),
                london_ny_only=bool(prof.l1_london_ny_only),
                trigger_invalidation=bool(prof.l1_trigger_invalidation),
                max_chase=float(prof.l1_default_max_chase_atr or blp.L1_MAX_CHASE_ATR),
                max_macro_e21_counter_atr=prof.l1_max_macro_e21_counter_atr,
                live_cent_mode=bool(prof.l1_live_mode),
            )
            for t in trs:
                t.flow_id = fid
            all_trades.extend(trs)

    for fid in ["X4", "X10", "B3", "B5", "B11", "O3"]:
        if fid not in cfgs:
            continue
        cfg = cfgs[fid]
        frames, stream, news_wins = bundles[cfg.symbol]
        sl_tp_ov = make_sl_tp_ov(cfg)
        if cfg.poi_kind == "ict_2022":
            trs = blp.backtest_ict_2022_flow(
                cfg.symbol, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left,
                buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                max_chase=cfg.max_chase_atr, max_mss_body=cfg.max_mss_body_atr,
                london_ny_only=cfg.london_ny_only, align_setup=cfg.align_setup_bias,
                live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=sl_tp_ov,
            )
        elif cfg.poi_kind == "swing_sweep_div":
            trs = blp.backtest_swing_sweep_div_flow(
                cfg.symbol, cfg.flow_id, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult,
                primary_rr=cfg.primary_rr, london_ny_only=cfg.london_ny_only,
                live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=sl_tp_ov,
            )
        else:
            trs = blp.backtest_experimental_poi_flow(
                cfg.symbol, cfg.flow_id, cfg.poi_kind, cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf,
                frames, stream, news_wins, start_utc,
                swing_left=cfg.swing_left, disp_mult=cfg.displacement_mult,
                buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
                max_chase=cfg.max_chase_atr, max_mss_body=cfg.max_mss_body_atr,
                zone_ttl_bars=cfg.zone_ttl_bars, retest_win=cfg.retest_window_bars,
                london_ny_only=cfg.london_ny_only, trigger_invalidation=cfg.trigger_invalidation,
                session_start_utc=cfg.session_start_utc, session_end_utc=cfg.session_end_utc,
                align_setup=cfg.align_setup_bias,
                max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                live_cent_mode=bool(cfg.live_mode), sl_tp_overrides=sl_tp_ov,
            )
        all_trades.extend(trs)
    return all_trades


def main() -> None:
    start_utc = pd.Timestamp("2026-08-15T00:00:00+00:00")
    bundles = {}
    for sym in ["BTCUSDc", "XAUUSDc", "GBPUSDc", "USOILc"]:
        bundles[sym] = load_symbol_bundle(sym, {"5min", "9min", "15min", "20min", "1h", "4h"}, start_utc)

    orig_be = blp.BE_TRIGGER_RR
    results = {}
    blp.BE_TRIGGER_RR = 1.2
    base_trs = run_selected_flows(bundles, start_utc)
    results["baseline_1.2"] = eval_metrics(base_trs)

    for be_rr in [0.9, 1.0, 1.1]:
        blp.BE_TRIGGER_RR = be_rr
        try:
            cand_trs = run_selected_flows(bundles, start_utc)
        finally:
            blp.BE_TRIGGER_RR = orig_be
        results[f"be_rr={be_rr}"] = compare_ab(base_trs, cand_trs)

    out_path = ROOT / "scratch" / "deep_opt" / "res_h3_be_plateau.json"
    out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()

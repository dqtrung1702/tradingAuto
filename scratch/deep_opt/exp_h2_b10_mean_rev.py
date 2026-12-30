from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.experimental_flows import ExperimentalFlowConfig
from scripts.backtest_live_parity import (
    _load_experimental_configs,
    backtest_range_mean_reversion_flow,
)
from scratch.deep_opt.common_ab import compare_ab, eval_metrics, load_symbol_bundle, make_sl_tp_ov


def run_one(cfg: ExperimentalFlowConfig, frames, stream, news_wins, start_utc, **overrides):
    sl_tp_ov = make_sl_tp_ov(cfg)
    return backtest_range_mean_reversion_flow(
        cfg.symbol,
        cfg.flow_id,
        cfg.trigger_tf,
        cfg.setup_tf,
        cfg.macro_tf,
        frames,
        stream,
        news_wins,
        start_utc,
        swing_left=cfg.swing_left,
        buf_mult=cfg.buffer_atr_mult,
        primary_rr=cfg.primary_rr,
        max_macro_adx=overrides.get("max_macro_adx", float(cfg.max_macro_adx or 25.0)),
        max_setup_adx=overrides.get("max_setup_adx", float(cfg.max_setup_adx or 32.0)),
        bb_period=int(cfg.bb_period),
        bb_std=float(cfg.bb_std),
        min_setup_e21_stretch_atr=overrides.get("min_setup_e21_stretch_atr", float(cfg.min_setup_e21_stretch_atr)),
        d1_trend_align_adx=overrides.get("d1_trend_align_adx", cfg.d1_trend_align_adx),
        rsi_period=int(cfg.rsi_period),
        min_opposing_htf_ob_room_r=overrides.get("min_opposing_htf_ob_room_r", cfg.min_opposing_htf_ob_room_r),
        london_ny_only=overrides.get("london_ny_only", cfg.london_ny_only),
        asia_weekend_only=overrides.get("asia_weekend_only", cfg.asia_weekend_only),
        require_sweep_confirm=overrides.get("require_sweep_confirm", cfg.require_sweep_confirm),
        sweep_lookback_bars=overrides.get("sweep_lookback_bars", cfg.sweep_lookback_bars),
        same_side_sl_cooldown_hours=overrides.get("same_side_sl_cooldown_hours", cfg.same_side_sl_cooldown_hours),
        trigger_invalidation=cfg.trigger_invalidation,
        session_start_utc=cfg.session_start_utc,
        session_end_utc=cfg.session_end_utc,
        live_cent_mode=bool(cfg.live_mode),
        sl_tp_overrides=sl_tp_ov,
    )


def main() -> None:
    start_utc = pd.Timestamp("2026-08-15T00:00:00+00:00")
    cfgs = {c.flow_id: c for c in _load_experimental_configs() if c.flow_id in {"B10", "J1"}}
    bundles = {}
    for fid, cfg in cfgs.items():
        if cfg.symbol not in bundles:
            bundles[cfg.symbol] = load_symbol_bundle(cfg.symbol, {cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "1d"}, start_utc)

    results = {}
    for fid in ["B10", "J1"]:
        cfg = cfgs[fid]
        frames, stream, news_wins = bundles[cfg.symbol]
        base_trs = run_one(cfg, frames, stream, news_wins, start_utc)
        flow_res = {"baseline": eval_metrics(base_trs)}

        for lb in [4, 6, 8, 10, 12]:
            cand_trs = run_one(cfg, frames, stream, news_wins, start_utc, require_sweep_confirm=True, sweep_lookback_bars=lb)
            flow_res[f"sweep_lb={lb}"] = compare_ab(base_trs, cand_trs)

        for room_r in [1.0, 1.2, 1.4]:
            cand_trs = run_one(cfg, frames, stream, news_wins, start_utc, min_opposing_htf_ob_room_r=room_r)
            flow_res[f"htf_ob_room={room_r}"] = compare_ab(base_trs, cand_trs)

        for madx in [20.0, 22.0, 25.0]:
            if madx != float(cfg.max_macro_adx or 25.0):
                cand_trs = run_one(cfg, frames, stream, news_wins, start_utc, max_macro_adx=madx)
                flow_res[f"max_macro_adx={madx}"] = compare_ab(base_trs, cand_trs)

        for cd_h in [4.0, 6.0, 8.0]:
            cand_trs = run_one(cfg, frames, stream, news_wins, start_utc, same_side_sl_cooldown_hours=cd_h)
            flow_res[f"sl_cd_h={cd_h}"] = compare_ab(base_trs, cand_trs)

        results[fid] = flow_res

    out_path = ROOT / "scratch" / "deep_opt" / "res_h2_mean_rev.json"
    out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()

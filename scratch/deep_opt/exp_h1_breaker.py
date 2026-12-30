from __future__ import annotations

import json
from pathlib import Path
import sys

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.experimental_flows import ExperimentalFlowConfig
from app.indicators import atr
from app.smc_strategy import SMCZone, find_order_blocks
from scripts.backtest_live_parity import (
    _load_experimental_configs,
    backtest_experimental_poi_flow,
)
from scratch.deep_opt.common_ab import compare_ab, eval_metrics, load_symbol_bundle, make_sl_tp_ov


def find_strong_breaker_blocks(
    frame: pd.DataFrame,
    side: str,
    left: int = 2,
    max_lookforward: int = 30,
    min_break_body_atr: float = 0.75,
) -> list[SMCZone]:
    opp_side = "sell" if side == "buy" else "buy"
    opp_obs = find_order_blocks(frame, opp_side, left=left)
    if not opp_obs or frame.empty or len(frame) < 14:
        return []
    atr_s = atr(frame, period=14).to_numpy(float)
    dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(frame["datetime"])}
    opens = frame["open"].to_numpy(float)
    closes = frame["close"].to_numpy(float)
    out: list[SMCZone] = []
    for oob in opp_obs:
        o_idx = dt_to_idx.get(pd.Timestamp(oob.formed_at))
        if o_idx is None:
            continue
        for j in range(o_idx + 1, min(len(frame), o_idx + max_lookforward)):
            c_j = float(closes[j])
            o_j = float(opens[j])
            a_j = float(atr_s[j]) if j < len(atr_s) else 0.0
            if (side == "buy" and c_j > oob.upper) or (side == "sell" and c_j < oob.lower):
                body_ok = True
                if min_break_body_atr > 0 and a_j > 0:
                    body_ok = abs(c_j - o_j) >= min_break_body_atr * a_j
                if body_ok:
                    out.append(
                        SMCZone(
                            lower=oob.lower,
                            upper=oob.upper,
                            side=side,
                            kind="breaker_ob",
                            formed_at=pd.Timestamp(frame.iloc[j]["datetime"]),
                        )
                    )
                break
    out.sort(key=lambda z: z.formed_at)
    return out


def run_one(cfg: ExperimentalFlowConfig, frames, stream, news_wins, start_utc, **overrides):
    sl_tp_ov = make_sl_tp_ov(cfg)
    return backtest_experimental_poi_flow(
        cfg.symbol,
        cfg.flow_id,
        cfg.poi_kind,
        cfg.trigger_tf,
        cfg.setup_tf,
        cfg.macro_tf,
        frames,
        stream,
        news_wins,
        start_utc,
        swing_left=cfg.swing_left,
        disp_mult=cfg.displacement_mult,
        buf_mult=cfg.buffer_atr_mult,
        primary_rr=cfg.primary_rr,
        max_chase=cfg.max_chase_atr,
        max_mss_body=cfg.max_mss_body_atr,
        zone_ttl_bars=cfg.zone_ttl_bars,
        retest_win=cfg.retest_window_bars,
        london_ny_only=cfg.london_ny_only,
        trigger_invalidation=cfg.trigger_invalidation,
        session_start_utc=cfg.session_start_utc,
        session_end_utc=cfg.session_end_utc,
        align_setup=overrides.get("align_setup", cfg.align_setup_bias),
        max_macro_e21_counter_atr=overrides.get("max_macro_e21_counter_atr", cfg.max_macro_e21_counter_atr),
        live_cent_mode=bool(cfg.live_mode),
        sl_tp_overrides=sl_tp_ov,
    )


def main() -> None:
    import app.smc_strategy as smc_strat
    import scripts.backtest_live_parity as blp

    start_utc = pd.Timestamp("2026-08-15T00:00:00+00:00")
    cfgs = {c.flow_id: c for c in _load_experimental_configs() if c.flow_id in {"O3", "B3", "X4", "G4"}}
    bundles = {}
    for fid, cfg in cfgs.items():
        if cfg.symbol not in bundles:
            bundles[cfg.symbol] = load_symbol_bundle(cfg.symbol, {cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf}, start_utc)

    orig_detect = blp.detect_poi_zones_by_kind
    results = {}
    for fid in ["O3", "B3", "X4", "G4"]:
        cfg = cfgs[fid]
        frames, stream, news_wins = bundles[cfg.symbol]
        base_trs = run_one(cfg, frames, stream, news_wins, start_utc)
        flow_res = {"baseline": eval_metrics(base_trs)}

        for align_val in [True]:
            if cfg.align_setup_bias != align_val:
                cand_trs = run_one(cfg, frames, stream, news_wins, start_utc, align_setup=align_val)
                flow_res[f"align_setup={align_val}"] = compare_ab(base_trs, cand_trs)

        for e21_val in [0.25, 0.50]:
            if cfg.max_macro_e21_counter_atr != e21_val:
                cand_trs = run_one(cfg, frames, stream, news_wins, start_utc, max_macro_e21_counter_atr=e21_val)
                flow_res[f"e21_counter={e21_val}"] = compare_ab(base_trs, cand_trs)

        for body_mult in [0.5, 0.75, 1.0, 1.25]:
            def _patched_detect(frame, side, poi_kind, left=2, _m=body_mult):
                if poi_kind == "breaker_ob":
                    return find_strong_breaker_blocks(frame, side, left=left, min_break_body_atr=_m)
                return orig_detect(frame, side, poi_kind, left=left)

            blp.detect_poi_zones_by_kind = _patched_detect
            smc_strat.detect_poi_zones_by_kind = _patched_detect
            try:
                cand_trs = run_one(cfg, frames, stream, news_wins, start_utc)
            finally:
                blp.detect_poi_zones_by_kind = orig_detect
                smc_strat.detect_poi_zones_by_kind = orig_detect
            flow_res[f"break_body_atr>={body_mult}"] = compare_ab(base_trs, cand_trs)

        results[fid] = flow_res

    out_path = ROOT / "scratch" / "deep_opt" / "res_h1_breaker.json"
    out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()

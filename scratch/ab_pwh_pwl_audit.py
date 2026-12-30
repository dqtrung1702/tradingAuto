from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import smc_strategy as st
from app.experimental_flows import resolve_effective_flow_configs
from scripts import backtest_live_parity as bt


def _trade_metrics(trades: list[Any], start_utc: pd.Timestamp, end_utc: pd.Timestamp) -> dict[str, Any]:
    closed = [t for t in trades if t.outcome != "OPEN"]
    n = len(closed)
    if n == 0:
        return {"n": 0, "net_r": 0.0, "pf": 0.0, "wr": 0.0, "sl_pct": 0.0, "dd": 0.0, "h1": 0.0, "h2": 0.0}
    rs = [float(t.r_mult) for t in closed]
    pos = sum(r for r in rs if r > 0)
    neg = abs(sum(r for r in rs if r < 0))
    pf = round(pos / neg, 2) if neg > 0 else (99.0 if pos > 0 else 0.0)
    wins = sum(1 for r in rs if r > 0)
    sls = sum(1 for t in closed if t.outcome == "SL")
    eq = 0.0
    peak = 0.0
    dd = 0.0
    for r in rs:
        eq += r
        if eq > peak:
            peak = eq
        if peak - eq > dd:
            dd = peak - eq
    mid = start_utc + (end_utc - start_utc) / 2
    h1 = sum(float(t.r_mult) for t in closed if pd.Timestamp(t.entry_utc) < mid)
    h2 = sum(float(t.r_mult) for t in closed if pd.Timestamp(t.entry_utc) >= mid)
    return {
        "n": n,
        "net_r": round(sum(rs), 2),
        "pf": pf,
        "wr": round(100.0 * wins / n, 1),
        "sl_pct": round(100.0 * sls / n, 1),
        "dd": round(dd, 2),
        "h1": round(h1, 2),
        "h2": round(h2, 2),
    }


def _sl_tp_ov(cfg: Any) -> dict[str, Any]:
    mapping = {
        "sl_min_dist": "sl_min_dist",
        "sl_max_dist": "sl_max_dist",
        "max_sl_atr": "max_sl_atr",
        "max_sl_chase_atr": "max_sl_chase_atr",
        "tp_floor": "tp_floor_override",
        "tp_ceiling": "tp_ceiling_override",
        "buffer_cap_atr": "buffer_cap_atr",
    }
    out: dict[str, Any] = {}
    for src_k, dst_k in mapping.items():
        v = getattr(cfg, src_k, None)
        if v is not None:
            out[dst_k] = float(v)
    return out


def _run_sfp_flows(
    sym_cache: dict[str, tuple[dict[str, pd.DataFrame], Any, list[tuple[int, int, str]]]],
    flow_ids: list[str],
    start_utc: pd.Timestamp,
) -> list[Any]:
    all_cfgs = resolve_effective_flow_configs(db_path=ROOT / "data" / "paper_trading.sqlite3")
    cfg_by_id = {c.flow_id.upper(): c for c in all_cfgs}
    trades: list[Any] = []
    for fid in flow_ids:
        cfg = cfg_by_id[fid]
        frames, stream, news_w = sym_cache[cfg.symbol]
        ov = _sl_tp_ov(cfg)
        trades.extend(
            bt.backtest_sfp_flow(
                cfg.symbol,
                cfg.flow_id,
                cfg.trigger_tf,
                cfg.setup_tf,
                cfg.macro_tf,
                frames,
                stream,
                news_w,
                start_utc,
                swing_left=int(cfg.swing_left),
                macro_swing_left=cfg.macro_swing_left,
                buf_mult=float(cfg.buffer_atr_mult),
                min_pen=float(cfg.min_penetration_atr),
                max_pen=float(cfg.max_penetration_atr),
                min_wick=float(cfg.min_wick_body_ratio),
                eqh_tol=float(cfg.eqh_tolerance_atr),
                primary_rr=float(cfg.primary_rr),
                min_pool_score=float(cfg.min_pool_score),
                exclude_htf_swing=bool(cfg.exclude_htf_swing),
                allow_counter_setup=bool(cfg.allow_counter_setup),
                align_setup=bool(cfg.align_setup_bias),
                london_ny_only=bool(cfg.london_ny_only),
                asia_weekend_only=bool(cfg.asia_weekend_only),
                htf_bias_tf=cfg.htf_bias_tf,
                max_macro_adx=cfg.max_macro_adx,
                max_setup_adx=cfg.max_setup_adx,
                max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                sl_tp_overrides=ov or None,
            )
        )
    return trades


def main() -> None:
    days = 60.0
    end_utc = pd.Timestamp.now(tz="UTC")
    start_utc = end_utc - pd.Timedelta(days=days)
    syms = ["BTCUSDc", "XAUUSDc"]
    sym_cache: dict[str, tuple[dict[str, pd.DataFrame], Any, list[tuple[int, int, str]]]] = {}
    for sym in syms:
        frames = bt.load_merged_symbol_frames(
            sym,
            main_ohlcv_dir=ROOT / "data" / "ohlcv",
            tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
        )
        stream = bt.SymbolPriceStream(sym, frames, start_utc, ROOT / "data" / "parquet_ticks")
        news_w = bt.load_news_blackout_windows(sym) if hasattr(bt, "load_news_blackout_windows") else []
        sym_cache[sym] = (frames, stream, news_w)

    flows = ["X6", "B8", "X5"]
    base_trades = _run_sfp_flows(sym_cache, flows, start_utc)

    orig_flp = st.find_liquidity_pools

    def _flp_macro_week(*args: Any, **kwargs: Any):
        pools = orig_flp(*args, **kwargs)
        setup_frame = kwargs.get("setup_frame")
        macro_frame = kwargs.get("macro_frame")
        if macro_frame is None or len(macro_frame) < 30 or setup_frame is None or len(setup_frame) < 30:
            return pools
        non_pw = [p for p in pools if p.kind not in ("pwh", "pwl")]
        kw_macro = dict(kwargs)
        kw_macro["setup_frame"] = None
        only_macro_pw = [
            p for p in orig_flp(*args, **kw_macro)
            if p.kind in ("pwh", "pwl")
        ]
        return non_pw + only_macro_pw

    st.find_liquidity_pools = _flp_macro_week
    bt.find_liquidity_pools = _flp_macro_week
    try:
        cand_trades = _run_sfp_flows(sym_cache, flows, start_utc)
    finally:
        st.find_liquidity_pools = orig_flp
        bt.find_liquidity_pools = orig_flp

    res = {
        "baseline": {
            "ALL": _trade_metrics(base_trades, start_utc, end_utc),
            **{fid: _trade_metrics([t for t in base_trades if t.flow_id == fid], start_utc, end_utc) for fid in flows},
        },
        "candidate": {
            "ALL": _trade_metrics(cand_trades, start_utc, end_utc),
            **{fid: _trade_metrics([t for t in cand_trades if t.flow_id == fid], start_utc, end_utc) for fid in flows},
        },
    }
    print("=== EXP 4: PWH/PWL macro_frame preference (X6, B8, X5) ===")
    print("  baseline :", res["baseline"])
    print("  candidate:", res["candidate"])
    out_path = ROOT / "scratch" / "deep_research_all_flows" / "ab_pwh_pwl_audit.json"
    out_path.write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding="utf-8")


if __name__ == "__main__":
    main()

from __future__ import annotations

import json
import math
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import backtest_live_parity as blp
from app.config import get_settings
from app.experimental_flows import resolve_effective_flow_configs
from app.vector_core import load_merged_symbol_frames


def _calc_metrics(trades: list[blp.SimTrade]) -> dict[str, object]:
    closed = [t for t in trades if t.outcome != "OPEN"]
    n_all = len(trades)
    n_cl = len(closed)
    n_tp = sum(1 for t in trades if t.outcome == "TP")
    n_tr = sum(1 for t in trades if t.outcome == "TRAIL")
    n_be = sum(1 for t in trades if t.outcome == "BE")
    n_sl = sum(1 for t in trades if t.outcome == "SL")
    n_op = sum(1 for t in trades if t.outcome == "OPEN")
    net_r = float(sum(t.r_mult for t in closed))
    gross_win = float(sum(t.r_mult for t in closed if t.r_mult > 0))
    gross_loss = float(abs(sum(t.r_mult for t in closed if t.r_mult < 0)))
    pf = (gross_win / gross_loss) if gross_loss > 1e-9 else (float("inf") if gross_win > 0 else 0.0)
    win_pct = ((n_tp + n_tr) / n_cl * 100.0) if n_cl else 0.0
    tp_pct = (n_tp / n_cl * 100.0) if n_cl else 0.0
    eq = pk = mdd = 0.0
    for t in closed:
        eq += t.r_mult
        if eq > pk:
            pk = eq
        if pk - eq > mdd:
            mdd = pk - eq
    exp_r = (net_r / n_cl) if n_cl else 0.0
    tick_n = sum(1 for t in trades if t.tick_exact)
    avg_sl = float(np.mean([t.risk for t in trades])) if trades else 0.0
    avg_tp = float(np.mean([abs(t.tp - t.entry) for t in trades])) if trades else 0.0
    avg_rr = float(np.mean([abs(t.tp - t.entry) / t.risk for t in trades if t.risk > 0])) if trades else 0.0
    return {
        "n": n_all,
        "closed": n_cl,
        "tp": n_tp,
        "trail": n_tr,
        "be": n_be,
        "sl": n_sl,
        "open": n_op,
        "win_pct": round(win_pct, 2),
        "tp_pct": round(tp_pct, 2),
        "pf": round(pf, 3) if math.isfinite(pf) else "inf",
        "net_r": round(net_r, 2),
        "exp_r": round(exp_r, 3),
        "max_dd": round(mdd, 2),
        "tick_n": tick_n,
        "ohlc_n": n_all - tick_n,
        "avg_sl": round(avg_sl, 2),
        "avg_tp": round(avg_tp, 2),
        "avg_rr": round(avg_rr, 3),
    }


def _split_half(trades: list[blp.SimTrade], mid_utc: pd.Timestamp) -> tuple[dict[str, object], dict[str, object]]:
    h1 = [t for t in trades if t.entry_utc < mid_utc]
    h2 = [t for t in trades if t.entry_utc >= mid_utc]
    return _calc_metrics(h1), _calc_metrics(h2)


def _sl_tp_ov(cfg: object) -> dict[str, object]:
    return {
        "buffer_cap_atr": cfg.buffer_cap_atr,
        "sl_min_dist": cfg.sl_min_dist,
        "sl_max_dist": cfg.sl_max_dist,
        "max_sl_atr": cfg.max_sl_atr,
        "max_sl_chase_atr": cfg.max_sl_chase_atr,
        "tp_floor_override": cfg.tp_floor,
        "tp_ceiling_override": cfg.tp_ceiling,
    }


def main() -> int:
    symbol = "BTCUSDc"
    settings = get_settings()
    parquet_dir = ROOT / "data" / "parquet_ticks"
    start_utc = pd.Timestamp("2026-01-01T00:00:00Z")
    mid_utc = pd.Timestamp("2026-07-01T00:00:00Z")

    exp_cfgs = {c.flow_id: c for c in resolve_effective_flow_configs()}
    b8 = exp_cfgs["B8"]
    b11 = exp_cfgs["B11"]

    tfs = sorted({"3min", "5min", "9min", "15min", "1h", "4h"})
    print(f"Loading frames for {symbol}: {tfs} ...", flush=True)
    t0 = time.perf_counter()
    frames = load_merged_symbol_frames(
        symbol,
        tfs,
        main_ohlcv_dir=ROOT / settings.ohlcv_dir,
        tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
    )
    stream = blp.SymbolPriceStream(symbol, frames, start_utc, parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, set(tfs))
    news_wins = blp._merge_archived_news_windows(symbol, blp._precompute_news_windows_msc(symbol))
    print(f"Loaded in {time.perf_counter() - t0:.1f}s | ticks={len(stream.tick_msc):,} | news={len(news_wins)}", flush=True)

    jobs = [
        ("B8_BASELINE (sfp_sweep 5m/15m/1h, sw=3, rr=1.35)", "b8", b8.trigger_tf, b8.setup_tf, b8.macro_tf, b8.swing_left, b8.primary_rr),
        ("B8_3m9m1h (sfp_sweep 3m/9m/1h, sw=2, rr=1.60)", "b8", "3min", "9min", "1h", 2, 1.60),
        ("B11_BASELINE (unicorn 5m/1h/4h, sw=2, rr=1.80)", "b11", b11.trigger_tf, b11.setup_tf, b11.macro_tf, b11.swing_left, b11.primary_rr),
        ("B11_3m9m1h (unicorn 3m/9m/1h, sw=2, rr=1.60)", "b11", "3min", "9min", "1h", 2, 1.60),
    ]

    results: list[dict[str, object]] = []
    for label, kind, trig, setup, macro, sw, rr in jobs:
        ts0 = time.perf_counter()
        print(f"\nRunning {label} ...", flush=True)
        if kind == "b8":
            trs = blp.backtest_sfp_flow(
                symbol,
                "B8",
                trig,
                setup,
                macro,
                frames,
                stream,
                news_wins,
                start_utc,
                swing_left=sw,
                macro_swing_left=b8.macro_swing_left,
                min_pen=b8.min_penetration_atr,
                max_pen=b8.max_penetration_atr,
                min_wick=b8.min_wick_body_ratio,
                eqh_tol=b8.eqh_tolerance_atr,
                buf_mult=b8.buffer_atr_mult,
                primary_rr=rr,
                poi_kind=b8.poi_kind,
                allow_counter_setup=b8.allow_counter_setup,
                min_pool_score=b8.min_pool_score,
                exclude_htf_swing=b8.exclude_htf_swing,
                london_ny_only=b8.london_ny_only,
                asia_weekend_only=b8.asia_weekend_only,
                session_start_utc=b8.session_start_utc,
                session_end_utc=b8.session_end_utc,
                align_setup=b8.align_setup_bias,
                max_macro_e21_counter_atr=b8.max_macro_e21_counter_atr,
                min_opposing_htf_ob_room_r=b8.min_opposing_htf_ob_room_r,
                same_side_sl_cooldown_hours=float(b8.same_side_sl_cooldown_hours),
                apply_antitrap_shield=False,
                use_select_target=False,
                live_cent_mode=bool(b8.live_mode),
                sl_tp_overrides=_sl_tp_ov(b8),
                carry_busy_until=None,
            )
        else:
            trs = blp.backtest_experimental_poi_flow(
                symbol,
                "B11",
                b11.poi_kind,
                trig,
                setup,
                macro,
                frames,
                stream,
                news_wins,
                start_utc,
                swing_left=sw,
                macro_swing_left=b11.macro_swing_left,
                disp_mult=b11.displacement_mult,
                buf_mult=b11.buffer_atr_mult,
                primary_rr=rr,
                max_chase=b11.max_chase_atr,
                max_mss_body=b11.max_mss_body_atr,
                zone_ttl_bars=b11.zone_ttl_bars,
                retest_win=b11.retest_window_bars,
                london_ny_only=b11.london_ny_only,
                asia_weekend_only=b11.asia_weekend_only,
                session_start_utc=b11.session_start_utc,
                session_end_utc=b11.session_end_utc,
                align_setup=b11.align_setup_bias,
                max_macro_e21_counter_atr=b11.max_macro_e21_counter_atr,
                min_opposing_htf_ob_room_r=b11.min_opposing_htf_ob_room_r,
                same_side_sl_cooldown_hours=float(b11.same_side_sl_cooldown_hours),
                live_cent_mode=bool(b11.live_mode),
                sl_tp_overrides=_sl_tp_ov(b11),
                carry_busy_until=None,
            )
        elapsed = time.perf_counter() - ts0
        m_all = _calc_metrics(trs)
        m_h1, m_h2 = _split_half(trs, mid_utc)
        rec = {
            "label": label,
            "elapsed_s": round(elapsed, 1),
            "full": m_all,
            "half1": m_h1,
            "half2": m_h2,
        }
        results.append(rec)
        print(
            f"  DONE in {elapsed:.1f}s | n={m_all['n']} ({m_all['tp']}TP/{m_all['trail']}TR/{m_all['be']}BE/{m_all['sl']}SL/{m_all['open']}OP) "
            f"| Win%={m_all['win_pct']}% TP%={m_all['tp_pct']}% PF={m_all['pf']} DD={m_all['max_dd']}R "
            f"| Net={m_all['net_r']:+.2f}R Exp={m_all['exp_r']:+.3f}R AvgRR={m_all['avg_rr']} "
            f"| AvgSL={m_all['avg_sl']} AvgTP={m_all['avg_tp']} | H1={m_h1['net_r']:+.2f}R(n={m_h1['n']}) H2={m_h2['net_r']:+.2f}R(n={m_h2['n']})",
            flush=True,
        )

    out_path = ROOT / "scratch" / "btc_3m9m1h_compare_results.json"
    out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"\nSaved results to {out_path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

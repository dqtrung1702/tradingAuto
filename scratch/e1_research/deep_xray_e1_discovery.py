from __future__ import annotations

import bisect
import math
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.indicators import adx, atr, rsi
from app.smc_strategy import (
    SMCZone,
    analyze_market_context,
    confirmed_swings,
    determine_structure_bias,
    find_standalone_sfp_sweep,
    find_unbroken_order_blocks,
)
import scripts.backtest_live_parity as blp
TIMEFRAMES = blp.TIMEFRAMES

SYMBOL = "EURUSDc"
FLOW_ID = "E1"
IS_START = pd.Timestamp("2026-01-01T17:00:00Z")
IS_END = pd.Timestamp("2026-07-01T00:00:00Z")


def _min_ob_room_r(
    bar_close: pd.Timestamp,
    side: str,
    entry: float,
    risk: float,
    h1_df: pd.DataFrame,
    h1_cls: list[pd.Timestamp],
    h4_df: pd.DataFrame,
    h4_cls: list[pd.Timestamp],
) -> float:
    if risk <= 0:
        return 99.0
    opp_side = "buy" if side == "sell" else "sell"
    best_r = 99.0
    for df_ob, cls_ob in ((h1_df, h1_cls), (h4_df, h4_cls)):
        idx = bisect.bisect_right(cls_ob, bar_close)
        if idx < 25:
            continue
        sub = df_ob.iloc[max(0, idx - 61) : idx].reset_index(drop=True)
        for ob_z in find_unbroken_order_blocks(sub, opp_side, left=2):
            edge_px = float(ob_z.upper) if side == "sell" else float(ob_z.lower)
            dist_px = (entry - edge_px) if side == "sell" else (edge_px - entry)
            if dist_px > 0:
                best_r = min(best_r, dist_px / risk)
    return round(best_r, 3)


def _compute_mfe_mae_r(
    stream: blp.SymbolPriceStream,
    fill_msc: int,
    exit_utc: pd.Timestamp,
    side: str,
    entry: float,
    risk: float,
) -> tuple[float, float]:
    if risk <= 0:
        return 0.0, 0.0
    end_msc = int(exit_utc.timestamp() * 1000)
    t_msc = getattr(stream, "tick_msc", None)
    if t_msc is not None and len(t_msc) > 0:
        i0 = int(np.searchsorted(t_msc, fill_msc, side="left"))
        i1 = int(np.searchsorted(t_msc, end_msc, side="right"))
        if i1 > i0:
            bids = stream.tick_bid[i0:i1]
            asks = stream.tick_ask[i0:i1]
            if side == "buy":
                mfe = (float(np.max(bids)) - entry) / risk
                mae = (entry - float(np.min(bids))) / risk
            else:
                mfe = (entry - float(np.min(asks))) / risk
                mae = (float(np.max(asks)) - entry) / risk
            return round(max(0.0, mfe), 3), round(max(0.0, mae), 3)
    return 0.0, 0.0


def main() -> None:
    settings = blp.get_settings()
    parquet_dir = ROOT / settings.parquet_dir
    exp_configs = blp._load_experimental_configs()
    cfg = next(c for c in exp_configs if c.flow_id == FLOW_ID)
    all_tfs = ["1min", "5min", "15min", "30min", "1h", "4h", "1d"]
    frames = blp.load_merged_symbol_frames(
        SYMBOL,
        all_tfs,
        main_ohlcv_dir=ROOT / settings.ohlcv_dir,
        tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
    )
    stream = blp.SymbolPriceStream(SYMBOL, frames, IS_START, parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, {"5min", "15min", "30min", "1h", "4h"})
    for tf in ("15min", "30min", "1h", "4h", "1d"):
        blp._ensure_tf_frame(frames, tf)
    news_wins = blp._merge_archived_news_windows(SYMBOL, blp._precompute_news_windows_msc(SYMBOL))

    t_df = frames[cfg.trigger_tf].sort_values("datetime").reset_index(drop=True)
    s_df = frames[cfg.setup_tf].sort_values("datetime").reset_index(drop=True)
    m_df = frames[cfg.macro_tf].sort_values("datetime").reset_index(drop=True)
    d_df = frames["1d"].sort_values("datetime").reset_index(drop=True)

    t_dt = TIMEFRAMES[cfg.trigger_tf]
    s_dt = TIMEFRAMES[cfg.setup_tf]
    m_dt = TIMEFRAMES[cfg.macro_tf]
    d_dt = TIMEFRAMES["1d"]

    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    d_cls = (pd.to_datetime(d_df["datetime"], utc=True) + d_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)

    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    t_rsi_arr = rsi(t_df["close"].astype(float), 14).to_numpy(dtype=np.float64)
    t_e21_arr = t_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)

    s_atr_arr = atr(s_df, 14).to_numpy(dtype=np.float64)
    s_e21_arr = s_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    s_adx_arr = adx(s_df, 14).to_numpy(dtype=np.float64)

    m_atr_arr = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_e21_arr = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_adx_arr = adx(m_df, 14).to_numpy(dtype=np.float64)

    f15_sorted, f15_msc = blp._prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = blp._build_f15_atr_lookup(frames)

    i0 = max(30, int(t_cls.searchsorted(IS_START)))
    in_pos_until: pd.Timestamp | None = None
    rows: list[dict[str, Any]] = []

    for i in range(i0, len(t_df)):
        bar_close = t_cls.iloc[i]
        if bar_close >= IS_END:
            break
        if in_pos_until is not None and bar_close <= in_pos_until:
            continue
        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        if not blp.in_session_window(
            int(bar_close.hour),
            london_ny_only=cfg.london_ny_only,
            asia_weekend_only=cfg.asia_weekend_only,
            weekday_utc=int(bar_close.weekday()),
            session_start_utc=cfg.session_start_utc,
            session_end_utc=cfg.session_end_utc,
        ):
            continue
        if blp._in_rollover(bar_close):
            continue
        if bool(cfg.live_mode) and blp._check_pit_news_blackout(SYMBOL, bar_close, news_wins):
            continue

        idx_m = bisect.bisect_right(m_cls, bar_close)
        idx_s = bisect.bisect_right(s_cls, bar_close)
        idx_d = bisect.bisect_right(d_cls, bar_close)
        if idx_m < 12 or idx_s < 12:
            continue

        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        bias = determine_structure_bias(m_sub, left=cfg.swing_left)
        if bias is None:
            continue

        s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        sb_80 = determine_structure_bias(s_sub.tail(80).reset_index(drop=True), left=cfg.swing_left)
        sb_60 = determine_structure_bias(s_sub.tail(60).reset_index(drop=True), left=cfg.swing_left)
        ext_pools = blp._get_pit_external_pools(SYMBOL, bar_close, s_sub)

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        if len(t_sub) < 20:
            continue

        o_l = float(t_df.iloc[i]["open"])
        h_l = float(t_df.iloc[i]["high"])
        l_l = float(t_df.iloc[i]["low"])
        c_l = float(t_df.iloc[i]["close"])

        req_score, guard_note = blp._get_pit_effective_min_pool_score(SYMBOL, c_l, bar_close)
        if cfg.min_pool_score > req_score:
            req_score = float(cfg.min_pool_score)

        sfp = find_standalone_sfp_sweep(
            frame_trigger=t_sub,
            bias=bias,
            setup_frame=s_sub,
            macro_frame=m_sub,
            swing_left=cfg.swing_left,
            max_penetration_atr=cfg.max_penetration_atr,
            min_wick_body_ratio=cfg.min_wick_body_ratio,
            eqh_tolerance_atr=cfg.eqh_tolerance_atr,
            min_pool_score=req_score,
            external_pools=ext_pools,
            min_penetration_atr=cfg.min_penetration_atr,
            allow_counter_setup=cfg.allow_counter_setup,
        )
        if not sfp.is_sweep or not sfp.swept_swing or sfp.side != bias:
            continue

        z = SMCZone(
            lower=sfp.sweep_price if sfp.side == "buy" else sfp.swept_swing.price,
            upper=sfp.swept_swing.price if sfp.side == "buy" else sfp.sweep_price,
            side=sfp.side,
            kind="sfp_sweep",
            formed_at=pd.Timestamp(t_sub.iloc[-1]["datetime"]),
        )
        opp_tp = float(sfp.target_swing.price) if (sfp.target_swing is not None and sfp.target_swing.price > 0) else None
        entry, fill_msc, _ = stream.resolve_entry(sfp.side, bar_close, c_l)
        reg_atr15 = blp._lookup_causal_regime_atr15(bar_close, f15_atr_msc, f15_atr_arr, SYMBOL, entry)
        sl_tp = blp._compute_live_sl_tp(
            SYMBOL, FLOW_ID, sfp.side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=cfg.trigger_tf, setup_tf=cfg.setup_tf, macro_tf=cfg.macro_tf,
            swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
            cand_opp_tp=opp_tp, use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp

        s_ctx = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not blp._passes_market_context_gate(
            t_sub, s_ctx, m_ctx,
            poi_kind=cfg.poi_kind, side=sfp.side,
            trig_tf=cfg.trigger_tf, setup_tf=cfg.setup_tf, macro_tf=cfg.macro_tf,
            swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
        ):
            continue

        snap = analyze_market_context(
            t_sub, s_ctx, m_ctx,
            trigger_tf=cfg.trigger_tf, setup_tf=cfg.setup_tf, macro_tf=cfg.macro_tf,
            swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
        )

        vol = blp._estimate_position_volume(SYMBOL, sfp.side, entry, sl, live_cent_mode=bool(cfg.live_mode))
        opp_walls = blp._opposing_macro_walls(SYMBOL, sfp.side, s_sub, at_utc=bar_close)
        sim = blp._sim_forward_live_parity(
            SYMBOL, stream, fill_msc, sfp.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_wins if bool(cfg.live_mode) else [],
        )
        in_pos_until = sim["exit_utc"]

        mfe_r, mae_r = _compute_mfe_mae_r(stream, fill_msc, sim["exit_utc"], sfp.side, entry, risk)
        pool = sfp.liquidity_pool
        pool_px = float(sfp.swept_swing.price)
        rng = max(h_l - l_l, 1e-9)
        body = max(abs(c_l - o_l), 1e-9)
        dir_ok = (c_l > o_l) if sfp.side == "buy" else (c_l < o_l)
        close_loc = ((c_l - l_l) / rng) if sfp.side == "buy" else ((h_l - c_l) / rng)
        pen_atr = ((pool_px - l_l) / cur_atr) if sfp.side == "buy" else ((h_l - pool_px) / cur_atr)
        reclaim_atr = ((c_l - pool_px) / cur_atr) if sfp.side == "buy" else ((pool_px - c_l) / cur_atr)
        wick_body = float(sfp.rejection_wick) / body
        wick_rng = float(sfp.rejection_wick) / rng

        m_a = float(m_atr_arr[idx_m - 1])
        m_c = float(m_df.iloc[idx_m - 1]["close"])
        m_e = float(m_e21_arr[idx_m - 1])
        macro_e21_dir_atr = (((m_c - m_e) / m_a) if sfp.side == "buy" else ((m_e - m_c) / m_a)) if m_a > 0 else 0.0

        s_a = float(s_atr_arr[idx_s - 1])
        s_c = float(s_df.iloc[idx_s - 1]["close"])
        s_e = float(s_e21_arr[idx_s - 1])
        setup_e21_dir_atr = (((s_c - s_e) / s_a) if sfp.side == "buy" else ((s_e - s_c) / s_a)) if s_a > 0 else 0.0

        t_e = float(t_e21_arr[i])
        trig_e21_dir_atr = ((c_l - t_e) / cur_atr) if sfp.side == "buy" else ((t_e - c_l) / cur_atr)

        d1_bias = None
        if idx_d >= 12:
            d1_bias = determine_structure_bias(d_df.iloc[max(0, idx_d - 60) : idx_d].reset_index(drop=True), left=2)

        ob_room_r = _min_ob_room_r(bar_close, sfp.side, entry, risk, s_df, s_cls, m_df, m_cls)
        trig_bias = determine_structure_bias(t_sub.tail(60).reset_index(drop=True), left=cfg.swing_left)

        prev_c = float(t_df.iloc[i - 1]["close"])
        prev2_c = float(t_df.iloc[i - 2]["close"])
        mom_3bar_atr = ((c_l - prev2_c) / cur_atr) if sfp.side == "buy" else ((prev2_c - c_l) / cur_atr)

        rsi_val = float(t_rsi_arr[i]) if math.isfinite(t_rsi_arr[i]) else 50.0
        rsi_fav = (50.0 - rsi_val) if sfp.side == "buy" else (rsi_val - 50.0)

        rows.append(
            {
                "dt": bar_close.strftime("%Y-%m-%d %H:%M"),
                "hr": int(bar_close.hour),
                "wd": int(bar_close.weekday()),
                "side": sfp.side,
                "out": sim["outcome"],
                "r": round(float(sim["r_mult"]), 3),
                "mfe_r": mfe_r,
                "mae_r": mae_r,
                "p_kind": pool.kind if pool else "none",
                "p_src": pool.source_tf if pool else "none",
                "p_sc": float(pool.score) if pool else 0.0,
                "p_tags": ",".join(pool.confluence_tags) if pool else "",
                "sb80": sb_80 or "none",
                "sb60": sb_60 or "none",
                "tb": trig_bias or "none",
                "d1b": d1_bias or "none",
                "dir_ok": bool(dir_ok),
                "close_loc": round(close_loc, 3),
                "pen_atr": round(pen_atr, 3),
                "reclaim_atr": round(reclaim_atr, 3),
                "wick_body": round(wick_body, 2),
                "wick_rng": round(wick_rng, 3),
                "body_atr": round(body / cur_atr, 3),
                "rng_atr": round(rng / cur_atr, 3),
                "m_e21_atr": round(macro_e21_dir_atr, 3),
                "s_e21_atr": round(setup_e21_dir_atr, 3),
                "t_e21_atr": round(trig_e21_dir_atr, 3),
                "m_adx": round(float(m_adx_arr[idx_m - 1]), 1) if math.isfinite(m_adx_arr[idx_m - 1]) else 0.0,
                "s_adx": round(float(s_adx_arr[idx_s - 1]), 1) if math.isfinite(s_adx_arr[idx_s - 1]) else 0.0,
                "rsi_fav": round(rsi_fav, 1),
                "ob_room_r": ob_room_r,
                "phase": snap.phase,
                "legs": snap.origin.leg_count,
                "dist_orig": snap.origin.dist_from_origin_atr,
                "risk_pips": round(risk * 10000.0, 2),
                "risk_atr": round(risk / cur_atr, 2),
                "rr_act": round(abs(tp - entry) / risk, 2),
                "mom3": round(mom_3bar_atr, 2),
            }
        )

    df = pd.DataFrame(rows)
    print(f"=== E1 DISCOVERY X-RAY (2026-01-02 -> 2026-07-01) | n={len(df)} | Net={df['r'].sum():+.2f}R ===")
    pd.set_option("display.max_columns", 40)
    pd.set_option("display.width", 220)
    pd.set_option("display.max_rows", 100)
    print(df.to_string(index=False))

    print("\n--- BREAKDOWN BY POOL SOURCE_TF ---")
    for k, g in df.groupby("p_src"):
        w = (g["r"] > 0).sum()
        print(f"  {k:12s} | n={len(g):2d} | W={w:2d} ({100*w/len(g):4.1f}%) | Net={g['r'].sum():+6.2f}R | AvgR={g['r'].mean():+6.3f} | MedMFE={g['mfe_r'].median():.2f}R")

    print("\n--- BREAKDOWN BY POOL KIND ---")
    for k, g in df.groupby("p_kind"):
        w = (g["r"] > 0).sum()
        print(f"  {k:15s} | n={len(g):2d} | W={w:2d} ({100*w/len(g):4.1f}%) | Net={g['r'].sum():+6.2f}R | AvgR={g['r'].mean():+6.3f} | MedMFE={g['mfe_r'].median():.2f}R")

    print("\n--- BREAKDOWN BY 1H SETUP ALIGNMENT (sb80 == side) ---")
    df["s_aligned"] = df["sb80"] == df["side"]
    for k, g in df.groupby("s_aligned"):
        w = (g["r"] > 0).sum()
        print(f"  aligned={str(k):5s} | n={len(g):2d} | W={w:2d} ({100*w/len(g):4.1f}%) | Net={g['r'].sum():+6.2f}R | AvgR={g['r'].mean():+6.3f} | MedMFE={g['mfe_r'].median():.2f}R")

    print("\n--- BREAKDOWN BY D1 ALIGNMENT ---")
    df["d1_rel"] = np.where(df["d1b"] == df["side"], "aligned", np.where(df["d1b"] == "none", "neutral", "counter"))
    for k, g in df.groupby("d1_rel"):
        w = (g["r"] > 0).sum()
        print(f"  d1={k:10s} | n={len(g):2d} | W={w:2d} ({100*w/len(g):4.1f}%) | Net={g['r'].sum():+6.2f}R | AvgR={g['r'].mean():+6.3f} | MedMFE={g['mfe_r'].median():.2f}R")

    print("\n--- BREAKDOWN BY DIRECTIONAL CANDLE BODY (dir_ok) ---")
    for k, g in df.groupby("dir_ok"):
        w = (g["r"] > 0).sum()
        print(f"  dir_ok={str(k):5s}  | n={len(g):2d} | W={w:2d} ({100*w/len(g):4.1f}%) | Net={g['r'].sum():+6.2f}R | AvgR={g['r'].mean():+6.3f} | MedMFE={g['mfe_r'].median():.2f}R")

    print("\n--- NUMERIC FEATURE SPLITS (WINNERS vs LOSERS) ---")
    wins = df[df["r"] > 0]
    loss = df[df["r"] <= 0]
    num_cols = [
        "p_sc", "close_loc", "pen_atr", "reclaim_atr", "wick_body", "wick_rng",
        "body_atr", "rng_atr", "m_e21_atr", "s_e21_atr", "t_e21_atr",
        "m_adx", "s_adx", "rsi_fav", "ob_room_r", "legs", "dist_orig",
        "risk_pips", "risk_atr", "rr_act", "mom3", "hr",
    ]
    for col in num_cols:
        print(
            f"  {col:12s} | WIN med={wins[col].median():+7.3f} (mean={wins[col].mean():+7.3f}) "
            f"| LOSS med={loss[col].median():+7.3f} (mean={loss[col].mean():+7.3f})"
        )


if __name__ == "__main__":
    main()

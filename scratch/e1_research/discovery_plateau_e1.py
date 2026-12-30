from __future__ import annotations

import bisect
import math
import sys
from pathlib import Path
from typing import Any, Callable

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.indicators import adx, atr, ema, rsi
from app.smc_strategy import (
    SMCZone,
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
    return float(best_r)


def precompute_candidates(
    frames: dict[str, pd.DataFrame],
    stream: blp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    cfg: Any,
    *,
    trig_tf: str | None = None,
    swing_left: int | None = None,
    buf_mult: float | None = None,
    primary_rr: float | None = None,
    min_wick: float | None = None,
    min_pen: float | None = None,
    max_pen: float | None = None,
    allow_counter_setup: bool | None = None,
    min_pool_score: float | None = None,
) -> list[dict[str, Any]]:
    eff_trig = trig_tf or cfg.trigger_tf
    eff_sw = swing_left if swing_left is not None else cfg.swing_left
    eff_buf = buf_mult if buf_mult is not None else cfg.buffer_atr_mult
    eff_rr = primary_rr if primary_rr is not None else cfg.primary_rr
    eff_wick = min_wick if min_wick is not None else cfg.min_wick_body_ratio
    eff_min_pen = min_pen if min_pen is not None else cfg.min_penetration_atr
    eff_max_pen = max_pen if max_pen is not None else cfg.max_penetration_atr
    eff_cnt = allow_counter_setup if allow_counter_setup is not None else cfg.allow_counter_setup
    eff_min_sc = min_pool_score if min_pool_score is not None else cfg.min_pool_score

    t_df = frames[eff_trig].sort_values("datetime").reset_index(drop=True)
    s_df = frames[cfg.setup_tf].sort_values("datetime").reset_index(drop=True)
    m_df = frames[cfg.macro_tf].sort_values("datetime").reset_index(drop=True)
    d_df = frames["1d"].sort_values("datetime").reset_index(drop=True)

    t_dt = TIMEFRAMES[eff_trig]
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
    t_e21_arr = ema(t_df["close"].astype(float), 21).to_numpy(dtype=np.float64)

    s_atr_arr = atr(s_df, 14).to_numpy(dtype=np.float64)
    s_e21_arr = ema(s_df["close"].astype(float), 21).to_numpy(dtype=np.float64)
    s_adx_arr = adx(s_df, 14).to_numpy(dtype=np.float64)

    m_atr_arr = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_e21_arr = ema(m_df["close"].astype(float), 21).to_numpy(dtype=np.float64)
    m_adx_arr = adx(m_df, 14).to_numpy(dtype=np.float64)

    d_adx_arr = adx(d_df, 14).to_numpy(dtype=np.float64)
    d_e21_arr = ema(d_df["close"].astype(float), 21).to_numpy(dtype=np.float64)

    f15_sorted, f15_msc = blp._prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = blp._build_f15_atr_lookup(frames)

    i0 = max(30, int(t_cls.searchsorted(IS_START)))
    cands: list[dict[str, Any]] = []

    for i in range(i0, len(t_df)):
        bar_close = t_cls.iloc[i]
        if bar_close >= IS_END:
            break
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
        bias = determine_structure_bias(m_sub, left=eff_sw)
        if bias is None:
            continue

        o_l = float(t_df.iloc[i]["open"])
        h_l = float(t_df.iloc[i]["high"])
        l_l = float(t_df.iloc[i]["low"])
        c_l = float(t_df.iloc[i]["close"])
        rng_l = max(h_l - l_l, 1e-9)
        body_l = max(abs(c_l - o_l), 1e-9)
        rej_w = (min(o_l, c_l) - l_l) if bias == "buy" else (h_l - max(o_l, c_l))
        if rej_w <= 0 or ((rej_w / body_l) < eff_wick and (rej_w / rng_l) < 0.35):
            continue

        s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        sb_80 = determine_structure_bias(s_sub.tail(80).reset_index(drop=True), left=eff_sw)
        ext_pools = blp._get_pit_external_pools(SYMBOL, bar_close, s_sub)

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        if len(t_sub) < 20:
            continue

        req_score, _ = blp._get_pit_effective_min_pool_score(SYMBOL, c_l, bar_close)
        if eff_min_sc > req_score:
            req_score = float(eff_min_sc)

        sfp = find_standalone_sfp_sweep(
            frame_trigger=t_sub,
            bias=bias,
            setup_frame=s_sub,
            macro_frame=m_sub,
            swing_left=eff_sw,
            max_penetration_atr=eff_max_pen,
            min_wick_body_ratio=eff_wick,
            eqh_tolerance_atr=cfg.eqh_tolerance_atr,
            min_pool_score=req_score,
            external_pools=ext_pools,
            min_penetration_atr=eff_min_pen,
            allow_counter_setup=eff_cnt,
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
            trig_tf=eff_trig, setup_tf=cfg.setup_tf, macro_tf=cfg.macro_tf,
            swing_left=eff_sw, buf_mult=eff_buf, primary_rr=eff_rr,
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
            trig_tf=eff_trig, setup_tf=cfg.setup_tf, macro_tf=cfg.macro_tf,
            swing_left=eff_sw, macro_swing_left=cfg.macro_swing_left,
        ):
            continue

        vol = blp._estimate_position_volume(SYMBOL, sfp.side, entry, sl, live_cent_mode=bool(cfg.live_mode))
        opp_walls = blp._opposing_macro_walls(SYMBOL, sfp.side, s_sub, at_utc=bar_close)
        sim = blp._sim_forward_live_parity(
            SYMBOL, stream, fill_msc, sfp.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_wins if bool(cfg.live_mode) else [],
        )

        pool = sfp.liquidity_pool
        pool_px = float(sfp.swept_swing.price)
        dir_ok = (c_l > o_l) if sfp.side == "buy" else (c_l < o_l)
        close_loc = ((c_l - l_l) / rng_l) if sfp.side == "buy" else ((h_l - c_l) / rng_l)
        pen_atr = ((pool_px - l_l) / cur_atr) if sfp.side == "buy" else ((h_l - pool_px) / cur_atr)
        reclaim_atr = ((c_l - pool_px) / cur_atr) if sfp.side == "buy" else ((pool_px - c_l) / cur_atr)

        m_a = float(m_atr_arr[idx_m - 1])
        m_c = float(m_df.iloc[idx_m - 1]["close"])
        m_e = float(m_e21_arr[idx_m - 1])
        m_cnt_atr = (((m_c - m_e) / m_a) if sfp.side == "sell" else ((m_e - m_c) / m_a)) if m_a > 0 else 0.0

        s_a = float(s_atr_arr[idx_s - 1])
        s_c = float(s_df.iloc[idx_s - 1]["close"])
        s_e = float(s_e21_arr[idx_s - 1])
        s_cnt_atr = (((s_c - s_e) / s_a) if sfp.side == "sell" else ((s_e - s_c) / s_a)) if s_a > 0 else 0.0
        s_stretch_atr = -s_cnt_atr

        d1_bias = None
        d1_adx = 0.0
        d1_e21_counter = False
        if idx_d >= 12:
            d1_bias = determine_structure_bias(d_df.iloc[max(0, idx_d - 80) : idx_d].reset_index(drop=True), left=eff_sw)
        if idx_d >= 25:
            d1_adx = float(d_adx_arr[idx_d - 1]) if math.isfinite(d_adx_arr[idx_d - 1]) else 0.0
            d1_c = float(d_df.iloc[idx_d - 1]["close"])
            d1_e = float(d_e21_arr[idx_d - 1])
            d1_e21_counter = (sfp.side == "buy" and d1_c < d1_e) or (sfp.side == "sell" and d1_c > d1_e)

        rsi_val = float(t_rsi_arr[i]) if math.isfinite(t_rsi_arr[i]) else 50.0
        rsi_contra = (50.0 - rsi_val) if sfp.side == "buy" else (rsi_val - 50.0)
        ob_room_r = _min_ob_room_r(bar_close, sfp.side, entry, risk, s_df, s_cls, m_df, m_cls)

        cands.append(
            {
                "bar_close": bar_close,
                "exit_utc": sim["exit_utc"],
                "side": sfp.side,
                "outcome": sim["outcome"],
                "r": float(sim["r_mult"]),
                "hr": int(bar_close.hour),
                "p_name": (pool.name or "") if pool else "",
                "p_kind": (pool.kind or "") if pool else "",
                "p_src": (pool.source_tf or "") if pool else "",
                "p_sc": float(pool.score) if pool else 0.0,
                "sb80": sb_80,
                "d1_bias": d1_bias,
                "d1_adx": d1_adx,
                "d1_e21_counter": d1_e21_counter,
                "s_adx": float(s_adx_arr[idx_s - 1]) if math.isfinite(s_adx_arr[idx_s - 1]) else 0.0,
                "m_adx": float(m_adx_arr[idx_m - 1]) if math.isfinite(m_adx_arr[idx_m - 1]) else 0.0,
                "m_cnt_atr": m_cnt_atr,
                "s_cnt_atr": s_cnt_atr,
                "s_stretch_atr": s_stretch_atr,
                "dir_ok": dir_ok,
                "close_loc": close_loc,
                "pen_atr": pen_atr,
                "reclaim_atr": reclaim_atr,
                "wick_body": rej_w / body_l,
                "rsi_contra": rsi_contra,
                "ob_room_r": ob_room_r,
            }
        )
    return cands


def eval_state_machine(
    cands: list[dict[str, Any]],
    pred: Callable[[dict[str, Any]], bool],
    *,
    cooldown_h: float = 0.0,
) -> dict[str, Any]:
    in_pos_until: pd.Timestamp | None = None
    last_sl_by_side: dict[str, pd.Timestamp] = {}
    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []

    for c in cands:
        bc = c["bar_close"]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        side = c["side"]
        if cooldown_h > 0 and side in last_sl_by_side:
            if (bc - last_sl_by_side[side]).total_seconds() < cooldown_h * 3600.0:
                rejected.append(c)
                continue
        if not pred(c):
            rejected.append(c)
            continue
        accepted.append(c)
        in_pos_until = c["exit_utc"]
        if c["outcome"] == "SL":
            last_sl_by_side[side] = c["exit_utc"]

    n = len(accepted)
    net_r = sum(x["r"] for x in accepted)
    wins = sum(1 for x in accepted if x["r"] > 0)
    sls = sum(1 for x in accepted if x["outcome"] == "SL")
    gw = sum(x["r"] for x in accepted if x["r"] > 0)
    gl = abs(sum(x["r"] for x in accepted if x["r"] < 0))
    pf = (gw / gl) if gl > 1e-9 else (99.0 if gw > 0 else 0.0)
    wr = (100.0 * wins / n) if n else 0.0
    eq = pk = mdd = 0.0
    for x in accepted:
        eq += x["r"]
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    rej_n = len(rejected)
    rej_exp = (sum(x["r"] for x in rejected) / rej_n) if rej_n else 0.0
    rej_net = sum(x["r"] for x in rejected)
    return {
        "n": n,
        "wins": wins,
        "sls": sls,
        "wr": wr,
        "pf": pf,
        "net_r": net_r,
        "mdd": mdd,
        "rej_n": rej_n,
        "rej_net": rej_net,
        "rej_exp": rej_exp,
    }


def fmt(lbl: str, m: dict[str, Any]) -> str:
    return (
        f"  {lbl:42s} | n={m['n']:2d} (W={m['wins']:2d}/SL={m['sls']:2d}) "
        f"| WR={m['wr']:4.1f}% | PF={m['pf']:5.2f} | Net={m['net_r']:+6.2f}R | DD={m['mdd']:5.2f}R "
        f"| Rej={m['rej_n']:2d} (Net={m['rej_net']:+6.2f}R, Exp={m['rej_exp']:+5.2f}R)"
    )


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

    cands = precompute_candidates(frames, stream, news_wins, cfg)
    print(f"Precomputed {len(cands)} candidate SFP bars in IS_H1_2026")
    base = eval_state_machine(cands, lambda c: True)
    print(fmt("BASELINE (30m/1h/4h current)", base))

    print("\n=== 1. PLATEAU: max_setup_adx (1H ADX Balanced Auction Gate) ===")
    for th in (19.0, 20.0, 21.0, 22.0, 23.0, 24.0, 25.0, 26.0):
        print(fmt(f"max_setup_adx <= {th:.1f}", eval_state_machine(cands, lambda c, t=th: c["s_adx"] <= t)))

    print("\n=== 2. PLATEAU: max_macro_adx (4H ADX Gate) ===")
    for th in (24.0, 26.0, 28.0, 30.0, 32.0, 35.0):
        print(fmt(f"max_macro_adx <= {th:.1f}", eval_state_machine(cands, lambda c, t=th: c["m_adx"] <= t)))

    print("\n=== 3. D1 MACRO STRUCTURE / EMA21 SHIELDS ===")
    print(fmt("htf_bias_tf='1d' strict (d1_bias == side)", eval_state_machine(cands, lambda c: c["d1_bias"] == c["side"])))
    print(fmt("d1_non_counter (d1_bias != opp)", eval_state_machine(cands, lambda c: c["d1_bias"] is None or c["d1_bias"] == c["side"])))
    for d_th in (16.0, 18.0, 20.0, 22.0, 25.0):
        print(
            fmt(
                f"d1_trend_align_adx={d_th:.0f}",
                eval_state_machine(cands, lambda c, t=d_th: not (c["d1_adx"] > t and c["d1_e21_counter"])),
            )
        )

    print("\n=== 4. POOL QUALITY & SESSION GATES ===")
    print(fmt("exclude_htf_swing=True", eval_state_machine(cands, lambda c: "HTF Swing" not in c["p_name"])))
    print(fmt("exclude_asian_session (no Asian H/L)", eval_state_machine(cands, lambda c: c["p_kind"] not in ("session_high", "session_low") and "Asian" not in c["p_name"])))
    print(fmt("exclude_all_session_pools (p_src!='session')", eval_state_machine(cands, lambda c: c["p_src"] != "session")))
    for hr_s, hr_e in ((7, 17), (7, 19), (8, 18), (11, 20), (12, 20)):
        print(fmt(f"session_utc [{hr_s:02d}..{hr_e:02d}]", eval_state_machine(cands, lambda c, s=hr_s, e=hr_e: s <= c["hr"] <= e)))

    print("\n=== 5. CANDLE & MOMENTUM / OB ROOM GATES ===")
    print(fmt("align_setup_bias=True (sb80 == side)", eval_state_machine(cands, lambda c: c["sb80"] == c["side"])))
    print(fmt("dir_ok=True (directional close)", eval_state_machine(cands, lambda c: c["dir_ok"])))
    for cl in (0.45, 0.50, 0.55, 0.60):
        print(fmt(f"close_loc >= {cl:.2f}", eval_state_machine(cands, lambda c, t=cl: c["close_loc"] >= t)))
    for rc in (0.15, 0.20, 0.25, 0.30):
        print(fmt(f"reclaim_atr >= {rc:.2f}", eval_state_machine(cands, lambda c, t=rc: c["reclaim_atr"] >= t)))
    for m_cnt in (0.0, 0.25, 0.50, 0.75):
        print(fmt(f"max_macro_e21_counter_atr={m_cnt:.2f}", eval_state_machine(cands, lambda c, t=m_cnt: c["m_cnt_atr"] <= t)))
    for ob_r in (0.8, 1.0, 1.2, 1.5):
        print(fmt(f"min_opposing_htf_ob_room_r={ob_r:.1f}", eval_state_machine(cands, lambda c, t=ob_r: c["ob_room_r"] >= t)))
    for cd in (4.0, 8.0, 12.0, 24.0):
        print(fmt(f"same_side_sl_cooldown_hours={cd:.0f}h", eval_state_machine(cands, lambda c: True, cooldown_h=cd)))

    print("\n=== 6. COMBINED MARGINAL VALUE ABLATION (ON IS_H1_2026) ===")
    for s_th in (21.0, 22.0, 23.0, 24.0):
        m1 = eval_state_machine(cands, lambda c, t=s_th: c["s_adx"] <= t)
        m2 = eval_state_machine(cands, lambda c, t=s_th: c["s_adx"] <= t and (c["d1_bias"] is None or c["d1_bias"] == c["side"]))
        m3 = eval_state_machine(
            cands,
            lambda c, t=s_th: c["s_adx"] <= t
            and (c["d1_bias"] is None or c["d1_bias"] == c["side"])
            and c["p_kind"] not in ("session_high", "session_low")
            and "Asian" not in c["p_name"],
        )
        m4 = eval_state_machine(
            cands,
            lambda c, t=s_th: c["s_adx"] <= t
            and (c["d1_bias"] is None or c["d1_bias"] == c["side"])
            and c["ob_room_r"] >= 1.0,
        )
        print(fmt(f"[A] s_adx<={s_th:.0f}", m1))
        print(fmt(f"[A+B] s_adx<={s_th:.0f} + d1_non_counter", m2))
        print(fmt(f"[A+B+NoAsia] s_adx<={s_th:.0f} + d1 + no_asia", m3))
        print(fmt(f"[A+B+OB1.0] s_adx<={s_th:.0f} + d1 + ob>=1.0R", m4))

    print("\n=== 7. STRUCTURAL VARIANTS (swing_left=3, trigger_tf=15min, rr=1.4/1.5) ===")
    for label, kw in (
        ("swing_left=3", {"swing_left": 3}),
        ("primary_rr=1.4", {"primary_rr": 1.4}),
        ("primary_rr=1.5", {"primary_rr": 1.5}),
        ("buf_mult=0.60", {"buf_mult": 0.60}),
        ("min_pen=0.08", {"min_pen": 0.08}),
        ("min_wick=1.50", {"min_wick": 1.50}),
        ("trig_tf=15min, sw=3", {"trig_tf": "15min", "swing_left": 3}),
    ):
        c_var = precompute_candidates(frames, stream, news_wins, cfg, **kw)
        print(fmt(f"VAR {label} (raw)", eval_state_machine(c_var, lambda c: True)))
        print(
            fmt(
                f"VAR {label} + s_adx<=22 + d1_non_cnt",
                eval_state_machine(c_var, lambda c: c["s_adx"] <= 22.0 and (c["d1_bias"] is None or c["d1_bias"] == c["side"])),
            )
        )


if __name__ == "__main__":
    main()

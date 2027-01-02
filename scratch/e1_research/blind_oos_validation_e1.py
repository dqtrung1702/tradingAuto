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

from app.indicators import adx, atr
from app.smc_strategy import (
    SMCZone,
    confirmed_swings,
    determine_structure_bias,
    find_standalone_sfp_sweep,
)
import scripts.backtest_live_parity as blp

TIMEFRAMES = blp.TIMEFRAMES
SYMBOL = "EURUSDc"
FLOW_ID = "E1"
ALL_START = pd.Timestamp("2025-08-01T00:00:00Z")

WINDOWS: list[tuple[str, pd.Timestamp, pd.Timestamp]] = [
    ("IS_H1_2026 (Jan-Jun 26)", pd.Timestamp("2026-01-01T17:00:00Z"), pd.Timestamp("2026-07-01T00:00:00Z")),
    ("BLIND_OOS_H2_2026 (Jul-Dec 26)", pd.Timestamp("2026-07-01T00:00:00Z"), pd.Timestamp("2026-12-31T00:00:00Z")),
    ("OFFICIAL_FULL (Aug15-Dec 26)", pd.Timestamp("2026-08-15T00:00:00Z"), pd.Timestamp("2026-12-31T00:00:00Z")),
    ("BLIND_OOS_2025 (Aug-Dec 25)", pd.Timestamp("2025-08-01T00:00:00Z"), pd.Timestamp("2026-01-01T17:00:00Z")),
    ("FULL_1Y_2026 (Jan-Dec 26)", pd.Timestamp("2026-01-01T17:00:00Z"), pd.Timestamp("2026-12-31T00:00:00Z")),
    ("FULL_17M_ALL (Aug25-Dec26)", pd.Timestamp("2025-08-01T00:00:00Z"), pd.Timestamp("2026-12-31T00:00:00Z")),
]


def is_asian_pool(c: dict[str, Any]) -> bool:
    pk = c["p_kind"].lower()
    pn = c["p_name"].lower()
    pt = c["p_tags"].lower()
    return pk in ("session_high", "session_low", "asia_high", "asia_low") or "asian" in pn or "asia" in pn or "asian_session" in pt


def precompute_fast_all(
    frames: dict[str, pd.DataFrame],
    stream: blp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    cfg: Any,
) -> list[dict[str, Any]]:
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

    o_arr = t_df["open"].to_numpy(dtype=np.float64)
    h_arr = t_df["high"].to_numpy(dtype=np.float64)
    l_arr = t_df["low"].to_numpy(dtype=np.float64)
    c_arr = t_df["close"].to_numpy(dtype=np.float64)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)

    t_open_ns = pd.to_datetime(t_df["datetime"], utc=True).dt.as_unit("ns").astype("int64").to_numpy()
    day_arr = t_open_ns // 86_400_000_000_000
    hour_arr = (t_open_ns % 86_400_000_000_000) // 3_600_000_000_000

    swing_left = int(cfg.swing_left)
    n_t = len(t_df)
    sw_high_mask = np.zeros(n_t, dtype=bool)
    sw_low_mask = np.zeros(n_t, dtype=bool)
    for k in range(swing_left, n_t - swing_left):
        wh = h_arr[k - swing_left : k + swing_left + 1]
        wl = l_arr[k - swing_left : k + swing_left + 1]
        if h_arr[k] == np.max(wh) and np.sum(wh == h_arr[k]) == 1:
            sw_high_mask[k] = True
        if l_arr[k] == np.min(wl) and np.sum(wl == l_arr[k]) == 1:
            sw_low_mask[k] = True

    s_adx_arr = adx(s_df, 14).to_numpy(dtype=np.float64)
    m_adx_arr = adx(m_df, 14).to_numpy(dtype=np.float64)

    f15_sorted, f15_msc = blp._prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = blp._build_f15_atr_lookup(frames)

    min_pen = float(cfg.min_penetration_atr)
    max_pen = float(cfg.max_penetration_atr)
    min_wick = float(cfg.min_wick_body_ratio)
    eqh_tol = float(cfg.eqh_tolerance_atr)

    i0 = max(30, int(t_cls.searchsorted(ALL_START)))
    cached_m: tuple[int, Any, Any, list[float], list[float]] = (-1, None, None, [], [])
    cached_s: tuple[int, Any, Any, Any, list[float], list[float]] = (-1, None, None, None, [], [])
    cached_htf_key = (-1, -1)
    htf_buy_arr = np.empty(0, dtype=np.float64)
    htf_sell_arr = np.empty(0, dtype=np.float64)

    cands: list[dict[str, Any]] = []
    for i in range(i0, n_t):
        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        bar_close = t_cls.iloc[i]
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

        idx_m = bisect.bisect_right(m_cls, bar_close)
        idx_s = bisect.bisect_right(s_cls, bar_close)
        idx_d = bisect.bisect_right(d_cls, bar_close)
        if idx_m < 12 or idx_s < 12:
            continue

        if cached_m[0] != idx_m:
            m_sub_b = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
            b_now = determine_structure_bias(m_sub_b, left=swing_left)
            m_sw = confirmed_swings(m_sub_b, left=swing_left, right=swing_left)
            m_iso = pd.to_datetime(m_sub_b["datetime"], utc=True).dt.isocalendar()
            m_yw = m_iso["year"].to_numpy(int) * 100 + m_iso["week"].to_numpy(int)
            m_buys = [s.price for s in m_sw if s.kind == "low"] + m_sub_b.groupby(m_yw)["low"].min().tolist()
            m_sells = [s.price for s in m_sw if s.kind == "high"] + m_sub_b.groupby(m_yw)["high"].max().tolist()
            cached_m = (idx_m, b_now, m_sub_b, m_buys, m_sells)
        bias, m_sub = cached_m[1], cached_m[2]
        if bias is None:
            continue

        o_l, h_l, l_l, c_l = o_arr[i], h_arr[i], l_arr[i], c_arr[i]
        if bias == "buy":
            lo_p = l_l + min_pen * cur_atr
            hi_p = min(c_l - 1e-9, l_l + max_pen * cur_atr)
        else:
            lo_p = max(c_l + 1e-9, h_l - max_pen * cur_atr)
            hi_p = h_l - min_pen * cur_atr
        if lo_p > hi_p:
            continue
        rng_l = max(h_l - l_l, 1e-9)
        body_l = max(abs(c_l - o_l), 1e-9)
        rej_w = (min(o_l, c_l) - l_l) if bias == "buy" else (h_l - max(o_l, c_l))
        if rej_w <= 0 or ((rej_w / body_l) < min_wick and (rej_w / rng_l) < 0.35):
            continue

        if cached_s[0] != idx_s:
            s_sub_b = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
            sb_now = determine_structure_bias(s_sub_b.tail(80).reset_index(drop=True), left=swing_left)
            ext_now = blp._get_pit_external_pools(SYMBOL, bar_close, s_sub_b)
            s_sw = confirmed_swings(s_sub_b, left=swing_left, right=swing_left)
            s_iso = pd.to_datetime(s_sub_b["datetime"], utc=True).dt.isocalendar()
            s_yw = s_iso["year"].to_numpy(int) * 100 + s_iso["week"].to_numpy(int)
            s_buys = [s.price for s in s_sw if s.kind == "low"] + [p.price for p in ext_now if p.side == "buy"] + s_sub_b.groupby(s_yw)["low"].min().tolist()
            s_sells = [s.price for s in s_sw if s.kind == "high"] + [p.price for p in ext_now if p.side == "sell"] + s_sub_b.groupby(s_yw)["high"].max().tolist()
            cached_s = (idx_s, sb_now, ext_now, s_sub_b, s_buys, s_sells)
        sb_cached, ext_pools, s_sub = cached_s[1], cached_s[2], cached_s[3]

        if cached_htf_key != (idx_s, idx_m):
            htf_buy_arr = np.sort(np.unique(np.asarray(cached_m[3] + cached_s[4], dtype=np.float64)))
            htf_sell_arr = np.sort(np.unique(np.asarray(cached_m[4] + cached_s[5], dtype=np.float64)))
            cached_htf_key = (idx_s, idx_m)

        is_cnt_s = bool(sb_cached is not None and sb_cached != bias)
        dir_ok_s = (c_l > o_l) if bias == "buy" else (c_l < o_l)
        if is_cnt_s and ((not cfg.allow_counter_setup) or (not dir_ok_s)):
            continue

        cand_arr = htf_buy_arr if bias == "buy" else htf_sell_arr
        j_cand = int(np.searchsorted(cand_arr, lo_p, side="left"))
        hit_cand = j_cand < len(cand_arr) and cand_arr[j_cand] <= hi_p
        if not hit_cand:
            i_start = max(0, i - 119)
            i_sw_end = max(i_start, i - swing_left)
            sw_px = l_arr[i_start:i_sw_end][sw_low_mask[i_start:i_sw_end]] if bias == "buy" else h_arr[i_start:i_sw_end][sw_high_mask[i_start:i_sw_end]]
            if len(sw_px) >= 2:
                in_rng = sw_px[(sw_px >= lo_p) & (sw_px <= hi_p)]
                if len(in_rng) > 0:
                    tol_m = (eqh_tol + 0.05) * cur_atr
                    if any(int(np.sum(np.abs(sw_px - px) <= tol_m)) >= 2 for px in in_rng):
                        hit_cand = True
        if not hit_cand:
            i_start = max(0, i - 119)
            p_days = day_arr[i_start:i]
            p_hrs = hour_arr[i_start:i]
            cur_d = day_arr[i]
            cur_h = hour_arr[i]
            sess_lvls: list[float] = []
            u_days, u_cnts = np.unique(p_days, return_counts=True)
            valid_prev = u_days[(u_days < cur_d) & (u_cnts >= 8)]
            if len(valid_prev) > 0:
                pd_d = valid_prev[-1]
                pd_mask = p_days == pd_d
                sess_lvls.append(float(l_arr[i_start:i][pd_mask].min() if bias == "buy" else h_arr[i_start:i][pd_mask].max()))
                ny_m = pd_mask & (p_hrs >= 12) & (p_hrs < 21)
                if int(ny_m.sum()) >= 6:
                    sess_lvls.append(float(l_arr[i_start:i][ny_m].min() if bias == "buy" else h_arr[i_start:i][ny_m].max()))
            td_mask = p_days == cur_d
            if cur_h >= 7:
                as_m = td_mask & (p_hrs < 7)
                if int(as_m.sum()) >= 6:
                    sess_lvls.append(float(l_arr[i_start:i][as_m].min() if bias == "buy" else h_arr[i_start:i][as_m].max()))
            if cur_h >= 12:
                ln_m = td_mask & (p_hrs >= 7) & (p_hrs < 12)
                if int(ln_m.sum()) >= 6:
                    sess_lvls.append(float(l_arr[i_start:i][ln_m].min() if bias == "buy" else h_arr[i_start:i][ln_m].max()))
            hit_cand = any(lo_p <= px <= hi_p for px in sess_lvls)
        if not hit_cand:
            continue

        if bool(cfg.live_mode) and blp._check_pit_news_blackout(SYMBOL, bar_close, news_wins):
            continue

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        if len(t_sub) < 20:
            continue

        req_score, _ = blp._get_pit_effective_min_pool_score(SYMBOL, c_l, bar_close)
        if cfg.min_pool_score > req_score:
            req_score = float(cfg.min_pool_score)

        sfp = find_standalone_sfp_sweep(
            frame_trigger=t_sub,
            bias=bias,
            setup_frame=s_sub,
            macro_frame=m_sub,
            swing_left=swing_left,
            max_penetration_atr=max_pen,
            min_wick_body_ratio=min_wick,
            eqh_tolerance_atr=eqh_tol,
            min_pool_score=req_score,
            external_pools=ext_pools,
            min_penetration_atr=min_pen,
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
            swing_left=swing_left, buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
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
            swing_left=swing_left, macro_swing_left=cfg.macro_swing_left,
        ):
            continue

        vol = blp._estimate_position_volume(SYMBOL, sfp.side, entry, sl, live_cent_mode=bool(cfg.live_mode))
        opp_walls = blp._opposing_macro_walls(SYMBOL, sfp.side, s_sub, at_utc=bar_close)
        sim = blp._sim_forward_live_parity(
            SYMBOL, stream, fill_msc, sfp.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_wins if bool(cfg.live_mode) else [],
        )

        d1_bias_2 = None
        d1_bias_3 = None
        if idx_d >= 12:
            d_sub = d_df.iloc[max(0, idx_d - 80) : idx_d].reset_index(drop=True)
            d1_bias_2 = determine_structure_bias(d_sub, left=2)
            d1_bias_3 = determine_structure_bias(d_sub, left=3)

        pool = sfp.liquidity_pool
        cands.append(
            {
                "bar_close": bar_close,
                "exit_utc": sim["exit_utc"],
                "side": sfp.side,
                "outcome": sim["outcome"],
                "r": float(sim["r_mult"]),
                "tick_exact": bool(sim["tick_exact"]),
                "p_name": (pool.name or "") if pool else "",
                "p_kind": (pool.kind or "") if pool else "",
                "p_tags": ",".join(pool.confluence_tags) if pool else "",
                "s_adx": float(s_adx_arr[idx_s - 1]) if math.isfinite(s_adx_arr[idx_s - 1]) else 0.0,
                "m_adx": float(m_adx_arr[idx_m - 1]) if math.isfinite(m_adx_arr[idx_m - 1]) else 0.0,
                "d1_bias_2": d1_bias_2,
                "d1_bias_3": d1_bias_3,
            }
        )
    return cands


def eval_window(
    cands: list[dict[str, Any]],
    w_start: pd.Timestamp,
    w_end: pd.Timestamp,
    pred: Callable[[dict[str, Any]], bool],
) -> dict[str, Any]:
    in_pos_until: pd.Timestamp | None = None
    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    for c in cands:
        bc = c["bar_close"]
        if bc < w_start or bc >= w_end:
            continue
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if not pred(c):
            rejected.append(c)
            continue
        accepted.append(c)
        in_pos_until = c["exit_utc"]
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
    rej_net = sum(x["r"] for x in rejected)
    rej_exp = (rej_net / rej_n) if rej_n else 0.0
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
        f"  {lbl:36s} | n={m['n']:2d} (W={m['wins']:2d}/SL={m['sls']:2d}) "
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
    stream = blp.SymbolPriceStream(SYMBOL, frames, ALL_START, parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, {"5min", "15min", "30min", "1h", "4h"})
    for tf in ("15min", "30min", "1h", "4h", "1d"):
        blp._ensure_tf_frame(frames, tf)
    news_wins = blp._merge_archived_news_windows(SYMBOL, blp._precompute_news_windows_msc(SYMBOL))

    cands = precompute_fast_all(frames, stream, news_wins, cfg)
    print(f"Precomputed {len(cands)} candidate SFP bars across 17 months (Aug 2025 -> Dec 2026)")

    policies: list[tuple[str, Callable[[dict[str, Any]], bool]]] = [
        ("0. BASELINE", lambda c: True),
        ("A1. s_adx <= 21.0", lambda c: c["s_adx"] <= 21.0),
        ("A2. s_adx <= 22.0", lambda c: c["s_adx"] <= 22.0),
        ("A3. s_adx <= 23.0", lambda c: c["s_adx"] <= 23.0),
        ("A4. s_adx <= 24.0", lambda c: c["s_adx"] <= 24.0),
        ("A5. s_adx <= 25.0", lambda c: c["s_adx"] <= 25.0),
        ("B. d1_non_counter (left=2)", lambda c: c["d1_bias_2"] is None or c["d1_bias_2"] == c["side"]),
        ("C. no_asian_pool", lambda c: not is_asian_pool(c)),
        ("A+B (s_adx<=21 + d1)", lambda c: c["s_adx"] <= 21.0 and (c["d1_bias_2"] is None or c["d1_bias_2"] == c["side"])),
        ("A+B (s_adx<=22 + d1)", lambda c: c["s_adx"] <= 22.0 and (c["d1_bias_2"] is None or c["d1_bias_2"] == c["side"])),
        ("A+B (s_adx<=23 + d1)", lambda c: c["s_adx"] <= 23.0 and (c["d1_bias_2"] is None or c["d1_bias_2"] == c["side"])),
        ("A+B (s_adx<=24 + d1)", lambda c: c["s_adx"] <= 24.0 and (c["d1_bias_2"] is None or c["d1_bias_2"] == c["side"])),
        ("A+C (s_adx<=22 + no_asia)", lambda c: c["s_adx"] <= 22.0 and not is_asian_pool(c)),
        ("A+C (s_adx<=23 + no_asia)", lambda c: c["s_adx"] <= 23.0 and not is_asian_pool(c)),
        ("B+C (d1 + no_asia)", lambda c: (c["d1_bias_2"] is None or c["d1_bias_2"] == c["side"]) and not is_asian_pool(c)),
        ("A+B+C (s_adx<=21 + d1 + no_asia)", lambda c: c["s_adx"] <= 21.0 and (c["d1_bias_2"] is None or c["d1_bias_2"] == c["side"]) and not is_asian_pool(c)),
        ("A+B+C (s_adx<=22 + d1 + no_asia)", lambda c: c["s_adx"] <= 22.0 and (c["d1_bias_2"] is None or c["d1_bias_2"] == c["side"]) and not is_asian_pool(c)),
        ("A+B+C (s_adx<=23 + d1 + no_asia)", lambda c: c["s_adx"] <= 23.0 and (c["d1_bias_2"] is None or c["d1_bias_2"] == c["side"]) and not is_asian_pool(c)),
        ("A+B+C (s_adx<=24 + d1 + no_asia)", lambda c: c["s_adx"] <= 24.0 and (c["d1_bias_2"] is None or c["d1_bias_2"] == c["side"]) and not is_asian_pool(c)),
    ]

    for w_name, w_s, w_e in WINDOWS:
        print(f"\n==================== {w_name} ====================")
        for p_lbl, p_fn in policies:
            print(fmt(p_lbl, eval_window(cands, w_s, w_e, p_fn)))


if __name__ == "__main__":
    main()

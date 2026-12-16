import bisect
import math
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app import liquidity_context
from app.config import get_settings
from app.configs.risk_profiles import get_risk_profile
from app.configs.symbol_profiles import core_slot_flow_id, get_symbol_profile
from app.indicators import atr
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperStore
from scripts.backtest_live_parity import (
    L1_ALLOW_SFP_WITHOUT_MSS,
    L1_DISCOUNT_PULLBACK_CAP,
    L1_EXPIRE_RUNAWAY_ATR,
    L1_MAX_CHASE_ATR,
    L1_MAX_MSS_BODY_ATR,
    L1_MAX_PRIOR_TOUCHES,
    L1_POI_STACK_SIZE,
    L1_REJECT_DEEP_MITIGATED,
    L1_RETEST_BREATHING_ATR,
    L1_SFP_NEAR_POI_ATR,
    LIVE_SFP_TRIGGER,
    MAX_OPPOSING_RR,
    MIN_OPPOSING_RR,
    PRIMARY_RR,
    TIMEFRAMES,
    SMCZone,
    SimTrade,
    SymbolPriceStream,
    _build_f15_atr_lookup,
    _compute_live_sl_tp,
    _ensure_tf_frame,
    _estimate_position_volume,
    _get_pit_external_pools,
    _in_rollover,
    _lookup_causal_regime_atr15,
    _merge_archived_news_windows,
    _merge_ohlcv_from_ticks,
    _opposing_macro_walls,
    _precompute_news_windows_msc,
    _prep_f15_momentum,
    _sim_forward_live_parity,
    allowed_l1_zone_kinds,
    check_sfp_sweep_trigger,
    check_smart_antitrap_shield,
    confirmed_swings,
    determine_structure_bias,
    find_institutional_pois,
    find_order_blocks,
    find_standalone_sfp_sweep,
    has_mss_displacement,
    in_session_window,
)


def _ema_frame_bias(frame: pd.DataFrame, swing_left: int) -> str | None:
    if frame.empty:
        return None
    b = determine_structure_bias(frame, left=swing_left)
    if b is not None:
        return b
    if len(frame) >= 20:
        e20 = float(frame["close"].astype(float).ewm(span=20).mean().iloc[-1])
        e50 = float(frame["close"].astype(float).ewm(span=50).mean().iloc[-1])
        lc = float(frame["close"].iloc[-1])
        if lc < e50 and e20 < e50:
            return "sell"
        if lc > e50 and e20 > e50:
            return "buy"
    return None


def _in_pit_news_blackout(symbol: str, ts_utc: pd.Timestamp, news_windows_msc: list[tuple[int, int, str]]) -> bool:
    if liquidity_context.check_news_blackout(symbol, ts_utc):
        return True
    ts_msc = int(ts_utc.timestamp() * 1000)
    for w_st, w_en, _ in news_windows_msc:
        if w_st <= ts_msc <= w_en:
            return True
    return False


def _resolve_macro_bias_variant(
    variant: str,
    macro_tf: str,
    m_df: pd.DataFrame,
    idx_m: int,
    s_df: pd.DataFrame,
    idx_s: int,
    fb_frames: dict[str, tuple[pd.DataFrame, list[pd.Timestamp]]],
    bar_close: pd.Timestamp,
    swing_left: int,
    prev_bias: str | None,
) -> tuple[str | None, str | None]:
    m_sub_80 = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
    s_sub_80 = s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True)
    strict_m = determine_structure_bias(m_sub_80, left=swing_left)
    strict_s = determine_structure_bias(s_sub_80, left=swing_left)

    if variant == "V0_STRICT_SMC":
        return strict_m, strict_s

    if variant == "V2_STICKY_STRUCTURE":
        eff = strict_m if strict_m is not None else prev_bias
        return eff, strict_s

    if variant == "V3_MACRO_EMA_ONLY":
        eff = _ema_frame_bias(m_sub_80, swing_left)
        return eff, strict_s

    if variant == "V4_HTF_1D_ONLY":
        if strict_m is not None:
            return strict_m, strict_s
        d1_pair = fb_frames.get("1d")
        if d1_pair is not None:
            d1_df, d1_cls = d1_pair
            idx_d = bisect.bisect_right(d1_cls, bar_close)
            if idx_d >= 5:
                d1_sub = d1_df.iloc[max(0, idx_d - 80) : idx_d].reset_index(drop=True)
                return determine_structure_bias(d1_sub, left=swing_left), strict_s
        return None, strict_s

    if variant == "V1_LIVE_4TIER_FULL":
        m_full = m_df.iloc[:idx_m].reset_index(drop=True)
        s_full = s_df.iloc[:idx_s].reset_index(drop=True)
        loc_b = _ema_frame_bias(s_full, swing_left)
        mac_b = _ema_frame_bias(m_full, swing_left)
        if mac_b is None:
            for fb_tf in ("1h", "4h", "1d"):
                if fb_tf == macro_tf:
                    continue
                fb_pair = fb_frames.get(fb_tf)
                if fb_pair is None:
                    continue
                f_df, f_cls = fb_pair
                idx_f = bisect.bisect_right(f_cls, bar_close)
                if idx_f >= 5:
                    fb_b = _ema_frame_bias(f_df.iloc[:idx_f].reset_index(drop=True), swing_left)
                    if fb_b is not None:
                        mac_b = fb_b
                        break
        eff = mac_b if mac_b is not None else loc_b
        if eff is None:
            eff = prev_bias
        return eff, loc_b

    raise ValueError(variant)


def run_l1_variant(
    variant: str,
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    ob_only: bool,
    composite_poi: bool,
    swing_left: int,
    disp_mult: float,
    buf_mult: float,
    primary_rr: float,
    align_setup: bool,
    london_ny_only: bool,
    max_chase: float,
    max_mss_body: float,
    max_macro_e21_counter_atr: float | None,
    live_cent_mode: bool,
    sl_tp_overrides: dict[str, Any] | None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 35 or len(s_raw) < 12 or len(m_raw) < 12:
        return []

    allowed_kinds = allowed_l1_zone_kinds(ob_only=ob_only, composite_poi=composite_poi)
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_times = pd.to_datetime(t_df["datetime"], utc=True)
    t_cls = t_times + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()

    fb_frames: dict[str, tuple[pd.DataFrame, list[pd.Timestamp]]] = {}
    for fb_tf in ("1h", "4h", "1d"):
        fdf = frames.get(fb_tf, pd.DataFrame())
        if not fdf.empty and fb_tf in TIMEFRAMES:
            fs = fdf.sort_values("datetime").reset_index(drop=True)
            fcls = (pd.to_datetime(fs["datetime"], utc=True) + TIMEFRAMES[fb_tf]).tolist()
            fb_frames[fb_tf] = (fs, fcls)

    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    m_e21_arr = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_arr = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_arr = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

    warmup_cut = start_utc - pd.Timedelta(days=5)
    i0 = max(30, int(t_cls.searchsorted(warmup_cut)))

    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    active_stack: list[dict[str, Any]] = []
    cached_state_key: tuple[int, int] = (-1, -1)
    prev_bias: str | None = None
    cur_bias: str | None = None
    cur_local_bias: str | None = None
    cached_setup_key: tuple[int, str | None] = (-1, None)
    cached_obs: list[SMCZone] = []
    cached_s_sub: pd.DataFrame = pd.DataFrame()
    cached_setup_struct: str | None = None

    for i in range(i0, len(t_df)):
        bar_open = t_times.iloc[i]
        bar_close = t_cls.iloc[i]
        idx_m = bisect.bisect_right(m_cls, bar_close)
        idx_s = bisect.bisect_right(s_cls, bar_close)
        if idx_m < 12 or idx_s < 12:
            continue

        if cached_state_key != (idx_m, idx_s):
            cached_state_key = (idx_m, idx_s)
            new_b, new_loc = _resolve_macro_bias_variant(
                variant, macro_tf, m_df, idx_m, s_df, idx_s, fb_frames, bar_close, swing_left, prev_bias
            )
            if new_b != prev_bias:
                active_stack.clear()
            prev_bias = new_b
            cur_bias = new_b
            cur_local_bias = new_loc

        bias = cur_bias
        if bias is None:
            active_stack.clear()
            continue

        if cached_setup_key != (idx_s, bias):
            cached_setup_key = (idx_s, bias)
            cached_s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
            cached_setup_struct = determine_structure_bias(cached_s_sub.tail(60).reset_index(drop=True), left=swing_left)
            s_zone_win = cached_s_sub.tail(80).reset_index(drop=True)
            local_bias = cur_local_bias
            is_counter_local = bool(local_bias is not None and local_bias != bias)
            cached_obs = find_order_blocks(s_zone_win, bias, left=swing_left)
            s_last_row = s_zone_win.iloc[-1]
            s_last_time = pd.Timestamp(s_last_row["datetime"])
            l_last_s, h_last_s = float(s_last_row["low"]), float(s_last_row["high"])

            eps = [
                ep for ep in find_institutional_pois(
                    s_zone_win,
                    bias,
                    left=swing_left,
                    strong_ob_only=True,
                    max_prior_touches=L1_MAX_PRIOR_TOUCHES,
                    reject_deep_mitigated=L1_REJECT_DEEP_MITIGATED,
                    is_counter_local=is_counter_local,
                    discount_pullback_cap=L1_DISCOUNT_PULLBACK_CAP,
                    composite_poi=composite_poi,
                )
                if pd.Timestamp(ep.zone.formed_at) < s_last_time
                and (allowed_kinds is None or ep.zone.kind in allowed_kinds)
            ]
            eps_sorted = sorted(eps, key=lambda ep: pd.Timestamp(ep.zone.formed_at), reverse=True)
            picked = eps_sorted[:L1_POI_STACK_SIZE]
            if len(eps_sorted) > L1_POI_STACK_SIZE:
                ext_ep = min(eps_sorted, key=lambda ep: ep.zone.lower if bias == "buy" else -ep.zone.upper)
                if ext_ep not in picked:
                    picked[-1] = ext_ep

            existing_map = {(it["zone"].kind, pd.Timestamp(it["zone"].formed_at)): it for it in active_stack}
            new_stack: list[dict[str, Any]] = []
            seen_keys: set[tuple[str, pd.Timestamp]] = set()
            for it in active_stack:
                if it["stage"] == "retest" and it["zone"].side == bias:
                    if is_counter_local and (
                        (bias == "buy" and it["dr_pos"] > L1_DISCOUNT_PULLBACK_CAP)
                        or (bias == "sell" and it["dr_pos"] < (1.0 - L1_DISCOUNT_PULLBACK_CAP))
                    ):
                        continue
                    k_it = (it["zone"].kind, pd.Timestamp(it["zone"].formed_at))
                    new_stack.append(it)
                    seen_keys.add(k_it)
            for ep in picked:
                k_ep = (ep.zone.kind, pd.Timestamp(ep.zone.formed_at))
                if k_ep in seen_keys:
                    continue
                if k_ep in existing_map:
                    cur_it = existing_map[k_ep]
                    cur_it["has_ob_fvg_overlap"] = ep.has_ob_fvg_overlap
                    cur_it["dr_pos"] = ep.dr_pos
                    new_stack.append(cur_it)
                else:
                    touch_now = l_last_s <= ep.zone.upper and h_last_s >= ep.zone.lower
                    new_stack.append({
                        "zone": ep.zone,
                        "stage": "retest" if touch_now else "candidate",
                        "retest_at": s_last_time if touch_now else None,
                        "has_ob_fvg_overlap": ep.has_ob_fvg_overlap,
                        "dr_pos": ep.dr_pos,
                    })
                seen_keys.add(k_ep)
                if len(new_stack) >= L1_POI_STACK_SIZE:
                    break
            active_stack = new_stack[:L1_POI_STACK_SIZE]
        s_sub = cached_s_sub

        row_t = t_df.iloc[i]
        o_t, h_t, l_t, c_t = float(row_t["open"]), float(row_t["high"]), float(row_t["low"]), float(row_t["close"])
        cur_atr = float(t_atr_arr[i])
        tol_inv = L1_RETEST_BREATHING_ATR * cur_atr if (math.isfinite(cur_atr) and cur_atr > 0) else 0.0
        surviving: list[dict[str, Any]] = []
        for it in active_stack:
            z = it["zone"]
            if bar_open > pd.Timestamp(z.formed_at):
                if (z.side == "buy" and c_t < z.lower - tol_inv) or (z.side == "sell" and c_t > z.upper + tol_inv):
                    continue
                if (
                    it["stage"] == "retest"
                    and it["retest_at"] is not None
                    and bar_close > it["retest_at"]
                    and math.isfinite(cur_atr)
                    and cur_atr > 0
                ):
                    run_atr = (c_t - z.upper) / cur_atr if z.side == "buy" else (z.lower - c_t) / cur_atr
                    if run_atr > L1_EXPIRE_RUNAWAY_ATR:
                        continue
                if it["stage"] == "candidate" and l_t <= z.upper and h_t >= z.lower:
                    it["stage"] = "retest"
                    it["retest_at"] = bar_open
            surviving.append(it)
        active_stack = surviving

        if bar_close < start_utc:
            continue
        if in_pos_until is not None and bar_close <= in_pos_until:
            continue
        if not math.isfinite(cur_atr) or cur_atr <= 0 or not active_stack:
            continue
        if _in_pit_news_blackout(symbol, bar_close, news_windows_msc) or _in_rollover(bar_close):
            continue
        if not in_session_window(int(bar_close.hour), london_ny_only=london_ny_only):
            continue
        if align_setup and cached_setup_struct != bias:
            continue
        if max_macro_e21_counter_atr is not None and idx_m >= 21:
            m_a = float(m_atr_arr[idx_m - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_arr[idx_m - 1])
                m_e = float(m_e21_arr[idx_m - 1])
                cnt_v = ((m_c - m_e) / m_a) if bias == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(max_macro_e21_counter_atr):
                    continue

        retested_setups = []
        for it in active_stack:
            z = it["zone"]
            if allowed_kinds is not None and z.kind not in allowed_kinds:
                continue
            if not (
                it["stage"] == "retest"
                and z.side == bias
                and it["retest_at"] is not None
                and bar_close > it["retest_at"]
                and not ((z.side == "buy" and c_t < z.lower) or (z.side == "sell" and c_t > z.upper))
            ):
                continue
            chase_atr = (c_t - z.upper) / cur_atr if z.side == "buy" else (z.lower - c_t) / cur_atr
            if chase_atr > max_chase:
                continue
            retested_setups.append(it)

        if not retested_setups:
            continue
        retested_setups.sort(key=lambda s: (not s["has_ob_fvg_overlap"], s["dr_pos"] if bias == "buy" else -s["dr_pos"]))
        chosen_it = retested_setups[0]
        z_sel: SMCZone = chosen_it["zone"]

        body_atr = abs(c_t - o_t) / cur_atr
        dir_candle_ok = (c_t > o_t) if z_sel.side == "buy" else (c_t < o_t)
        if not L1_ALLOW_SFP_WITHOUT_MSS and (not dir_candle_ok or body_atr < disp_mult or body_atr > max_mss_body):
            continue

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        has_mss = has_mss_displacement(t_sub, z_sel.side, displacement_atr=disp_mult, swing_window=swing_left)
        mss_ok = has_mss and (body_atr <= max_mss_body)

        has_sfp = False
        if L1_ALLOW_SFP_WITHOUT_MSS and not mss_ok:
            sfp_res = check_sfp_sweep_trigger(
                t_sub, swing_left=swing_left, max_penetration_atr=LIVE_SFP_TRIGGER[0], min_wick_body_ratio=LIVE_SFP_TRIGGER[1]
            )
            sfp_dir = (c_t >= o_t) if z_sel.side == "buy" else (c_t <= o_t)
            sfp_near = (l_t <= z_sel.upper + L1_SFP_NEAR_POI_ATR * cur_atr) if z_sel.side == "buy" else (h_t >= z_sel.lower - L1_SFP_NEAR_POI_ATR * cur_atr)
            has_sfp = bool(sfp_res.is_sweep and sfp_res.side == z_sel.side and sfp_dir and sfp_near)

        if not (mss_ok or has_sfp):
            continue

        entry, fill_msc, _ = stream.resolve_entry(z_sel.side, bar_close, c_t)
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        reg_atr15 = _lookup_causal_regime_atr15(bar_close, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, "L1", z_sel.side, entry, z_sel, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=True, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp

        if liquidity_context.check_htf_wall_room_gate(
            symbol, z_sel.side, Decimal(str(entry)), Decimal(str(risk)), min_room_rr=Decimal("0.6"), htf_frame=s_sub
        ):
            continue

        trap_code, trap_reason = check_smart_antitrap_shield(
            symbol, z_sel.side, "L1", t_sub,
            confirm_time=bar_close, has_mss=bool(has_mss), active_zone=z_sel,
            setup_frame=s_sub, planned_stop=float(sl), swing_left=swing_left, intact_obs=cached_obs,
        )
        if trap_code and trap_reason:
            continue

        strict_at_entry = determine_structure_bias(m_sub, left=swing_left)
        tag_note = f"{z_sel.kind}|m4h={strict_at_entry or 'NONE'}"

        vol = _estimate_position_volume(symbol, z_sel.side, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, z_sel.side, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, z_sel.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        active_stack = [it for it in active_stack if it is not chosen_it]
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bar_close, exit_utc=sim["exit_utc"],
                side=z_sel.side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=tag_note, lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def run_l2_variant(
    variant: str,
    symbol: str,
    flow_id: str,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    frames: dict[str, pd.DataFrame],
    stream: SymbolPriceStream,
    news_windows_msc: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    swing_left: int,
    min_pen: float,
    max_pen: float,
    min_wick: float,
    eqh_tol: float,
    buf_mult: float,
    primary_rr: float,
    allow_counter_setup: bool,
    min_pool_score: float,
    exclude_htf_swing: bool,
    london_ny_only: bool,
    apply_antitrap_shield: bool,
    live_cent_mode: bool,
    sl_tp_overrides: dict[str, Any] | None,
) -> list[SimTrade]:
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 35 or len(s_raw) < 12 or len(m_raw) < 12:
        return []

    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_open_utc = pd.to_datetime(t_df["datetime"], utc=True)
    t_cls = t_open_utc + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()

    fb_frames: dict[str, tuple[pd.DataFrame, list[pd.Timestamp]]] = {}
    for fb_tf in ("1h", "4h", "1d"):
        fdf = frames.get(fb_tf, pd.DataFrame())
        if not fdf.empty and fb_tf in TIMEFRAMES:
            fs = fdf.sort_values("datetime").reset_index(drop=True)
            fcls = (pd.to_datetime(fs["datetime"], utc=True) + TIMEFRAMES[fb_tf]).tolist()
            fb_frames[fb_tf] = (fs, fcls)

    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    o_arr = t_df["open"].to_numpy(dtype=np.float64)
    h_arr = t_df["high"].to_numpy(dtype=np.float64)
    l_arr = t_df["low"].to_numpy(dtype=np.float64)
    c_arr = t_df["close"].to_numpy(dtype=np.float64)
    day_arr = (t_open_utc.astype("int64") // 86_400_000_000_000).to_numpy(dtype=np.int64)
    hour_arr = t_open_utc.dt.hour.to_numpy(dtype=np.int8)

    n_bars = len(t_df)
    sw_low_mask = np.zeros(n_bars, dtype=bool)
    sw_high_mask = np.zeros(n_bars, dtype=bool)
    w_len = 2 * swing_left + 1
    if n_bars >= w_len:
        low_win = np.lib.stride_tricks.sliding_window_view(l_arr, w_len)
        high_win = np.lib.stride_tricks.sliding_window_view(h_arr, w_len)
        sw_low_mask[swing_left : n_bars - swing_left] = (l_arr[swing_left : n_bars - swing_left] <= low_win.min(axis=1))
        sw_high_mask[swing_left : n_bars - swing_left] = (h_arr[swing_left : n_bars - swing_left] >= high_win.max(axis=1))

    f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

    warmup_cut = start_utc - pd.Timedelta(days=10)
    i0 = max(30, int(t_cls.searchsorted(warmup_cut)))
    trades: list[SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    prev_bias: str | None = None
    cached_state_key: tuple[int, int] = (-1, -1)
    cur_bias: str | None = None
    cached_m: tuple[int, pd.DataFrame, list[float], list[float]] = (-1, pd.DataFrame(), [], [])
    cached_s_ctx: tuple[int, str | None, list[Any], pd.DataFrame, list[float], list[float]] = (-1, None, [], pd.DataFrame(), [], [])
    cached_htf_key: tuple[int, int] = (-1, -1)
    htf_buy_arr = np.empty(0, dtype=np.float64)
    htf_sell_arr = np.empty(0, dtype=np.float64)

    for i in range(i0, len(t_df)):
        bar_close = t_cls.iloc[i]
        idx_m = bisect.bisect_right(m_cls, bar_close)
        idx_s = bisect.bisect_right(s_cls, bar_close)
        if idx_m < 12 or idx_s < 12:
            continue

        if cached_state_key != (idx_m, idx_s):
            cached_state_key = (idx_m, idx_s)
            new_b, _ = _resolve_macro_bias_variant(
                variant, macro_tf, m_df, idx_m, s_df, idx_s, fb_frames, bar_close, swing_left, prev_bias
            )
            prev_bias = new_b
            cur_bias = new_b

        if bar_close < start_utc:
            continue
        cur_atr = float(t_atr_arr[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        if in_pos_until is not None and bar_close <= in_pos_until:
            continue
        if not in_session_window(int(bar_close.hour), london_ny_only=london_ny_only):
            continue
        if _in_rollover(bar_close):
            continue

        if cached_m[0] != idx_m:
            m_sub_b = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
            m_sw = confirmed_swings(m_sub_b, left=swing_left, right=swing_left)
            m_iso = pd.to_datetime(m_sub_b["datetime"], utc=True).dt.isocalendar()
            m_yw = m_iso["year"].to_numpy(int) * 100 + m_iso["week"].to_numpy(int)
            m_buys = [s.price for s in m_sw if s.kind == "low"] + m_sub_b.groupby(m_yw)["low"].min().tolist()
            m_sells = [s.price for s in m_sw if s.kind == "high"] + m_sub_b.groupby(m_yw)["high"].max().tolist()
            cached_m = (idx_m, m_sub_b, m_buys, m_sells)
        bias, m_sub = cur_bias, cached_m[1]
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

        if cached_s_ctx[0] != idx_s:
            s_sub_b = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
            sb_now = determine_structure_bias(s_sub_b.tail(60).reset_index(drop=True), left=swing_left)
            ext_now = _get_pit_external_pools(symbol, t_cls.iloc[i], s_sub_b)
            s_sw = confirmed_swings(s_sub_b, left=swing_left, right=swing_left)
            s_iso = pd.to_datetime(s_sub_b["datetime"], utc=True).dt.isocalendar()
            s_yw = s_iso["year"].to_numpy(int) * 100 + s_iso["week"].to_numpy(int)
            s_buys = [s.price for s in s_sw if s.kind == "low"] + [p.price for p in ext_now if p.side == "buy"] + s_sub_b.groupby(s_yw)["low"].min().tolist()
            s_sells = [s.price for s in s_sw if s.kind == "high"] + [p.price for p in ext_now if p.side == "sell"] + s_sub_b.groupby(s_yw)["high"].max().tolist()
            cached_s_ctx = (idx_s, sb_now, ext_now, s_sub_b, s_buys, s_sells)
        sb_cached, ext_pools, s_sub = cached_s_ctx[1], cached_s_ctx[2], cached_s_ctx[3]
        if cached_htf_key != (idx_s, idx_m):
            htf_buy_arr = np.sort(np.unique(np.asarray(cached_m[2] + cached_s_ctx[4], dtype=np.float64)))
            htf_sell_arr = np.sort(np.unique(np.asarray(cached_m[3] + cached_s_ctx[5], dtype=np.float64)))
            cached_htf_key = (idx_s, idx_m)

        is_cnt_s = bool(sb_cached is not None and sb_cached != bias)
        dir_ok_s = (c_l > o_l) if bias == "buy" else (c_l < o_l)
        if is_cnt_s and ((not allow_counter_setup) or (not dir_ok_s)):
            continue

        cand_arr = htf_buy_arr if bias == "buy" else htf_sell_arr
        j_cand = int(np.searchsorted(cand_arr, lo_p, side="left"))
        hit_cand = (j_cand < len(cand_arr) and cand_arr[j_cand] <= hi_p)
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
                pd_mask = (p_days == pd_d)
                sess_lvls.append(float(l_arr[i_start:i][pd_mask].min() if bias == "buy" else h_arr[i_start:i][pd_mask].max()))
                ny_m = pd_mask & (p_hrs >= 12) & (p_hrs < 21)
                if int(ny_m.sum()) >= 6:
                    sess_lvls.append(float(l_arr[i_start:i][ny_m].min() if bias == "buy" else h_arr[i_start:i][ny_m].max()))
            td_mask = (p_days == cur_d)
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

        if live_cent_mode and _in_pit_news_blackout(symbol, bar_close, news_windows_msc):
            continue

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        if len(t_sub) < 20:
            continue

        last_c = c_l
        req_score, guard_note = liquidity_context.get_effective_min_pool_score(symbol, last_c, bar_close)
        if min_pool_score > 0:
            if flow_id in ("L2", "X5", "E1"):
                req_score = max(float(min_pool_score), float(req_score) if guard_note else 0.0)
            elif min_pool_score > req_score:
                req_score = float(min_pool_score)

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
            allow_counter_setup=allow_counter_setup,
        )
        if not sfp.is_sweep or not sfp.swept_swing or sfp.side != bias:
            continue
        if exclude_htf_swing and sfp.liquidity_pool and "HTF Swing" in (sfp.liquidity_pool.name or ""):
            continue

        z = SMCZone(
            lower=sfp.sweep_price if sfp.side == "buy" else sfp.swept_swing.price,
            upper=sfp.swept_swing.price if sfp.side == "buy" else sfp.sweep_price,
            side=sfp.side,
            kind="sfp_sweep",
            formed_at=pd.Timestamp(t_sub.iloc[-1]["datetime"]),
        )
        opp_tp = float(sfp.target_swing.price) if (sfp.target_swing is not None and sfp.target_swing.price > 0) else None
        entry, fill_msc, _ = stream.resolve_entry(sfp.side, bar_close, last_c)
        reg_atr15 = _lookup_causal_regime_atr15(bar_close, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = _compute_live_sl_tp(
            symbol, flow_id, sfp.side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            cand_opp_tp=opp_tp, use_select_target=True, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **(sl_tp_overrides or {}),
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp

        if apply_antitrap_shield:
            trap_code, trap_reason = check_smart_antitrap_shield(
                symbol, sfp.side, flow_id, t_sub,
                confirm_time=bar_close, has_mss=False, active_zone=None,
                setup_frame=s_sub, planned_stop=float(sl), swing_left=swing_left,
            )
            if trap_code and trap_reason:
                continue

        strict_at_entry = determine_structure_bias(m_sub, left=swing_left)
        pool_lbl = sfp.liquidity_pool.name if sfp.liquidity_pool else "swing"
        tag_note = f"{pool_lbl}|m4h={strict_at_entry or 'NONE'}"

        vol = _estimate_position_volume(symbol, sfp.side, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = _opposing_macro_walls(symbol, sfp.side, s_sub)
        sim = _sim_forward_live_parity(
            symbol, stream, fill_msc, sfp.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_windows_msc if live_cent_mode else [],
        )
        trades.append(
            SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bar_close, exit_utc=sim["exit_utc"],
                side=sfp.side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=tag_note, lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def calc_metrics(trs: list[SimTrade]) -> dict[str, Any]:
    closed = [t for t in trs if t.outcome != "OPEN"]
    n = len(closed)
    if n == 0:
        return {"n": 0, "open": len(trs), "wr": 0.0, "pf": 0.0, "net_r": 0.0, "dd_r": 0.0, "exp_r": 0.0, "wins": 0, "sl": 0}
    wins = sum(1 for t in closed if t.r_mult > 0)
    sl_cnt = sum(1 for t in closed if t.outcome == "SL")
    gp = sum(t.r_mult for t in closed if t.r_mult > 0)
    gl = abs(sum(t.r_mult for t in closed if t.r_mult < 0))
    pf = (gp / gl) if gl > 1e-9 else (99.9 if gp > 0 else 0.0)
    ordered = sorted(closed, key=lambda x: x.exit_utc)
    eq = 0.0
    peak = 0.0
    max_dd = 0.0
    for t in ordered:
        eq += t.r_mult
        if eq > peak:
            peak = eq
        if peak - eq > max_dd:
            max_dd = peak - eq
    net_r = sum(t.r_mult for t in closed)
    return {
        "n": n,
        "open": len(trs) - n,
        "wr": round(100.0 * wins / n, 1),
        "pf": round(pf, 2),
        "net_r": round(net_r, 2),
        "dd_r": round(max_dd, 2),
        "exp_r": round(net_r / n, 3),
        "wins": wins,
        "sl": sl_cnt,
    }


def main() -> None:
    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    parquet_dir = ROOT / settings.parquet_dir
    live_state_store = PaperStore(ROOT / "data" / "paper_trading.sqlite3")
    start_utc = pd.Timestamp("2026-08-15 00:00:00+00:00")
    half_utc = pd.Timestamp("2026-10-20 00:00:00+00:00")
    all_tfs = {"1min", "3min", "5min", "15min", "30min", "1h", "2h", "4h", "1d"}
    symbols = ["BTCUSDc", "XAUUSDc", "GBPUSDc", "EURUSDc", "USDJPYc"]
    variants = [
        "V0_STRICT_SMC",
        "V1_LIVE_4TIER_FULL",
        "V2_STICKY_STRUCTURE",
        "V3_MACRO_EMA_ONLY",
        "V4_HTF_1D_ONLY",
    ]

    sym_ctx: dict[str, tuple[Any, Any, dict[str, pd.DataFrame], SymbolPriceStream, list[tuple[int, int, str]]]] = {}
    for sym in symbols:
        prof = get_symbol_profile(sym)
        auto_st = live_state_store.get_auto_state(sym) if live_state_store.has_symbol_auto_state(sym) else None
        frames: dict[str, pd.DataFrame] = {}
        for tf in all_tfs:
            df_main = store.load_frame(tf, sym)
            df_tune = tuning_store.load_frame(tf, sym)
            if not df_main.empty and not df_tune.empty:
                m_df = pd.concat(
                    [
                        df_tune.assign(datetime=pd.to_datetime(df_tune["datetime"], utc=True)),
                        df_main.assign(datetime=pd.to_datetime(df_main["datetime"], utc=True)),
                    ],
                    ignore_index=True,
                )
                frames[tf] = m_df.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)
            elif not df_main.empty:
                frames[tf] = df_main
            else:
                frames[tf] = df_tune
        stream = SymbolPriceStream(sym, frames, start_utc, parquet_dir)
        _merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "15min", "30min", "1h", "4h"})
        for tf_req in ("5min", "15min", "30min", "1h", "2h", "4h", "1d"):
            _ensure_tf_frame(frames, tf_req)
        news_wins = _merge_archived_news_windows(sym, _precompute_news_windows_msc(sym))
        sym_ctx[sym] = (prof, auto_st, frames, stream, news_wins)

    results: dict[str, dict[str, list[SimTrade]]] = {v: {} for v in variants}

    for v in variants:
        for sym in symbols:
            prof, auto_st, frames, stream, news_wins = sym_ctx[sym]
            slot1_id = core_slot_flow_id(sym, 1)
            slot2_id = core_slot_flow_id(sym, 2)

            def _pick_ov(db_attr: str, prof_attr: str) -> Any:
                v_db = getattr(auto_st, db_attr, None) if auto_st is not None else None
                return v_db if v_db is not None else getattr(prof, prof_attr, None)

            if prof.enable_luong_1:
                l1_ob_only = bool(auto_st.l1_ob_only) if (auto_st and getattr(auto_st, "l1_ob_only", None) is not None) else bool(prof.l1_ob_only)
                l1_comp = bool(getattr(prof, "l1_composite_poi", False))
                l1_align = bool(auto_st.l1_align_setup) if (auto_st and getattr(auto_st, "l1_align_setup", None) is not None) else bool(getattr(prof, "l1_align_setup", False))
                l1_lon_ny = bool(auto_st.l1_london_ny_only) if (auto_st and getattr(auto_st, "l1_london_ny_only", None) is not None) else bool(getattr(prof, "l1_london_ny_only", False))
                l1_trig = (auto_st.trigger_tf if (auto_st and auto_st.trigger_tf) else None) or prof.trigger_tf
                l1_setup = (auto_st.setup_tf if (auto_st and auto_st.setup_tf) else None) or prof.setup_tf
                l1_macro = (auto_st.macro_tf if (auto_st and auto_st.macro_tf) else None) or prof.macro_tf
                l1_disp = float(auto_st.displacement_mult) if auto_st else prof.default_displacement_mult
                l1_buf = float(auto_st.buffer_atr_mult) if auto_st else prof.default_buffer_atr_mult
                l1_sw = int(auto_st.swing_left) if auto_st else prof.default_swing_left
                l1_rr = float(auto_st.primary_rr) if (auto_st and getattr(auto_st, "primary_rr", None) is not None) else float(getattr(prof, "default_primary_rr", PRIMARY_RR) or PRIMARY_RR)
                l1_max_chase = float(auto_st.max_chase_atr) if (auto_st and getattr(auto_st, "max_chase_atr", None) is not None) else float(getattr(prof, "l1_default_max_chase_atr", None) or L1_MAX_CHASE_ATR)
                l1_max_mss_body = float(auto_st.max_mss_body_atr) if (auto_st and getattr(auto_st, "max_mss_body_atr", None) is not None) else float(L1_MAX_MSS_BODY_ATR)
                l1_is_live = bool(auto_st.l1_live_mode) if (auto_st and getattr(auto_st, "l1_live_mode", None) is not None) else bool(getattr(prof, "l1_live_mode", False))
                l1_sl_tp_ov = {
                    "buffer_cap_atr": getattr(prof, "l1_buffer_cap_atr", None),
                    "sl_min_dist": _pick_ov("l1_sl_min_dist", "l1_sl_min_dist"),
                    "sl_max_dist": _pick_ov("l1_sl_max_dist", "l1_sl_max_dist"),
                    "max_sl_atr": _pick_ov("l1_max_sl_atr", "l1_max_sl_atr"),
                    "max_sl_chase_atr": _pick_ov("l1_max_sl_chase_atr", "l1_max_sl_chase_atr"),
                    "tp_floor_override": _pick_ov("l1_tp_floor", "l1_tp_floor"),
                    "tp_ceiling_override": _pick_ov("l1_tp_ceiling", "l1_tp_ceiling"),
                }
                t1 = run_l1_variant(
                    v, sym, slot1_id, l1_trig, l1_setup, l1_macro, frames, stream, news_wins, start_utc,
                    ob_only=l1_ob_only, composite_poi=l1_comp, swing_left=l1_sw, disp_mult=l1_disp,
                    buf_mult=l1_buf, primary_rr=l1_rr, align_setup=l1_align, london_ny_only=l1_lon_ny,
                    max_chase=l1_max_chase, max_mss_body=l1_max_mss_body,
                    max_macro_e21_counter_atr=getattr(prof, "l1_max_macro_e21_counter_atr", None),
                    live_cent_mode=l1_is_live, sl_tp_overrides=l1_sl_tp_ov,
                )
                results[v][slot1_id] = t1

            if prof.enable_luong_2:
                l2_trig = (auto_st.l2_trigger_tf if auto_st else None) or prof.l2_trigger_tf or prof.trigger_tf
                l2_setup = (auto_st.l2_setup_tf if auto_st else None) or prof.l2_setup_tf or prof.setup_tf
                l2_macro = (auto_st.l2_macro_tf if auto_st else None) or prof.l2_macro_tf or prof.macro_tf
                l2_sw = int(auto_st.l2_swing_left) if auto_st else (prof.l2_default_swing_left or prof.default_swing_left)
                l2_min_pen = float(auto_st.l2_min_penetration_atr) if auto_st else (prof.l2_default_min_penetration_atr or 0.025)
                l2_max_pen = float(auto_st.max_penetration_atr) if auto_st else prof.default_max_penetration_atr
                l2_wick = float(auto_st.min_wick_body_ratio) if auto_st else prof.default_min_wick_body_ratio
                l2_eqh = float(auto_st.eqh_tolerance_atr) if auto_st else prof.default_eqh_tolerance_atr
                l2_buf = float(auto_st.l2_buffer_atr_mult) if auto_st else (prof.l2_default_buffer_atr_mult or prof.default_buffer_atr_mult)
                l2_rr = float(auto_st.l2_primary_rr) if auto_st else (getattr(prof, "l2_default_primary_rr", None) or PRIMARY_RR)
                l2_min_opp = float(auto_st.l2_min_opposing_rr) if (auto_st and getattr(auto_st, "l2_min_opposing_rr", None) is not None) else float(getattr(prof, "l2_default_min_opposing_rr", None) or MIN_OPPOSING_RR)
                l2_max_opp = float(auto_st.l2_max_opposing_rr) if (auto_st and getattr(auto_st, "l2_max_opposing_rr", None) is not None) else float(getattr(prof, "l2_default_max_opposing_rr", None) or MAX_OPPOSING_RR)
                l2_min_sc = float(auto_st.l2_min_pool_score or 0.0) if (auto_st and auto_st.l2_min_pool_score is not None) else float(prof.l2_default_min_pool_score or 0.0)
                l2_cnt = bool(auto_st.l2_allow_counter_setup) if (auto_st and auto_st.l2_allow_counter_setup is not None) else prof.allow_l2_counter_setup
                l2_excl_htf = bool(auto_st.l2_exclude_htf_swing) if (auto_st and getattr(auto_st, "l2_exclude_htf_swing", None) is not None) else bool(getattr(prof, "l2_exclude_htf_swing", False))
                l2_is_live = bool(auto_st.l2_live_mode) if (auto_st and getattr(auto_st, "l2_live_mode", None) is not None) else bool(getattr(prof, "l2_live_mode", False))
                l2_sl_tp_ov = {
                    "min_opp_rr": l2_min_opp,
                    "max_opp_rr": l2_max_opp,
                    "buffer_cap_atr": getattr(prof, "l2_buffer_cap_atr", None),
                    "sl_min_dist": _pick_ov("l2_sl_min_dist", "l2_sl_min_dist"),
                    "sl_max_dist": _pick_ov("l2_sl_max_dist", "l2_sl_max_dist"),
                    "max_sl_atr": _pick_ov("l2_max_sl_atr", "l2_max_sl_atr"),
                    "max_sl_chase_atr": _pick_ov("l2_max_sl_chase_atr", "l2_max_sl_chase_atr"),
                    "tp_floor_override": _pick_ov("l2_tp_floor", "l2_tp_floor"),
                    "tp_ceiling_override": _pick_ov("l2_tp_ceiling", "l2_tp_ceiling"),
                }
                t2 = run_l2_variant(
                    v, sym, slot2_id, l2_trig, l2_setup, l2_macro, frames, stream, news_wins, start_utc,
                    swing_left=l2_sw, min_pen=l2_min_pen, max_pen=l2_max_pen, min_wick=l2_wick,
                    eqh_tol=l2_eqh, buf_mult=l2_buf, primary_rr=l2_rr, allow_counter_setup=l2_cnt,
                    min_pool_score=l2_min_sc, exclude_htf_swing=l2_excl_htf,
                    london_ny_only=bool(getattr(prof, "l2_london_ny_only", False)),
                    apply_antitrap_shield=l2_is_live, live_cent_mode=l2_is_live, sl_tp_overrides=l2_sl_tp_ov,
                )
                results[v][slot2_id] = t2

    print("=== SUMMARY ALL 6 CORE FLOWS (B1, X1, X5, G1, E1, J1) | 2026-08-15 -> 2026-12-15 ===")
    for v in variants:
        all_t = [t for fl in results[v].values() for t in fl]
        m_all = calc_metrics(all_t)
        m_h1 = calc_metrics([t for t in all_t if t.entry_utc < half_utc])
        m_h2 = calc_metrics([t for t in all_t if t.entry_utc >= half_utc])
        none_t = [t for t in all_t if "m4h=NONE" in t.note]
        m_none = calc_metrics(none_t)
        print(
            f"{v:22s} | n={m_all['n']:3d} (+{m_all['open']}OP) WR={m_all['wr']:5.1f}% PF={m_all['pf']:5.2f} Net={m_all['net_r']:+7.2f}R DD={m_all['dd_r']:5.2f}R Exp={m_all['exp_r']:+6.3f}R "
            f"|| H1: n={m_h1['n']:2d} Net={m_h1['net_r']:+6.2f}R PF={m_h1['pf']:4.2f} | H2: n={m_h2['n']:2d} Net={m_h2['net_r']:+6.2f}R PF={m_h2['pf']:4.2f} "
            f"|| m4h=NONE subset: n={m_none['n']:2d} (+{m_none['open']}OP) Net={m_none['net_r']:+6.2f}R PF={m_none['pf']:4.2f} Exp={m_none['exp_r']:+6.3f}R"
        )

    print("\n=== SUMMARY 4 LIVE CORE FLOWS (X1, X5, G1, J1) ===")
    for v in variants:
        live_t = [t for fid in ("X1", "X5", "G1", "J1") for t in results[v].get(fid, [])]
        m_all = calc_metrics(live_t)
        m_h1 = calc_metrics([t for t in live_t if t.entry_utc < half_utc])
        m_h2 = calc_metrics([t for t in live_t if t.entry_utc >= half_utc])
        none_t = [t for t in live_t if "m4h=NONE" in t.note]
        m_none = calc_metrics(none_t)
        print(
            f"{v:22s} | n={m_all['n']:3d} (+{m_all['open']}OP) WR={m_all['wr']:5.1f}% PF={m_all['pf']:5.2f} Net={m_all['net_r']:+7.2f}R DD={m_all['dd_r']:5.2f}R Exp={m_all['exp_r']:+6.3f}R "
            f"|| H1: n={m_h1['n']:2d} Net={m_h1['net_r']:+6.2f}R | H2: n={m_h2['n']:2d} Net={m_h2['net_r']:+6.2f}R "
            f"|| m4h=NONE: n={m_none['n']:2d} Net={m_none['net_r']:+6.2f}R Exp={m_none['exp_r']:+6.3f}R"
        )

    print("\n=== PER-FLOW BREAKDOWN ===")
    for fid in ("B1", "X1", "X5", "G1", "E1", "J1"):
        print(f"--- Flow {fid} ---")
        for v in variants:
            trs = results[v].get(fid, [])
            m = calc_metrics(trs)
            mn = calc_metrics([t for t in trs if "m4h=NONE" in t.note])
            print(
                f"  {v:22s} | n={m['n']:2d} (+{m['open']}OP) WR={m['wr']:5.1f}% PF={m['pf']:5.2f} Net={m['net_r']:+6.2f}R DD={m['dd_r']:5.2f}R "
                f"| m4h=NONE: n={mn['n']:2d} (+{mn['open']}OP) Net={mn['net_r']:+5.2f}R"
            )

    v0_map = {(t.flow_id, t.entry_utc): t for fl in results["V0_STRICT_SMC"].values() for t in fl if t.outcome != "OPEN"}
    v1_map = {(t.flow_id, t.entry_utc): t for fl in results["V1_LIVE_4TIER_FULL"].values() for t in fl if t.outcome != "OPEN"}
    rejected_by_v0 = [t for k, t in v1_map.items() if k not in v0_map]
    added_by_v0 = [t for k, t in v0_map.items() if k not in v1_map]
    m_rej = calc_metrics(rejected_by_v0)
    m_add = calc_metrics(added_by_v0)
    saved_sl = sum(1 for t in rejected_by_v0 if t.r_mult < 0)
    clipped_win = sum(1 for t in rejected_by_v0 if t.r_mult > 0)
    print("\n=== A/B DELTA: V0_STRICT_SMC vs V1_LIVE_4TIER_FULL (Baseline Live Runtime) ===")
    print(
        f"Trades in V1_LIVE rejected by V0_STRICT: n={m_rej['n']} | Saved SL={saved_sl} vs Clipped Win={clipped_win} | "
        f"WR={m_rej['wr']}% PF={m_rej['pf']} Net={m_rej['net_r']:+.2f}R Rejected_Expectancy={m_rej['exp_r']:+.3f}R"
    )
    for t in sorted(rejected_by_v0, key=lambda x: x.entry_utc):
        print(f"  [REJECTED] {t.flow_id} {t.entry_utc} {t.side.upper():4s} {t.outcome:5s} {t.r_mult:+5.2f}R ({t.note})")
    print(f"Trades in V0_STRICT not in V1_LIVE (freed from busy/stack): n={m_add['n']} | Net={m_add['net_r']:+.2f}R Exp={m_add['exp_r']:+.3f}R")
    for t in sorted(added_by_v0, key=lambda x: x.entry_utc):
        print(f"  [FREED   ] {t.flow_id} {t.entry_utc} {t.side.upper():4s} {t.outcome:5s} {t.r_mult:+5.2f}R ({t.note})")

    print("\n=== TODAY SESSION PARITY CHECK (2026-12-15 >= 06:30 UTC) ===")
    cut_today = pd.Timestamp("2026-12-15 06:30:00+00:00")
    for v in variants:
        td = [t for fl in results[v].values() for t in fl if t.entry_utc >= cut_today]
        desc = ", ".join(f"{t.flow_id} {t.side.upper()}@{t.entry_utc.strftime('%H:%M')}->{t.outcome}({t.r_mult:+.2f}R)" for t in td) or "0 trades"
        print(f"  {v:22s}: {desc}")


if __name__ == "__main__":
    main()

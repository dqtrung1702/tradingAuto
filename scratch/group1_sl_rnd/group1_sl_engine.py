from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import math

import pandas as pd

from app import liquidity_context
from app.configs.risk_profiles import (
    EFFECTIVE_BUFFER_CAP_ATR,
    MAX_SL_ATR_L1,
    MAX_SL_ATR_L2,
    MAX_SL_CHASE_ATR_L1,
    MAX_SL_CHASE_ATR_L2,
    THICK_ZONE_CE_THRESHOLD_ATR,
    US_SESSION_HOURS_UTC,
    US_SESSION_MAX_SL_MULT,
    get_risk_profile,
    resolve_dynamic_sl_tp_bounds,
)
from app.experimental_flows import TIMEFRAMES
from app.indicators import atr
from app.smc_strategy import (
    LiquidityPool,
    SMCZone,
    confirmed_swings,
    find_liquidity_pools,
)

MSS_RETEST_POI_KINDS = frozenset(
    {
        "smc_poi_stack",
        "order_block",
        "ob_only",
        "ob_and_fvg",
        "fvg",
        "fvg_only",
        "breaker_ob",
        "ifvg",
        "bpr_fvg",
        "displacement_ob",
        "displacement_fvg",
        "unicorn",
        "ote_confluence",
        "ict_2022",
        "silver_bullet",
        "liq_flip_retest",
        "ema_pullback",
    }
)


@dataclass(frozen=True)
class Group1SLParams:
    use_true_mss_protected_swing: bool = False
    mss_max_lookback_bars: int = 24
    use_retest_window_span: bool = False
    thick_zone_depth_frac: float = 0.50
    apply_chase_on_legacy_recent: bool = True
    use_pool_shield_sl: bool = False
    shield_min_pool_score: float = 2.50
    shield_reach_atr: float = 0.32
    shield_pad_atr: float = 0.08
    shield_max_risk_mult: float = 1.22
    shield_max_dist_grace: float = 1.15
    min_shield_effective_rr: float = 1.05
    decouple_be_to_base_r: bool = False
    block_unswept_inducement_under_sl: bool = False
    inducement_block_min_score: float = 2.90
    inducement_block_reach_atr: float = 0.28


@dataclass(frozen=True)
class Group1SLTPResult:
    stop: float
    target: float
    actual_risk: float
    base_risk: float
    shield_triggered: bool
    mss_span_bars: int
    rejected_gate: str | None = None


def _resolve_true_protected_window(
    trig_df: pd.DataFrame,
    side: str,
    zone: SMCZone,
    poi_kind: str,
    trig_tf: str,
    setup_tf: str,
    swing_left: int,
    retest_window_bars: int,
    params: Group1SLParams,
) -> tuple[pd.DataFrame, pd.DataFrame, int]:
    n = len(trig_df)
    legacy_win = min(n, max(6, int(swing_left) * 3))
    legacy_recent = trig_df.tail(legacy_win)
    if not params.use_true_mss_protected_swing and not params.use_retest_window_span:
        return legacy_recent, legacy_recent, legacy_win

    pkind = (poi_kind or str(getattr(zone, "kind", "")) or "").strip().lower()
    if pkind not in MSS_RETEST_POI_KINDS:
        return legacy_recent, legacy_recent, legacy_win

    last_idx = n - 1
    start_idx = max(0, n - legacy_win)

    if params.use_retest_window_span and retest_window_bars > legacy_win:
        rw_cap = min(int(retest_window_bars), int(params.mss_max_lookback_bars))
        start_idx = min(start_idx, max(0, n - rw_cap))

    if params.use_true_mss_protected_swing and n >= max(8, swing_left * 2 + 3):
        win_len = min(n, 45)
        win45 = trig_df.iloc[n - win_len :].reset_index(drop=True)
        w_last = len(win45) - 1
        rel_kind = "high" if side == "buy" else "low"
        swings = [
            sw
            for sw in confirmed_swings(win45, left=swing_left, right=swing_left)
            if sw.kind == rel_kind and sw.index < w_last
        ]
        if swings:
            broken_sw = swings[-1]
            last_close = float(win45.iloc[w_last]["close"])
            broke_ok = (last_close > broken_sw.price) if side == "buy" else (last_close < broken_sw.price)
            if broke_ok:
                abs_sw_idx = (n - win_len) + int(broken_sw.index)
                min_allowed = max(0, last_idx - int(params.mss_max_lookback_bars))
                cand_start = max(min_allowed, abs_sw_idx)
                start_idx = min(start_idx, cand_start)

    z_conf = getattr(zone, "effective_confirmed_at", None) or getattr(zone, "formed_at", None)
    if z_conf is not None and "datetime" in trig_df.columns and pkind not in ("ema_pullback", "liq_flip_retest"):
        try:
            z_ts = pd.to_datetime(z_conf, utc=True)
            if pkind not in ("ict_2022", "silver_bullet"):
                s_dt = TIMEFRAMES.get(setup_tf, pd.Timedelta(hours=1))
                z_ready = z_ts + s_dt
            else:
                z_ready = z_ts - TIMEFRAMES.get(trig_tf, pd.Timedelta(minutes=5)) * 4
            t_dts = pd.to_datetime(trig_df["datetime"], utc=True)
            z_idx = int(t_dts.searchsorted(z_ready, side="left"))
            if z_idx < n:
                min_z_idx = min(z_idx, max(0, n - legacy_win))
                start_idx = max(start_idx, min_z_idx)
        except Exception:
            pass

    ext_slice = trig_df.iloc[start_idx:]
    return ext_slice, legacy_recent, int(len(ext_slice))


def compute_group1_sl_tp(
    *,
    symbol: str,
    flow_id: str,
    poi_kind: str,
    side: str,
    entry: float,
    zone: SMCZone,
    trig_df: pd.DataFrame,
    setup_df: pd.DataFrame,
    macro_df: pd.DataFrame | None,
    trig_tf: str,
    setup_tf: str,
    macro_tf: str,
    swing_left: int,
    retest_window_bars: int,
    buf_mult: float,
    primary_rr: float,
    eqh_tolerance_atr: float,
    tp_mode: str,
    dol_params: liquidity_context.TieredDOLParams | None,
    htf_1h_df: pd.DataFrame | None,
    htf_4h_df: pd.DataFrame | None,
    pit_external_pools: list[LiquidityPool] | None,
    adjust_tp_barriers: bool,
    buffer_cap_atr: float | None,
    sl_min_dist: float | None,
    sl_max_dist: float | None,
    max_sl_atr: float | None,
    max_sl_chase_atr: float | None,
    tp_floor_override: float | None,
    tp_ceiling_override: float | None,
    regime_atr_15m: float | None,
    g1_params: Group1SLParams,
) -> Group1SLTPResult | None:
    if len(trig_df) < 14:
        return None
    cur_atr = float(atr(trig_df, period=14).iloc[-1])
    if not math.isfinite(cur_atr) or cur_atr <= 0:
        return None

    rp = get_risk_profile(symbol)
    entry_d = Decimal(str(entry))
    atr_d = Decimal(str(round(cur_atr, 6)))
    buffer_d = atr_d * Decimal(str(buf_mult))
    eff_buf_cap = buffer_cap_atr if buffer_cap_atr is not None else EFFECTIVE_BUFFER_CAP_ATR
    local_buf = min(buffer_d, atr_d * Decimal(str(eff_buf_cap)))

    ext_window, legacy_recent, span_bars = _resolve_true_protected_window(
        trig_df=trig_df,
        side=side,
        zone=zone,
        poi_kind=poi_kind,
        trig_tf=trig_tf,
        setup_tf=setup_tf,
        swing_left=swing_left,
        retest_window_bars=retest_window_bars,
        params=g1_params,
    )

    is_sfp = str(getattr(zone, "kind", "")).lower() == "sfp_sweep"
    include_zone_edge = not is_sfp
    zone_w = float(zone.upper) - float(zone.lower)
    depth_frac = float(g1_params.thick_zone_depth_frac)

    if include_zone_edge and zone_w > THICK_ZONE_CE_THRESHOLD_ATR * cur_atr:
        if side == "buy":
            anc_f = float(zone.upper) - depth_frac * zone_w
        else:
            anc_f = float(zone.lower) + depth_frac * zone_w
        zone_anchor = Decimal(str(round(anc_f, 6)))
    else:
        zone_anchor = Decimal(str(zone.lower if side == "buy" else zone.upper))
    zone_prot = zone_anchor - local_buf if side == "buy" else zone_anchor + local_buf

    if side == "buy":
        local_ext = Decimal(str(float(ext_window["low"].min())))
        stop_cand = local_ext - local_buf
        if include_zone_edge:
            stop_cand = min(stop_cand, zone_prot)
        leg_ext = Decimal(str(float(legacy_recent["low"].min())))
        leg_stop = min(leg_ext - local_buf, zone_prot) if include_zone_edge else (leg_ext - local_buf)
        raw_dist_f = float(entry_d - (leg_stop if g1_params.apply_chase_on_legacy_recent else stop_cand))
    else:
        local_ext = Decimal(str(float(ext_window["high"].max())))
        stop_cand = local_ext + local_buf
        if include_zone_edge:
            stop_cand = max(stop_cand, zone_prot)
        leg_ext = Decimal(str(float(legacy_recent["high"].max())))
        leg_stop = max(leg_ext + local_buf, zone_prot) if include_zone_edge else (leg_ext + local_buf)
        raw_dist_f = float((leg_stop if g1_params.apply_chase_on_legacy_recent else stop_cand) - entry_d)

    chase_sl_cap = (
        float(max_sl_chase_atr)
        if max_sl_chase_atr is not None
        else (MAX_SL_CHASE_ATR_L2 if is_sfp else MAX_SL_CHASE_ATR_L1)
    )
    if raw_dist_f > chase_sl_cap * cur_atr:
        return Group1SLTPResult(0.0, 0.0, 0.0, 0.0, False, span_bars, "sl_chase_filter")

    tf_mins = TIMEFRAMES.get(trig_tf, pd.Timedelta(minutes=15)).total_seconds() / 60.0
    max_tf_scale_f = round(min(1.15, max(0.75, math.sqrt(tf_mins / 15.0))), 3)
    tp_tf_scale_f = round(min(1.15, max(0.55, math.sqrt(tf_mins / 15.0))), 3)
    eff_max_sl_atr = max_sl_atr if max_sl_atr is not None else (MAX_SL_ATR_L2 if is_sfp else MAX_SL_ATR_L1)
    atr_sl_cap = atr_d * Decimal(str(eff_max_sl_atr))

    dyn_b = resolve_dynamic_sl_tp_bounds(
        symbol,
        sl_min_override=sl_min_dist,
        sl_max_override=sl_max_dist,
        tp_floor_override=tp_floor_override,
        tp_ceiling_override=tp_ceiling_override,
        max_tf_scale=max_tf_scale_f,
        tp_tf_scale=tp_tf_scale_f,
        regime_atr_15m=regime_atr_15m,
        current_price=float(entry),
    )
    if dyn_b["sl_min_override"] is not None:
        min_dist = max(
            Decimal(str(round(dyn_b["sl_min_override"], 6))),
            atr_d * Decimal(str(rp.atr_floor_mult)),
        )
    else:
        min_dist = max(
            Decimal(str(round(dyn_b["abs_min_dist"], 6))),
            min(Decimal(str(round(dyn_b["min_dist"], 6))), atr_d * Decimal(str(rp.atr_floor_mult))),
        )
    max_dist = Decimal(str(round(dyn_b["sl_max_dist"], 6)))

    try:
        bar_open_hr = int(pd.to_datetime(trig_df.iloc[-1]["datetime"], utc=True).hour)
        if US_SESSION_HOURS_UTC[0] <= bar_open_hr <= US_SESSION_HOURS_UTC[1]:
            max_dist = max_dist * US_SESSION_MAX_SL_MULT
            min_dist = max(min_dist, min(max_dist * Decimal("0.35"), atr_d * Decimal("0.95")))
    except Exception:
        pass
    max_dist = max(min_dist, min(max_dist, atr_sl_cap))

    if side == "buy":
        if stop_cand >= entry_d:
            stop_cand = entry_d - min_dist
        dist_d = entry_d - stop_cand
        if dist_d < min_dist:
            stop_cand = entry_d - min_dist
        elif dist_d > max_dist:
            stop_cand = entry_d - max_dist
    else:
        if stop_cand <= entry_d:
            stop_cand = entry_d + min_dist
        dist_d = stop_cand - entry_d
        if dist_d < min_dist:
            stop_cand = entry_d + min_dist
        elif dist_d > max_dist:
            stop_cand = entry_d + max_dist

    stop_base_d = liquidity_context.snap_symbol_price(symbol, stop_cand)
    base_risk_d = abs(entry_d - stop_base_d)
    if base_risk_d <= 0:
        return None
    base_risk_f = float(base_risk_d)

    need_pools = (
        (tp_mode == "tiered_clear_path_dol")
        or g1_params.use_pool_shield_sl
        or g1_params.block_unswept_inducement_under_sl
    )
    active_pools: list[LiquidityPool] | None = None
    if need_pools:
        active_pools = find_liquidity_pools(
            frame_trigger=trig_df,
            setup_frame=setup_df,
            macro_frame=macro_df,
            swing_left=max(1, int(swing_left)),
            eqh_tolerance_atr=float(eqh_tolerance_atr),
            external_pools=pit_external_pools,
        )

    if tp_mode == "tiered_clear_path_dol":
        dol_res = liquidity_context.select_tiered_clear_path_dol_target(
            symbol=symbol,
            poi_kind=poi_kind or str(getattr(zone, "kind", "")),
            side=side,
            entry=entry_d,
            risk=base_risk_d,
            primary_rr=primary_rr,
            trig_df=trig_df,
            setup_df=setup_df,
            macro_df=macro_df,
            htf_1h_df=htf_1h_df,
            htf_4h_df=htf_4h_df,
            swing_left=swing_left,
            eqh_tolerance_atr=eqh_tolerance_atr,
            active_pools=active_pools,
            external_pools=pit_external_pools,
            cur_atr=cur_atr,
            tp_floor_px=float(dyn_b["tp_floor"]),
            tp_ceiling_px=float(dyn_b["tp_ceiling"]),
            params=dol_params,
        )
        if dol_res.target is None or dol_res.rejected_gate is not None:
            return Group1SLTPResult(0.0, 0.0, 0.0, 0.0, False, span_bars, dol_res.rejected_gate or "dol_rejected")
        target_d = dol_res.target
    else:
        default_rew = base_risk_d * Decimal(str(primary_rr))
        target_d = (entry_d + default_rew) if side == "buy" else (entry_d - default_rew)
        tp_floor = Decimal(str(round(dyn_b["tp_floor"], 6)))
        tp_ceiling = Decimal(str(round(dyn_b["tp_ceiling"], 6)))
        rew_final = abs(target_d - entry_d)
        if rew_final > tp_ceiling:
            target_d = (entry_d + tp_ceiling) if side == "buy" else (entry_d - tp_ceiling)
        elif rew_final < tp_floor:
            target_d = (entry_d + tp_floor) if side == "buy" else (entry_d - tp_floor)
        if adjust_tp_barriers:
            target_d = liquidity_context.adjust_tp_for_htf_barriers(
                symbol,
                side,
                entry_d,
                target_d,
                cur_atr,
                min_reward=base_risk_d * Decimal("1.2"),
                htf_frame=setup_df,
                external_pools=pit_external_pools,
            )
        target_d = liquidity_context.snap_symbol_price(symbol, target_d)

    pkind_norm = (poi_kind or "").strip().lower()
    if (
        g1_params.block_unswept_inducement_under_sl
        and active_pools
        and pkind_norm not in ("sfp_sweep", "key_liquidity_sfp", "swing_sweep_div")
    ):
        stop_f = float(stop_base_d)
        win_lo = float(ext_window["low"].min())
        win_hi = float(ext_window["high"].max())
        blk_reach = float(g1_params.inducement_block_reach_atr) * cur_atr
        if side == "buy":
            traps = [
                p
                for p in active_pools
                if p.side == "buy"
                and float(p.score) >= float(g1_params.inducement_block_min_score)
                and win_lo > float(p.price)
                and (stop_f - blk_reach) <= float(p.price) < float(entry_d)
            ]
        else:
            traps = [
                p
                for p in active_pools
                if p.side == "sell"
                and float(p.score) >= float(g1_params.inducement_block_min_score)
                and win_hi < float(p.price)
                and float(entry_d) < float(p.price) <= (stop_f + blk_reach)
            ]
        if traps:
            return Group1SLTPResult(0.0, 0.0, 0.0, 0.0, False, span_bars, "unswept_inducement_under_sl")

    final_stop_d = stop_base_d
    shield_used = False
    if g1_params.use_pool_shield_sl and active_pools and g1_params.shield_reach_atr > 0:
        stop_f = float(stop_base_d)
        win_lo = float(ext_window["low"].min())
        win_hi = float(ext_window["high"].max())
        reach_px = float(g1_params.shield_reach_atr) * cur_atr
        cost_pad_f = float(rp.spread_cost) + float(rp.slippage_cost)
        pad_px = cost_pad_f + float(g1_params.shield_pad_atr) * cur_atr
        max_allowed_risk = min(
            base_risk_f * float(g1_params.shield_max_risk_mult),
            float(max_dist) * float(g1_params.shield_max_dist_grace),
        )
        rew_px = float(abs(target_d - entry_d))

        if side == "buy":
            same_pools = [
                float(p.price)
                for p in active_pools
                if p.side == "buy"
                and float(p.score) >= float(g1_params.shield_min_pool_score)
                and win_lo > float(p.price)
                and (stop_f - reach_px) <= float(p.price) <= (stop_f + 0.08 * cur_atr)
            ]
            if same_pools:
                deepest_p = min(same_pools)
                cand_sh = liquidity_context.snap_symbol_price(
                    symbol, Decimal(str(round(deepest_p - pad_px, 6)))
                )
                sh_risk = float(entry_d - cand_sh)
                if (
                    float(cand_sh) < stop_f
                    and sh_risk <= max_allowed_risk
                    and (rew_px / sh_risk) >= float(g1_params.min_shield_effective_rr)
                ):
                    final_stop_d = cand_sh
                    shield_used = True
        else:
            same_pools = [
                float(p.price)
                for p in active_pools
                if p.side == "sell"
                and float(p.score) >= float(g1_params.shield_min_pool_score)
                and win_hi < float(p.price)
                and (stop_f - 0.08 * cur_atr) <= float(p.price) <= (stop_f + reach_px)
            ]
            if same_pools:
                deepest_p = max(same_pools)
                cand_sh = liquidity_context.snap_symbol_price(
                    symbol, Decimal(str(round(deepest_p + pad_px, 6)))
                )
                sh_risk = float(cand_sh - entry_d)
                if (
                    float(cand_sh) > stop_f
                    and sh_risk <= max_allowed_risk
                    and (rew_px / sh_risk) >= float(g1_params.min_shield_effective_rr)
                ):
                    final_stop_d = cand_sh
                    shield_used = True

    actual_risk_f = float(abs(entry_d - final_stop_d))
    if actual_risk_f <= 0:
        return None
    return Group1SLTPResult(
        stop=float(final_stop_d),
        target=float(target_d),
        actual_risk=actual_risk_f,
        base_risk=base_risk_f,
        shield_triggered=shield_used,
        mss_span_bars=span_bars,
        rejected_gate=None,
    )

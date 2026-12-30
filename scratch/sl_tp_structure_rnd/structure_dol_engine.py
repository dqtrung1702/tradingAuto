from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import math

import pandas as pd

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
from app.indicators import atr, ema
from app.smc_strategy import (
    LiquidityPool,
    SMCZone,
    find_fvgs,
    find_liquidity_pools,
    find_unbroken_order_blocks,
)
from app.symbol_specs import CENT_SYMBOL_SPECS

EXEMPT_4H_OB_BLOCK_KINDS = frozenset({
    "liq_breakout",
    "range_breakout",
    "v_reversal_breakout",
    "ote_confluence",
})
HARD_MACRO_WALL_KINDS = frozenset({"pmh", "pml"})
MAJOR_BARRIER_POOL_KINDS = frozenset({"pdh", "pdl", "pwh", "pwl", "pmh", "pml", "d1_high", "d1_low"})


@dataclass(frozen=True)
class SLTPPlanResult:
    stop: float
    target: float
    risk: float
    effective_rr: float
    dol_tag: str
    rejected_gate: str | None = None


@dataclass(frozen=True)
class StructureDOLParams:
    sl_mode: str = "liquidity_shielded"
    tp_mode: str = "tiered_clear_path_dol"
    min_effective_rr: float = 1.20
    max_dol_rr_cap: float = 1.85
    outward_extra_rr: float = 0.25
    dol_front_run_atr: float = 0.10
    wall_front_pad_atr: float = 0.15
    inward_min_score: float = 2.50
    outward_min_score: float = 2.00
    hard_wall_min_rr: float = 0.85
    block_on_4h_ob_wall: bool = True
    reject_compressed_sfp_sl: bool = True
    sl_pool_shield_reach_atr: float = 0.35
    sl_pool_shield_pad_atr: float = 0.08
    sl_pool_shield_max_grace: float = 1.18


def snap_price(symbol: str, value: Decimal) -> Decimal:
    raw = CENT_SYMBOL_SPECS.get(symbol)
    if raw is None:
        sym_u = symbol.strip().upper()
        raw = next((v for k, v in CENT_SYMBOL_SPECS.items() if k.upper() == sym_u), None)
    if raw is None:
        return value
    tick_sz = Decimal(str(raw["trade_tick_size"]))
    if tick_sz <= 0:
        return value
    return ((value / tick_sz).quantize(Decimal("1")) * tick_sz).quantize(tick_sz)


def compute_structural_invalidation_sl(
    *,
    symbol: str,
    poi_kind: str,
    side: str,
    entry: float,
    zone: SMCZone,
    trig_df: pd.DataFrame,
    trig_tf: str,
    swing_left: int,
    buf_mult: float,
    buffer_cap_atr: float | None,
    sl_min_dist: float | None,
    sl_max_dist: float | None,
    max_sl_atr: float | None,
    max_sl_chase_atr: float | None,
    regime_atr_15m: float | None,
    cur_atr: float,
    active_pools: list[LiquidityPool] | None,
    params: StructureDOLParams,
) -> tuple[Decimal | None, dict[str, float], str | None]:
    rp = get_risk_profile(symbol)
    entry_d = Decimal(str(entry))
    atr_d = Decimal(str(round(cur_atr, 6)))
    eff_buf_cap = buffer_cap_atr if buffer_cap_atr is not None else EFFECTIVE_BUFFER_CAP_ATR
    atr_buf_f = cur_atr * min(float(buf_mult), float(eff_buf_cap))
    cost_pad_f = float(rp.spread_cost) + float(rp.slippage_cost)

    pkind = (poi_kind or str(getattr(zone, "kind", "")) or "").strip().lower()
    zkind = str(getattr(zone, "kind", "")).strip().lower()
    is_sfp_legacy = zkind == "sfp_sweep"

    tf_mins = TIMEFRAMES.get(trig_tf, pd.Timedelta(minutes=15)).total_seconds() / 60.0
    max_tf_scale_f = round(min(1.15, max(0.75, math.sqrt(tf_mins / 15.0))), 3)
    tp_tf_scale_f = round(min(1.15, max(0.55, math.sqrt(tf_mins / 15.0))), 3)
    eff_max_sl_atr = max_sl_atr if max_sl_atr is not None else (MAX_SL_ATR_L2 if is_sfp_legacy else MAX_SL_ATR_L1)
    atr_sl_cap = atr_d * Decimal(str(eff_max_sl_atr))

    dyn_b = resolve_dynamic_sl_tp_bounds(
        symbol,
        sl_min_override=sl_min_dist,
        sl_max_override=sl_max_dist,
        max_tf_scale=max_tf_scale_f,
        tp_tf_scale=tp_tf_scale_f,
        regime_atr_15m=regime_atr_15m,
        current_price=float(entry),
    )

    local_buf = Decimal(str(round(atr_buf_f, 6)))
    retest_win = min(len(trig_df), max(6, int(swing_left) * 3))
    recent = trig_df.tail(retest_win)
    include_zone_edge = not is_sfp_legacy
    zone_w = float(zone.upper) - float(zone.lower)

    if params.sl_mode == "legacy_clamped":
        if include_zone_edge and zone_w > THICK_ZONE_CE_THRESHOLD_ATR * cur_atr:
            zone_anchor = Decimal(str(round(0.5 * (float(zone.lower) + float(zone.upper)), 6)))
        else:
            zone_anchor = Decimal(str(zone.lower if side == "buy" else zone.upper))
    else:
        ce_f = 0.5 * (float(zone.lower) + float(zone.upper))
        if include_zone_edge and zone_w > THICK_ZONE_CE_THRESHOLD_ATR * cur_atr:
            if side == "buy":
                ret_lo = float(recent["low"].min())
                c_ok = bool((recent["close"].to_numpy(dtype=float) >= ce_f).all())
                anc_f = ce_f if (c_ok and ret_lo >= ce_f - 0.10 * cur_atr) else float(zone.lower)
            else:
                ret_hi = float(recent["high"].max())
                c_ok = bool((recent["close"].to_numpy(dtype=float) <= ce_f).all())
                anc_f = ce_f if (c_ok and ret_hi <= ce_f + 0.10 * cur_atr) else float(zone.upper)
            zone_anchor = Decimal(str(round(anc_f, 6)))
        else:
            zone_anchor = Decimal(str(zone.lower if side == "buy" else zone.upper))

    zone_prot = zone_anchor - local_buf if side == "buy" else zone_anchor + local_buf
    if side == "buy":
        local_ext = Decimal(str(float(recent["low"].min())))
        stop_cand = local_ext - local_buf
        if include_zone_edge:
            stop_cand = min(stop_cand, zone_prot)
        raw_dist_f = float(entry_d - stop_cand)
    else:
        local_ext = Decimal(str(float(recent["high"].max())))
        stop_cand = local_ext + local_buf
        if include_zone_edge:
            stop_cand = max(stop_cand, zone_prot)
        raw_dist_f = float(stop_cand - entry_d)

    chase_sl_cap = (
        float(max_sl_chase_atr)
        if max_sl_chase_atr is not None
        else (MAX_SL_CHASE_ATR_L2 if is_sfp_legacy else MAX_SL_CHASE_ATR_L1)
    )
    if raw_dist_f > chase_sl_cap * cur_atr:
        return None, dyn_b, "sl_chase_filter"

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

    if params.sl_mode != "legacy_clamped" and params.reject_compressed_sfp_sl and pkind in ("sfp_sweep", "key_liquidity_sfp"):
        if raw_dist_f > float(max_dist):
            return None, dyn_b, "sfp_sl_exceeds_max_dist"

    if side == "buy":
        if stop_cand >= entry_d:
            if params.sl_mode != "legacy_clamped":
                return None, dyn_b, "sl_wrong_side_of_entry"
            stop_cand = entry_d - min_dist
        dist_d = entry_d - stop_cand
        if dist_d < min_dist:
            stop_cand = entry_d - min_dist
        elif dist_d > max_dist:
            stop_cand = entry_d - max_dist
    else:
        if stop_cand <= entry_d:
            if params.sl_mode != "legacy_clamped":
                return None, dyn_b, "sl_wrong_side_of_entry"
            stop_cand = entry_d + min_dist
        dist_d = stop_cand - entry_d
        if dist_d < min_dist:
            stop_cand = entry_d + min_dist
        elif dist_d > max_dist:
            stop_cand = entry_d + max_dist

    if params.sl_mode == "liquidity_shielded" and active_pools and params.sl_pool_shield_reach_atr > 0:
        stop_f = float(stop_cand)
        last_bar = trig_df.iloc[-1]
        last_lo = float(last_bar["low"])
        last_hi = float(last_bar["high"])
        reach_px = float(params.sl_pool_shield_reach_atr) * cur_atr
        pad_px = cost_pad_f + float(params.sl_pool_shield_pad_atr) * cur_atr
        max_shield_dist = float(max_dist) * float(params.sl_pool_shield_max_grace)

        if side == "buy":
            same_pools = [
                float(p.price)
                for p in active_pools
                if p.side == "buy"
                and float(p.score) >= 2.0
                and last_lo > float(p.price)
                and (stop_f - reach_px) <= float(p.price) <= (stop_f + 0.10 * cur_atr)
            ]
            if same_pools:
                deepest_pool = min(same_pools)
                cand_shield = deepest_pool - pad_px
                if cand_shield < stop_f:
                    if (entry - cand_shield) <= max_shield_dist:
                        stop_cand = Decimal(str(round(cand_shield, 6)))
        else:
            same_pools = [
                float(p.price)
                for p in active_pools
                if p.side == "sell"
                and float(p.score) >= 2.0
                and last_hi < float(p.price)
                and (stop_f - 0.10 * cur_atr) <= float(p.price) <= (stop_f + reach_px)
            ]
            if same_pools:
                deepest_pool = max(same_pools)
                cand_shield = deepest_pool + pad_px
                if cand_shield > stop_f:
                    if (cand_shield - entry) <= max_shield_dist:
                        stop_cand = Decimal(str(round(cand_shield, 6)))

    return snap_price(symbol, stop_cand), dyn_b, None


def select_tiered_clear_path_dol_target(
    *,
    symbol: str,
    poi_kind: str,
    side: str,
    entry: float,
    risk: float,
    primary_rr: float,
    trig_df: pd.DataFrame,
    setup_df: pd.DataFrame,
    macro_df: pd.DataFrame | None,
    htf_1h_df: pd.DataFrame | None,
    htf_4h_df: pd.DataFrame | None,
    active_pools: list[LiquidityPool],
    cur_atr: float,
    tp_floor_px: float,
    tp_ceiling_px: float,
    params: StructureDOLParams,
) -> tuple[Decimal | None, str, str | None]:
    rp = get_risk_profile(symbol)
    cost_pad = float(rp.spread_cost) + float(rp.slippage_cost)
    front_pad = cost_pad + float(params.dol_front_run_atr) * cur_atr
    wall_pad = cost_pad + float(params.wall_front_pad_atr) * cur_atr

    min_req_rew = float(params.min_effective_rr) * risk
    ref_rew = float(primary_rr) * risk
    if tp_floor_px > 0:
        ref_rew = max(tp_floor_px, ref_rew)
    if tp_ceiling_px > 0:
        ref_rew = min(tp_ceiling_px, ref_rew)
    ref_rew = max(ref_rew, min_req_rew)

    outward_cap_rr = min(float(params.max_dol_rr_cap), float(primary_rr) + float(params.outward_extra_rr))
    outward_max_rew = max(ref_rew, outward_cap_rr * risk)
    if tp_ceiling_px > 0:
        outward_max_rew = min(outward_max_rew, max(tp_ceiling_px * 1.25, ref_rew))

    last_bar = trig_df.iloc[-1]
    last_hi = float(last_bar["high"])
    last_lo = float(last_bar["low"])

    opp_pool_side = "sell" if side == "buy" else "buy"
    magnets: list[tuple[float, float, str, bool]] = []
    hard_walls: list[tuple[float, str]] = []
    major_barriers: list[tuple[float, str]] = []

    for p in active_pools:
        if p.side != opp_pool_side:
            continue
        px = float(p.price)
        if side == "buy":
            if px <= entry + front_pad or last_hi >= px:
                continue
        else:
            if px >= entry - front_pad or last_lo <= px:
                continue
        pkind_l = str(p.kind).lower()
        is_maj_b = pkind_l in MAJOR_BARRIER_POOL_KINDS
        sc = float(p.score) if p.score > 0 else (2.5 if p.tier == "major" else (1.85 if p.tier == "internal" else 1.25))
        magnets.append((px, sc, pkind_l, is_maj_b))
        if pkind_l in HARD_MACRO_WALL_KINDS:
            hard_walls.append((px, f"macro_{pkind_l}"))
        if is_maj_b:
            major_barriers.append((px, pkind_l))

    pkind_norm = (poi_kind or "").strip().lower()

    if setup_df is not None and len(setup_df) >= 15:
        s_tail = setup_df.tail(60).reset_index(drop=True)
        opp_fvg_side = "sell" if side == "buy" else "buy"
        s_closes = s_tail["close"].to_numpy(dtype=float)
        for fvg in find_fvgs(s_tail, opp_fvg_side):
            ce_px = 0.5 * (float(fvg.lower) + float(fvg.upper))
            if side == "buy" and ce_px > entry + front_pad and last_hi < ce_px:
                if not bool((s_closes[-3:] > float(fvg.upper)).any()):
                    magnets.append((ce_px, 2.05, "setup_fvg_ce", False))
            elif side == "sell" and ce_px < entry - front_pad and last_lo > ce_px:
                if not bool((s_closes[-3:] < float(fvg.lower)).any()):
                    magnets.append((ce_px, 2.05, "setup_fvg_ce", False))

        if pkind_norm == "range_mean_reversion" and len(setup_df) >= 22:
            s_e21 = float(ema(setup_df["close"].astype(float), 21).iloc[-1])
            if math.isfinite(s_e21):
                if (side == "buy" and s_e21 > entry + front_pad) or (side == "sell" and s_e21 < entry - front_pad):
                    magnets.append((s_e21, 2.80, "range_eq_ema21", False))

    ob_frames: list[tuple[str, pd.DataFrame]] = []
    if htf_4h_df is not None and len(htf_4h_df) >= 25:
        ob_frames.append(("4h", htf_4h_df))
    elif macro_df is not None and len(macro_df) >= 25:
        ob_frames.append(("macro", macro_df))
    if htf_1h_df is not None and len(htf_1h_df) >= 25:
        ob_frames.append(("1h", htf_1h_df))

    opp_ob_side = "sell" if side == "buy" else "buy"
    exempt_4h_block = pkind_norm in EXEMPT_4H_OB_BLOCK_KINDS

    for lbl, df_ob in ob_frames:
        sub_ob = df_ob.tail(65).reset_index(drop=True)
        for ob_z in find_unbroken_order_blocks(sub_ob, opp_ob_side, left=2):
            prox_edge = float(ob_z.lower) if side == "buy" else float(ob_z.upper)
            if (side == "buy" and prox_edge > entry + wall_pad) or (side == "sell" and prox_edge < entry - wall_pad):
                is_4h = lbl in ("4h", "macro")
                magnets.append((prox_edge, 2.90 if is_4h else 2.40, f"opposing_{lbl}_ob", is_4h))
                if is_4h:
                    major_barriers.append((prox_edge, f"opposing_{lbl}_ob"))
                    if params.block_on_4h_ob_wall and not exempt_4h_block:
                        hard_walls.append((prox_edge, f"opposing_{lbl}_ob"))

    if hard_walls:
        w_px, w_tag = min(hard_walls, key=lambda x: abs(x[0] - entry))
        w_rew = ((w_px - wall_pad) - entry) if side == "buy" else (entry - (w_px + wall_pad))
        if w_rew < float(params.hard_wall_min_rr) * risk:
            return None, "", f"blocked_by_{w_tag}"

    nearest_qual_barrier_tp: float | None = None
    nearest_qual_barrier_tag = ""
    if major_barriers:
        for b_px, b_tag in sorted(major_barriers, key=lambda x: abs(x[0] - entry)):
            b_tp = (b_px - wall_pad) if side == "buy" else (b_px + wall_pad)
            b_rew = (b_tp - entry) if side == "buy" else (entry - b_tp)
            if b_rew >= min_req_rew:
                nearest_qual_barrier_tp = b_tp
                nearest_qual_barrier_tag = b_tag
                break

    cluster_tol = 0.15 * cur_atr
    magnets_sorted = sorted(magnets, key=lambda x: abs(x[0] - entry))
    clustered: list[tuple[float, float, str, bool]] = []
    for px, sc, tag, is_mb in magnets_sorted:
        if not clustered:
            clustered.append((px, sc, tag, is_mb))
            continue
        prev_px, prev_sc, prev_tag, prev_mb = clustered[-1]
        if abs(px - prev_px) <= cluster_tol:
            best_tag = f"{tag}+conf" if sc > prev_sc else f"{prev_tag}+conf"
            clustered[-1] = (prev_px, prev_sc + 0.45 * sc, best_tag, prev_mb or is_mb)
        else:
            clustered.append((px, sc, tag, is_mb))

    inward_cands: list[tuple[float, float, str]] = []
    outward_cands: list[tuple[float, float, str]] = []

    for px, sc, tag, is_mb in clustered:
        pad = wall_pad if is_mb else front_pad
        tp_cand = (px - pad) if side == "buy" else (px + pad)
        if nearest_qual_barrier_tp is not None:
            if (side == "buy" and tp_cand > nearest_qual_barrier_tp) or (side == "sell" and tp_cand < nearest_qual_barrier_tp):
                tp_cand = nearest_qual_barrier_tp
                tag = f"barrier_cap_{nearest_qual_barrier_tag}"
        rew = (tp_cand - entry) if side == "buy" else (entry - tp_cand)
        if rew < min_req_rew or rew > outward_max_rew:
            continue
        if rew < ref_rew - 0.05 * cur_atr:
            if is_mb or sc >= float(params.inward_min_score):
                inward_cands.append((tp_cand, sc, tag))
        else:
            if is_mb or sc >= float(params.outward_min_score):
                outward_cands.append((tp_cand, sc, tag))

    chosen_tp: float | None = None
    chosen_tag = ""

    if inward_cands:
        chosen_tp, _, chosen_tag = inward_cands[0]
    elif outward_cands:
        chosen_tp, _, chosen_tag = outward_cands[0]
    elif nearest_qual_barrier_tp is not None and abs(nearest_qual_barrier_tp - entry) <= outward_max_rew:
        chosen_tp = nearest_qual_barrier_tp
        chosen_tag = f"barrier_{nearest_qual_barrier_tag}"
    else:
        fallback_rew = ref_rew
        if nearest_qual_barrier_tp is not None:
            fallback_rew = min(fallback_rew, abs(nearest_qual_barrier_tp - entry))
        if fallback_rew >= min_req_rew:
            chosen_tp = (entry + fallback_rew) if side == "buy" else (entry - fallback_rew)
            chosen_tag = "open_void_ref"

    if chosen_tp is None:
        return None, "", "insufficient_dol_rr"

    target_d = snap_price(symbol, Decimal(str(round(chosen_tp, 6))))
    final_rew = float(abs(target_d - Decimal(str(entry))))
    if final_rew + 1e-9 < min_req_rew:
        return None, "", "insufficient_dol_rr_after_snap"
    return target_d, chosen_tag, None


def resolve_independent_sl_tp_plan(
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
    buf_mult: float,
    primary_rr: float,
    eqh_tolerance_atr: float = 0.12,
    htf_1h_df: pd.DataFrame | None = None,
    htf_4h_df: pd.DataFrame | None = None,
    pit_external_pools: list[LiquidityPool] | None = None,
    adjust_tp_barriers_legacy: bool = True,
    buffer_cap_atr: float | None = None,
    sl_min_dist: float | None = None,
    sl_max_dist: float | None = None,
    max_sl_atr: float | None = None,
    max_sl_chase_atr: float | None = None,
    tp_floor_override: float | None = None,
    tp_ceiling_override: float | None = None,
    regime_atr_15m: float | None = None,
    params: StructureDOLParams | None = None,
) -> SLTPPlanResult | None:
    from app import liquidity_context

    if len(trig_df) < 14:
        return None
    cur_atr = float(atr(trig_df, period=14).iloc[-1])
    if not math.isfinite(cur_atr) or cur_atr <= 0:
        return None

    eff_params = params if params is not None else StructureDOLParams()
    need_pools = (eff_params.sl_mode == "liquidity_shielded") or (eff_params.tp_mode != "legacy_rr")
    active_pools: list[LiquidityPool] = []
    if need_pools:
        active_pools = find_liquidity_pools(
            frame_trigger=trig_df,
            setup_frame=setup_df,
            macro_frame=macro_df,
            swing_left=swing_left,
            eqh_tolerance_atr=eqh_tolerance_atr,
            external_pools=pit_external_pools,
        )

    stop_d, dyn_b, sl_rej = compute_structural_invalidation_sl(
        symbol=symbol,
        poi_kind=poi_kind,
        side=side,
        entry=entry,
        zone=zone,
        trig_df=trig_df,
        trig_tf=trig_tf,
        swing_left=swing_left,
        buf_mult=buf_mult,
        buffer_cap_atr=buffer_cap_atr,
        sl_min_dist=sl_min_dist,
        sl_max_dist=sl_max_dist,
        max_sl_atr=max_sl_atr,
        max_sl_chase_atr=max_sl_chase_atr,
        regime_atr_15m=regime_atr_15m,
        cur_atr=cur_atr,
        active_pools=active_pools,
        params=eff_params,
    )
    if stop_d is None:
        return SLTPPlanResult(0.0, 0.0, 0.0, 0.0, "", rejected_gate=sl_rej or "sl_rejected")

    entry_d = Decimal(str(entry))
    risk_d = abs(entry_d - stop_d)
    risk_f = float(risk_d)
    if risk_f <= 0:
        return SLTPPlanResult(0.0, 0.0, 0.0, 0.0, "", rejected_gate="zero_risk")

    tf_mins = TIMEFRAMES.get(trig_tf, pd.Timedelta(minutes=15)).total_seconds() / 60.0
    max_tf_scale_f = round(min(1.15, max(0.75, math.sqrt(tf_mins / 15.0))), 3)
    tp_tf_scale_f = round(min(1.15, max(0.55, math.sqrt(tf_mins / 15.0))), 3)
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

    if eff_params.tp_mode == "legacy_rr":
        default_rew = risk_d * Decimal(str(primary_rr))
        target_d = (entry_d + default_rew) if side == "buy" else (entry_d - default_rew)
        tp_floor = Decimal(str(round(dyn_b["tp_floor"], 6)))
        tp_ceiling = Decimal(str(round(dyn_b["tp_ceiling"], 6)))
        rew_final = abs(target_d - entry_d)
        if rew_final > tp_ceiling:
            target_d = (entry_d + tp_ceiling) if side == "buy" else (entry_d - tp_ceiling)
        elif rew_final < tp_floor:
            target_d = (entry_d + tp_floor) if side == "buy" else (entry_d - tp_floor)
        if adjust_tp_barriers_legacy:
            target_d = liquidity_context.adjust_tp_for_htf_barriers(
                symbol,
                side,
                entry_d,
                target_d,
                cur_atr,
                min_reward=risk_d * Decimal("1.2"),
                htf_frame=setup_df,
                external_pools=pit_external_pools,
            )
        target_d = snap_price(symbol, target_d)
        eff_rr = float(abs(target_d - entry_d) / risk_d)
        return SLTPPlanResult(float(stop_d), float(target_d), risk_f, eff_rr, "legacy_rr", None)

    target_d, dol_tag, tp_rej = select_tiered_clear_path_dol_target(
        symbol=symbol,
        poi_kind=poi_kind,
        side=side,
        entry=entry,
        risk=risk_f,
        primary_rr=primary_rr,
        trig_df=trig_df,
        setup_df=setup_df,
        macro_df=macro_df,
        htf_1h_df=htf_1h_df,
        htf_4h_df=htf_4h_df,
        active_pools=active_pools,
        cur_atr=cur_atr,
        tp_floor_px=float(dyn_b["tp_floor"]),
        tp_ceiling_px=float(dyn_b["tp_ceiling"]),
        params=eff_params,
    )
    if target_d is None:
        return SLTPPlanResult(0.0, 0.0, 0.0, 0.0, "", rejected_gate=tp_rej or "tp_rejected")

    eff_rr = float(abs(target_d - entry_d) / risk_d)
    return SLTPPlanResult(float(stop_d), float(target_d), risk_f, eff_rr, dol_tag, None)

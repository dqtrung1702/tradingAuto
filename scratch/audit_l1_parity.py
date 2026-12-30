from __future__ import annotations

import bisect
import math
from pathlib import Path
import sys

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.configs import (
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
)
from app.configs.symbol_profiles import SYMBOL_STRATEGY_PROFILES
from app.indicators import atr
from app.smc_strategy import (
    SMCZone,
    allowed_l1_zone_kinds,
    check_sfp_sweep_trigger,
    check_smart_antitrap_shield,
    determine_structure_bias,
    find_institutional_pois,
    find_order_blocks,
    has_mss_displacement,
)
from app.experimental_flows import in_session_window
import scripts.backtest_live_parity as blp
from decimal import Decimal
from app import liquidity_context


def run_l1_variant(
    symbol: str,
    frames: dict[str, pd.DataFrame],
    stream: blp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    trigger_invalidation: bool,
) -> list[blp.SimTrade]:
    prof = SYMBOL_STRATEGY_PROFILES[symbol]
    trig_tf = prof.trigger_tf
    setup_tf = prof.setup_tf
    macro_tf = prof.macro_tf
    swing_left = prof.default_swing_left
    disp_mult = prof.default_displacement_mult
    buf_mult = prof.default_buffer_atr_mult
    primary_rr = prof.default_primary_rr
    ob_only = prof.l1_ob_only
    composite_poi = prof.l1_composite_poi
    align_setup = prof.l1_align_setup
    london_ny_only = prof.l1_london_ny_only
    max_chase = prof.l1_default_max_chase_atr or L1_MAX_CHASE_ATR
    max_mss_body = L1_MAX_MSS_BODY_ATR
    max_macro_e21_counter_atr = prof.l1_max_macro_e21_counter_atr
    live_cent_mode = prof.l1_live_mode
    sl_tp_overrides = {
        "buffer_cap_atr": prof.l1_buffer_cap_atr,
        "sl_min_dist": prof.l1_sl_min_dist,
        "sl_max_dist": prof.l1_sl_max_dist,
        "max_sl_atr": prof.l1_max_sl_atr,
        "max_sl_chase_atr": prof.l1_max_sl_chase_atr,
        "tp_floor_override": prof.l1_tp_floor,
        "tp_ceiling_override": prof.l1_tp_ceiling,
    }

    if trigger_invalidation:
        return blp.backtest_l1_v2_flow(
            symbol,
            trig_tf,
            setup_tf,
            macro_tf,
            frames,
            stream,
            news_wins,
            start_utc,
            ob_only=ob_only,
            composite_poi=composite_poi,
            swing_left=swing_left,
            disp_mult=disp_mult,
            buf_mult=buf_mult,
            primary_rr=primary_rr,
            align_setup=align_setup,
            london_ny_only=london_ny_only,
            max_chase=max_chase,
            max_mss_body=max_mss_body,
            max_macro_e21_counter_atr=max_macro_e21_counter_atr,
            live_cent_mode=live_cent_mode,
            sl_tp_overrides=sl_tp_overrides,
        )

    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    allowed_kinds = allowed_l1_zone_kinds(ob_only=ob_only, composite_poi=composite_poi)
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = blp.TIMEFRAMES[trig_tf], blp.TIMEFRAMES[setup_tf], blp.TIMEFRAMES[macro_tf]
    t_times = pd.to_datetime(t_df["datetime"], utc=True)
    t_cls = t_times + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    m_e21_arr = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_arr = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_arr = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = blp._prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = blp._build_f15_atr_lookup(frames)

    warmup_cut = start_utc - pd.Timedelta(days=5)
    i0 = max(30, int(t_cls.searchsorted(warmup_cut)))
    trades: list[blp.SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    active_stack: list[dict] = []
    cached_macro: tuple[int, str | None] = (-1, None)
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
        if cached_macro[0] != idx_m:
            m_sub_bias = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
            cached_macro = (idx_m, determine_structure_bias(m_sub_bias, left=swing_left))
        bias = cached_macro[1]
        if bias is None:
            active_stack.clear()
            continue

        cur_atr = float(t_atr_arr[i])
        tol_inv = L1_RETEST_BREATHING_ATR * cur_atr if (math.isfinite(cur_atr) and cur_atr > 0) else 0.0

        if cached_setup_key != (idx_s, bias):
            cached_setup_key = (idx_s, bias)
            cached_s_sub = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
            cached_setup_struct = determine_structure_bias(cached_s_sub.tail(60).reset_index(drop=True), left=swing_left)
            s_zone_win = cached_s_sub.tail(80).reset_index(drop=True)
            local_bias = determine_structure_bias(s_zone_win, left=swing_left)
            is_counter_local = bool(local_bias is not None and local_bias != bias)
            cached_obs = find_order_blocks(s_zone_win, bias, left=swing_left)
            s_last_row = s_zone_win.iloc[-1]
            s_last_time = pd.Timestamp(s_last_row["datetime"])
            c_last_s, l_last_s, h_last_s = float(s_last_row["close"]), float(s_last_row["low"]), float(s_last_row["high"])

            surviving_s = []
            for it in active_stack:
                z = it["zone"]
                if (z.side == "buy" and c_last_s < z.lower - tol_inv) or (z.side == "sell" and c_last_s > z.upper + tol_inv):
                    continue
                if z.side != bias:
                    continue
                if it["stage"] == "candidate" and s_last_time > pd.Timestamp(z.formed_at):
                    if l_last_s <= z.upper and h_last_s >= z.lower:
                        it["stage"] = "retest"
                        it["retest_at"] = s_last_time
                surviving_s.append(it)
            active_stack = surviving_s

            eps = [
                ep for ep in find_institutional_pois(
                    s_zone_win, bias, left=swing_left, strong_ob_only=True,
                    max_prior_touches=L1_MAX_PRIOR_TOUCHES, reject_deep_mitigated=L1_REJECT_DEEP_MITIGATED,
                    is_counter_local=is_counter_local, discount_pullback_cap=L1_DISCOUNT_PULLBACK_CAP,
                    composite_poi=composite_poi,
                )
                if pd.Timestamp(ep.zone.formed_at) < s_last_time and (allowed_kinds is None or ep.zone.kind in allowed_kinds)
            ]
            eps_sorted = sorted(eps, key=lambda ep: pd.Timestamp(ep.zone.formed_at), reverse=True)
            picked = eps_sorted[:L1_POI_STACK_SIZE]
            if len(eps_sorted) > L1_POI_STACK_SIZE:
                ext_ep = min(eps_sorted, key=lambda ep: ep.zone.lower if bias == "buy" else -ep.zone.upper)
                if ext_ep not in picked:
                    picked[-1] = ext_ep
            existing_map = {(it["zone"].kind, pd.Timestamp(it["zone"].formed_at)): it for it in active_stack}
            new_stack = []
            seen_keys = set()
            for it in active_stack:
                if it["stage"] == "retest" and it["zone"].side == bias:
                    if is_counter_local and ((bias == "buy" and it["dr_pos"] > L1_DISCOUNT_PULLBACK_CAP) or (bias == "sell" and it["dr_pos"] < (1.0 - L1_DISCOUNT_PULLBACK_CAP))):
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
        surviving = []
        for it in active_stack:
            z = it["zone"]
            if bar_open > pd.Timestamp(z.formed_at):
                if it["stage"] == "retest" and it["retest_at"] is not None and bar_close > it["retest_at"] and math.isfinite(cur_atr) and cur_atr > 0:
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
        if blp._check_pit_news_blackout(symbol, bar_close, news_wins) or blp._in_rollover(bar_close):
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
            if not (it["stage"] == "retest" and z.side == bias and it["retest_at"] is not None and bar_close > it["retest_at"] and not ((z.side == "buy" and c_t < z.lower) or (z.side == "sell" and c_t > z.upper))):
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
            sfp_res = check_sfp_sweep_trigger(t_sub, swing_left=swing_left, max_penetration_atr=LIVE_SFP_TRIGGER[0], min_wick_body_ratio=LIVE_SFP_TRIGGER[1])
            sfp_dir = (c_t >= o_t) if z_sel.side == "buy" else (c_t <= o_t)
            sfp_near = (l_t <= z_sel.upper + L1_SFP_NEAR_POI_ATR * cur_atr) if z_sel.side == "buy" else (h_t >= z_sel.lower - L1_SFP_NEAR_POI_ATR * cur_atr)
            has_sfp = bool(sfp_res.is_sweep and sfp_res.side == z_sel.side and sfp_dir and sfp_near)
        if not (mss_ok or has_sfp):
            continue

        entry, fill_msc, _ = stream.resolve_entry(z_sel.side, bar_close, c_t)
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        reg_atr15 = blp._lookup_causal_regime_atr15(bar_close, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = blp._compute_live_sl_tp(
            symbol, "L1", z_sel.side, entry, z_sel, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=True, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15, **sl_tp_overrides,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        pit_walls_l1 = blp._get_pit_external_pools(symbol, bar_close, s_sub)
        if liquidity_context.check_htf_wall_room_gate(
            symbol, z_sel.side, Decimal(str(entry)), Decimal(str(risk)), min_room_rr=Decimal("0.6"), htf_frame=s_sub, external_pools=pit_walls_l1
        ):
            continue
        trap_code, trap_reason = check_smart_antitrap_shield(
            symbol, z_sel.side, "L1", t_sub, confirm_time=bar_close, has_mss=bool(has_mss),
            active_zone=z_sel, setup_frame=s_sub, planned_stop=float(sl), swing_left=swing_left, intact_obs=cached_obs,
        )
        if trap_code and trap_reason:
            continue
        vol = blp._estimate_position_volume(symbol, z_sel.side, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = blp._opposing_macro_walls(symbol, z_sel.side, s_sub)
        sim = blp._sim_forward_live_parity(
            symbol, stream, fill_msc, z_sel.side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_wins if live_cent_mode else [],
        )
        active_stack = [it for it in active_stack if it is not chosen_it]
        trades.append(
            blp.SimTrade(
                symbol=symbol, flow_id="L1", entry_utc=bar_close, exit_utc=sim["exit_utc"],
                side=z_sel.side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=z_sel.kind, lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def metrics(trades: list[blp.SimTrade]) -> dict[str, float]:
    if not trades:
        return {"n": 0, "net_r": 0.0, "pf": 0.0, "wr": 0.0, "max_dd": 0.0}
    rs = [float(t.r_mult) for t in trades]
    wins = sum(1 for r in rs if r > 0)
    gp = sum(r for r in rs if r > 0)
    gl = -sum(r for r in rs if r < 0)
    pf = (gp / gl) if gl > 0 else (99.0 if gp > 0 else 0.0)
    eq = 0.0
    pk = 0.0
    mdd = 0.0
    for r in rs:
        eq += r
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    return {"n": len(rs), "net_r": round(sum(rs), 2), "pf": round(pf, 2), "wr": round(wins / len(rs) * 100, 1), "max_dd": round(mdd, 2)}


def main() -> None:
    symbols = ["XAUUSDc", "BTCUSDc", "GBPUSDc", "USDJPYc"]
    for sym in symbols:
        prof = SYMBOL_STRATEGY_PROFILES[sym]
        sym_u = sym.upper()
        frames = {}
        for tf in {prof.trigger_tf, prof.setup_tf, prof.macro_tf, "15min"}:
            p = ROOT / "data" / "ohlcv" / tf / sym_u / "data.parquet"
            if p.exists():
                frames[tf] = pd.read_parquet(p).sort_values("datetime").reset_index(drop=True)
        if prof.trigger_tf not in frames or prof.setup_tf not in frames or prof.macro_tf not in frames:
            continue
        t0 = pd.to_datetime(frames[prof.trigger_tf]["datetime"].iloc[0], utc=True) + pd.Timedelta(days=10)
        t_end = pd.to_datetime(frames[prof.trigger_tf]["datetime"].iloc[-1], utc=True)
        mid = t0 + (t_end - t0) / 2
        stream = blp.SymbolPriceStream(sym, frames, t0, ROOT / "data" / "parquet_ticks")
        news_wins = blp._precompute_news_windows_msc(sym)

        tr_setup = run_l1_variant(sym, frames, stream, news_wins, t0, trigger_invalidation=False)
        tr_trig = run_l1_variant(sym, frames, stream, news_wins, t0, trigger_invalidation=True)

        m_s = metrics(tr_setup)
        m_t = metrics(tr_trig)
        h1_s = metrics([t for t in tr_setup if t.entry_utc < mid])
        h2_s = metrics([t for t in tr_setup if t.entry_utc >= mid])
        h1_t = metrics([t for t in tr_trig if t.entry_utc < mid])
        h2_t = metrics([t for t in tr_trig if t.entry_utc >= mid])

        print(f"=== {sym} ({prof.trigger_tf}/{prof.setup_tf}/{prof.macro_tf}) ===")
        print(f"  Setup-only Inv (smc_auto): N={m_s['n']} Net={m_s['net_r']:+.2f}R PF={m_s['pf']} WR={m_s['wr']}% DD={m_s['max_dd']}R | H1={h1_s['net_r']:+.2f}R({h1_s['n']}) H2={h2_s['net_r']:+.2f}R({h2_s['n']})")
        print(f"  Trigger Inv (backtest_l1): N={m_t['n']} Net={m_t['net_r']:+.2f}R PF={m_t['pf']} WR={m_t['wr']}% DD={m_t['max_dd']}R | H1={h1_t['net_r']:+.2f}R({h1_t['n']}) H2={h2_t['net_r']:+.2f}R({h2_t['n']})")


if __name__ == "__main__":
    main()

from __future__ import annotations

import bisect
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import replace
import math
from pathlib import Path
import shutil
import sys
import time
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))
if str(ROOT / "scratch" / "btc_research") not in sys.path:
    sys.path.insert(0, str(ROOT / "scratch" / "btc_research"))

from app.experimental_flows import ExperimentalFlowConfig, resolve_effective_flow_configs
from app.indicators import atr
from app.smc_strategy import SMCZone
import btc_engine as be
import scripts.backtest_live_parity as btlp
from tools.quant_tournament_harness import evaluate_plateau_series

EXP_DIR = ROOT / "scratch" / "btc_ob_stretch_rnd"
_W_ENV: dict[str, Any] = {}


def _run_ema_with_stretch(
    cfg: ExperimentalFlowConfig,
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    sl_tp_ov: dict[str, Any],
) -> list[btlp.SimTrade]:
    if cfg.max_setup_e21_stretch_atr is None:
        return be.dispatch_btc_cfg(cfg, frames, stream, news_wins, start_utc)
    symbol = cfg.symbol
    flow_id = cfg.flow_id
    trig_tf, setup_tf, macro_tf = cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 55 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = btlp.TIMEFRAMES[trig_tf], btlp.TIMEFRAMES[setup_tf], btlp.TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = btlp._series_to_epoch_msc(t_cls)

    ema21_s = t_df["close"].astype(float).ewm(span=21, adjust=False).mean()
    ema50_s = t_df["close"].astype(float).ewm(span=50, adjust=False).mean()
    t_atr_s = atr(t_df, 14)
    s_e21_arr = s_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    s_atr_arr = atr(s_df, 14).to_numpy(dtype=np.float64)
    m_e21_ema = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_ema = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_ema = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = btlp._prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = btlp._build_f15_atr_lookup(frames)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = btlp._prep_opposing_htf_ob_frames(
        frames, cfg.min_opposing_htf_ob_room_r
    )
    eff_macro_left = int(cfg.macro_swing_left or cfg.swing_left)

    i0 = max(55, int(t_cls.searchsorted(start_utc)))
    trades: list[btlp.SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    last_sl_by_side: dict[str, pd.Timestamp] = {}
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not btlp.in_session_window(
            int(bc.hour),
            london_ny_only=cfg.london_ny_only,
            asia_weekend_only=cfg.asia_weekend_only,
            weekday_utc=int(bc.weekday()),
            session_start_utc=cfg.session_start_utc,
            session_end_utc=cfg.session_end_utc,
        )) or btlp._in_rollover(bc):
            continue
        if cfg.live_mode and btlp._check_pit_news_blackout(symbol, bc, news_wins):
            continue
        cur_atr = float(t_atr_s.iloc[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        row, prev = t_df.iloc[i], t_df.iloc[i - 1]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        body = abs(c - o)
        if not (cfg.displacement_mult * cur_atr <= body <= cfg.max_mss_body_atr * cur_atr):
            continue
        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 12 or idx_s < 12:
            continue
        if cached_m[0] != idx_m:
            cached_m = (idx_m, btlp.determine_structure_bias(m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True), left=eff_macro_left))
        if cached_s[0] != idx_s:
            cached_s = (idx_s, btlp.determine_structure_bias(s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True), left=cfg.swing_left))
        mb, sb = cached_m[1], cached_s[1]
        if mb is None or (cfg.align_setup_bias and sb != mb):
            continue
        if cfg.max_macro_e21_counter_atr is not None and idx_m >= 21:
            m_a = float(m_atr_ema[idx_m - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_ema[idx_m - 1])
                m_e = float(m_e21_ema[idx_m - 1])
                cnt_v = ((m_c - m_e) / m_a) if mb == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(cfg.max_macro_e21_counter_atr):
                    continue
        if cfg.max_setup_e21_stretch_atr is not None and idx_s >= 21:
            s_a = float(s_atr_arr[idx_s - 1])
            if math.isfinite(s_a) and s_a > 0:
                s_e = float(s_e21_arr[idx_s - 1])
                st_v = ((c - s_e) / s_a) if mb == "buy" else ((s_e - c) / s_a)
                if st_v > float(cfg.max_setup_e21_stretch_atr):
                    continue
        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True)
        e21, e50, prev_e21 = float(ema21_s.iloc[i]), float(ema50_s.iloc[i]), float(ema21_s.iloc[i - 1])
        if mb == "buy":
            touched = (l <= e21 + 0.15 * cur_atr) or (float(prev["low"]) <= prev_e21 + 0.15 * cur_atr)
            ok = e21 > e50 and touched and c > o and c > e21
        else:
            touched = (h >= e21 - 0.15 * cur_atr) or (float(prev["high"]) >= prev_e21 - 0.15 * cur_atr)
            ok = e21 < e50 and touched and c < o and c < e21
        if not ok:
            continue
        late_blocked, _ = btlp.check_late_session_setup_e21_exhaustion(
            s_sub, c, mb, bc, cfg.late_session_start_utc, cfg.late_session_max_setup_e21_stretch_atr
        )
        if late_blocked:
            continue
        if cfg.same_side_sl_cooldown_hours > 0 and mb in last_sl_by_side:
            if (bc - last_sl_by_side[mb]).total_seconds() < float(cfg.same_side_sl_cooldown_hours) * 3600.0:
                continue
        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        z = SMCZone(lower=l, upper=h, side=mb, kind="ema_pullback", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(mb, bc, c)
        reg_atr15 = btlp._lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = btlp._compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15, **sl_tp_ov,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        s_ctx = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not btlp._passes_market_context_gate(
            t_sub, s_ctx, m_ctx,
            poi_kind="ema_pullback", side=mb,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
        ):
            continue
        if need_ob_gate and btlp._is_blocked_by_opposing_htf_ob(
            bc, mb, entry, risk, cfg.min_opposing_htf_ob_room_r,
            h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls,
        ):
            continue
        vol = btlp._estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=bool(cfg.live_mode))
        opp_walls = btlp._opposing_macro_walls(symbol, mb, s_sub, at_utc=bc)
        sim = btlp._sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_wins if cfg.live_mode else [],
        )
        trades.append(
            btlp.SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=mb, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note="ema_pullback", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[mb] = sim["exit_utc"]
    return trades


def _run_liq_flip_with_stretch(
    cfg: ExperimentalFlowConfig,
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    sl_tp_ov: dict[str, Any],
) -> list[btlp.SimTrade]:
    if cfg.max_setup_e21_stretch_atr is None:
        return be.dispatch_btc_cfg(cfg, frames, stream, news_wins, start_utc)
    symbol = cfg.symbol
    flow_id = cfg.flow_id
    trig_tf, setup_tf, macro_tf = cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < 45 or len(s_raw) < 12 or len(m_raw) < 12:
        return []
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = btlp.TIMEFRAMES[trig_tf], btlp.TIMEFRAMES[setup_tf], btlp.TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = btlp._series_to_epoch_msc(t_cls)
    t_atr_arr = atr(t_df, 14).to_numpy(dtype=np.float64)
    o_arr = t_df["open"].to_numpy(dtype=np.float64)
    h_arr = t_df["high"].to_numpy(dtype=np.float64)
    l_arr = t_df["low"].to_numpy(dtype=np.float64)
    c_arr = t_df["close"].to_numpy(dtype=np.float64)
    s_e21_flp = s_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    s_atr_flp = atr(s_df, 14).to_numpy(dtype=np.float64)
    m_e21_flp = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_flp = atr(m_df, 14).to_numpy(dtype=np.float64)
    m_close_flp = m_df["close"].astype(float).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = btlp._prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = btlp._build_f15_atr_lookup(frames)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = btlp._prep_opposing_htf_ob_frames(
        frames, cfg.min_opposing_htf_ob_room_r
    )
    retest_ttl = max(2, int(cfg.retest_window_bars))
    i_start = max(45, int(t_cls.searchsorted(start_utc)))
    bar_info = btlp._scan_broken_liq_pools_fast(
        symbol, t_df, s_df, m_df, t_cls, s_cls, m_cls, t_atr_arr, max(25, i_start - retest_ttl - 5),
        swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
        eqh_tol=cfg.eqh_tolerance_atr, exclude_htf_swing=cfg.exclude_htf_swing,
        min_disp_prefilter=cfg.displacement_mult,
    )
    trades: list[btlp.SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    last_sl_by_side: dict[str, pd.Timestamp] = {}

    def _bar_bounces_flip(k: int, b_idx: int, px: float, side_b: str) -> bool:
        ak = float(t_atr_arr[k])
        if not math.isfinite(ak) or ak <= 0:
            return False
        ok_v, hk_v, lk_v, ck_v = float(o_arr[k]), float(h_arr[k]), float(l_arr[k]), float(c_arr[k])
        if (side_b == "buy" and ck_v <= ok_v) or (side_b == "sell" and ck_v >= ok_v):
            return False
        if abs(ck_v - ok_v) < 0.25 * ak:
            return False
        mid_c = c_arr[b_idx + 1 : k + 1]
        if side_b == "buy":
            if float(np.min(mid_c)) < px - cfg.max_penetration_atr * ak:
                return False
            dip_lo = min(lk_v, float(l_arr[k - 1])) if k - 1 > b_idx else lk_v
            if not (px - cfg.max_penetration_atr * ak <= dip_lo <= px + cfg.retest_tol_atr * ak):
                return False
            return px < ck_v <= px + cfg.max_chase_atr * ak
        if float(np.max(mid_c)) > px + cfg.max_penetration_atr * ak:
            return False
        spike_hi = max(hk_v, float(h_arr[k - 1])) if k - 1 > b_idx else hk_v
        if not (px - cfg.retest_tol_atr * ak <= spike_hi <= px + cfg.max_penetration_atr * ak):
            return False
        return px - cfg.max_chase_atr * ak <= ck_v < px

    for i in range(i_start, len(t_df)):
        inf = bar_info.get(i)
        if not inf:
            continue
        bc: pd.Timestamp = inf["bc"]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not btlp.in_session_window(
            int(bc.hour),
            london_ny_only=cfg.london_ny_only,
            asia_weekend_only=cfg.asia_weekend_only,
            weekday_utc=int(bc.weekday()),
            session_start_utc=cfg.session_start_utc,
            session_end_utc=cfg.session_end_utc,
        )) or btlp._in_rollover(bc):
            continue
        if cfg.live_mode and btlp._check_pit_news_blackout(symbol, bc, news_wins):
            continue
        mb, sb = inf["mb"], inf["sb"]
        if mb is None or (cfg.align_setup_bias and sb != mb):
            continue
        if cfg.max_macro_e21_counter_atr is not None and inf["idx_m"] >= 21:
            m_a = float(m_atr_flp[inf["idx_m"] - 1])
            if math.isfinite(m_a) and m_a > 0:
                m_c = float(m_close_flp[inf["idx_m"] - 1])
                m_e = float(m_e21_flp[inf["idx_m"] - 1])
                cnt_v = ((m_c - m_e) / m_a) if mb == "sell" else ((m_e - m_c) / m_a)
                if cnt_v > float(cfg.max_macro_e21_counter_atr):
                    continue
        a, o, h, l, c = inf["atr"], inf["o"], inf["h"], inf["l"], inf["c"]
        if cfg.max_setup_e21_stretch_atr is not None and inf["idx_s"] >= 21:
            s_a = float(s_atr_flp[inf["idx_s"] - 1])
            if math.isfinite(s_a) and s_a > 0:
                s_e = float(s_e21_flp[inf["idx_s"] - 1])
                st_v = ((c - s_e) / s_a) if mb == "buy" else ((s_e - c) / s_a)
                if st_v > float(cfg.max_setup_e21_stretch_atr):
                    continue
        if (mb == "buy" and c <= o) or (mb == "sell" and c >= o):
            continue
        if abs(c - o) < 0.25 * a:
            continue

        best_flip: tuple[int, float, float, str] | None = None
        b_min = max(25, i - retest_ttl)
        for b in range(i - 2, b_min - 1, -1):
            b_inf = bar_info.get(b)
            if not b_inf or not b_inf["broken"]:
                continue
            b_atr = b_inf["atr"]
            if b_inf["body"] < cfg.displacement_mult * b_atr:
                continue
            cands_b = []
            for px, b_side, sc, _, name in b_inf["broken"]:
                if b_side != mb or sc < cfg.min_pool_score:
                    continue
                b_pen = (b_inf["c"] - px) / b_atr if mb == "buy" else (px - b_inf["c"]) / b_atr
                if b_pen >= cfg.min_penetration_atr:
                    cands_b.append((sc, px, name))
            cands_b.sort(reverse=True)
            for sc, px, name in cands_b:
                if any(_bar_bounces_flip(k_prev, b, px, mb) for k_prev in range(b + 2, i)):
                    continue
                if _bar_bounces_flip(i, b, px, mb):
                    best_flip = (b, px, sc, name)
                    break
            if best_flip is not None:
                break

        if best_flip is None:
            continue
        if cfg.same_side_sl_cooldown_hours > 0 and mb in last_sl_by_side:
            if (bc - last_sl_by_side[mb]).total_seconds() < float(cfg.same_side_sl_cooldown_hours) * 3600.0:
                continue
        _, lvl_px, _, lvl_name = best_flip
        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, inf["idx_s"] - 80) : inf["idx_s"]].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, inf["idx_m"] - 80) : inf["idx_m"]].reset_index(drop=True)
        zl = min(l, lvl_px) if mb == "buy" else lvl_px
        zu = lvl_px if mb == "buy" else max(h, lvl_px)
        z = SMCZone(lower=zl, upper=zu, side=mb, kind="liq_flip_retest", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(mb, bc, c)
        reg_atr15 = btlp._lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = btlp._compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15, **sl_tp_ov,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        if need_ob_gate and btlp._is_blocked_by_opposing_htf_ob(
            bc, mb, entry, risk, cfg.min_opposing_htf_ob_room_r,
            h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls,
        ):
            continue
        s_ctx = s_df.iloc[max(0, inf["idx_s"] - 120) : inf["idx_s"]].reset_index(drop=True)
        m_ctx = m_df.iloc[max(0, inf["idx_m"] - 320) : inf["idx_m"]].reset_index(drop=True)
        if not btlp._passes_market_context_gate(
            t_sub, s_ctx, m_ctx,
            poi_kind="liq_flip_retest", side=mb,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
        ):
            continue
        vol = btlp._estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=bool(cfg.live_mode))
        opp_walls = btlp._opposing_macro_walls(symbol, mb, s_sub, at_utc=bc)
        sim = btlp._sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_wins if cfg.live_mode else [],
        )
        trades.append(
            btlp.SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=mb, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"flip_{lvl_name}", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[mb] = sim["exit_utc"]
    return trades


def _run_vrev_with_stretch(
    cfg: ExperimentalFlowConfig,
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    sl_tp_ov: dict[str, Any],
) -> list[btlp.SimTrade]:
    if cfg.max_setup_e21_stretch_atr is None:
        return be.dispatch_btc_cfg(cfg, frames, stream, news_wins, start_utc)
    symbol = cfg.symbol
    flow_id = cfg.flow_id
    trig_tf, setup_tf, macro_tf = cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf
    lookback = cfg.breakout_lookback
    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    if len(t_raw) < lookback + 15 or len(s_raw) < 25 or len(m_raw) < 25:
        return []
    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = btlp.TIMEFRAMES[trig_tf], btlp.TIMEFRAMES[setup_tf], btlp.TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = btlp._series_to_epoch_msc(t_cls)
    t_atr_s = atr(t_df, 14)
    f15_sorted, f15_msc = btlp._prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = btlp._build_f15_atr_lookup(frames)

    s_close_arr = s_df["close"].to_numpy(dtype=np.float64)
    s_high_arr = s_df["high"].to_numpy(dtype=np.float64)
    s_low_arr = s_df["low"].to_numpy(dtype=np.float64)
    s_e21_arr = s_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    s_atr_arr = atr(s_df, 14).to_numpy(dtype=np.float64)
    m_e21_arr = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_arr = atr(m_df, 14).to_numpy(dtype=np.float64)
    eff_macro_left = int(cfg.macro_swing_left or cfg.swing_left)
    need_ob_gate, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = btlp._prep_opposing_htf_ob_frames(
        frames, cfg.min_opposing_htf_ob_room_r
    )

    i0 = max(lookback + 10, int(t_cls.searchsorted(start_utc)))
    trades: list[btlp.SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    last_sl_by_side: dict[str, pd.Timestamp] = {}
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not btlp.in_session_window(
            int(bc.hour),
            london_ny_only=cfg.london_ny_only,
            asia_weekend_only=cfg.asia_weekend_only,
            weekday_utc=int(bc.weekday()),
            session_start_utc=cfg.session_start_utc,
            session_end_utc=cfg.session_end_utc,
        )) or btlp._in_rollover(bc):
            continue
        if cfg.live_mode and btlp._check_pit_news_blackout(symbol, bc, news_wins):
            continue
        cur_atr = float(t_atr_s.iloc[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        row = t_df.iloc[i]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        if abs(c - o) < cfg.displacement_mult * cur_atr:
            continue
        idx_s = bisect.bisect_right(s_cls, bc)
        idx_m = bisect.bisect_right(m_cls, bc)
        if idx_s < 25 or idx_m < 25:
            continue
        if cached_s[0] != idx_s:
            cached_s = (idx_s, btlp.determine_structure_bias(s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True), left=cfg.swing_left))
        side = cached_s[1]
        if side is None:
            continue
        if cached_m[0] != idx_m:
            cached_m = (idx_m, btlp.determine_structure_bias(m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True), left=eff_macro_left))
        if cached_m[1] == side:
            continue
        s_c = float(s_close_arr[idx_s - 1])
        s_e21 = float(s_e21_arr[idx_s - 1])
        if (side == "buy" and s_c <= s_e21) or (side == "sell" and s_c >= s_e21):
            continue
        if cfg.max_setup_e21_stretch_atr is not None and idx_s >= 21:
            s_a = float(s_atr_arr[idx_s - 1])
            if math.isfinite(s_a) and s_a > 0:
                st_v = ((c - s_e21) / s_a) if side == "buy" else ((s_e21 - c) / s_a)
                if st_v > float(cfg.max_setup_e21_stretch_atr):
                    continue
        if cfg.min_stretch_atr > 0.0 or cfg.max_macro_e21_overshoot_atr is not None:
            m_a = float(m_atr_arr[idx_m - 1])
            m_e = float(m_e21_arr[idx_m - 1])
            if not math.isfinite(m_a) or m_a <= 0:
                continue
            if cfg.min_stretch_atr > 0.0:
                if side == "buy":
                    stretch = (m_e - float(np.min(s_low_arr[max(0, idx_s - 24) : idx_s]))) / m_a
                else:
                    stretch = (float(np.max(s_high_arr[max(0, idx_s - 24) : idx_s])) - m_e) / m_a
                if stretch < cfg.min_stretch_atr:
                    continue
            if cfg.max_macro_e21_overshoot_atr is not None:
                ov_e21 = ((c - m_e) / m_a) if side == "buy" else ((m_e - c) / m_a)
                if ov_e21 > float(cfg.max_macro_e21_overshoot_atr):
                    continue

        win = t_df.iloc[i - lookback : i]
        hi_box, lo_box = float(win["high"].max()), float(win["low"].min())
        prev_c = float(t_df.iloc[i - 1]["close"])
        ok = (
            (side == "buy" and prev_c <= hi_box and c > hi_box and (c - hi_box) <= cfg.max_chase_atr * cur_atr)
            or (side == "sell" and prev_c >= lo_box and c < lo_box and (lo_box - c) <= cfg.max_chase_atr * cur_atr)
        )
        if not ok:
            continue
        if cfg.same_side_sl_cooldown_hours > 0 and side in last_sl_by_side:
            if (bc - last_sl_by_side[side]).total_seconds() < float(cfg.same_side_sl_cooldown_hours) * 3600.0:
                continue

        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True)
        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        z = SMCZone(lower=l, upper=h, side=side, kind="range_breakout", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(side, bc, c)
        reg_atr15 = btlp._lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = btlp._compute_live_sl_tp(
            symbol, flow_id, side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=cfg.swing_left, buf_mult=cfg.buffer_atr_mult, primary_rr=cfg.primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15, **sl_tp_ov,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        if need_ob_gate and btlp._is_blocked_by_opposing_htf_ob(
            bc, side, entry, risk, cfg.min_opposing_htf_ob_room_r,
            h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls,
        ):
            continue
        s_ctx = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not btlp._passes_market_context_gate(
            t_sub, s_ctx, m_ctx,
            poi_kind="v_reversal_breakout", side=side,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=cfg.swing_left, macro_swing_left=cfg.macro_swing_left,
        ):
            continue
        vol = btlp._estimate_position_volume(symbol, side, entry, sl, live_cent_mode=bool(cfg.live_mode))
        opp_walls = btlp._opposing_macro_walls(symbol, side, s_sub, at_utc=bc)
        sim = btlp._sim_forward_live_parity(
            symbol, stream, fill_msc, side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_wins if cfg.live_mode else [],
        )
        trades.append(
            btlp.SimTrade(
                symbol=symbol, flow_id=flow_id, entry_utc=bc, exit_utc=sim["exit_utc"],
                side=side, entry=entry, sl=sl, final_sl=sim["final_sl"],
                tp=tp, final_tp=sim["final_tp"], exit_px=sim["exit_px"],
                risk=risk, volume=float(vol), outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"v_bo_{lookback}", lifecycle_note=sim["lifecycle_note"], tick_exact=sim["tick_exact"],
            )
        )
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[side] = sim["exit_utc"]
    return trades


def _filter_trades_by_setup_stretch(
    cfg: ExperimentalFlowConfig,
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    sl_tp_ov: dict[str, Any],
) -> list[btlp.SimTrade]:
    if cfg.poi_kind == "ema_pullback":
        return _run_ema_with_stretch(cfg, frames, stream, news_wins, start_utc, sl_tp_ov)
    if cfg.poi_kind == "liq_flip_retest":
        return _run_liq_flip_with_stretch(cfg, frames, stream, news_wins, start_utc, sl_tp_ov)
    if cfg.poi_kind == "v_reversal_breakout":
        return _run_vrev_with_stretch(cfg, frames, stream, news_wins, start_utc, sl_tp_ov)
    return be.dispatch_btc_cfg(cfg, frames, stream, news_wins, start_utc)


def dispatch_ext(
    cfg: ExperimentalFlowConfig,
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
) -> list[btlp.SimTrade]:
    for tf in (cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf, "15min"):
        btlp._ensure_tf_frame(frames, tf)
    if cfg.min_opposing_htf_ob_room_r is not None and cfg.min_opposing_htf_ob_room_r > 0:
        btlp._ensure_tf_frame(frames, "1h")
        btlp._ensure_tf_frame(frames, "4h")
    sl_tp_ov = {
        "buffer_cap_atr": cfg.buffer_cap_atr,
        "sl_min_dist": cfg.sl_min_dist,
        "sl_max_dist": cfg.sl_max_dist,
        "max_sl_atr": cfg.max_sl_atr,
        "max_sl_chase_atr": cfg.max_sl_chase_atr,
        "tp_floor_override": cfg.tp_floor,
        "tp_ceiling_override": cfg.tp_ceiling,
    }
    return _filter_trades_by_setup_stretch(cfg, frames, stream, news_wins, start_utc, sl_tp_ov)


def _init_worker(mmap_str: str) -> None:
    be.install_memoizer()
    _W_ENV["env"] = be.attach_btc_env(Path(mmap_str))


def _eval_flow_worker(payload: dict[str, Any]) -> dict[str, Any]:
    f_env, s_env, nw_env = _W_ENV["env"]
    w_tag = str(payload["window_tag"])
    start_utc = be.W_AUG15 if w_tag == "aug15" else be.W_1Y
    fid = str(payload["flow_id"])
    b_cfg: ExperimentalFlowConfig = payload["base_cfg"]
    base_path = Path(payload["base_path"])

    trs_base = be.dispatch_btc_cfg(b_cfg, f_env, s_env, nw_env, start_utc)
    if w_tag == "aug15" and fid in ("B2", "B4", "B7"):
        chk_cfg = replace(b_cfg, max_setup_e21_stretch_atr=999.0)
        trs_chk = dispatch_ext(chk_cfg, f_env, s_env, nw_env, start_utc)
        orig_sig = [(t.entry_utc.isoformat(), t.side, round(t.entry, 2), round(t.r_mult, 4)) for t in trs_base]
        chk_sig = [(t.entry_utc.isoformat(), t.side, round(t.entry, 2), round(t.r_mult, 4)) for t in trs_chk]
        if orig_sig != chk_sig:
            raise RuntimeError(f"Parity mismatch on {fid}: orig={len(orig_sig)} vs chk={len(chk_sig)}")

    be.save_light_manifest(base_path, start_utc, b_cfg, trs_base, be.W_END)
    if w_tag == "aug15":
        base_summary = {
            "aug15": be.summarize_window(trs_base, be.W_AUG15, be.W_END, s_env),
            "recent45d": be.summarize_window(trs_base, be.W_45D, be.W_END, s_env),
        }
    else:
        base_summary = {
            "full1y": be.summarize_window(trs_base, be.W_1Y, be.W_END, None),
            "oos_h1": be.summarize_window(trs_base, be.W_1Y, be.W_OOS26_END, None),
            "oos_q1": be.summarize_window(trs_base, be.W_1Y, be.W_OOS_Q1_END, None),
            "oos_q2": be.summarize_window(trs_base, be.W_OOS_Q2_START, be.W_OOS26_END, None),
        }

    items_out: list[dict[str, Any]] = []
    for job in payload["jobs"]:
        sid = str(job["series_id"])
        idx = int(job["idx"])
        cfg: ExperimentalFlowConfig = job["cfg"]
        trs = dispatch_ext(cfg, f_env, s_env, nw_env, start_utc)
        m_path = EXP_DIR / "manifests" / w_tag / fid / f"{sid}_{idx:02d}.json"
        be.save_light_manifest(
            m_path, start_utc, cfg, trs, be.W_END,
            grid_meta={"param": job["param_name"], "value": job["param_val"], "idx": idx},
        )
        if w_tag == "aug15":
            items_out.append(
                {
                    "flow_id": fid,
                    "series_id": sid,
                    "param_name": str(job["param_name"]),
                    "param_val": job["param_val"],
                    "idx": idx,
                    "manifest_aug15": str(m_path),
                    "aug15": be.summarize_window(trs, be.W_AUG15, be.W_END, s_env),
                    "recent45d": be.summarize_window(trs, be.W_45D, be.W_END, s_env),
                    "ab_aug": be.ab_gate_summary(base_path, m_path, fid),
                }
            )
        else:
            items_out.append(
                {
                    "series_id": sid,
                    "idx": idx,
                    "manifest_1y": str(m_path),
                    "full1y": be.summarize_window(trs, be.W_1Y, be.W_END, None),
                    "oos_h1": be.summarize_window(trs, be.W_1Y, be.W_OOS26_END, None),
                    "oos_q1": be.summarize_window(trs, be.W_1Y, be.W_OOS_Q1_END, None),
                    "oos_q2": be.summarize_window(trs, be.W_OOS_Q2_START, be.W_OOS26_END, None),
                    "ab_1y": be.ab_gate_summary(base_path, m_path, fid),
                }
            )
    return {"flow_id": fid, "base_summary": base_summary, "items": items_out}


def main() -> None:
    t0 = time.time()
    mc_root = be.OUT_ROOT / "mmap_cache"
    if mc_root.exists():
        for old_d in mc_root.glob("rnd_*"):
            shutil.rmtree(old_d, ignore_errors=True)
    eff_list = resolve_effective_flow_configs()
    eff_map = {c.flow_id: c for c in eff_list if c.flow_id in ("B2", "B4", "B5", "B7")}
    mmap_aug: Path | None = None
    mmap_1y: Path | None = None
    try:
        print("Exporting MmapBundle Aug15 & 1Y...", flush=True)
        mmap_aug = be.export_btc_mmap(be.W_AUG15, "rnd_aug15")
        mmap_1y = be.export_btc_mmap(be.W_1Y, "rnd_1y")

        base_aug_paths = {fid: EXP_DIR / "baseline" / f"{fid}_aug15.json" for fid in ("B2", "B4", "B5", "B7")}
        base_1y_paths = {fid: EXP_DIR / "baseline" / f"{fid}_full1y.json" for fid in ("B2", "B4", "B5", "B7")}
        baselines_report: dict[str, dict[str, Any]] = {fid: {} for fid in ("B2", "B4", "B5", "B7")}

        specs: list[tuple[str, str, str, list[tuple[Any, dict[str, Any]]]]] = [
            (
                "B2",
                "B2_ob_room",
                "min_opposing_htf_ob_room_r",
                [(v, {"min_opposing_htf_ob_room_r": v}) for v in [0.55, 0.70, 0.80, 0.90, 1.00, 1.15, 1.30]],
            ),
            (
                "B2",
                "B2_setup_stretch",
                "max_setup_e21_stretch_atr",
                [(v, {"max_setup_e21_stretch_atr": v}) for v in [1.30, 1.50, 1.70, 1.90, 2.10, 2.40]],
            ),
            (
                "B2",
                "B2_combo_ob080_stretch",
                "max_setup_e21_stretch_atr",
                [(v, {"min_opposing_htf_ob_room_r": 0.80, "max_setup_e21_stretch_atr": v}) for v in [1.50, 1.70, 1.90, 2.10, 2.40]],
            ),
            (
                "B2",
                "B2_combo_ob090_stretch",
                "max_setup_e21_stretch_atr",
                [(v, {"min_opposing_htf_ob_room_r": 0.90, "max_setup_e21_stretch_atr": v}) for v in [1.50, 1.70, 1.90, 2.10, 2.40]],
            ),
            (
                "B7",
                "B7_setup_stretch",
                "max_setup_e21_stretch_atr",
                [(v, {"max_setup_e21_stretch_atr": v}) for v in [1.40, 1.60, 1.80, 2.00, 2.20, 2.50]],
            ),
            (
                "B7",
                "B7_ob_room",
                "min_opposing_htf_ob_room_r",
                [(v, {"min_opposing_htf_ob_room_r": v}) for v in [0.70, 0.80, 0.90, 1.00, 1.15, 1.30]],
            ),
            (
                "B4",
                "B4_ob_room",
                "min_opposing_htf_ob_room_r",
                [(v, {"min_opposing_htf_ob_room_r": v}) for v in [0.45, 0.60, 0.75, 0.90, 1.05, 1.20]],
            ),
            (
                "B4",
                "B4_setup_stretch",
                "max_setup_e21_stretch_atr",
                [(v, {"max_setup_e21_stretch_atr": v}) for v in [1.00, 1.20, 1.40, 1.60, 1.85, 2.10]],
            ),
            (
                "B5",
                "B5_ob_room",
                "min_opposing_htf_ob_room_r",
                [(v, {"min_opposing_htf_ob_room_r": v}) for v in [0.55, 0.70, 0.85, 1.00, 1.15]],
            ),
        ]

        jobs_by_flow: dict[str, list[dict[str, Any]]] = {fid: [] for fid in ("B2", "B4", "B5", "B7")}
        for fid, sid, pname, pts in specs:
            base_cfg = eff_map[fid]
            for idx, (pval, ov) in enumerate(pts):
                jobs_by_flow[fid].append(
                    {
                        "flow_id": fid,
                        "series_id": sid,
                        "param_name": pname,
                        "param_val": pval,
                        "idx": idx,
                        "cfg": replace(base_cfg, **ov),
                    }
                )

        print("Running flow-grouped workers on Aug15...", flush=True)
        aug_res: dict[tuple[str, int], dict[str, Any]] = {}
        with ProcessPoolExecutor(max_workers=4, initializer=_init_worker, initargs=(str(mmap_aug),)) as ex:
            futs = [
                ex.submit(
                    _eval_flow_worker,
                    {
                        "window_tag": "aug15",
                        "flow_id": fid,
                        "base_cfg": eff_map[fid],
                        "base_path": str(base_aug_paths[fid]),
                        "jobs": jobs_by_flow[fid],
                    },
                )
                for fid in ("B7", "B2", "B4", "B5")
            ]
            for fu in as_completed(futs):
                res_f = fu.result()
                baselines_report[res_f["flow_id"]].update(res_f["base_summary"])
                for item in res_f["items"]:
                    aug_res[(item["series_id"], item["idx"])] = item
                print(f"Aug15 finished {res_f['flow_id']} ({len(res_f['items'])} pts)", flush=True)

        print("Running flow-grouped workers on Full 1Y...", flush=True)
        y1_res: dict[tuple[str, int], dict[str, Any]] = {}
        with ProcessPoolExecutor(max_workers=4, initializer=_init_worker, initargs=(str(mmap_1y),)) as ex:
            futs = [
                ex.submit(
                    _eval_flow_worker,
                    {
                        "window_tag": "full1y",
                        "flow_id": fid,
                        "base_cfg": eff_map[fid],
                        "base_path": str(base_1y_paths[fid]),
                        "jobs": jobs_by_flow[fid],
                    },
                )
                for fid in ("B7", "B2", "B4", "B5")
            ]
            for fu in as_completed(futs):
                res_f = fu.result()
                baselines_report[res_f["flow_id"]].update(res_f["base_summary"])
                for item in res_f["items"]:
                    y1_res[(item["series_id"], item["idx"])] = item
                print(f"Full1Y finished {res_f['flow_id']} ({len(res_f['items'])} pts)", flush=True)

        series_out: dict[str, Any] = {}
        for fid, sid, pname, pts in specs:
            merged_pts: list[dict[str, Any]] = []
            plat_aug_in: list[dict[str, Any]] = []
            plat_1y_in: list[dict[str, Any]] = []
            for idx in range(len(pts)):
                a = aug_res[(sid, idx)]
                y = y1_res[(sid, idx)]
                rec = {**a, **y}
                merged_pts.append(rec)
                plat_aug_in.append(
                    {
                        "param_name": pname,
                        "param_value": rec["param_val"],
                        "window_aligned": True,
                        "ab_comparison": rec["ab_aug"],
                    }
                )
                plat_1y_in.append(
                    {
                        "param_name": pname,
                        "param_value": rec["param_val"],
                        "window_aligned": True,
                        "ab_comparison": rec["ab_1y"],
                    }
                )
            ev_aug = evaluate_plateau_series(plat_aug_in, min_span=3)
            ev_1y = evaluate_plateau_series(plat_1y_in, min_span=3)
            max_span_aug = max((int(x.get("contiguous_span_len", 0)) for x in ev_aug), default=0)
            max_span_1y = max((int(x.get("contiguous_span_len", 0)) for x in ev_1y), default=0)
            series_out[sid] = {
                "flow_id": fid,
                "param_name": pname,
                "max_span_aug15": max_span_aug,
                "max_span_full1y": max_span_1y,
                "plateau_eval_aug15": ev_aug,
                "plateau_eval_full1y": ev_1y,
                "points": merged_pts,
            }

        report = {
            "elapsed_sec": round(time.time() - t0, 2),
            "baselines": baselines_report,
            "series": series_out,
        }
        out_p = EXP_DIR / "report.json"
        be.atomic_write_json(out_p, report)
        print(f"Saved report to {out_p} in {report['elapsed_sec']}s", flush=True)
    finally:
        for mp in (mmap_aug, mmap_1y):
            if mp is not None and mp.exists():
                shutil.rmtree(mp, ignore_errors=True)


if __name__ == "__main__":
    main()

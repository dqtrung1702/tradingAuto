from __future__ import annotations

import json
import math
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import smc_strategy as st
from app.indicators import atr
from scripts import backtest_live_parity as bt


def _trade_metrics(trades: list[Any], start_utc: pd.Timestamp, end_utc: pd.Timestamp) -> dict[str, Any]:
    closed = [t for t in trades if t.outcome != "OPEN"]
    n = len(closed)
    if n == 0:
        return {
            "n": 0,
            "net_r": 0.0,
            "pf": 0.0,
            "wr": 0.0,
            "sl_pct": 0.0,
            "dd": 0.0,
            "h1": 0.0,
            "h2": 0.0,
            "tick_n": 0,
        }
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
    tick_n = sum(1 for t in closed if bool(t.tick_exact))
    return {
        "n": n,
        "net_r": round(sum(rs), 2),
        "pf": pf,
        "wr": round(100.0 * wins / n, 1),
        "sl_pct": round(100.0 * sls / n, 1),
        "dd": round(dd, 2),
        "h1": round(h1, 2),
        "h2": round(h2, 2),
        "tick_n": tick_n,
    }


def _diff_rejected(base_trades: list[Any], cand_trades: list[Any]) -> dict[str, Any]:
    cand_keys = {(t.flow_id, t.side, pd.Timestamp(t.entry_utc).isoformat()) for t in cand_trades if t.outcome != "OPEN"}
    base_keys = {(t.flow_id, t.side, pd.Timestamp(t.entry_utc).isoformat()) for t in base_trades if t.outcome != "OPEN"}
    removed = [
        t for t in base_trades
        if t.outcome != "OPEN" and (t.flow_id, t.side, pd.Timestamp(t.entry_utc).isoformat()) not in cand_keys
    ]
    added = [
        t for t in cand_trades
        if t.outcome != "OPEN" and (t.flow_id, t.side, pd.Timestamp(t.entry_utc).isoformat()) not in base_keys
    ]
    saved_sl = sum(1 for t in removed if t.r_mult < 0)
    clipped_win = sum(1 for t in removed if t.r_mult > 0)
    rej_exp = round(sum(float(t.r_mult) for t in removed) / len(removed), 3) if removed else 0.0
    add_net = round(sum(float(t.r_mult) for t in added), 2)
    return {
        "removed": len(removed),
        "saved_sl": saved_sl,
        "clipped_win": clipped_win,
        "rej_exp": rej_exp,
        "added": len(added),
        "add_net": add_net,
    }


def _make_unicorn_fn(max_gap_bars: int | None, require_unmitigated: bool):
    def _fn(frame: pd.DataFrame, side: str, left: int = 2, min_overlap_atr: float = 0.15) -> list[st.SMCZone]:
        breakers = st.find_breaker_blocks(frame, side, left=left)
        fvgs = st.find_fvgs(frame, side)
        if not breakers or not fvgs or frame.empty:
            return []
        atr_s = atr(frame, period=14)
        closes = frame["close"].to_numpy(float)
        dt_to_idx = {pd.Timestamp(t): i for i, t in enumerate(frame["datetime"])}
        valid_fvgs: list[tuple[st.SMCZone, int]] = []
        for fg in fvgs:
            fg_idx = dt_to_idx.get(pd.Timestamp(fg.formed_at))
            if fg_idx is None:
                continue
            if require_unmitigated and fg_idx + 1 < len(closes):
                after_c = closes[fg_idx + 1 :]
                if side == "buy" and bool((after_c < fg.lower).any()):
                    continue
                if side == "sell" and bool((after_c > fg.upper).any()):
                    continue
            valid_fvgs.append((fg, fg_idx))
        if not valid_fvgs:
            return []
        out: list[st.SMCZone] = []
        for br in breakers:
            br_idx = dt_to_idx.get(pd.Timestamp(br.formed_at))
            ov = None
            for fg, fg_idx in reversed(valid_fvgs):
                if fg.lower <= br.upper and fg.upper >= br.lower:
                    if max_gap_bars is not None and br_idx is not None:
                        if abs(fg_idx - br_idx) > int(max_gap_bars):
                            continue
                    ov = fg
                    break
            if ov is None:
                continue
            formed_at = max(pd.Timestamp(br.formed_at), pd.Timestamp(ov.formed_at))
            idx = dt_to_idx.get(formed_at)
            local_atr = 0.0
            if idx is not None and idx < len(atr_s) and pd.notna(atr_s.iloc[idx]):
                local_atr = float(atr_s.iloc[idx])
            if not math.isfinite(local_atr) or local_atr <= 0:
                if idx is not None:
                    local_atr = float(frame.iloc[idx]["high"]) - float(frame.iloc[idx]["low"])
            ov_lo = max(br.lower, ov.lower)
            ov_hi = min(br.upper, ov.upper)
            if local_atr > 0 and (ov_hi - ov_lo) >= min_overlap_atr * local_atr:
                z_lo, z_hi = ov_lo, ov_hi
            else:
                z_lo, z_hi = br.lower, br.upper
            out.append(
                st.SMCZone(
                    lower=float(z_lo),
                    upper=float(z_hi),
                    side=side,
                    kind="unicorn",
                    formed_at=formed_at,
                )
            )
        out.sort(key=lambda z: z.formed_at)
        return out

    return _fn


def _silver_bullet_fixed(
    trigger_frame: pd.DataFrame,
    setup_frame: pd.DataFrame,
    side: str,
    *,
    bar_close_utc: pd.Timestamp | None = None,
    trigger_delta: pd.Timedelta | None = None,
    swing_left: int = 2,
    disp_mult: float = 0.45,
    min_fvg_atr: float = 0.10,
    raid_lookback_bars: int = 16,
    window_mode: str = "ldn_nyam_90m",
) -> tuple[list[st.SMCZone], str | None, int]:
    n = len(trigger_frame)
    if n < max(24, raid_lookback_bars + 2) or len(setup_frame) < swing_left * 2 + 2:
        return [], None, 0
    dts_open = pd.to_datetime(trigger_frame["datetime"], utc=True)
    if trigger_delta is None:
        trigger_delta = (dts_open.iloc[-1] - dts_open.iloc[-2]) if n >= 2 else pd.Timedelta(minutes=5)
        if trigger_delta <= pd.Timedelta(0):
            trigger_delta = pd.Timedelta(minutes=5)
    eff_bc = (
        (pd.Timestamp(bar_close_utc).tz_localize("UTC") if pd.Timestamp(bar_close_utc).tzinfo is None else pd.Timestamp(bar_close_utc).tz_convert("UTC"))
        if bar_close_utc is not None
        else (dts_open.iloc[-1] + trigger_delta)
    )
    kz, day_id = st.check_silver_bullet_killzone(eff_bc, window_mode=window_mode)
    if kz is None:
        return [], None, day_id
    atr_s = atr(trigger_frame, period=14)
    cur_atr = float(atr_s.iloc[-1]) if not atr_s.empty and pd.notna(atr_s.iloc[-1]) else 0.0
    if not math.isfinite(cur_atr) or cur_atr <= 0:
        return [], kz, day_id
    t_opens = trigger_frame["open"].to_numpy(float)
    t_highs = trigger_frame["high"].to_numpy(float)
    t_lows = trigger_frame["low"].to_numpy(float)
    t_closes = trigger_frame["close"].to_numpy(float)
    last_o, last_c = float(t_opens[-1]), float(t_closes[-1])
    if (side == "buy" and last_c <= last_o) or (side == "sell" and last_c >= last_o):
        return [], kz, day_id
    if abs(last_c - last_o) / cur_atr + 1e-9 < float(disp_mult):
        return [], kz, day_id
    bars_per_14h = max(24, int(pd.Timedelta(hours=14) / trigger_delta))
    scan_lo = max(0, n - 1 - bars_per_14h)
    sub_cls = (dts_open.iloc[scan_lo:] + trigger_delta).dt.tz_convert(st.NY_TZ)
    sub_mins = (sub_cls.dt.hour.to_numpy(np.int32) * 60) + sub_cls.dt.minute.to_numpy(np.int32)
    sub_ord = (
        sub_cls.dt.year.to_numpy(np.int32) * 10000
        + sub_cls.dt.month.to_numpy(np.int32) * 100
        + sub_cls.dt.day.to_numpy(np.int32)
    )
    if kz == "LDN":
        prev_ords = sub_ord[sub_ord < day_id]
        if len(prev_ords) > 0:
            latest_prev_ord = int(prev_ords.max())
            comb = ((sub_ord == day_id) & (sub_mins < 180)) | ((sub_ord == latest_prev_ord) & (sub_mins >= 1080))
        else:
            comb = (sub_ord == day_id) & (sub_mins < 180)
    elif kz == "NY_AM":
        comb = (sub_ord == day_id) & (sub_mins >= 120) & (sub_mins < 570)
    else:
        comb = (sub_ord == day_id) & (sub_mins >= 510) & (sub_mins < 810)
    prior_session_hi: float | None = None
    prior_session_lo: float | None = None
    if int(comb.sum()) >= 6:
        prior_session_hi = float(np.max(t_highs[scan_lo:][comb]))
        prior_session_lo = float(np.min(t_lows[scan_lo:][comb]))
    raid_lo_idx = max(0, n - 1 - int(raid_lookback_bars))
    recent_min_low = float(np.min(t_lows[raid_lo_idx:]))
    recent_max_high = float(np.max(t_highs[raid_lo_idx:]))
    raided = False
    if side == "buy" and prior_session_lo is not None and recent_min_low < prior_session_lo and last_c > prior_session_lo:
        raided = True
    elif side == "sell" and prior_session_hi is not None and recent_max_high > prior_session_hi and last_c < prior_session_hi:
        raided = True
    if not raided:
        s_sw = st.confirmed_swings(setup_frame.tail(48).reset_index(drop=True), left=swing_left, right=swing_left)
        sw_kind = "low" if side == "buy" else "high"
        rel_sw = [s for s in s_sw if s.kind == sw_kind]
        if rel_sw:
            lvl = float(rel_sw[-1].price)
            if side == "buy" and recent_min_low < lvl and last_c > lvl:
                raided = True
            elif side == "sell" and recent_max_high > lvl and last_c < lvl:
                raided = True
    if not raided:
        return [], kz, day_id
    min_k = max(0, n - 13)
    valid_fvgs: list[st.SMCZone] = []
    for k in range(min_k, n - 2):
        if side == "buy" and t_lows[k + 2] > t_highs[k]:
            lo_px, hi_px = float(t_highs[k]), float(t_lows[k + 2])
            if (hi_px - lo_px) < float(min_fvg_atr) * cur_atr:
                continue
            if k + 3 < n and (t_closes[k + 3 :] < lo_px).any():
                continue
            valid_fvgs.append(st.SMCZone(lower=lo_px, upper=hi_px, side="buy", kind="silver_bullet", formed_at=pd.Timestamp(dts_open.iloc[k + 2])))
        elif side == "sell" and t_highs[k + 2] < t_lows[k]:
            lo_px, hi_px = float(t_highs[k + 2]), float(t_lows[k])
            if (hi_px - lo_px) < float(min_fvg_atr) * cur_atr:
                continue
            if k + 3 < n and (t_closes[k + 3 :] > hi_px).any():
                continue
            valid_fvgs.append(st.SMCZone(lower=lo_px, upper=hi_px, side="sell", kind="silver_bullet", formed_at=pd.Timestamp(dts_open.iloc[k + 2])))
    if not valid_fvgs:
        return [], kz, day_id
    if not st.has_mss_displacement(
        trigger_frame.tail(45).reset_index(drop=True),
        side,
        displacement_atr=float(disp_mult),
        swing_window=int(swing_left),
    ):
        return [], kz, day_id
    valid_fvgs.sort(key=lambda z: z.formed_at)
    return [valid_fvgs[-1]], kz, day_id


def _ict_2022_fixed(
    trigger_frame: pd.DataFrame,
    setup_frame: pd.DataFrame,
    side: str,
    swing_left: int = 3,
    lookback_bars: int = 10,
    max_fvg_age_bars: int = 6,
) -> list[st.SMCZone]:
    if len(trigger_frame) < max(lookback_bars + 2, max_fvg_age_bars + 2, 14) or len(setup_frame) < swing_left * 2 + 2:
        return []
    h_sw = st.confirmed_swings(setup_frame.tail(48).reset_index(drop=True), left=swing_left, right=swing_left)
    if not h_sw:
        return []
    sw_kind = "low" if side == "buy" else "high"
    rel_sw = [s for s in h_sw if s.kind == sw_kind]
    if not rel_sw:
        return []
    target_lvl = rel_sw[-1].price
    t_opens = trigger_frame["open"].to_numpy(float)
    t_highs = trigger_frame["high"].to_numpy(float)
    t_lows = trigger_frame["low"].to_numpy(float)
    t_closes = trigger_frame["close"].to_numpy(float)
    if side == "buy":
        if not (float(np.min(t_lows[-lookback_bars - 1 :])) < target_lvl and float(t_closes[-1]) > target_lvl and float(t_closes[-1]) > float(t_opens[-1])):
            return []
    else:
        if not (float(np.max(t_highs[-lookback_bars - 1 :])) > target_lvl and float(t_closes[-1]) < target_lvl and float(t_closes[-1]) < float(t_opens[-1])):
            return []
    t_win = trigger_frame.tail(21).reset_index(drop=True)
    fvgs = st.find_fvgs(t_win, side)
    if not fvgs:
        return []
    win_closes = t_win["close"].to_numpy(float)
    win_dt_idx = {pd.Timestamp(t): i for i, t in enumerate(t_win["datetime"])}
    min_ts = pd.Timestamp(trigger_frame.iloc[-1 - max_fvg_age_bars]["datetime"])
    out: list[st.SMCZone] = []
    for z in fvgs:
        if pd.Timestamp(z.formed_at) < min_ts:
            continue
        z_idx = win_dt_idx.get(pd.Timestamp(z.formed_at))
        if z_idx is not None and z_idx + 1 < len(win_closes):
            after_c = win_closes[z_idx + 1 :]
            if side == "buy" and bool((after_c < z.lower).any()):
                continue
            if side == "sell" and bool((after_c > z.upper).any()):
                continue
        out.append(st.SMCZone(lower=z.lower, upper=z.upper, side=side, kind="ict_2022", formed_at=z.formed_at))
    out.sort(key=lambda z: z.formed_at)
    return out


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


def _run_flows_once(
    sym_cache: dict[str, tuple[dict[str, pd.DataFrame], Any, list[tuple[int, int, str]]]],
    flow_ids: list[str],
    start_utc: pd.Timestamp,
) -> list[Any]:
    from app.experimental_flows import resolve_effective_flow_configs

    all_cfgs = resolve_effective_flow_configs(db_path=ROOT / "data" / "paper_trading.sqlite3")
    cfg_by_id = {c.flow_id.upper(): c for c in all_cfgs}
    trades: list[Any] = []
    for fid in flow_ids:
        cfg = cfg_by_id[fid]
        frames, stream, news_w = sym_cache[cfg.symbol]
        ov = _sl_tp_ov(cfg)
        if cfg.poi_kind == "unicorn":
            trades.extend(
                bt.backtest_experimental_poi_flow(
                    cfg.symbol,
                    cfg.flow_id,
                    "unicorn",
                    cfg.trigger_tf,
                    cfg.setup_tf,
                    cfg.macro_tf,
                    frames,
                    stream,
                    news_w,
                    start_utc,
                    swing_left=int(cfg.swing_left),
                    macro_swing_left=cfg.macro_swing_left,
                    disp_mult=float(cfg.displacement_mult),
                    buf_mult=float(cfg.buffer_atr_mult),
                    primary_rr=float(cfg.primary_rr),
                    max_chase=float(cfg.max_chase_atr),
                    max_mss_body=float(cfg.max_mss_body_atr),
                    zone_ttl_bars=int(cfg.zone_ttl_bars),
                    retest_win=int(cfg.retest_window_bars),
                    london_ny_only=bool(cfg.london_ny_only),
                    asia_weekend_only=bool(cfg.asia_weekend_only),
                    align_setup=bool(cfg.align_setup_bias),
                    max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    sl_tp_overrides=ov or None,
                )
            )
        elif cfg.poi_kind == "silver_bullet":
            trades.extend(
                bt.backtest_silver_bullet_flow(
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
                    disp_mult=float(cfg.displacement_mult),
                    buf_mult=float(cfg.buffer_atr_mult),
                    primary_rr=float(cfg.primary_rr),
                    max_chase=float(cfg.max_chase_atr),
                    max_mss_body=float(cfg.max_mss_body_atr),
                    london_ny_only=bool(cfg.london_ny_only),
                    asia_weekend_only=bool(cfg.asia_weekend_only),
                    align_setup=bool(cfg.align_setup_bias),
                    max_macro_e21_counter_atr=cfg.max_macro_e21_counter_atr,
                    min_opposing_htf_ob_room_r=cfg.min_opposing_htf_ob_room_r,
                    sl_tp_overrides=ov or None,
                )
            )
        elif cfg.poi_kind == "ict_2022":
            trades.extend(
                bt.backtest_ict_2022_flow(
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
                    primary_rr=float(cfg.primary_rr),
                    max_chase=float(cfg.max_chase_atr),
                    max_mss_body=float(cfg.max_mss_body_atr),
                    london_ny_only=bool(cfg.london_ny_only),
                    asia_weekend_only=bool(cfg.asia_weekend_only),
                    align_setup=bool(cfg.align_setup_bias),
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
    skip_unicorn = "--skip-unicorn" in sys.argv
    syms = ["XAUUSDc"] if skip_unicorn else ["BTCUSDc", "XAUUSDc"]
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

    report: dict[str, Any] = {"start_utc": start_utc.isoformat(), "end_utc": end_utc.isoformat(), "experiments": {}}

    orig_unicorn = st.find_unicorn_zones
    orig_sb = st.find_silver_bullet_zones
    orig_bt_sb = bt.find_silver_bullet_zones
    orig_ict = st.find_ict_2022_zones
    orig_bt_ict = bt.find_ict_2022_zones

    if not skip_unicorn:
        print("=== EXP 1: find_unicorn_zones (B11, X9) ===")
        base_uni = _run_flows_once(sym_cache, ["B11", "X9"], start_utc)
        uni_res: dict[str, Any] = {
            "baseline": {
                "ALL": _trade_metrics(base_uni, start_utc, end_utc),
                "B11": _trade_metrics([t for t in base_uni if t.flow_id == "B11"], start_utc, end_utc),
                "X9": _trade_metrics([t for t in base_uni if t.flow_id == "X9"], start_utc, end_utc),
            }
        }
        print("  baseline:", uni_res["baseline"])
        for label, gap_bars in [("unmit_only", None), ("unmit_gap60", 60), ("unmit_gap48", 48), ("unmit_gap36", 36), ("unmit_gap24", 24)]:
            st.find_unicorn_zones = _make_unicorn_fn(gap_bars, True)
            try:
                cand = _run_flows_once(sym_cache, ["B11", "X9"], start_utc)
            finally:
                st.find_unicorn_zones = orig_unicorn
            row = {
                "ALL": _trade_metrics(cand, start_utc, end_utc),
                "B11": _trade_metrics([t for t in cand if t.flow_id == "B11"], start_utc, end_utc),
                "X9": _trade_metrics([t for t in cand if t.flow_id == "X9"], start_utc, end_utc),
                "diff_ALL": _diff_rejected(base_uni, cand),
                "diff_B11": _diff_rejected([t for t in base_uni if t.flow_id == "B11"], [t for t in cand if t.flow_id == "B11"]),
                "diff_X9": _diff_rejected([t for t in base_uni if t.flow_id == "X9"], [t for t in cand if t.flow_id == "X9"]),
            }
            uni_res[label] = row
            print(f"  {label}:", row["ALL"], "B11=", row["B11"], "X9=", row["X9"], "diff_ALL=", row["diff_ALL"])
        report["experiments"]["unicorn"] = uni_res

    print("\n=== EXP 2: find_silver_bullet_zones (X11) ===")
    base_sb = _run_flows_once(sym_cache, ["X11"], start_utc)
    st.find_silver_bullet_zones = _silver_bullet_fixed
    bt.find_silver_bullet_zones = _silver_bullet_fixed
    try:
        cand_sb = _run_flows_once(sym_cache, ["X11"], start_utc)
    finally:
        st.find_silver_bullet_zones = orig_sb
        bt.find_silver_bullet_zones = orig_bt_sb
    sb_res = {
        "baseline": _trade_metrics(base_sb, start_utc, end_utc),
        "candidate": _trade_metrics(cand_sb, start_utc, end_utc),
        "diff": _diff_rejected(base_sb, cand_sb),
    }
    print("  silver_bullet:", sb_res)
    report["experiments"]["silver_bullet"] = sb_res

    print("\n=== EXP 3: find_ict_2022_zones (X10) ===")
    base_ict = _run_flows_once(sym_cache, ["X10"], start_utc)
    st.find_ict_2022_zones = _ict_2022_fixed
    bt.find_ict_2022_zones = _ict_2022_fixed
    try:
        cand_ict = _run_flows_once(sym_cache, ["X10"], start_utc)
    finally:
        st.find_ict_2022_zones = orig_ict
        bt.find_ict_2022_zones = orig_bt_ict
    ict_res = {
        "baseline": _trade_metrics(base_ict, start_utc, end_utc),
        "candidate": _trade_metrics(cand_ict, start_utc, end_utc),
        "diff": _diff_rejected(base_ict, cand_ict),
    }
    print("  ict_2022:", ict_res)
    report["experiments"]["ict_2022"] = ict_res

    out_path = ROOT / "scratch" / "deep_research_all_flows" / "ab_smc_logic_audit.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"\nSaved report to {out_path}")


if __name__ == "__main__":
    main()

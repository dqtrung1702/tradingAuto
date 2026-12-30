from __future__ import annotations

import bisect
import math
from pathlib import Path
import sys
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import scripts.backtest_live_parity as btlp
from app.experimental_flows import TIMEFRAMES, in_session_window, resolve_effective_flow_configs
from app.indicators import atr
from app.sl_drift import compute_rolling_sl_drift
from app.smc_strategy import SMCZone, determine_structure_bias, find_unbroken_order_blocks
from app.vector_core import compute_vector_metrics, load_merged_symbol_frames


def precompute_candidate_events(
    cfg: Any,
    frames: dict[str, pd.DataFrame],
    stream: btlp.SymbolPriceStream,
    news_wins: list[Any],
    start_utc: pd.Timestamp,
    lookbacks: tuple[int, ...] = (16, 20, 24, 28, 32),
    min_disp_scan: float = 0.50,
    max_chase_scan: float = 1.00,
) -> list[dict[str, Any]]:
    symbol = cfg.symbol
    flow_id = cfg.flow_id
    trig_tf, setup_tf, macro_tf = cfg.trigger_tf, cfg.setup_tf, cfg.macro_tf
    swing_left = int(cfg.swing_left)
    macro_swing_left = cfg.macro_swing_left
    eff_macro_left = int(macro_swing_left or swing_left)
    live_cent_mode = bool(cfg.live_mode)

    sl_tp_overrides = {
        "buffer_cap_atr": cfg.buffer_cap_atr,
        "sl_min_dist": cfg.sl_min_dist,
        "sl_max_dist": cfg.sl_max_dist,
        "max_sl_atr": cfg.max_sl_atr,
        "max_sl_chase_atr": cfg.max_sl_chase_atr,
        "tp_floor_override": cfg.tp_floor,
        "tp_ceiling_override": cfg.tp_ceiling,
        "min_opp_rr": cfg.min_opposing_rr if cfg.min_opposing_rr is not None else btlp.MIN_OPPOSING_RR,
        "max_opp_rr": cfg.max_opposing_rr if cfg.max_opposing_rr is not None else btlp.MAX_OPPOSING_RR,
    }

    t_df = frames[trig_tf].sort_values("datetime").reset_index(drop=True)
    s_df = frames[setup_tf].sort_values("datetime").reset_index(drop=True)
    m_df = frames[macro_tf].sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = TIMEFRAMES[trig_tf], TIMEFRAMES[setup_tf], TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)

    atr_np = atr(t_df, 14).to_numpy(dtype=np.float64)
    s_e21_arr = s_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    s_atr_arr = atr(s_df, 14).to_numpy(dtype=np.float64)
    f15_sorted, f15_msc = btlp._prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = btlp._build_f15_atr_lookup(frames)
    _, h1_gate_df, h1_gate_cls, h4_gate_df, h4_gate_cls = btlp._prep_opposing_htf_ob_frames(frames, 1.0)

    o_arr = t_df["open"].to_numpy(dtype=np.float64)
    h_arr = t_df["high"].to_numpy(dtype=np.float64)
    l_arr = t_df["low"].to_numpy(dtype=np.float64)
    c_arr = t_df["close"].to_numpy(dtype=np.float64)

    max_lb = max(lookbacks)
    i0 = max(max_lb + 10, int(t_cls.searchsorted(start_utc)))
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)
    events: list[dict[str, Any]] = []

    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if btlp._in_rollover(bc):
            continue
        if live_cent_mode and btlp._check_pit_news_blackout(symbol, bc, news_wins):
            continue
        cur_atr = float(atr_np[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        o, h, l, c = float(o_arr[i]), float(h_arr[i]), float(l_arr[i]), float(c_arr[i])
        body = abs(c - o)
        body_atr = body / cur_atr
        if body_atr < min_disp_scan:
            continue
        idx_m = bisect.bisect_right(m_cls, bc)
        idx_s = bisect.bisect_right(s_cls, bc)
        if idx_m < 12 or idx_s < 12:
            continue
        if cached_m[0] != idx_m:
            cached_m = (idx_m, determine_structure_bias(m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True), left=eff_macro_left))
        mb = cached_m[1]
        if mb is None:
            continue
        if cached_s[0] != idx_s:
            cached_s = (idx_s, determine_structure_bias(s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True), left=swing_left))
        sb = cached_s[1]

        prev_c = float(c_arr[i - 1])
        lb_info: dict[int, tuple[float, float]] = {}
        any_lb_ok = False
        for lb in lookbacks:
            if i < lb + 10:
                continue
            hi_b = float(np.max(h_arr[i - lb : i]))
            lo_b = float(np.min(l_arr[i - lb : i]))
            if mb == "buy" and prev_c <= hi_b and c > hi_b and (c - hi_b) <= max_chase_scan * cur_atr:
                lb_info[lb] = ((c - hi_b) / cur_atr, (hi_b - lo_b) / cur_atr)
                any_lb_ok = True
            elif mb == "sell" and prev_c >= lo_b and c < lo_b and (lo_box_d := (lo_b - c)) <= max_chase_scan * cur_atr:
                lb_info[lb] = (lo_box_d / cur_atr, (hi_b - lo_b) / cur_atr)
                any_lb_ok = True
        if not any_lb_ok:
            continue

        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True)
        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        z = SMCZone(lower=l, upper=h, side=mb, kind="range_breakout", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(mb, bc, c)
        reg_atr15 = btlp._lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, symbol, entry)
        sl_tp = btlp._compute_live_sl_tp(
            symbol, flow_id, mb, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=float(cfg.buffer_atr_mult), primary_rr=float(cfg.primary_rr),
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **sl_tp_overrides,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp
        s_ctx = s_df.iloc[max(0, idx_s - 120) : idx_s].reset_index(drop=True)
        m_ctx = m_df.iloc[max(0, idx_m - 320) : idx_m].reset_index(drop=True)
        if not btlp._passes_market_context_gate(
            t_sub, s_ctx, m_ctx,
            poi_kind="range_breakout", side=mb,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left,
            macro_swing_left=macro_swing_left,
        ):
            continue

        min_ob_room_r = 99.0
        opp_s = "buy" if mb == "sell" else "sell"
        for df_gh, cls_gh in ((h1_gate_df, h1_gate_cls), (h4_gate_df, h4_gate_cls)):
            if df_gh.empty:
                continue
            ix_h = bisect.bisect_right(cls_gh, bc) - 1
            if ix_h < 24:
                continue
            sub_gh = df_gh.iloc[max(0, ix_h - 60) : ix_h + 1].reset_index(drop=True)
            for ob_z in find_unbroken_order_blocks(sub_gh, opp_s, left=2):
                edge_px = float(ob_z.upper) if mb == "sell" else float(ob_z.lower)
                dist_px = (entry - edge_px) if mb == "sell" else (edge_px - entry)
                if dist_px > 0.0:
                    min_ob_room_r = min(min_ob_room_r, dist_px / risk)

        setup_stretch = 0.0
        if idx_s >= 21:
            s_a = float(s_atr_arr[idx_s - 1])
            s_e = float(s_e21_arr[idx_s - 1])
            if math.isfinite(s_a) and s_a > 0:
                setup_stretch = ((c - s_e) / s_a) if mb == "buy" else ((s_e - c) / s_a)

        vol = btlp._estimate_position_volume(symbol, mb, entry, sl, live_cent_mode=live_cent_mode)
        opp_walls = btlp._opposing_macro_walls(symbol, mb, s_sub, at_utc=bc)
        sim = btlp._sim_forward_live_parity(
            symbol, stream, fill_msc, mb, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_wins if live_cent_mode else [],
        )
        events.append(
            {
                "bc": bc,
                "hour": int(bc.hour),
                "weekday": int(bc.weekday()),
                "side": mb,
                "align_ok": (sb == mb),
                "body_atr": body_atr,
                "lb_info": lb_info,
                "min_ob_room_r": min_ob_room_r,
                "setup_stretch": setup_stretch,
                "exit_utc": sim["exit_utc"],
                "outcome": sim["outcome"],
                "r_mult": float(sim["r_mult"]),
                "tick_exact": bool(sim["tick_exact"]),
            }
        )
    return events


def replay_events(
    events: list[dict[str, Any]],
    *,
    start_utc: pd.Timestamp,
    lookback: int = 20,
    disp_mult: float = 0.50,
    max_chase: float = 1.00,
    align_setup: bool = True,
    london_ny_only: bool = False,
    session_start_utc: int | None = None,
    session_end_utc: int | None = None,
    min_ob_room_r: float | None = None,
    sl_cd_hours: float = 0.0,
    max_setup_stretch: float | None = None,
    max_box_width_atr: float | None = None,
) -> list[dict[str, Any]]:
    accepted: list[dict[str, Any]] = []
    in_pos_until: pd.Timestamp | None = None
    last_sl_by_side: dict[str, pd.Timestamp] = {}
    for ev in events:
        bc: pd.Timestamp = ev["bc"]
        if bc < start_utc:
            continue
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if align_setup and not ev["align_ok"]:
            continue
        if not in_session_window(
            ev["hour"],
            london_ny_only=london_ny_only,
            asia_weekend_only=False,
            weekday_utc=ev["weekday"],
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
        ):
            continue
        if ev["body_atr"] < disp_mult:
            continue
        lb_hit = ev["lb_info"].get(lookback)
        if lb_hit is None:
            continue
        chase_v, box_w = lb_hit
        if chase_v > max_chase:
            continue
        if max_box_width_atr is not None and box_w > max_box_width_atr:
            continue
        if max_setup_stretch is not None and ev["setup_stretch"] > max_setup_stretch:
            continue
        if min_ob_room_r is not None and ev["min_ob_room_r"] < min_ob_room_r:
            continue
        side = ev["side"]
        if sl_cd_hours > 0.0 and side in last_sl_by_side:
            if (bc - last_sl_by_side[side]).total_seconds() < sl_cd_hours * 3600.0:
                continue
        accepted.append(ev)
        in_pos_until = ev["exit_utc"]
        if ev["outcome"] == "SL":
            last_sl_by_side[side] = ev["exit_utc"]
    return accepted


def summarize(label: str, trs: list[dict[str, Any]], start_utc: pd.Timestamp, end_utc: pd.Timestamp) -> dict[str, Any]:
    closed = [t for t in trs if t["outcome"] != "OPEN"]
    if not closed:
        print(f"{label:50s} | n=  0", flush=True)
        return {"n": 0}
    r_arr = np.array([float(t["r_mult"]) for t in closed], dtype=np.float64)
    oc_list = [str(t["outcome"]) for t in closed]
    m = compute_vector_metrics(r_arr, oc_list)
    mid_utc = start_utc + (end_utc - start_utc) / 2
    h1_r = sum(float(t["r_mult"]) for t in closed if t["bc"] < mid_utc)
    h2_r = sum(float(t["r_mult"]) for t in closed if t["bc"] >= mid_utc)
    buy_r = sum(float(t["r_mult"]) for t in closed if t["side"] == "buy")
    sell_r = sum(float(t["r_mult"]) for t in closed if t["side"] == "sell")
    recs = [{"entry_utc": t["bc"].isoformat(), "outcome": t["outcome"]} for t in closed]
    drift = compute_rolling_sl_drift(recs, time_key="entry_utc", outcome_key="outcome", include_daily_series=False)
    print(
        f"{label:50s} | n={m['n']:3d} Net={m['net_r']:+6.2f}R PF={m['pf']:5.2f} WR={m['wr_pct']:4.1f}% DD={m['max_dd_r']:4.2f}R "
        f"| H1={h1_r:+6.2f} H2={h2_r:+6.2f} | B={buy_r:+5.2f}/S={sell_r:+5.2f} | {drift['drift_status']}",
        flush=True,
    )
    return m


def main() -> None:
    cfgs = {c.flow_id.upper(): c for c in resolve_effective_flow_configs(root_dir=ROOT)}
    b9_cfg = cfgs["B9"]
    all_tfs = ("1min", "3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h", "1d")
    print("Loading BTCUSDc frames and 17.2M ticks...", flush=True)
    raw_frames = load_merged_symbol_frames(
        "BTCUSDc",
        all_tfs,
        main_ohlcv_dir=ROOT / "data" / "ohlcv",
        tuning_ohlcv_dir=ROOT / "data" / "tuning" / "ohlcv",
    )
    start_1y = pd.Timestamp("2026-01-01T00:00:00Z")
    start_tick = pd.Timestamp("2026-08-15T00:00:00Z")
    end_utc = pd.Timestamp("2026-12-22T21:30:00Z")

    stream_1y = btlp.SymbolPriceStream("BTCUSDc", dict(raw_frames), start_1y, ROOT / "data" / "parquet_ticks")
    frames_1y = dict(raw_frames)
    btlp._merge_ohlcv_from_ticks(frames_1y, stream_1y, {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h"})
    news_wins = btlp._merge_archived_news_windows("BTCUSDc", btlp._precompute_news_windows_msc("BTCUSDc"))

    print("Precomputing 1-year candidate events...", flush=True)
    events_1y = precompute_candidate_events(b9_cfg, frames_1y, stream_1y, news_wins, start_1y)
    print(f"Precomputed {len(events_1y)} total candidate breakout bars across 2026.", flush=True)

    variants: list[tuple[str, dict[str, Any]]] = [
        ("0. BASELINE (Current B9)", {}),
        ("1a. max_chase=0.45", {"max_chase": 0.45}),
        ("1b. max_chase=0.55", {"max_chase": 0.55}),
        ("1c. max_chase=0.60", {"max_chase": 0.60}),
        ("1d. max_chase=0.65", {"max_chase": 0.65}),
        ("1e. max_chase=0.75", {"max_chase": 0.75}),
        ("2a. ob_room=0.60R", {"min_ob_room_r": 0.60}),
        ("2b. ob_room=0.80R", {"min_ob_room_r": 0.80}),
        ("2c. ob_room=0.90R", {"min_ob_room_r": 0.90}),
        ("2d. ob_room=1.00R", {"min_ob_room_r": 1.00}),
        ("2e. ob_room=1.20R", {"min_ob_room_r": 1.20}),
        ("3a. sl_cd=6h", {"sl_cd_hours": 6.0}),
        ("3b. sl_cd=8h", {"sl_cd_hours": 8.0}),
        ("3c. sl_cd=12h", {"sl_cd_hours": 12.0}),
        ("3d. sl_cd=16h", {"sl_cd_hours": 16.0}),
        ("4a. london_ny_only=True (06-21 UTC)", {"london_ny_only": True}),
        ("4b. session 06-20 UTC", {"session_start_utc": 6, "session_end_utc": 20}),
        ("4c. session 06-19 UTC", {"session_start_utc": 6, "session_end_utc": 19}),
        ("4d. session 07-21 UTC", {"session_start_utc": 7, "session_end_utc": 21}),
        ("5a. setup_stretch<=2.0", {"max_setup_stretch": 2.0}),
        ("5b. setup_stretch<=2.3", {"max_setup_stretch": 2.3}),
        ("5c. setup_stretch<=2.5", {"max_setup_stretch": 2.5}),
        ("5d. setup_stretch<=2.8", {"max_setup_stretch": 2.8}),
        ("6a. box_width<=3.6 ATR", {"max_box_width_atr": 3.6}),
        ("6b. box_width<=4.0 ATR", {"max_box_width_atr": 4.0}),
        ("6c. box_width<=4.2 ATR", {"max_box_width_atr": 4.2}),
        ("6d. box_width<=4.5 ATR", {"max_box_width_atr": 4.5}),
        ("6e. box_width<=4.8 ATR", {"max_box_width_atr": 4.8}),
        ("7a. lookback=16", {"lookback": 16}),
        ("7b. lookback=24", {"lookback": 24}),
        ("7c. lookback=28", {"lookback": 28}),
        ("7d. lookback=32", {"lookback": 32}),
        ("8a. disp_mult=0.55", {"disp_mult": 0.55}),
        ("8b. disp_mult=0.60", {"disp_mult": 0.60}),
        ("8c. disp_mult=0.65", {"disp_mult": 0.65}),
        ("9a. align_setup=False", {"align_setup": False}),
    ]

    print("\n=== WINDOW A: 100% TICK-EXACT (2026-08-15 -> 2026-12-22, 4.2 Months) ===", flush=True)
    for lbl, kw in variants:
        trs = replay_events(events_1y, start_utc=start_tick, **kw)
        summarize(lbl, trs, start_tick, end_utc)

    print("\n=== WINDOW OOS: BLIND JAN-AUG 2026 (2026-01-01 -> 2026-08-15, 7.5 Months Pure Out-of-Sample) ===", flush=True)
    for lbl, kw in variants:
        trs_all = replay_events(events_1y, start_utc=start_1y, **kw)
        trs_oos = [t for t in trs_all if t["bc"] < start_tick]
        summarize(lbl, trs_oos, start_1y, start_tick)

    print("\n=== WINDOW B: FULL 1-YEAR (2026-01-01 -> 2026-12-22, 12 Months) ===", flush=True)
    for lbl, kw in variants:
        trs = replay_events(events_1y, start_utc=start_1y, **kw)
        summarize(lbl, trs, start_1y, end_utc)


if __name__ == "__main__":
    main()

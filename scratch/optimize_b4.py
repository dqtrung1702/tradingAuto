import bisect
from datetime import datetime, timedelta, timezone
import math
from pathlib import Path
import sys
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import get_settings
from app.indicators import atr
from app.ohlcv_store import ParquetOHLCVStore
from app.smc_strategy import SMCZone, determine_structure_bias, find_order_blocks
import scripts.backtest_live_parity as blp


def run_b4_variant(
    sym: str,
    cfg: Any,
    frames: dict[str, pd.DataFrame],
    stream: blp.SymbolPriceStream,
    news_wins: list[tuple[int, int, str]],
    start_utc: pd.Timestamp,
    *,
    setup_tf_override: str | None = None,
    min_opp_ob_room_r: float | None = None,
    opp_ob_tfs: tuple[str, ...] = ("1h", "2h", "4h"),
    max_setup_e21_stretch_atr: float | None = None,
    min_body_ratio: float | None = None,
    max_macro_e21_overshoot_atr: float | None = None,
    min_stretch_atr: float | None = None,
) -> list[blp.SimTrade]:
    trig_tf = cfg.trigger_tf
    setup_tf = setup_tf_override or cfg.setup_tf
    macro_tf = cfg.macro_tf
    for tf in (trig_tf, setup_tf, macro_tf, "15min", *opp_ob_tfs):
        blp._ensure_tf_frame(frames, tf)

    t_raw = frames.get(trig_tf, pd.DataFrame())
    s_raw = frames.get(setup_tf, pd.DataFrame())
    m_raw = frames.get(macro_tf, pd.DataFrame())
    lookback = int(cfg.breakout_lookback)
    if len(t_raw) < lookback + 15 or len(s_raw) < 25 or len(m_raw) < 25:
        return []

    t_df = t_raw.sort_values("datetime").reset_index(drop=True)
    s_df = s_raw.sort_values("datetime").reset_index(drop=True)
    m_df = m_raw.sort_values("datetime").reset_index(drop=True)
    t_dt, s_dt, m_dt = blp.TIMEFRAMES[trig_tf], blp.TIMEFRAMES[setup_tf], blp.TIMEFRAMES[macro_tf]
    t_cls = pd.to_datetime(t_df["datetime"], utc=True) + t_dt
    s_cls = (pd.to_datetime(s_df["datetime"], utc=True) + s_dt).tolist()
    m_cls = (pd.to_datetime(m_df["datetime"], utc=True) + m_dt).tolist()
    t_cls_msc = (t_cls.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
    t_atr_s = atr(t_df, 14)
    f15_sorted, f15_msc = blp._prep_f15_momentum(frames, t_df, t_dt, t_cls_msc)
    f15_atr_msc, f15_atr_arr = blp._build_f15_atr_lookup(frames)

    s_close_arr = s_df["close"].to_numpy(dtype=np.float64)
    s_high_arr = s_df["high"].to_numpy(dtype=np.float64)
    s_low_arr = s_df["low"].to_numpy(dtype=np.float64)
    s_e21_arr = s_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    s_atr_arr = atr(s_df, 14).to_numpy(dtype=np.float64)
    m_e21_arr = m_df["close"].astype(float).ewm(span=21, adjust=False).mean().to_numpy(dtype=np.float64)
    m_atr_arr = atr(m_df, 14).to_numpy(dtype=np.float64)

    ob_frames: dict[str, tuple[pd.DataFrame, list[pd.Timestamp]]] = {}
    for tf_ob in opp_ob_tfs:
        raw_ob = frames.get(tf_ob, pd.DataFrame())
        if not raw_ob.empty and tf_ob in blp.TIMEFRAMES:
            df_ob = raw_ob.sort_values("datetime").reset_index(drop=True)
            cls_ob = (pd.to_datetime(df_ob["datetime"], utc=True) + blp.TIMEFRAMES[tf_ob]).tolist()
            ob_frames[tf_ob] = (df_ob, cls_ob)

    swing_left = int(cfg.swing_left)
    eff_macro_left = int(cfg.macro_swing_left or swing_left)
    disp_mult = float(cfg.displacement_mult)
    max_chase = float(cfg.max_chase_atr)
    buf_mult = float(cfg.buffer_atr_mult)
    primary_rr = float(cfg.primary_rr)
    eff_min_stretch = float(cfg.min_stretch_atr if min_stretch_atr is None else min_stretch_atr)
    eff_max_ov = cfg.max_macro_e21_overshoot_atr if max_macro_e21_overshoot_atr is None else max_macro_e21_overshoot_atr
    sl_tp_ov = {
        "buffer_cap_atr": cfg.buffer_cap_atr,
        "sl_min_dist": cfg.sl_min_dist,
        "sl_max_dist": cfg.sl_max_dist,
        "max_sl_atr": cfg.max_sl_atr,
        "max_sl_chase_atr": cfg.max_sl_chase_atr,
        "tp_floor_override": cfg.tp_floor,
        "tp_ceiling_override": cfg.tp_ceiling,
    }

    i0 = max(lookback + 10, int(t_cls.searchsorted(start_utc)))
    trades: list[blp.SimTrade] = []
    in_pos_until: pd.Timestamp | None = None
    cached_m: tuple[int, str | None] = (-1, None)
    cached_s: tuple[int, str | None] = (-1, None)

    for i in range(i0, len(t_df)):
        bc = t_cls.iloc[i]
        if in_pos_until is not None and bc <= in_pos_until:
            continue
        if (not blp.in_session_window(
            int(bc.hour),
            london_ny_only=cfg.london_ny_only,
            session_start_utc=cfg.session_start_utc,
            session_end_utc=cfg.session_end_utc,
        )) or blp._in_rollover(bc):
            continue
        if bool(cfg.live_mode) and blp._check_pit_news_blackout(sym, bc, news_wins):
            continue
        cur_atr = float(t_atr_s.iloc[i])
        if not math.isfinite(cur_atr) or cur_atr <= 0:
            continue
        row = t_df.iloc[i]
        o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
        body = abs(c - o)
        if body < disp_mult * cur_atr:
            continue
        if min_body_ratio is not None:
            rng = h - l
            if rng <= 0 or (body / rng) < min_body_ratio:
                continue

        idx_s = bisect.bisect_right(s_cls, bc)
        idx_m = bisect.bisect_right(m_cls, bc)
        if idx_s < 25 or idx_m < 25:
            continue
        if cached_s[0] != idx_s:
            cached_s = (idx_s, determine_structure_bias(s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True), left=swing_left))
        side = cached_s[1]
        if side is None:
            continue
        if cached_m[0] != idx_m:
            cached_m = (idx_m, determine_structure_bias(m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True), left=eff_macro_left))
        if cached_m[1] == side:
            continue

        s_c = float(s_close_arr[idx_s - 1])
        s_e21 = float(s_e21_arr[idx_s - 1])
        if (side == "buy" and s_c <= s_e21) or (side == "sell" and s_c >= s_e21):
            continue

        if max_setup_e21_stretch_atr is not None:
            s_a = float(s_atr_arr[idx_s - 1])
            if not math.isfinite(s_a) or s_a <= 0:
                continue
            s_stretch = ((s_c - s_e21) / s_a) if side == "buy" else ((s_e21 - s_c) / s_a)
            if s_stretch > max_setup_e21_stretch_atr:
                continue

        if eff_min_stretch > 0.0 or eff_max_ov is not None:
            m_a = float(m_atr_arr[idx_m - 1])
            m_e = float(m_e21_arr[idx_m - 1])
            if not math.isfinite(m_a) or m_a <= 0:
                continue
            if eff_min_stretch > 0.0:
                if side == "buy":
                    stretch = (m_e - float(np.min(s_low_arr[max(0, idx_s - 24) : idx_s]))) / m_a
                else:
                    stretch = (float(np.max(s_high_arr[max(0, idx_s - 24) : idx_s])) - m_e) / m_a
                if stretch < eff_min_stretch:
                    continue
            if eff_max_ov is not None:
                ov_e21 = ((c - m_e) / m_a) if side == "buy" else ((m_e - c) / m_a)
                if ov_e21 > float(eff_max_ov):
                    continue

        win = t_df.iloc[i - lookback : i]
        hi_box, lo_box = float(win["high"].max()), float(win["low"].min())
        prev_c = float(t_df.iloc[i - 1]["close"])
        ok = (
            (side == "buy" and prev_c <= hi_box and c > hi_box and (c - hi_box) <= max_chase * cur_atr)
            or (side == "sell" and prev_c >= lo_box and c < lo_box and (lo_box - c) <= max_chase * cur_atr)
        )
        if not ok:
            continue

        m_sub = m_df.iloc[max(0, idx_m - 80) : idx_m].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, idx_s - 80) : idx_s].reset_index(drop=True)
        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        z = SMCZone(lower=l, upper=h, side=side, kind="range_breakout", formed_at=bc)
        entry, fill_msc, _ = stream.resolve_entry(side, bc, c)
        reg_atr15 = blp._lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, sym, entry)
        sl_tp = blp._compute_live_sl_tp(
            sym, cfg.flow_id, side, entry, z, t_sub, s_sub, m_sub,
            trig_tf=trig_tf, setup_tf=setup_tf, macro_tf=macro_tf,
            swing_left=swing_left, buf_mult=buf_mult, primary_rr=primary_rr,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15,
            **sl_tp_ov,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp

        if min_opp_ob_room_r is not None and risk > 0:
            opp_side = "buy" if side == "sell" else "sell"
            blocked = False
            for tf_ob, (df_ob, cls_ob) in ob_frames.items():
                idx_ob = bisect.bisect_right(cls_ob, bc)
                if idx_ob < 25:
                    continue
                sub_ob = df_ob.iloc[max(0, idx_ob - 61) : idx_ob].reset_index(drop=True)
                for ob_z in find_order_blocks(sub_ob, opp_side, left=2):
                    edge_px = float(ob_z.upper) if side == "sell" else float(ob_z.lower)
                    dist_px = (entry - edge_px) if side == "sell" else (edge_px - entry)
                    if 0.0 < dist_px < min_opp_ob_room_r * risk:
                        blocked = True
                        break
                if blocked:
                    break
            if blocked:
                continue

        vol = blp._estimate_position_volume(sym, side, entry, sl, live_cent_mode=bool(cfg.live_mode))
        opp_walls = blp._opposing_macro_walls(sym, side, s_sub)
        sim = blp._sim_forward_live_parity(
            sym, stream, fill_msc, side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=news_wins if bool(cfg.live_mode) else [],
        )
        trades.append(
            blp.SimTrade(
                flow_id=cfg.flow_id, symbol=sym, side=side, entry_utc=bc, exit_utc=sim["exit_utc"],
                entry=entry, sl=sl, tp=tp, risk=risk, outcome=sim["outcome"], r_mult=sim["r_mult"],
                note=f"v_bo_{lookback}", tick_exact=sim["tick_exact"], exit_px=sim["exit_px"], volume=vol,
                final_sl=sim["final_sl"], final_tp=sim["final_tp"], lifecycle_note=sim["lifecycle_note"],
            )
        )
        in_pos_until = sim["exit_utc"]
    return trades


def summarize(label: str, trs: list[blp.SimTrade], base_map: dict[pd.Timestamp, blp.SimTrade] | None = None) -> None:
    cl = [t for t in trs if t.outcome != "OPEN"]
    n = len(cl)
    net = sum(t.r_mult for t in cl)
    gw = sum(t.r_mult for t in cl if t.r_mult > 0)
    gl = abs(sum(t.r_mult for t in cl if t.r_mult < 0))
    pf = (gw / gl) if gl > 1e-6 else (99.0 if gw > 0 else 0.0)
    wr = (sum(1 for t in cl if t.r_mult > 0.1) / n * 100.0) if n else 0.0
    sl_cnt = sum(1 for t in cl if t.outcome == "SL")
    eq = pk = dd = 0.0
    for t in cl:
        eq += t.r_mult
        pk = max(pk, eq)
        dd = max(dd, pk - eq)
    mid = n // 2
    h1 = sum(t.r_mult for t in cl[:mid])
    h2 = sum(t.r_mult for t in cl[mid:])
    rej_txt = ""
    if base_map is not None:
        cur_keys = {t.entry_utc for t in cl}
        rej = [t for k, t in base_map.items() if k not in cur_keys]
        rej_r = sum(t.r_mult for t in rej)
        saved_sl = sum(1 for t in rej if t.outcome == "SL")
        clipped_win = sum(1 for t in rej if t.r_mult > 0.1)
        rej_txt = f" | Rej={len(rej)} (Net={rej_r:+.2f}R, SavedSL={saved_sl}, ClipWin={clipped_win})"
    print(f"{label:38s} | n={n:2d} SL={sl_cnt:2d} | WR={wr:5.1f}% PF={pf:4.2f} Net={net:+6.2f}R DD={dd:4.2f}R | H1={h1:+5.2f}R H2={h2:+5.2f}R{rej_txt}")


def main() -> None:
    sym = "BTCUSDc"
    settings = get_settings()
    store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    parquet_dir = ROOT / settings.parquet_dir
    start_utc = pd.Timestamp(datetime.now(timezone.utc) - timedelta(days=180))
    all_tfs = ("3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "2h", "3h", "4h")
    frames: dict[str, pd.DataFrame] = {}
    for tf in all_tfs:
        df_main = store.load_frame(tf, sym)
        df_tune = tuning_store.load_frame(tf, sym)
        if not df_main.empty and not df_tune.empty:
            m_df = pd.concat(
                [df_tune.assign(datetime=pd.to_datetime(df_tune["datetime"], utc=True)), df_main.assign(datetime=pd.to_datetime(df_main["datetime"], utc=True))],
                ignore_index=True,
            )
            frames[tf] = m_df.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)
        elif not df_main.empty:
            frames[tf] = df_main
        else:
            frames[tf] = df_tune
    stream = blp.SymbolPriceStream(sym, frames, start_utc, parquet_dir)
    blp._merge_ohlcv_from_ticks(frames, stream, set(all_tfs))
    news_wins = blp._merge_archived_news_windows(sym, blp._precompute_news_windows_msc(sym))

    cfgs = {c.flow_id: c for c in blp._load_experimental_configs()}
    b4 = cfgs["B4"]

    base = run_b4_variant(sym, b4, frames, stream, news_wins, start_utc)
    base_map = {t.entry_utc: t for t in base if t.outcome != "OPEN"}
    summarize(f"BASELINE ({b4.trigger_tf}/{b4.setup_tf}/{b4.macro_tf})", base)

    t1h = run_b4_variant(sym, b4, frames, stream, news_wins, start_utc, setup_tf_override="1h")
    summarize("SETUP_TF = 1h (15min/1h/4h)", t1h)

    print("\n--- H1: Opposing HTF OB Room (1h/2h/4h) ---")
    for r in (0.6, 0.8, 1.0, 1.2, 1.4):
        trs = run_b4_variant(sym, b4, frames, stream, news_wins, start_utc, min_opp_ob_room_r=r, opp_ob_tfs=("1h", "2h", "4h"))
        summarize(f"opp_ob_room_r >= {r:.1f} (1h/2h/4h)", trs, base_map)

    print("\n--- H1b: Opposing HTF OB Room (1h/4h only) ---")
    for r in (0.6, 0.8, 1.0, 1.2, 1.4):
        trs = run_b4_variant(sym, b4, frames, stream, news_wins, start_utc, min_opp_ob_room_r=r, opp_ob_tfs=("1h", "4h"))
        summarize(f"opp_ob_room_r >= {r:.1f} (1h/4h)", trs, base_map)

    print("\n--- H2: Max Setup EMA21 Stretch ATR ---")
    for s in (0.8, 1.0, 1.2, 1.5, 1.8):
        trs = run_b4_variant(sym, b4, frames, stream, news_wins, start_utc, max_setup_e21_stretch_atr=s)
        summarize(f"max_setup_e21_stretch <= {s:.1f}x", trs, base_map)

    print("\n--- H3: Trigger Min Body Ratio ---")
    for b in (0.45, 0.55, 0.65):
        trs = run_b4_variant(sym, b4, frames, stream, news_wins, start_utc, min_body_ratio=b)
        summarize(f"min_body_ratio >= {b:.2f}", trs, base_map)

    print("\n--- H4: Max Macro EMA21 Overshoot ATR ---")
    for ov in (0.25, 0.40, 0.55, 0.75, 1.0):
        trs = run_b4_variant(sym, b4, frames, stream, news_wins, start_utc, max_macro_e21_overshoot_atr=ov)
        summarize(f"max_macro_e21_overshoot <= {ov:.2f}x", trs, base_map)

    print("\n--- H5: Min Stretch ATR ---")
    for st in (0.6, 0.8, 1.0, 1.2, 1.5):
        trs = run_b4_variant(sym, b4, frames, stream, news_wins, start_utc, min_stretch_atr=st)
        summarize(f"min_stretch_atr >= {st:.1f}x", trs, base_map)


if __name__ == "__main__":
    main()

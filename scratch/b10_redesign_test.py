import bisect
import math
import sys
from pathlib import Path
import numpy as np
import pandas as pd

sys.path.insert(0, ".")
from app.config import get_settings
from app.indicators import adx, atr, ema
from app.ohlcv_store import ParquetOHLCVStore
from app.smc_strategy import (
    confirmed_swings,
    find_unbroken_order_blocks,
    has_mss_displacement,
)
from scripts.backtest_live_parity import (
    TIMEFRAMES,
    SymbolPriceStream,
    _build_f15_atr_lookup,
    _compute_live_sl_tp,
    _estimate_position_volume,
    _in_rollover,
    _lookup_causal_regime_atr15,
    _merge_ohlcv_from_ticks,
    _opposing_macro_walls,
    _passes_market_context_gate,
    _prep_f15_momentum,
    _sim_forward_live_parity,
)
from app.smc_strategy import SMCZone

ROOT = Path(".")
settings = get_settings()
store = ParquetOHLCVStore(str(ROOT / settings.ohlcv_dir))
tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
parquet_dir = ROOT / settings.parquet_dir

all_tfs = ("15min", "1h", "4h", "1d")
frames = {}
for tf in all_tfs:
    df_m = store.load_frame(tf, "BTCUSDc")
    df_t = tuning_store.load_frame(tf, "BTCUSDc")
    if not df_m.empty and not df_t.empty:
        frames[tf] = pd.concat([df_t, df_m], ignore_index=True).drop_duplicates(subset=["datetime"]).sort_values("datetime").reset_index(drop=True)
    else:
        frames[tf] = df_m if not df_m.empty else df_t

start_utc = pd.Timestamp("2026-08-15 00:00:00+00:00")
mid_utc = pd.Timestamp("2026-10-18 07:30:00+00:00")
stream = SymbolPriceStream("BTCUSDc", frames, start_utc, parquet_dir)
_merge_ohlcv_from_ticks(frames, stream, set(all_tfs))

t_df = frames["15min"].sort_values("datetime").reset_index(drop=True)
s_df = frames["1h"].sort_values("datetime").reset_index(drop=True)
m_df = frames["4h"].sort_values("datetime").reset_index(drop=True)
d1_df = frames["1d"].sort_values("datetime").reset_index(drop=True)

t_close = pd.to_datetime(t_df["datetime"], utc=True) + TIMEFRAMES["15min"]
t_cls_msc = (t_close.astype("int64") // 1_000_000).to_numpy(dtype=np.int64)
f15_sorted, f15_msc = _prep_f15_momentum(frames, t_df, TIMEFRAMES["15min"], t_cls_msc)
f15_atr_msc, f15_atr_arr = _build_f15_atr_lookup(frames)

s_close = pd.to_datetime(s_df["datetime"], utc=True) + TIMEFRAMES["1h"]
m_close = pd.to_datetime(m_df["datetime"], utc=True) + TIMEFRAMES["4h"]
d1_close = pd.to_datetime(d1_df["datetime"], utc=True) + TIMEFRAMES["1d"]

h1_gate_cls = s_close.tolist()
h4_gate_cls = m_close.tolist()

sl_tp_ov = {
    "buffer_cap_atr": 0.95,
    "sl_min_dist": 400.0,
    "sl_max_dist": 1100.0,
    "max_sl_atr": 3.2,
    "max_sl_chase_atr": 4.5,
}

def eval_redesign_signal(t_sub, s_sub, m_sub, d1_sub, *, require_sweep: bool, require_mss: bool, mss_disp: float = 0.35):
    if len(t_sub) < 30 or len(s_sub) < 30 or len(m_sub) < 30:
        return None, None
    m_adx = float(adx(m_sub, 14).iloc[-1])
    s_adx = float(adx(s_sub, 14).iloc[-1])
    if not math.isfinite(m_adx) or m_adx > 25.0:
        return None, None
    if math.isfinite(s_adx) and s_adx > 32.0:
        return None, None

    s_c = s_sub["close"].astype(float)
    s_e21 = float(ema(s_c, 21).iloc[-1])
    s_atr = float(atr(s_sub, 14).iloc[-1])
    s_ma = float(s_c.rolling(20).mean().iloc[-1])
    s_sd = float(s_c.rolling(20).std().iloc[-1])
    if not (math.isfinite(s_e21) and math.isfinite(s_atr) and s_atr > 0 and math.isfinite(s_ma) and math.isfinite(s_sd)):
        return None, None
    bb_up = s_ma + 2.0 * s_sd
    bb_lo = s_ma - 2.0 * s_sd

    cur_atr = float(atr(t_sub, 14).iloc[-1])
    if not math.isfinite(cur_atr) or cur_atr <= 0:
        return None, None

    recent_hi = float(t_sub["high"].tail(8).max())
    recent_lo = float(t_sub["low"].tail(8).min())
    stretch_up = (recent_hi - s_e21) / s_atr
    stretch_dn = (s_e21 - recent_lo) / s_atr

    row = t_sub.iloc[-1]
    prev = t_sub.iloc[-2]
    o, h, l, c = float(row["open"]), float(row["high"]), float(row["low"]), float(row["close"])
    po, ph, pl, pc = float(prev["open"]), float(prev["high"]), float(prev["low"]), float(prev["close"])

    swings = confirmed_swings(t_sub.iloc[:-1], left=2, right=2)
    hi_sw = [sw.price for sw in swings if sw.kind == "high" and sw.index < len(t_sub) - 5]
    lo_sw = [sw.price for sw in swings if sw.kind == "low" and sw.index < len(t_sub) - 5]

    side = None
    if stretch_up >= 1.2 and recent_hi >= bb_up and c < bb_up and c < o:
        sweep_ok = True
        if require_sweep:
            sweep_ok = bool(hi_sw) and recent_hi > hi_sw[-1]
        mss_ok = True
        if require_mss:
            mss_ok = has_mss_displacement(t_sub, "sell", displacement_atr=mss_disp, swing_window=1)
        if sweep_ok and mss_ok:
            side = "sell"
    elif stretch_dn >= 1.2 and recent_lo <= bb_lo and c > bb_lo and c > o:
        sweep_ok = True
        if require_sweep:
            sweep_ok = bool(lo_sw) and recent_lo < lo_sw[-1]
        mss_ok = True
        if require_mss:
            mss_ok = has_mss_displacement(t_sub, "buy", displacement_atr=mss_disp, swing_window=1)
        if sweep_ok and mss_ok:
            side = "buy"

    if side is None:
        return None, None

    if d1_sub is not None and len(d1_sub) >= 25:
        d_adx = float(adx(d1_sub, 14).iloc[-1])
        d_c = float(d1_sub["close"].astype(float).iloc[-1])
        d_e21 = float(ema(d1_sub["close"].astype(float), 21).iloc[-1])
        if math.isfinite(d_adx) and d_adx > 25.0:
            if side == "buy" and d_c < d_e21:
                return None, None
            if side == "sell" and d_c > d_e21:
                return None, None

    room = (c - s_e21) if side == "sell" else (s_e21 - c)
    if room < 1.2 * cur_atr:
        return None, None

    z = SMCZone(
        lower=min(l, pl) if side == "buy" else min(o, c),
        upper=max(o, c) if side == "buy" else max(h, ph),
        side=side,
        kind="range_mean_reversion",
        formed_at=row["datetime"],
    )
    return side, z

def run_variant(label, *, asia_wknd: bool, require_sweep: bool, require_mss: bool, mss_disp: float, min_ob_r: float | None, cooldown_h: float):
    trades = []
    in_pos_until = pd.Timestamp.min.tz_localize("UTC")
    last_sl_by_side = {}
    s_idx = m_idx = d_idx = 0
    for i in range(60, len(t_df)):
        bc = t_close.iloc[i]
        if bc < start_utc or bc <= in_pos_until:
            continue
        if _in_rollover(bc):
            continue
        if asia_wknd:
            hr = int(bc.hour)
            is_wknd = bc.weekday() >= 5
            is_asia = (hr >= 22 or hr < 7)
            if not (is_wknd or is_asia):
                continue

        while s_idx < len(s_close) and s_close.iloc[s_idx] <= bc:
            s_idx += 1
        while m_idx < len(m_close) and m_close.iloc[m_idx] <= bc:
            m_idx += 1
        while d_idx < len(d1_close) and d1_close.iloc[d_idx] <= bc:
            d_idx += 1
        if s_idx < 30 or m_idx < 30:
            continue

        t_sub = t_df.iloc[max(0, i - 119) : i + 1].reset_index(drop=True)
        s_sub = s_df.iloc[max(0, s_idx - 120) : s_idx].reset_index(drop=True)
        m_sub = m_df.iloc[max(0, m_idx - 80) : m_idx].reset_index(drop=True)
        d1_sub = d1_df.iloc[max(0, d_idx - 60) : d_idx].reset_index(drop=True) if d_idx > 0 else None

        side, z = eval_redesign_signal(t_sub, s_sub, m_sub, d1_sub, require_sweep=require_sweep, require_mss=require_mss, mss_disp=mss_disp)
        if side is None:
            continue

        if cooldown_h > 0 and side in last_sl_by_side:
            if (bc - last_sl_by_side[side]).total_seconds() < cooldown_h * 3600.0:
                continue

        c = float(t_sub.iloc[-1]["close"])
        entry, fill_msc, _ = stream.resolve_entry(side, bc, c)
        reg_atr15 = _lookup_causal_regime_atr15(bc, f15_atr_msc, f15_atr_arr, "BTCUSDc", entry)
        sl_tp = _compute_live_sl_tp(
            "BTCUSDc", "B10", side, entry, z, t_sub, s_sub, m_sub,
            trig_tf="15min", setup_tf="1h", macro_tf="4h",
            swing_left=3, buf_mult=0.75, primary_rr=1.40,
            use_select_target=False, adjust_tp_barriers=True,
            regime_atr_15m=reg_atr15, **sl_tp_ov,
        )
        if sl_tp is None:
            continue
        sl, tp, risk = sl_tp

        if min_ob_r is not None and min_ob_r > 0 and risk > 0:
            opp_s = "buy" if side == "sell" else "sell"
            ob_blocked = False
            for df_gh, cls_gh in ((s_df, h1_gate_cls), (m_df, h4_gate_cls)):
                ix_h = bisect.bisect_right(cls_gh, bc) - 1
                if ix_h < 25:
                    continue
                sub_gh = df_gh.iloc[max(0, ix_h - 60) : ix_h + 1].reset_index(drop=True)
                for ob_z in find_unbroken_order_blocks(sub_gh, opp_s, left=2):
                    edge_px = float(ob_z.upper) if side == "sell" else float(ob_z.lower)
                    dist_px = (entry - edge_px) if side == "sell" else (edge_px - entry)
                    if 0.0 < dist_px < min_ob_r * risk:
                        ob_blocked = True
                        break
                if ob_blocked:
                    break
            if ob_blocked:
                continue

        m_ctx = m_df.iloc[max(0, m_idx - 320) : m_idx].reset_index(drop=True)
        if not _passes_market_context_gate(
            t_sub, s_sub, m_ctx,
            poi_kind="range_mean_reversion", side=side,
            trig_tf="15min", setup_tf="1h", macro_tf="4h", swing_left=3,
        ):
            continue

        vol = _estimate_position_volume("BTCUSDc", side, entry, sl, live_cent_mode=False)
        opp_walls = _opposing_macro_walls("BTCUSDc", side, s_sub)
        sim = _sim_forward_live_parity(
            "BTCUSDc", stream, fill_msc, side, entry, sl, tp, risk, vol,
            momentum_df=f15_sorted, momentum_close_msc=f15_msc,
            opposing_walls=opp_walls, news_windows_msc=[],
        )
        trades.append((bc, side, sim["outcome"], sim["r_mult"]))
        in_pos_until = sim["exit_utc"]
        if sim["outcome"] == "SL":
            last_sl_by_side[side] = sim["exit_utc"]

    n = len(trades)
    if n == 0:
        print(f"{label:38s} | n= 0")
        return
    net = sum(r for _, _, _, r in trades)
    gp = sum(r for _, _, _, r in trades if r > 0)
    gl = abs(sum(r for _, _, _, r in trades if r < 0))
    pf = gp / gl if gl > 0 else 99.0
    wr = sum(1 for _, _, _, r in trades if r > 0) / n * 100.0
    h1 = sum(r for bc, _, _, r in trades if bc < mid_utc)
    h2 = sum(r for bc, _, _, r in trades if bc >= mid_utc)
    eq = pk = mdd = 0.0
    for _, _, _, r in trades:
        eq += r
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    print(f"{label:38s} | n={n:2d} | Net={net:+6.2f}R | PF={pf:4.2f} | WR={wr:5.1f}% | MDD={mdd:5.2f}R | H1={h1:+6.2f}R | H2={h2:+6.2f}R")

variants = [
    ("1. Sweep+MSS(0.35) only (24/7)", dict(asia_wknd=False, require_sweep=True, require_mss=True, mss_disp=0.35, min_ob_r=None, cooldown_h=0.0)),
    ("2. Sweep+MSS(0.35) + OB>=1.0R", dict(asia_wknd=False, require_sweep=True, require_mss=True, mss_disp=0.35, min_ob_r=1.0, cooldown_h=0.0)),
    ("3. Sweep+MSS(0.35) + OB>=1.0R + CD12h", dict(asia_wknd=False, require_sweep=True, require_mss=True, mss_disp=0.35, min_ob_r=1.0, cooldown_h=12.0)),
    ("4. Asia/Wknd + Sweep+MSS + OB>=1.0R", dict(asia_wknd=True, require_sweep=True, require_mss=True, mss_disp=0.35, min_ob_r=1.0, cooldown_h=0.0)),
    ("5. Asia/Wknd + Full(CD12h)", dict(asia_wknd=True, require_sweep=True, require_mss=True, mss_disp=0.35, min_ob_r=1.0, cooldown_h=12.0)),
    ("6. Asia/Wknd + Full(CD24h)", dict(asia_wknd=True, require_sweep=True, require_mss=True, mss_disp=0.35, min_ob_r=1.0, cooldown_h=24.0)),
    ("7. Asia/Wknd + MSS(0.25) + OB + CD12h", dict(asia_wknd=True, require_sweep=True, require_mss=True, mss_disp=0.25, min_ob_r=1.0, cooldown_h=12.0)),
    ("8. Asia/Wknd + Sweep only + OB + CD12h", dict(asia_wknd=True, require_sweep=True, require_mss=False, mss_disp=0.0, min_ob_r=1.0, cooldown_h=12.0)),
]

for lbl, kw in variants:
    run_variant(lbl, **kw)

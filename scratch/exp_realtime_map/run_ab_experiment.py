from __future__ import annotations

import bisect
from datetime import timezone
import json
from pathlib import Path
import shutil
import sys
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import liquidity_context as lc
from app import map_plan_archive as mpa
from app.config import get_settings
from app.configs import (
    LIVE_SYMBOLS,
    REGIME_ATR_WINDOW_BARS_15M,
    compute_regime_scale_factor,
    get_plan_profile,
    get_risk_profile,
    is_crypto_24_7,
)
from app.indicators import atr
from app.ohlcv_store import ParquetOHLCVStore
from app.smc_strategy import (
    LiquidityPool,
    confirmed_swings,
    determine_structure_bias,
    find_fvgs,
    find_order_blocks,
)
from scripts.build_daily_liquidity_map import (
    _cluster_key_levels,
    _round_price,
    _to_utc,
    extract_symbol_map,
    required_tf_counts_for_symbol,
)

EXP_DIR = ROOT / "scratch" / "exp_realtime_map"

TF_DELTAS: dict[str, pd.Timedelta] = {
    "15min": pd.Timedelta(minutes=15),
    "45min": pd.Timedelta(minutes=45),
    "1h": pd.Timedelta(hours=1),
    "3h": pd.Timedelta(hours=3),
    "4h": pd.Timedelta(hours=4),
    "1d": pd.Timedelta(days=1),
    "1w": pd.Timedelta(days=7),
}


def synthesize_htf_causal(frames: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    out = dict(frames)
    base = _to_utc(out.get("1h", pd.DataFrame()))
    if base.empty:
        base = _to_utc(out.get("4h", pd.DataFrame()))
    if base.empty:
        return out
    indexed = base.set_index("datetime")
    agg: dict[str, str] = {"open": "first", "high": "max", "low": "min", "close": "last"}
    if "volume" in indexed.columns:
        agg["volume"] = "sum"
    if _to_utc(out.get("3h", pd.DataFrame())).empty:
        out["3h"] = indexed.resample("3h", label="left", closed="left").agg(agg).dropna(subset=["close"]).reset_index()
    if _to_utc(out.get("4h", pd.DataFrame())).empty:
        out["4h"] = indexed.resample("4h", label="left", closed="left").agg(agg).dropna(subset=["close"]).reset_index()
    if len(_to_utc(out.get("1d", pd.DataFrame()))) < 5:
        out["1d"] = indexed.resample("1D", label="left", closed="left").agg(agg).dropna(subset=["close"]).reset_index()
    if len(_to_utc(out.get("1w", pd.DataFrame()))) < 2:
        out["1w"] = indexed.resample("W-SUN", label="left", closed="left").agg(agg).dropna(subset=["close"]).reset_index()
    return out


def filter_closed_at(df: pd.DataFrame, tf: str, as_of: pd.Timestamp) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    dt = df["datetime"]
    if tf == "1M":
        ym = dt.dt.year * 12 + dt.dt.month
        cur_ym = as_of.year * 12 + as_of.month
        return df[ym < cur_ym].reset_index(drop=True)
    delta = TF_DELTAS[tf]
    return df[dt + delta <= as_of].reset_index(drop=True)


def extract_symbol_map_causal(
    symbol: str,
    closed_frames: dict[str, pd.DataFrame],
    as_of: pd.Timestamp,
) -> dict[str, Any]:
    prof = get_plan_profile(symbol)
    df_1d = closed_frames.get("1d", pd.DataFrame())
    df_1w = closed_frames.get("1w", pd.DataFrame())
    df_1m = closed_frames.get("1M", pd.DataFrame())
    df_4h = closed_frames.get("4h", pd.DataFrame())
    df_3h = closed_frames.get("3h", pd.DataFrame())
    df_1h = closed_frames.get("1h", pd.DataFrame())
    df_45m = closed_frames.get("45min", pd.DataFrame())
    df_15m = closed_frames.get("15min", pd.DataFrame())

    tf_lookup: dict[str, pd.DataFrame] = {
        "15min": df_15m,
        "45min": df_45m,
        "1h": df_1h,
        "3h": df_3h,
        "4h": df_4h,
        "1d": df_1d,
    }

    price_src = df_15m if not df_15m.empty else (df_45m if not df_45m.empty else (df_1h if not df_1h.empty else df_4h))
    ref_df = df_1h if not df_1h.empty else (df_4h if not df_4h.empty else df_1d)
    if ref_df.empty or price_src.empty:
        return {"symbol": symbol, "status": "missing_data", "key_levels": [], "avoid_zones": []}

    last_price = float(price_src["close"].iloc[-1])
    closed_check = ref_df

    def intact_since(price: float, side: str, formed_at: pd.Timestamp) -> bool:
        sub = closed_check[closed_check["datetime"] > formed_at]
        if sub.empty:
            return True
        if side == "sell":
            return not (sub["close"] > price).any()
        return not (sub["close"] < price).any()

    key_levels: list[dict[str, Any]] = []

    if len(df_1m) >= 1:
        prev_m = df_1m.iloc[-1]
        m_dt = pd.Timestamp(prev_m["datetime"])
        pmh, pml = float(prev_m["high"]), float(prev_m["low"])
        if intact_since(pmh, "sell", m_dt):
            key_levels.append({
                "kind": "pmh", "side": "sell", "price": _round_price(symbol, pmh),
                "source_tf": "1M", "base_score": 3.4, "formed_at": m_dt.isoformat(),
                "label": f"PMH Đỉnh Tháng Trước ({_round_price(symbol, pmh):g})",
            })
        if intact_since(pml, "buy", m_dt):
            key_levels.append({
                "kind": "pml", "side": "buy", "price": _round_price(symbol, pml),
                "source_tf": "1M", "base_score": 3.4, "formed_at": m_dt.isoformat(),
                "label": f"PML Đáy Tháng Trước ({_round_price(symbol, pml):g})",
            })

    if len(df_1w) >= 1:
        prev_w = df_1w.iloc[-1]
        w_dt = pd.Timestamp(prev_w["datetime"])
        pwh, pwl = float(prev_w["high"]), float(prev_w["low"])
        if intact_since(pwh, "sell", w_dt):
            key_levels.append({
                "kind": "pwh", "side": "sell", "price": _round_price(symbol, pwh),
                "source_tf": "1w", "base_score": 3.2, "formed_at": w_dt.isoformat(),
                "label": f"PWH Đỉnh Tuần Trước ({_round_price(symbol, pwh):g})",
            })
        if intact_since(pwl, "buy", w_dt):
            key_levels.append({
                "kind": "pwl", "side": "buy", "price": _round_price(symbol, pwl),
                "source_tf": "1w", "base_score": 3.2, "formed_at": w_dt.isoformat(),
                "label": f"PWL Đáy Tuần Trước ({_round_price(symbol, pwl):g})",
            })

    if len(df_1d) >= 10:
        d1_closed = df_1d.tail(60).reset_index(drop=True)
        d1_atr_s = atr(d1_closed, 14)
        d1_atr = float(d1_atr_s.iloc[-1]) if not d1_atr_s.empty and pd.notna(d1_atr_s.iloc[-1]) else 0.0

        for k in range(len(d1_closed) - 1, -1, -1):
            row_d = d1_closed.iloc[k]
            if float(row_d["high"]) > float(row_d["low"]):
                d_dt = pd.Timestamp(row_d["datetime"])
                pdh, pdl = float(row_d["high"]), float(row_d["low"])
                if intact_since(pdh, "sell", d_dt):
                    key_levels.append({
                        "kind": "pdh", "side": "sell", "price": _round_price(symbol, pdh),
                        "source_tf": "1d", "base_score": 3.0, "formed_at": d_dt.isoformat(),
                        "label": f"PDH Đỉnh Ngày Trước ({_round_price(symbol, pdh):g})",
                    })
                if intact_since(pdl, "buy", d_dt):
                    key_levels.append({
                        "kind": "pdl", "side": "buy", "price": _round_price(symbol, pdl),
                        "source_tf": "1d", "base_score": 3.0, "formed_at": d_dt.isoformat(),
                        "label": f"PDL Đáy Ngày Trước ({_round_price(symbol, pdl):g})",
                    })
                break

        for sw in confirmed_swings(d1_closed, left=2, right=2):
            sw_dt = pd.Timestamp(d1_closed.iloc[sw.index]["datetime"])
            side = "sell" if sw.kind == "high" else "buy"
            if not intact_since(sw.price, side, sw_dt):
                continue
            if d1_atr > 0 and abs(sw.price - last_price) > 4.0 * d1_atr:
                continue
            key_levels.append({
                "kind": f"d1_{sw.kind}", "side": side, "price": _round_price(symbol, sw.price),
                "source_tf": "1d", "base_score": 3.2, "formed_at": sw_dt.isoformat(),
                "label": f"D1 Swing {'High' if sw.kind == 'high' else 'Low'} ({_round_price(symbol, sw.price):g})",
            })

        for side_z in ("buy", "sell"):
            zones_d1 = find_order_blocks(d1_closed, side_z, left=2) + find_fvgs(d1_closed, side_z)
            for z in zones_d1[-6:]:
                z_dt = pd.Timestamp(z.formed_at)
                edge = z.upper if side_z == "buy" else z.lower
                after_z = d1_closed[d1_closed["datetime"] > z_dt]
                if not after_z.empty:
                    if side_z == "buy" and (after_z["close"] < z.lower).any():
                        continue
                    if side_z == "sell" and (after_z["close"] > z.upper).any():
                        continue
                if d1_atr > 0 and abs(edge - last_price) > 3.0 * d1_atr:
                    continue
                if (side_z == "buy" and edge < last_price) or (side_z == "sell" and edge > last_price):
                    key_levels.append({
                        "kind": f"d1_{z.kind}", "side": side_z, "price": _round_price(symbol, edge),
                        "source_tf": "1d", "base_score": 3.1, "formed_at": z_dt.isoformat(),
                        "label": f"D1 {z.kind.upper()} Edge ({_round_price(symbol, edge):g})",
                    })

    if len(df_1h) >= 8:
        h1_closed = df_1h.tail(120).reset_index(drop=True)
        last_h1_dt = pd.Timestamp(h1_closed["datetime"].iloc[-1])
        last_h1_close = last_h1_dt + pd.Timedelta(hours=1)
        cur_day = as_of.floor("D")
        today_h1 = h1_closed[h1_closed["datetime"] >= cur_day]

        if last_h1_close >= cur_day + pd.Timedelta(hours=7) and not today_h1.empty:
            asia_bars = today_h1[today_h1["datetime"].dt.hour < 7]
            if len(asia_bars) >= 3:
                a_hi, a_lo = float(asia_bars["high"].max()), float(asia_bars["low"].min())
                a_end_dt = pd.Timestamp(asia_bars["datetime"].iloc[-1])
                if a_hi > a_lo:
                    if intact_since(a_hi, "sell", a_end_dt):
                        key_levels.append({
                            "kind": "asia_high", "side": "sell", "price": _round_price(symbol, a_hi),
                            "source_tf": "1h", "base_score": prof.asia_session_score, "formed_at": a_end_dt.isoformat(),
                            "label": f"Asian Session High ({_round_price(symbol, a_hi):g})",
                        })
                    if intact_since(a_lo, "buy", a_end_dt):
                        key_levels.append({
                            "kind": "asia_low", "side": "buy", "price": _round_price(symbol, a_lo),
                            "source_tf": "1h", "base_score": prof.asia_session_score, "formed_at": a_end_dt.isoformat(),
                            "label": f"Asian Session Low ({_round_price(symbol, a_lo):g})",
                        })

        if last_h1_close >= cur_day + pd.Timedelta(hours=12) and not today_h1.empty:
            lon_bars = today_h1[(today_h1["datetime"].dt.hour >= 7) & (today_h1["datetime"].dt.hour < 12)]
            if len(lon_bars) >= 3:
                l_hi, l_lo = float(lon_bars["high"].max()), float(lon_bars["low"].min())
                l_end_dt = pd.Timestamp(lon_bars["datetime"].iloc[-1])
                if l_hi > l_lo:
                    if intact_since(l_hi, "sell", l_end_dt):
                        key_levels.append({
                            "kind": "london_high", "side": "sell", "price": _round_price(symbol, l_hi),
                            "source_tf": "1h", "base_score": prof.london_session_score, "formed_at": l_end_dt.isoformat(),
                            "label": f"London Session High ({_round_price(symbol, l_hi):g})",
                        })
                    if intact_since(l_lo, "buy", l_end_dt):
                        key_levels.append({
                            "kind": "london_low", "side": "buy", "price": _round_price(symbol, l_lo),
                            "source_tf": "1h", "base_score": prof.london_session_score, "formed_at": l_end_dt.isoformat(),
                            "label": f"London Session Low ({_round_price(symbol, l_lo):g})",
                        })

        if prof.enable_prev_ny_session:
            ny_h0, ny_h1 = prof.prev_ny_hours_utc
            for back_days in range(0, 4):
                d_ref = cur_day - pd.Timedelta(days=back_days)
                if last_h1_close < d_ref + pd.Timedelta(hours=ny_h1):
                    continue
                ny_bars = h1_closed[
                    (h1_closed["datetime"] >= d_ref + pd.Timedelta(hours=ny_h0))
                    & (h1_closed["datetime"] < d_ref + pd.Timedelta(hours=ny_h1))
                ]
                if len(ny_bars) >= 3:
                    ny_hi, ny_lo = float(ny_bars["high"].max()), float(ny_bars["low"].min())
                    ny_end_dt = pd.Timestamp(ny_bars["datetime"].iloc[-1])
                    if ny_hi > ny_lo:
                        if intact_since(ny_hi, "sell", ny_end_dt):
                            key_levels.append({
                                "kind": "ny_high", "side": "sell", "price": _round_price(symbol, ny_hi),
                                "source_tf": "1h", "base_score": prof.prev_ny_session_score, "formed_at": ny_end_dt.isoformat(),
                                "label": f"{prof.prev_ny_label_prefix} High ({_round_price(symbol, ny_hi):g})",
                            })
                        if intact_since(ny_lo, "buy", ny_end_dt):
                            key_levels.append({
                                "kind": "ny_low", "side": "buy", "price": _round_price(symbol, ny_lo),
                                "source_tf": "1h", "base_score": prof.prev_ny_session_score, "formed_at": ny_end_dt.isoformat(),
                                "label": f"{prof.prev_ny_label_prefix} Low ({_round_price(symbol, ny_lo):g})",
                            })
                    break

    mid_tf_name = prof.mid_swing_tf if len(tf_lookup.get(prof.mid_swing_tf, pd.DataFrame())) >= 16 else "4h"
    df_mid = tf_lookup.get(mid_tf_name, df_4h)
    if len(df_mid) >= 16:
        mid_closed = df_mid.tail(45).reset_index(drop=True)
        mid_atr_s = atr(mid_closed, 14)
        mid_atr = float(mid_atr_s.iloc[-1]) if not mid_atr_s.empty and pd.notna(mid_atr_s.iloc[-1]) else 0.0
        for swm in confirmed_swings(mid_closed, left=2, right=2)[-6:]:
            swm_dt = pd.Timestamp(mid_closed.iloc[swm.index]["datetime"])
            sidem = "sell" if swm.kind == "high" else "buy"
            if not intact_since(swm.price, sidem, swm_dt):
                continue
            if mid_atr > 0 and abs(swm.price - last_price) > prof.mid_swing_atr_cap * mid_atr:
                continue
            key_levels.append({
                "kind": f"{mid_tf_name}_{swm.kind}", "side": sidem, "price": _round_price(symbol, swm.price),
                "source_tf": mid_tf_name, "base_score": prof.mid_swing_score, "formed_at": swm_dt.isoformat(),
                "label": f"{mid_tf_name.upper()} Swing {'High' if swm.kind == 'high' else 'Low'} ({_round_price(symbol, swm.price):g})",
            })

    ref_last_dt = as_of
    is_24_7 = is_crypto_24_7(symbol)
    if not is_24_7 and ref_last_dt.weekday() == 4 and ref_last_dt.hour >= 21:
        mon_00 = (ref_last_dt + pd.Timedelta(days=3)).floor("D")
    else:
        mon_00 = (ref_last_dt - pd.Timedelta(days=ref_last_dt.weekday())).floor("D")
    wk_setup_tf = prof.dealing_range_setup_tf if not tf_lookup.get(prof.dealing_range_setup_tf, pd.DataFrame()).empty else "1h"
    wk_macro_tf = prof.dealing_range_macro_tf if not tf_lookup.get(prof.dealing_range_macro_tf, pd.DataFrame()).empty else "4h"
    wk_setup_df = tf_lookup.get(wk_setup_tf, df_1h)
    wk_macro_df = tf_lookup.get(wk_macro_tf, df_4h)
    h1_wk = wk_setup_df[wk_setup_df["datetime"] < mon_00].tail(360).reset_index(drop=True) if not wk_setup_df.empty else pd.DataFrame()
    h4_wk = wk_macro_df[wk_macro_df["datetime"] < mon_00].tail(90).reset_index(drop=True) if not wk_macro_df.empty else pd.DataFrame()
    d1_wk = df_1d[df_1d["datetime"] < mon_00].tail(30).reset_index(drop=True) if not df_1d.empty else pd.DataFrame()

    if len(h1_wk) >= 30 and len(d1_wk) >= 6:
        wk_ref_px = float(h1_wk["close"].iloc[-1])
        h1_wk_atr_s = atr(h1_wk, 14)
        h1_wk_atr = float(h1_wk_atr_s.iloc[-1]) if not h1_wk_atr_s.empty and pd.notna(h1_wk_atr_s.iloc[-1]) else 0.0
        if h1_wk_atr > 0:
            d10 = d1_wk.tail(10)
            eq_10d = float((d10["high"].max() + d10["low"].min()) / 2.0)
            buy_max_px = eq_10d
            sell_min_px = eq_10d
            buy_wk_cands: list[tuple[float, float, str]] = []
            sell_wk_cands: list[tuple[float, float, str]] = []

            h1_rec = h1_wk.tail(96).reset_index(drop=True)
            for z in find_order_blocks(h1_rec, "buy", left=2):
                after_z = h1_rec[h1_rec["datetime"] > z.formed_at]
                if after_z.empty or not (after_z["close"] < z.lower).any():
                    buy_wk_cands.append((3.85, float(z.upper), f"🎯 Điểm Tựa Tuần OB Mua ({_round_price(symbol, z.upper):g})"))
                    buy_wk_cands.append((3.95, float(z.lower), f"🎯 Điểm Tựa Tuần Đáy OB ({_round_price(symbol, z.lower):g})"))
            for z in find_order_blocks(h1_rec, "sell", left=2):
                after_z = h1_rec[h1_rec["datetime"] > z.formed_at]
                if after_z.empty or not (after_z["close"] > z.upper).any():
                    sell_wk_cands.append((3.85, float(z.lower), f"🎯 Điểm Tựa Tuần OB Bán ({_round_price(symbol, z.lower):g})"))
                    sell_wk_cands.append((3.95, float(z.upper), f"🎯 Điểm Tựa Tuần Đỉnh OB ({_round_price(symbol, z.upper):g})"))
            for z in find_fvgs(h1_rec, "buy")[-8:]:
                after_z = h1_rec[h1_rec["datetime"] > z.formed_at]
                if after_z.empty or not (after_z["close"] < z.lower).any():
                    buy_wk_cands.append((3.65, float(z.upper), f"🎯 Điểm Tựa Tuần FVG Mua ({_round_price(symbol, z.upper):g})"))
            for z in find_fvgs(h1_rec, "sell")[-8:]:
                after_z = h1_rec[h1_rec["datetime"] > z.formed_at]
                if after_z.empty or not (after_z["close"] > z.upper).any():
                    sell_wk_cands.append((3.65, float(z.lower), f"🎯 Điểm Tựa Tuần FVG Bán ({_round_price(symbol, z.lower):g})"))

            if len(h4_wk) >= 10:
                for sw4 in confirmed_swings(h4_wk, left=2, right=2):
                    r4 = h4_wk.iloc[sw4.index]
                    be4 = max(float(r4["open"]), float(r4["close"])) if sw4.kind == "high" else min(float(r4["open"]), float(r4["close"]))
                    for px_v in (float(sw4.price), be4):
                        if px_v <= buy_max_px:
                            buy_wk_cands.append((3.90, px_v, f"🎯 Điểm Tựa Tuần {wk_macro_tf.upper()} Mua ({_round_price(symbol, px_v):g})"))
                        if px_v >= sell_min_px:
                            sell_wk_cands.append((3.90, px_v, f"🎯 Điểm Tựa Tuần {wk_macro_tf.upper()} Bán ({_round_price(symbol, px_v):g})"))

            for sw1 in confirmed_swings(h1_wk.tail(240).reset_index(drop=True), left=3, right=3):
                px1 = float(sw1.price)
                if px1 <= buy_max_px:
                    buy_wk_cands.append((3.70, px1, f"🎯 Điểm Tựa Tuần {wk_setup_tf.upper()} Mua ({_round_price(symbol, px1):g})"))
                if px1 >= sell_min_px:
                    sell_wk_cands.append((3.70, px1, f"🎯 Điểm Tựa Tuần {wk_setup_tf.upper()} Bán ({_round_price(symbol, px1):g})"))

            for sd_wk, raw_wk, cond_wk in (
                ("buy", buy_wk_cands, lambda x: x <= buy_max_px),
                ("sell", sell_wk_cands, lambda x: x >= sell_min_px),
            ):
                flt_wk = [(sc, px, lbl) for (sc, px, lbl) in raw_wk if cond_wk(px) and abs(px - wk_ref_px) <= 6.5 * h1_wk_atr]
                flt_wk.sort(key=lambda x: (-x[0], abs(x[1] - wk_ref_px)))
                picked_wk: list[tuple[float, float, str]] = []
                for sc, px, lbl in flt_wk:
                    if all(abs(px - p[1]) >= 1.2 * h1_wk_atr for p in picked_wk):
                        picked_wk.append((sc, px, lbl))
                    if len(picked_wk) >= 3:
                        break
                for sc, px, lbl in picked_wk:
                    key_levels.append({
                        "kind": "weekly_sr_anchor", "side": sd_wk, "price": _round_price(symbol, px),
                        "source_tf": wk_setup_tf, "base_score": round(sc, 2), "touch_count": 2,
                        "persistent_sr": True, "formed_at": mon_00.isoformat(), "label": lbl,
                    })

    if prof.enable_daily_anchor and not df_1h.empty:
        if not is_24_7 and ref_last_dt.weekday() == 4 and ref_last_dt.hour >= 21:
            day_00 = (ref_last_dt + pd.Timedelta(days=3)).floor("D")
        else:
            day_00 = ref_last_dt.floor("D")
        pref_z_df = tf_lookup.get(prof.daily_anchor_zone_tf, pd.DataFrame())
        use_pref_z = not pref_z_df.empty and len(pref_z_df[pref_z_df["datetime"] < day_00]) >= 20
        zone_tf_name = prof.daily_anchor_zone_tf if use_pref_z else "1h"
        df_zone_src = pref_z_df if use_pref_z else df_1h
        z_pre = df_zone_src[df_zone_src["datetime"] < day_00].tail(96).reset_index(drop=True)
        h1_day_pre = df_1h[df_1h["datetime"] < day_00].tail(96).reset_index(drop=True)
        if len(z_pre) >= 20 and len(h1_day_pre) >= 24:
            day_ref_px = float(h1_day_pre["close"].iloc[-1])
            h1_day_atr_s = atr(h1_day_pre, 14)
            h1_day_atr = float(h1_day_atr_s.iloc[-1]) if not h1_day_atr_s.empty and pd.notna(h1_day_atr_s.iloc[-1]) else 0.0
            if h1_day_atr > 0:
                eq_win = h1_day_pre.tail(max(12, prof.daily_anchor_eq_hours))
                eq_48h = float((eq_win["high"].max() + eq_win["low"].min()) / 2.0)
                buy_day_cands: list[tuple[float, float, str]] = []
                sell_day_cands: list[tuple[float, float, str]] = []

                for z in find_order_blocks(z_pre, "buy", left=2):
                    after_z = z_pre[z_pre["datetime"] > z.formed_at]
                    if after_z.empty or not (after_z["close"] < z.lower).any():
                        buy_day_cands.append((3.35, float(z.upper), f"🎯 Điểm Tựa Ngày OB Mua ({_round_price(symbol, z.upper):g})"))
                        buy_day_cands.append((3.45, float(z.lower), f"🎯 Điểm Tựa Ngày Đáy OB ({_round_price(symbol, z.lower):g})"))
                for z in find_order_blocks(z_pre, "sell", left=2):
                    after_z = z_pre[z_pre["datetime"] > z.formed_at]
                    if after_z.empty or not (after_z["close"] > z.upper).any():
                        sell_day_cands.append((3.35, float(z.lower), f"🎯 Điểm Tựa Ngày OB Bán ({_round_price(symbol, z.lower):g})"))
                        sell_day_cands.append((3.45, float(z.upper), f"🎯 Điểm Tựa Ngày Đỉnh OB ({_round_price(symbol, z.upper):g})"))
                for z in find_fvgs(z_pre, "buy")[-6:]:
                    after_z = z_pre[h1_day_pre.index[:0]] if False else z_pre[z_pre["datetime"] > z.formed_at]
                    if after_z.empty or not (after_z["close"] < z.lower).any():
                        buy_day_cands.append((3.25, float(z.upper), f"🎯 Điểm Tựa Ngày FVG Mua ({_round_price(symbol, z.upper):g})"))
                for z in find_fvgs(z_pre, "sell")[-6:]:
                    after_z = z_pre[z_pre["datetime"] > z.formed_at]
                    if after_z.empty or not (after_z["close"] > z.upper).any():
                        sell_day_cands.append((3.25, float(z.lower), f"🎯 Điểm Tựa Ngày FVG Bán ({_round_price(symbol, z.lower):g})"))

                h1_sw_48 = h1_day_pre.tail(48).reset_index(drop=True)
                for sw1 in confirmed_swings(h1_sw_48, left=2, right=2):
                    r1 = h1_sw_48.iloc[sw1.index]
                    be1 = max(float(r1["open"]), float(r1["close"])) if sw1.kind == "high" else min(float(r1["open"]), float(r1["close"]))
                    for px_d in (float(sw1.price), be1):
                        if px_d <= eq_48h:
                            buy_day_cands.append((3.40, px_d, f"🎯 Điểm Tựa Ngày H1 Mua ({_round_price(symbol, px_d):g})"))
                        if px_d >= eq_48h:
                            sell_day_cands.append((3.40, px_d, f"🎯 Điểm Tựa Ngày H1 Bán ({_round_price(symbol, px_d):g})"))

                for sd_day, raw_day, cond_day in (
                    ("buy", buy_day_cands, lambda x: x <= eq_48h),
                    ("sell", sell_day_cands, lambda x: x >= eq_48h),
                ):
                    wk_same_px = [float(kl["price"]) for kl in key_levels if kl.get("kind") == "weekly_sr_anchor" and kl.get("side") == sd_day]
                    flt_day = [
                        (sc, px, lbl)
                        for (sc, px, lbl) in raw_day
                        if cond_day(px)
                        and abs(px - day_ref_px) <= prof.daily_anchor_radius_atr * h1_day_atr
                        and all(abs(px - wpx) >= 0.35 * h1_day_atr for wpx in wk_same_px)
                    ]
                    flt_day.sort(key=lambda x: (-x[0], abs(x[1] - day_ref_px)))
                    picked_day: list[tuple[float, float, str]] = []
                    for sc, px, lbl in flt_day:
                        if all(abs(px - p[1]) >= prof.daily_anchor_gap_atr * h1_day_atr for p in picked_day):
                            picked_day.append((sc, px, lbl))
                        if len(picked_day) >= prof.daily_anchor_max_per_side:
                            break
                    for sc, px, lbl in picked_day:
                        if not intact_since(px, sd_day, day_00):
                            continue
                        key_levels.append({
                            "kind": "daily_sr_anchor", "side": sd_day, "price": _round_price(symbol, px),
                            "source_tf": zone_tf_name, "base_score": round(sc, 2), "touch_count": 2,
                            "persistent_sr": False, "formed_at": day_00.isoformat(), "label": lbl,
                        })

    clx_tf_name = wk_setup_tf if len(wk_setup_df) >= 24 else "1h"
    clx_src_df = wk_setup_df if len(wk_setup_df) >= 24 else df_1h
    if len(clx_src_df) >= 24:
        h1_clx_base = clx_src_df.tail(120).reset_index(drop=True)
        clx_atr_s = atr(h1_clx_base, 14)
        clx_atr = float(clx_atr_s.iloc[-1]) if not clx_atr_s.empty and pd.notna(clx_atr_s.iloc[-1]) else 0.0
        if clx_atr > 0:
            h1_clx = h1_clx_base.tail(96).reset_index(drop=True)
            ho = h1_clx["open"].to_numpy(float)
            hh = h1_clx["high"].to_numpy(float)
            hl = h1_clx["low"].to_numpy(float)
            hc = h1_clx["close"].to_numpy(float)
            for k in range(len(h1_clx) - 1):
                rng_k = hh[k] - hl[k]
                if rng_k < prof.climax_range_atr_mult * clx_atr:
                    continue
                k_dt = pd.Timestamp(h1_clx["datetime"].iloc[k])
                up_w = hh[k] - max(ho[k], hc[k])
                dn_w = min(ho[k], hc[k]) - hl[k]
                after_c = hc[k + 1 :]
                if up_w >= prof.climax_wick_ratio * rng_k and (len(after_c) == 0 or not (after_c > hh[k]).any()) and abs(hh[k] - last_price) <= 6.5 * clx_atr:
                    px_hi = _round_price(symbol, float(hh[k]))
                    key_levels.append({
                        "kind": "climax_high", "side": "sell", "price": px_hi,
                        "source_tf": clx_tf_name, "base_score": prof.climax_score, "touch_count": 2,
                        "formed_at": k_dt.isoformat(),
                        "label": f"💥 Râu Thanh Lý Đỉnh {clx_tf_name.upper()} ({px_hi:g})",
                    })
                if dn_w >= prof.climax_wick_ratio * rng_k and (len(after_c) == 0 or not (after_c < hl[k]).any()) and abs(hl[k] - last_price) <= 6.5 * clx_atr:
                    px_lo = _round_price(symbol, float(hl[k]))
                    key_levels.append({
                        "kind": "climax_low", "side": "buy", "price": px_lo,
                        "source_tf": clx_tf_name, "base_score": prof.climax_score, "touch_count": 2,
                        "formed_at": k_dt.isoformat(),
                        "label": f"💥 Râu Thanh Lý Đáy {clx_tf_name.upper()} ({px_lo:g})",
                    })

    cluster_atr_s = atr(ref_df.tail(60).reset_index(drop=True), 14) if len(ref_df) >= 16 else pd.Series(dtype=float)
    cluster_atr = float(cluster_atr_s.iloc[-1]) if not cluster_atr_s.empty and pd.notna(cluster_atr_s.iloc[-1]) else 0.0
    cluster_tol = 0.18 * cluster_atr if cluster_atr > 0 else 0.0
    dedup_levels = _cluster_key_levels(symbol, key_levels, cluster_tol)

    dealing_range: dict[str, Any] = {}
    avoid_zones: list[dict[str, Any]] = []
    dr_m_tf = prof.dealing_range_macro_tf if len(tf_lookup.get(prof.dealing_range_macro_tf, pd.DataFrame())) >= 20 else "4h"
    dr_s_tf = prof.dealing_range_setup_tf if len(tf_lookup.get(prof.dealing_range_setup_tf, pd.DataFrame())) >= 12 else "1h"
    df_dr_m = tf_lookup.get(dr_m_tf, df_4h)
    df_dr_s = tf_lookup.get(dr_s_tf, df_1h)

    bias_macro = determine_structure_bias(df_dr_m.tail(60).reset_index(drop=True), left=2) if len(df_dr_m) >= 12 else None
    bias_setup = determine_structure_bias(df_dr_s.tail(60).reset_index(drop=True), left=2) if len(df_dr_s) >= 12 else None

    if len(df_dr_m) >= 20:
        dr_sub = df_dr_m.tail(30)
        dr_hi = float(dr_sub["high"].max())
        dr_lo = float(dr_sub["low"].min())
        dr_span = max(dr_hi - dr_lo, 1e-9)
        dr_eq = dr_lo + 0.5 * dr_span
        dealing_range = {
            "high": _round_price(symbol, dr_hi),
            "low": _round_price(symbol, dr_lo),
            "equilibrium": _round_price(symbol, dr_eq),
            "macro_tf": dr_m_tf,
            "setup_tf": dr_s_tf,
            "bias_4h": bias_macro,
            "bias_1h": bias_setup,
        }
        if bias_macro is None or (bias_setup is not None and bias_setup != bias_macro):
            az_lo = _round_price(symbol, dr_lo + 0.46 * dr_span)
            az_hi = _round_price(symbol, dr_lo + 0.54 * dr_span)
            avoid_zones.append({
                "lower": az_lo,
                "upper": az_hi,
                "min_pool_score": prof.avoid_zone_min_score,
                "reason": f"Equilibrium {dr_m_tf}",
            })

    dedup_levels.sort(key=lambda kl: float(kl.get("price") or 0.0), reverse=True)
    return {
        "symbol": symbol,
        "last_price": _round_price(symbol, last_price),
        "base_min_pool_score": prof.base_min_pool_score,
        "dealing_range_4h": dealing_range,
        "key_levels": dedup_levels,
        "avoid_zones": avoid_zones,
    }


def load_all_symbol_frames() -> dict[str, dict[str, pd.DataFrame]]:
    settings = get_settings()
    live_store = ParquetOHLCVStore(settings.ohlcv_dir)
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    all_frames: dict[str, dict[str, pd.DataFrame]] = {}
    for sym in LIVE_SYMBOLS:
        key = sym.strip().upper()
        frames: dict[str, pd.DataFrame] = {}
        for tf in ("1M", "1w", "1d", "4h", "3h", "1h", "45min", "15min"):
            parts: list[pd.DataFrame] = []
            for st in (tuning_store, live_store):
                dfp = st.load_frame(tf, key)
                if dfp is not None and not dfp.empty:
                    parts.append(_to_utc(dfp))
            frames[tf] = _to_utc(pd.concat(parts, ignore_index=True)) if parts else pd.DataFrame()
        all_frames[sym] = synthesize_htf_causal(frames)
    return all_frames


def build_baseline_archive(
    dest_dir: Path,
    all_frames: dict[str, dict[str, pd.DataFrame]],
) -> None:
    if dest_dir.exists():
        shutil.rmtree(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    src_nw = ROOT / "data" / "map_plan_history" / "news_windows.parquet"
    if src_nw.exists():
        shutil.copy2(src_nw, dest_dir / "news_windows.parquet")

    days = pd.date_range("2026-11-08", "2026-12-16", freq="1D", tz="UTC")
    shifts: list[pd.Timestamp] = []
    t0 = pd.Timestamp("2026-11-08T23:30:00Z")
    t1 = pd.Timestamp("2026-12-16T12:00:00Z")
    for d in days:
        for hr, mn in ((6, 30), (11, 30), (23, 30)):
            ts = d + pd.Timedelta(hours=hr, minutes=mn)
            if t0 <= ts <= t1:
                shifts.append(ts)
    shifts.sort()

    kl_rows: list[dict[str, Any]] = []
    az_rows: list[dict[str, Any]] = []

    for sym in LIVE_SYMBOLS:
        s_frames = all_frames[sym]
        open_arrays: dict[str, Any] = {
            tf: df["datetime"].astype("int64").to_numpy()
            for tf, df in s_frames.items()
            if df is not None and not df.empty
        }
        f15_df = s_frames.get("15min", pd.DataFrame())
        f15_close_arr = (
            (f15_df["datetime"] + pd.Timedelta(minutes=15)).astype("int64").to_numpy()
            if not f15_df.empty
            else None
        )
        last_sig: str | None = None
        for idx_g, ts in enumerate(shifts):
            ts_ns = int(ts.value)
            sliced_live_like: dict[str, pd.DataFrame] = {}
            for tf, df in s_frames.items():
                if df is None or df.empty or tf not in open_arrays:
                    sliced_live_like[tf] = pd.DataFrame()
                    continue
                pos_open = int(open_arrays[tf].searchsorted(ts_ns, side="right"))
                sub = df.iloc[:pos_open].copy()
                if not sub.empty and tf in ("1h", "3h", "4h", "1d", "1w", "45min", "15min"):
                    last_open = pd.Timestamp(sub["datetime"].iloc[-1])
                    dlt = TF_DELTAS[tf]
                    if last_open + dlt > ts:
                        if not f15_df.empty and f15_close_arr is not None:
                            p15_a = int(open_arrays["15min"].searchsorted(int(last_open.value), side="left"))
                            p15_b = int(f15_close_arr.searchsorted(ts_ns, side="right"))
                            part15 = f15_df.iloc[p15_a:p15_b]
                            if not part15.empty:
                                idx_last = sub.index[-1]
                                sub.loc[idx_last, "open"] = float(part15["open"].iloc[0])
                                sub.loc[idx_last, "high"] = float(part15["high"].max())
                                sub.loc[idx_last, "low"] = float(part15["low"].min())
                                sub.loc[idx_last, "close"] = float(part15["close"].iloc[-1])
                            else:
                                sub = sub.iloc[:-1]
                sliced_live_like[tf] = sub
            smap = extract_symbol_map(sym, sliced_live_like)
            sig_obj = {"kl": smap.get("key_levels") or [], "az": smap.get("avoid_zones") or []}
            sig = json.dumps(sig_obj, sort_keys=True, ensure_ascii=False)
            if sig == last_sig:
                continue
            last_sig = sig
            snap_iso = ts.isoformat()
            snap_id = f"{sym}_base3x_{idx_g}"
            dr = smap.get("dealing_range_4h") or {}
            for kl in smap.get("key_levels") or []:
                kl_rows.append({
                    "snapshot_at_utc": snap_iso,
                    "snapshot_id": snap_id,
                    "source": "base_3x",
                    "symbol": sym,
                    "kind": str(kl.get("kind") or "custom_key").lower(),
                    "side": str(kl.get("side") or "").lower(),
                    "price": float(kl["price"]),
                    "source_tf": str(kl.get("source_tf") or "1d"),
                    "base_score": float(kl.get("base_score") or 3.0),
                    "touch_count": int(kl.get("touch_count") or 1),
                    "persistent_sr": bool(kl.get("persistent_sr", False)),
                    "formed_at_utc": str(kl.get("formed_at") or ""),
                    "label": str(kl.get("label") or ""),
                    "manual": False,
                    "enabled": True,
                    "last_price": float(smap.get("last_price") or 0.0),
                    "macro_bias": str(dr.get("bias_4h") or ""),
                    "setup_bias": str(dr.get("bias_1h") or ""),
                    "base_min_pool_score": float(smap.get("base_min_pool_score") or 2.5),
                    "regime_scale": 1.0,
                })
            for az in smap.get("avoid_zones") or []:
                az_rows.append({
                    "snapshot_at_utc": snap_iso,
                    "snapshot_id": snap_id,
                    "source": "base_3x",
                    "symbol": sym,
                    "lower": float(az["lower"]),
                    "upper": float(az["upper"]),
                    "min_pool_score": float(az.get("min_pool_score") or 3.05),
                    "reason": str(az.get("reason") or ""),
                    "manual": False,
                    "enabled": True,
                })

    pd.DataFrame(kl_rows).to_parquet(dest_dir / "key_levels.parquet", index=False)
    pd.DataFrame(az_rows).to_parquet(dest_dir / "avoid_zones.parquet", index=False)


def evaluation_grid_for_symbol(sym: str, frames: dict[str, pd.DataFrame], mode: str) -> list[pd.Timestamp]:
    t0 = pd.Timestamp("2026-11-08T21:00:00Z")
    t1 = pd.Timestamp("2026-12-16T12:00:00Z")
    if mode == "4x_session":
        days = pd.date_range("2026-11-08", "2026-12-16", freq="1D", tz="UTC")
        pts: list[pd.Timestamp] = []
        for d in days:
            for hr in (0, 7, 12, 21):
                ts = d + pd.Timedelta(hours=hr)
                if t0 <= ts <= t1:
                    pts.append(ts)
        return sorted(pts)
    if mode == "1h":
        df1h = frames.get("1h", pd.DataFrame())
        closes = pd.to_datetime(df1h["datetime"], utc=True) + pd.Timedelta(hours=1)
        return sorted(ts for ts in closes.tolist() if t0 <= ts <= t1)
    prof = get_plan_profile(sym)
    stf = prof.dealing_range_setup_tf
    pts_set: set[pd.Timestamp] = set()
    df1h = frames.get("1h", pd.DataFrame())
    if not df1h.empty:
        for ts in (pd.to_datetime(df1h["datetime"], utc=True) + pd.Timedelta(hours=1)).tolist():
            if t0 <= ts <= t1:
                pts_set.add(ts)
    if stf in ("15min", "45min"):
        dfs = frames.get(stf, pd.DataFrame())
        dlt = TF_DELTAS[stf]
        if not dfs.empty:
            for ts in (pd.to_datetime(dfs["datetime"], utc=True) + dlt).tolist():
                if t0 <= ts <= t1:
                    pts_set.add(ts)
    return sorted(pts_set)


def build_candidate_archive(
    dest_dir: Path,
    all_frames: dict[str, dict[str, pd.DataFrame]],
    mode: str,
) -> None:
    if dest_dir.exists():
        shutil.rmtree(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    src_nw = ROOT / "data" / "map_plan_history" / "news_windows.parquet"
    if src_nw.exists():
        shutil.copy2(src_nw, dest_dir / "news_windows.parquet")

    kl_rows: list[dict[str, Any]] = []
    az_rows: list[dict[str, Any]] = []

    for sym in LIVE_SYMBOLS:
        s_frames = all_frames[sym]
        ts_arrays: dict[str, Any] = {}
        for tf, df in s_frames.items():
            if df is not None and not df.empty:
                if tf == "1M":
                    ts_arrays[tf] = (df["datetime"].dt.year * 12 + df["datetime"].dt.month).to_numpy(int)
                else:
                    ts_arrays[tf] = (df["datetime"] + TF_DELTAS[tf]).astype("int64").to_numpy()
        grid = evaluation_grid_for_symbol(sym, s_frames, mode)
        last_sig: str | None = None
        for idx_g, ts in enumerate(grid):
            sliced: dict[str, pd.DataFrame] = {}
            ts_ns = int(ts.value)
            cur_ym = ts.year * 12 + ts.month
            for tf, df in s_frames.items():
                if df is None or df.empty or tf not in ts_arrays:
                    sliced[tf] = pd.DataFrame()
                    continue
                arr = ts_arrays[tf]
                if tf == "1M":
                    pos = int(bisect.bisect_left(arr, cur_ym))
                else:
                    pos = int(arr.searchsorted(ts_ns, side="right"))
                sliced[tf] = df.iloc[:pos]
            smap = extract_symbol_map_causal(sym, sliced, ts)
            sig_obj = {"kl": smap.get("key_levels") or [], "az": smap.get("avoid_zones") or []}
            sig = json.dumps(sig_obj, sort_keys=True, ensure_ascii=False)
            if sig == last_sig:
                continue
            last_sig = sig
            snap_iso = (ts + pd.Timedelta(seconds=5)).isoformat()
            snap_id = f"{sym}_{mode}_{idx_g}"
            dr = smap.get("dealing_range_4h") or {}
            for kl in smap.get("key_levels") or []:
                kl_rows.append({
                    "snapshot_at_utc": snap_iso,
                    "snapshot_id": snap_id,
                    "source": f"cand_{mode}",
                    "symbol": sym,
                    "kind": str(kl.get("kind") or "custom_key").lower(),
                    "side": str(kl.get("side") or "").lower(),
                    "price": float(kl["price"]),
                    "source_tf": str(kl.get("source_tf") or "1d"),
                    "base_score": float(kl.get("base_score") or 3.0),
                    "touch_count": int(kl.get("touch_count") or 1),
                    "persistent_sr": bool(kl.get("persistent_sr", False)),
                    "formed_at_utc": str(kl.get("formed_at") or ""),
                    "label": str(kl.get("label") or ""),
                    "manual": False,
                    "enabled": True,
                    "last_price": float(smap.get("last_price") or 0.0),
                    "macro_bias": str(dr.get("bias_4h") or ""),
                    "setup_bias": str(dr.get("bias_1h") or ""),
                    "base_min_pool_score": float(smap.get("base_min_pool_score") or 2.5),
                    "regime_scale": 1.0,
                })
            for az in smap.get("avoid_zones") or []:
                az_rows.append({
                    "snapshot_at_utc": snap_iso,
                    "snapshot_id": snap_id,
                    "source": f"cand_{mode}",
                    "symbol": sym,
                    "lower": float(az["lower"]),
                    "upper": float(az["upper"]),
                    "min_pool_score": float(az.get("min_pool_score") or 3.05),
                    "reason": str(az.get("reason") or ""),
                    "manual": False,
                    "enabled": True,
                })

    pd.DataFrame(kl_rows).to_parquet(dest_dir / "key_levels.parquet", index=False)
    pd.DataFrame(az_rows).to_parquet(dest_dir / "avoid_zones.parquet", index=False)


class PitAvoidZoneIndex:
    def __init__(self, archive_dir: Path) -> None:
        self._by_sym: dict[str, tuple[list[int], list[list[tuple[float, float, float]]]]] = {}
        az_path = archive_dir / "avoid_zones.parquet"
        if not az_path.exists():
            return
        df = pd.read_parquet(az_path)
        if df.empty or "symbol" not in df.columns:
            return
        if "enabled" in df.columns:
            df = df[df["enabled"].fillna(True).astype(bool)]
        df["_ts"] = pd.to_datetime(df["snapshot_at_utc"], utc=True, format="ISO8601", errors="coerce")
        df = df.dropna(subset=["_ts"]).sort_values("_ts")
        for sym_up, s_grp in df.groupby(df["symbol"].astype(str).str.upper()):
            times: list[int] = []
            zones_list: list[list[tuple[float, float, float]]] = []
            for ts_v, t_grp in s_grp.groupby("_ts", sort=True):
                zs = [
                    (float(r.lower), float(r.upper), float(r.min_pool_score))
                    for r in t_grp.itertuples(index=False)
                ]
                times.append(int(pd.Timestamp(ts_v).timestamp() * 1000))
                zones_list.append(zs)
            self._by_sym[str(sym_up)] = (times, zones_list)

    def lookup(self, symbol: str, price: float | None, at_utc: pd.Timestamp) -> tuple[float | None, str | None]:
        if price is None or price <= 0:
            return None, None
        rec = self._by_sym.get(symbol.strip().upper())
        if not rec:
            return None, None
        times, zones_list = rec
        at_msc = int(pd.Timestamp(at_utc).tz_convert("UTC").timestamp() * 1000)
        idx = bisect.bisect_right(times, at_msc) - 1
        if idx < 0:
            return None, None
        for lo, hi, sc in zones_list[idx]:
            if lo <= float(price) <= hi:
                return sc, f"avoid_zone:[{lo:g}-{hi:g}]"
        return None, None


_STREAM_CACHE: dict[str, Any] = {}
_CUTOFF_UTC = pd.Timestamp("2026-12-16T12:00:00Z")
_CUTOFF_MSC = int(_CUTOFF_UTC.timestamp() * 1000)


def prepare_frozen_streams_and_frames() -> dict[str, dict[str, pd.DataFrame]]:
    import scripts.backtest_live_parity as blp

    settings = get_settings()
    live_store = ParquetOHLCVStore(settings.ohlcv_dir)
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    start_utc = pd.Timestamp("2026-11-09T00:00:00Z")
    all_tfs = ("1M", "1w", "1d", "4h", "3h", "2h", "1h", "45min", "30min", "20min", "15min", "9min", "5min", "3min", "1min")
    map_frames: dict[str, dict[str, pd.DataFrame]] = {}

    for sym in LIVE_SYMBOLS:
        key = sym.strip().upper()
        frames: dict[str, pd.DataFrame] = {}
        for tf in all_tfs:
            parts: list[pd.DataFrame] = []
            for st in (tuning_store, live_store):
                dfp = st.load_frame(tf, key)
                if dfp is not None and not dfp.empty:
                    parts.append(_to_utc(dfp))
            if parts:
                dfm = _to_utc(pd.concat(parts, ignore_index=True))
                dfm = dfm[dfm["datetime"] <= _CUTOFF_UTC].reset_index(drop=True)
                frames[tf] = dfm
            else:
                frames[tf] = pd.DataFrame()
        stream = blp.SymbolPriceStream(sym, frames, start_utc, Path(settings.parquet_dir))
        if len(stream.tick_msc) > 0:
            keep = int(stream.tick_msc.searchsorted(_CUTOFF_MSC, side="right"))
            stream.tick_msc = stream.tick_msc[:keep]
            stream.tick_bid = stream.tick_bid[:keep]
            stream.tick_ask = stream.tick_ask[:keep]
        if len(stream.sub_msc) > 0:
            keep_s = int(stream.sub_msc.searchsorted(_CUTOFF_MSC, side="right"))
            stream.sub_msc = stream.sub_msc[:keep_s]
            stream.sub_bid = stream.sub_bid[:keep_s]
        blp._merge_ohlcv_from_ticks(frames, stream, {"3min", "5min", "9min", "15min", "20min", "30min", "45min", "1h", "3h", "4h"})
        for tf in list(frames.keys()):
            if not frames[tf].empty:
                frames[tf] = _to_utc(frames[tf])
                frames[tf] = frames[tf][frames[tf]["datetime"] <= _CUTOFF_UTC].reset_index(drop=True)
        _STREAM_CACHE[key] = (frames, stream)
        sub_map = {tf: frames.get(tf, pd.DataFrame()) for tf in ("1M", "1w", "1d", "4h", "3h", "1h", "45min", "15min")}
        map_frames[sym] = synthesize_htf_causal(sub_map)
    return map_frames


def run_backtest_with_archive(archive_dir: Path, manifest_dir: Path) -> Path:
    import scripts.backtest_live_parity as blp

    if manifest_dir.exists():
        shutil.rmtree(manifest_dir)
    manifest_dir.mkdir(parents=True, exist_ok=True)

    mpa.DEFAULT_ARCHIVE_DIR = archive_dir
    blp._MAP_ARCHIVE_CACHE.clear()
    az_idx = PitAvoidZoneIndex(archive_dir)

    orig_stream_cls = blp.SymbolPriceStream
    orig_load_frame = ParquetOHLCVStore.load_frame
    orig_merge_ticks = blp._merge_ohlcv_from_ticks

    def cached_load_frame(self_st: ParquetOHLCVStore, tf: str, sym: str) -> pd.DataFrame:
        rec = _STREAM_CACHE.get(sym.strip().upper())
        if rec is not None:
            df_c = rec[0].get(tf)
            if df_c is not None:
                return df_c.copy()
        return orig_load_frame(self_st, tf, sym)

    def cached_stream_factory(sym: str, frames: Any, start_utc: Any, parquet_dir: Any) -> Any:
        rec = _STREAM_CACHE.get(sym.strip().upper())
        if rec is not None:
            return rec[1]
        return orig_stream_cls(sym, frames, start_utc, parquet_dir)

    def noop_merge_ticks(frames: Any, stream: Any, tfs: Any) -> None:
        return None

    orig_load = mpa.MapPlanArchiveIndex._load

    def patched_load(self: mpa.MapPlanArchiveIndex) -> None:
        kl_path = self.archive_dir / mpa.KEY_LEVELS_FILE
        if not kl_path.exists():
            return
        df = pd.read_parquet(kl_path)
        if df.empty or "symbol" not in df.columns:
            return
        sym_up = self.symbol.strip().upper()
        sub = df[df["symbol"].astype(str).str.upper() == sym_up].copy()
        if sub.empty:
            return
        if "enabled" in sub.columns:
            sub = sub[sub["enabled"].fillna(True).astype(bool)]
        if sub.empty:
            return
        sub["_ts"] = pd.to_datetime(sub["snapshot_at_utc"], utc=True, format="ISO8601", errors="coerce")
        sub = sub.dropna(subset=["_ts"]).sort_values("_ts")
        for ts_val, grp in sub.groupby("_ts", sort=True):
            pools: list[LiquidityPool] = []
            for row in grp.itertuples(index=False):
                sd = str(getattr(row, "side", "")).lower()
                if sd not in ("buy", "sell"):
                    continue
                kind = str(getattr(row, "kind", "custom_key")).lower()
                formed_raw = str(getattr(row, "formed_at_utc", "") or "")
                formed_ts = pd.to_datetime(formed_raw, utc=True, format="ISO8601", errors="coerce") if formed_raw else pd.NaT
                formed_val = None if pd.isna(formed_ts) else formed_ts
                sc = float(getattr(row, "base_score", 3.0))
                lbl = str(getattr(row, "label", "") or kind)
                pers = bool(getattr(row, "persistent_sr", False)) or kind == "weekly_sr_anchor"
                tags = (f"ext:{kind}", "persistent_sr") if pers else (f"ext:{kind}",)
                pools.append(
                    LiquidityPool(
                        price=float(getattr(row, "price")),
                        side=sd,
                        kind=kind,
                        source_tf=str(getattr(row, "source_tf", "1d")),
                        tier="major" if sc >= 2.8 else "minor",
                        priority=1 if sc >= 3.2 else 2,
                        touch_count=int(getattr(row, "touch_count", 1)),
                        score=sc,
                        confluence_tags=tags,
                        formed_at=formed_val,
                        name=lbl,
                    )
                )
            self._snap_times_msc.append(int(pd.Timestamp(ts_val).timestamp() * 1000))
            self._snap_pools.append(pools)

    orig_get_pools_at = mpa.MapPlanArchiveIndex.get_pools_at

    def patched_get_pools_at(
        self: mpa.MapPlanArchiveIndex,
        at_utc: pd.Timestamp,
        *,
        htf_frame: pd.DataFrame | None = None,
        max_age_hours: float = 120.0,
    ) -> list[LiquidityPool] | None:
        if not self._snap_times_msc:
            return None
        at_ts = mpa._to_utc_ts(at_utc)
        at_msc = int(at_ts.timestamp() * 1000)
        idx = bisect.bisect_right(self._snap_times_msc, at_msc) - 1
        if idx < 0:
            return None
        if (at_msc - self._snap_times_msc[idx]) / 3_600_000.0 > max_age_hours:
            return None
        pools = self._snap_pools[idx]
        if htf_frame is None or htf_frame.empty:
            return list(pools)
        out: list[LiquidityPool] = []
        for p in pools:
            if "persistent_sr" in p.confluence_tags or p.kind == "weekly_sr_anchor":
                out.append(p)
            elif lc._is_level_intact_on_frame(float(p.price), p.side, p.formed_at, htf_frame):
                out.append(p)
        return out

    orig_ext_pools = lc.get_external_liquidity_pools
    orig_eff_score = lc.get_effective_min_pool_score
    orig_blp_pit = blp._get_pit_external_pools

    def strict_pit_external_pools(
        symbol: str,
        at_utc: pd.Timestamp,
        htf_frame: pd.DataFrame,
    ) -> list[LiquidityPool]:
        sym_up = symbol.strip().upper()
        if sym_up not in blp._MAP_ARCHIVE_CACHE:
            blp._MAP_ARCHIVE_CACHE[sym_up] = mpa.MapPlanArchiveIndex(symbol, archive_dir=archive_dir)
        idx_obj = blp._MAP_ARCHIVE_CACHE.get(sym_up)
        if idx_obj is not None and idx_obj.snapshot_count > 0:
            res = idx_obj.get_pools_at(at_utc, htf_frame=htf_frame)
            if res is not None:
                return res
        return []

    def pit_ext_pools_from_htf(
        symbol: str,
        *,
        htf_frame: pd.DataFrame | None = None,
        map_path: Path | None = None,
    ) -> list[LiquidityPool]:
        if map_path is None and htf_frame is not None and not htf_frame.empty and "datetime" in htf_frame.columns:
            dt_s = pd.to_datetime(htf_frame["datetime"], utc=True)
            step = (dt_s.iloc[-1] - dt_s.iloc[-2]) if len(dt_s) >= 2 else pd.Timedelta(hours=1)
            at_ts = dt_s.iloc[-1] + step
            return strict_pit_external_pools(symbol, at_ts, htf_frame)
        return orig_ext_pools(symbol, htf_frame=htf_frame, map_path=map_path)

    def pit_eff_min_score(
        symbol: str,
        price: float | None,
        at_time: Any = None,
        *,
        base_score: float | None = None,
        map_path: Path | None = None,
    ) -> tuple[float, str | None]:
        if map_path is not None or at_time is None:
            return orig_eff_score(symbol, price, at_time, base_score=base_score, map_path=map_path)
        plan_prof = get_plan_profile(symbol)
        req = float(base_score) if base_score is not None else float(plan_prof.base_min_pool_score)
        reasons: list[str] = []
        ref = pd.to_datetime(at_time, utc=True)
        if base_score is None and plan_prof.weekend_min_pool_score > req and ref.weekday() >= 5:
            req = float(plan_prof.weekend_min_pool_score)
            reasons.append("weekend_thin_book")
        az_sc, az_note = az_idx.lookup(symbol, price, ref)
        if az_sc is not None and az_note is not None:
            if az_sc > req:
                req = az_sc
            reasons.append(az_note)
        return req, (", ".join(reasons) if reasons else None)

    mpa.MapPlanArchiveIndex._load = patched_load
    mpa.MapPlanArchiveIndex.get_pools_at = patched_get_pools_at
    blp._get_pit_external_pools = strict_pit_external_pools
    lc.get_external_liquidity_pools = pit_ext_pools_from_htf
    lc.get_effective_min_pool_score = pit_eff_min_score
    ParquetOHLCVStore.load_frame = cached_load_frame
    blp.SymbolPriceStream = cached_stream_factory
    blp._merge_ohlcv_from_ticks = noop_merge_ticks
    blp._MAP_ARCHIVE_CACHE.clear()

    old_argv = list(sys.argv)
    try:
        sys.argv = [
            "backtest_live_parity.py",
            "--since-vn",
            "2026-11-09 07:00",
            "--manifest-dir",
            str(manifest_dir),
        ]
        blp.main()
    finally:
        sys.argv = old_argv
        mpa.MapPlanArchiveIndex._load = orig_load
        mpa.MapPlanArchiveIndex.get_pools_at = orig_get_pools_at
        blp._get_pit_external_pools = orig_blp_pit
        lc.get_external_liquidity_pools = orig_ext_pools
        lc.get_effective_min_pool_score = orig_eff_score
        ParquetOHLCVStore.load_frame = orig_load_frame
        blp.SymbolPriceStream = orig_stream_cls
        blp._merge_ohlcv_from_ticks = orig_merge_ticks
        blp._MAP_ARCHIVE_CACHE.clear()

    manifests = sorted(manifest_dir.glob("run_*.json"))
    return manifests[-1]


def main() -> int:
    EXP_DIR.mkdir(parents=True, exist_ok=True)
    print("[1/5] Preloading frozen OHLCV & Tick streams for 7 symbols...")
    all_frames = prepare_frozen_streams_and_frames()

    arch_base = EXP_DIR / "arch_baseline_3x"
    print("[2/5] Building baseline 3x/day archive...")
    build_baseline_archive(arch_base, all_frames)
    m_base = run_backtest_with_archive(arch_base, EXP_DIR / "manifests_baseline_3x")
    print(f"Baseline manifest: {m_base}")

    for step_idx, mode in enumerate(("4x_session", "1h", "native_barclose"), start=3):
        arch_c = EXP_DIR / f"arch_{mode}"
        print(f"[{step_idx}/5] Building candidate archive ({mode})...")
        build_candidate_archive(arch_c, all_frames, mode)
        m_cand = run_backtest_with_archive(arch_c, EXP_DIR / f"manifests_{mode}")
        print(f"Candidate ({mode}) manifest: {m_cand}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

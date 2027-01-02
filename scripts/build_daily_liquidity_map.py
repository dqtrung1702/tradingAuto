
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
import sys
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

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
    confirmed_swings,
    determine_structure_bias,
    find_fvgs,
    find_order_blocks,
)

MAP_PATH = ROOT / "data" / "daily_liquidity_map.json"


def required_tf_counts_for_symbol(symbol: str) -> dict[str, int]:
    return get_plan_profile(symbol).required_tf_counts()


def _to_utc(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty or "datetime" not in df.columns:
        return pd.DataFrame()
    dt_ser = pd.to_datetime(df["datetime"], utc=True, errors="coerce")
    valid = dt_ser.notna()
    if not bool(valid.any()):
        return pd.DataFrame()
    out = df.loc[valid].assign(datetime=dt_ser.loc[valid])
    return out.drop_duplicates("datetime", keep="last").sort_values("datetime", kind="mergesort").reset_index(drop=True)


def _round_price(symbol: str, value: float) -> float:
    s = symbol.upper()
    if any(k in s for k in ("BTC", "XAU", "GOLD", "USTEC", "NAS100")):
        return round(float(value), 2)
    if any(k in s for k in ("JPY", "USOIL", "WTI")):
        return round(float(value), 3)
    return round(float(value), 5)


_KIND_PRIORITY: dict[str, int] = {
    "pmh": 100,
    "pml": 100,
    "pwh": 90,
    "pwl": 90,
    "pdh": 80,
    "pdl": 80,
    "d1_high": 70,
    "d1_low": 70,
    "d1_ob": 60,
    "d1_fvg": 60,
    "weekly_sr_anchor": 50,
    "climax_high": 40,
    "climax_low": 40,
    "daily_sr_anchor": 30,
}


_KIND_DISPLAY_NAMES: dict[str, str] = {
    "pmh": "PMH",
    "pml": "PML",
    "pwh": "PWH",
    "pwl": "PWL",
    "pdh": "PDH",
    "pdl": "PDL",
    "d1_high": "D1 High",
    "d1_low": "D1 Low",
    "d1_ob": "D1 OB",
    "d1_fvg": "D1 FVG",
    "weekly_sr_anchor": "Điểm Tựa Tuần",
    "daily_sr_anchor": "Điểm Tựa Ngày",
    "climax_high": "Râu Thanh Lý Đỉnh",
    "climax_low": "Râu Thanh Lý Đáy",
}


def _format_kind_name(kind: str) -> str:
    k = str(kind).strip().lower()
    return _KIND_DISPLAY_NAMES.get(k, k.upper())


def _cluster_key_levels(
    symbol: str,
    levels: list[dict[str, Any]],
    cluster_tol: float,
) -> list[dict[str, Any]]:
    def _valid_px(item: dict[str, Any]) -> float | None:
        raw_p = item.get("price")
        if raw_p is None or isinstance(raw_p, bool):
            return None
        try:
            v = float(raw_p)
        except (TypeError, ValueError):
            return None
        return v if math.isfinite(v) else None

    deduped: list[dict[str, Any]] = []
    seen: set[tuple[str, float]] = set()
    for kl in levels:
        if not isinstance(kl, dict):
            continue
        px_v = _valid_px(kl)
        if px_v is None:
            continue
        k = (str(kl.get("kind", "")), px_v)
        if k not in seen:
            seen.add(k)
            deduped.append(kl)

    if cluster_tol <= 0 or len(deduped) <= 1:
        return deduped

    merged_out: list[dict[str, Any]] = []
    for side in ("sell", "buy"):
        side_items = sorted(
            [kl for kl in deduped if str(kl.get("side", "")).lower() == side],
            key=lambda kl: float(kl.get("price") or 0.0),
        )
        clusters: list[list[dict[str, Any]]] = []
        for item in side_items:
            px = float(item.get("price") or 0.0)
            if not clusters or (px - float(clusters[-1][0].get("price") or 0.0)) > cluster_tol:
                clusters.append([item])
            else:
                clusters[-1].append(item)

        for cluster in clusters:
            if len(cluster) == 1:
                merged_out.append(cluster[0])
                continue
            primary = max(
                cluster,
                key=lambda x: (
                    _KIND_PRIORITY.get(str(x.get("kind", "")).lower(), 10),
                    float(x.get("base_score", 0.0)),
                ),
            )
            outer_px = (
                max(float(x["price"]) for x in cluster)
                if side == "sell"
                else min(float(x["price"]) for x in cluster)
            )
            max_score = max(float(x.get("base_score", 3.0)) for x in cluster)
            boosted_score = min(4.2, round(max_score + 0.35 * (len(cluster) - 1), 2))
            max_touches = max(int(x.get("touch_count", 1)) for x in cluster) + (len(cluster) - 1)
            merged = dict(primary)
            merged["price"] = _round_price(symbol, outer_px)
            merged["base_score"] = boosted_score
            merged["touch_count"] = max_touches
            merged["merged_count"] = len(cluster)
            merged["merged_kinds"] = [str(x.get("kind", "")).lower() for x in cluster]
            if any(x.get("persistent_sr") is True for x in cluster):
                merged["persistent_sr"] = True
            base_lbl = str(primary.get("label") or f"{str(primary.get('kind', '')).upper()} ({merged['price']:g})")
            extras = [
                f"{_format_kind_name(str(x.get('kind', '')))} ({_round_price(symbol, float(x['price'])):g})"
                for x in cluster
                if x is not primary
            ]
            merged["label"] = f"{base_lbl} [Hợp lưu: {', '.join(extras)}]"
            merged_out.append(merged)

    for kl in deduped:
        if str(kl.get("side", "")).lower() not in ("sell", "buy"):
            merged_out.append(kl)
    return merged_out


def _parse_iso_utc(val: str) -> str:
    s = str(val).strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.isoformat()


def _normalize_tag_list(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        return sorted({p.strip().upper() for p in raw.split(",") if p.strip()})
    if isinstance(raw, (list, tuple, set, frozenset)):
        return sorted({str(c).strip().upper() for c in raw if str(c).strip()})
    return []


def _validate_windows(items: list[dict[str, Any]], *, is_thin: bool = False) -> list[dict[str, Any]]:
    now_utc = datetime.now(timezone.utc)
    cleaned: list[dict[str, Any]] = []
    for raw in items:
        if not isinstance(raw, dict):
            continue
        start_s = _parse_iso_utc(raw.get("start_utc") or raw.get("start") or "")
        end_s = _parse_iso_utc(raw.get("end_utc") or raw.get("end") or "")
        start_dt = datetime.fromisoformat(start_s)
        end_dt = datetime.fromisoformat(end_s)
        if end_dt <= start_dt or end_dt < now_utc:
            continue
        title = str(raw.get("title") or raw.get("label") or "").strip()
        if not title:
            raise ValueError(f"Thiếu tên sự kiện cho cửa sổ {start_s} -> {end_s}")
        currencies = _normalize_tag_list(raw.get("currencies"))
        if not currencies:
            currencies = _normalize_tag_list(raw.get("currency"))
        symbols = _normalize_tag_list(raw.get("symbols"))
        if not currencies and not symbols:
            currencies = ["USD"]
        entry: dict[str, Any] = {
            "title": title,
            "currencies": currencies,
            "start_utc": start_s,
            "end_utc": end_s,
            "source": str(raw.get("source") or "economic_calendar").strip(),
        }
        if symbols:
            entry["symbols"] = symbols
        excl_ccys = _normalize_tag_list(raw.get("exclude_currencies"))
        if excl_ccys:
            entry["exclude_currencies"] = excl_ccys
        holiday_tier = str(raw.get("holiday_tier") or "").strip().lower()
        if holiday_tier:
            entry["holiday_tier"] = holiday_tier
        if raw.get("manual"):
            entry["manual"] = True
        if raw.get("enabled") is False:
            entry["enabled"] = False
        if is_thin:
            raw_sc = raw.get("min_pool_score", 3.5)
            try:
                sc_val = float(3.5 if raw_sc is None or isinstance(raw_sc, bool) else raw_sc)
                if not math.isfinite(sc_val):
                    sc_val = 3.5
            except (TypeError, ValueError):
                sc_val = 3.5
            entry["min_pool_score"] = round(sc_val, 2)
        cleaned.append(entry)
    return sorted(cleaned, key=lambda x: x["start_utc"])


def _synthesize_htf_frames(frames: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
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


_MAP_TF_DELTAS: dict[str, pd.Timedelta] = {
    "15min": pd.Timedelta(minutes=15),
    "45min": pd.Timedelta(minutes=45),
    "1h": pd.Timedelta(hours=1),
    "3h": pd.Timedelta(hours=3),
    "4h": pd.Timedelta(hours=4),
    "1d": pd.Timedelta(days=1),
    "1w": pd.Timedelta(days=7),
}


def _coerce_as_of_utc(as_of_utc: datetime | pd.Timestamp | str | None) -> pd.Timestamp | None:
    if as_of_utc is None:
        return None
    ts = pd.Timestamp(as_of_utc)
    return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def _filter_closed_bars_at(df: pd.DataFrame, tf: str, as_of_ts: pd.Timestamp) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    dt = df["datetime"]
    if tf == "1M":
        ym = dt.dt.year * 12 + dt.dt.month
        cur_ym = as_of_ts.year * 12 + as_of_ts.month
        return df[ym < cur_ym].reset_index(drop=True)
    delta = _MAP_TF_DELTAS[tf]
    return df[dt + delta <= as_of_ts].reset_index(drop=True)


def extract_symbol_map(
    symbol: str,
    frames: dict[str, pd.DataFrame],
    *,
    as_of_utc: datetime | pd.Timestamp | str | None = None,
) -> dict[str, Any]:
    prof = get_plan_profile(symbol)
    as_of_ts = _coerce_as_of_utc(as_of_utc)
    eff_frames: dict[str, pd.DataFrame] = {}
    for tf_k in ("15min", "45min", "1h", "3h", "4h", "1d", "1w", "1M"):
        raw_f = _to_utc(frames.get(tf_k, pd.DataFrame()))
        if as_of_ts is not None and not raw_f.empty:
            raw_f = _filter_closed_bars_at(raw_f, tf_k, as_of_ts)
        eff_frames[tf_k] = raw_f
    eff_frames = _synthesize_htf_frames(eff_frames)
    if as_of_ts is not None:
        for tf_k in ("3h", "4h", "1d", "1w"):
            if not eff_frames.get(tf_k, pd.DataFrame()).empty:
                eff_frames[tf_k] = _filter_closed_bars_at(_to_utc(eff_frames[tf_k]), tf_k, as_of_ts)

    df_1d = _to_utc(eff_frames.get("1d", pd.DataFrame()))
    df_1w = _to_utc(eff_frames.get("1w", pd.DataFrame()))
    df_1m = _to_utc(eff_frames.get("1M", pd.DataFrame()))
    df_4h = _to_utc(eff_frames.get("4h", pd.DataFrame()))
    df_3h = _to_utc(eff_frames.get("3h", pd.DataFrame()))
    df_1h = _to_utc(eff_frames.get("1h", pd.DataFrame()))
    df_45m = _to_utc(eff_frames.get("45min", pd.DataFrame()))
    df_15m = _to_utc(eff_frames.get("15min", pd.DataFrame()))

    tf_lookup: dict[str, pd.DataFrame] = {
        "15min": df_15m,
        "45min": df_45m,
        "1h": df_1h,
        "3h": df_3h,
        "4h": df_4h,
        "1d": df_1d,
    }

    ref_df = df_1h if not df_1h.empty else (df_4h if not df_4h.empty else df_1d)
    if ref_df.empty:
        return {"symbol": symbol, "status": "missing_data", "key_levels": [], "avoid_zones": []}

    if as_of_ts is not None:
        px_candidates = [
            f
            for f in (df_15m, df_45m, df_1h, df_4h, df_1d)
            if not f.empty
        ]
        px_df = px_candidates[0] if px_candidates else ref_df
        last_price = float(px_df["close"].iloc[-1])
        closed_check = ref_df
    else:
        last_price = float(ref_df["close"].iloc[-1])
        closed_check = ref_df.iloc[:-1] if len(ref_df) > 2 else ref_df

    if not math.isfinite(last_price) or last_price <= 0.0:
        return {"symbol": symbol, "status": "missing_data", "key_levels": [], "avoid_zones": []}

    def intact_since(price: float, side: str, formed_at: pd.Timestamp) -> bool:
        sub = closed_check[closed_check["datetime"] > formed_at]
        if sub.empty:
            return True
        if side == "sell":
            return not (sub["close"] > price).any()
        return not (sub["close"] < price).any()

    key_levels: list[dict[str, Any]] = []

    min_1m_len = 1 if as_of_ts is not None else 2
    if len(df_1m) >= min_1m_len:
        prev_m = df_1m.iloc[-1] if as_of_ts is not None else df_1m.iloc[-2]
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

    min_1w_len = 1 if as_of_ts is not None else 2
    if len(df_1w) >= min_1w_len:
        prev_w = df_1w.iloc[-1] if as_of_ts is not None else df_1w.iloc[-2]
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
        d1_closed = (df_1d if as_of_ts is not None else df_1d.iloc[:-1]).tail(60).reset_index(drop=True)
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
                "kind": f"d1_{sw.kind}",
                "side": side,
                "price": _round_price(symbol, sw.price),
                "source_tf": "1d",
                "base_score": 3.2,
                "formed_at": sw_dt.isoformat(),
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
                        "kind": f"d1_{z.kind}",
                        "side": side_z,
                        "price": _round_price(symbol, edge),
                        "source_tf": "1d",
                        "base_score": 3.1,
                        "formed_at": z_dt.isoformat(),
                        "label": f"D1 {z.kind.upper()} Edge ({_round_price(symbol, edge):g})",
                    })

    if len(df_1h) >= 8:
        h1_closed = (df_1h if as_of_ts is not None else df_1h.iloc[:-1]).tail(120).reset_index(drop=True)
        last_h1_dt = pd.Timestamp(h1_closed["datetime"].iloc[-1])
        last_h1_close = last_h1_dt + pd.Timedelta(hours=1)
        cur_day = as_of_ts.floor("D") if as_of_ts is not None else last_h1_dt.floor("D")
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
        mid_closed = (df_mid if as_of_ts is not None else df_mid.iloc[:-1]).tail(45).reset_index(drop=True)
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
                "kind": f"{mid_tf_name}_{swm.kind}",
                "side": sidem,
                "price": _round_price(symbol, swm.price),
                "source_tf": mid_tf_name,
                "base_score": prof.mid_swing_score,
                "formed_at": swm_dt.isoformat(),
                "label": f"{mid_tf_name.upper()} Swing {'High' if swm.kind == 'high' else 'Low'} ({_round_price(symbol, swm.price):g})",
            })

    ref_last_dt = as_of_ts if as_of_ts is not None else pd.Timestamp(ref_df["datetime"].iloc[-1])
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
                        "kind": "weekly_sr_anchor",
                        "side": sd_wk,
                        "price": _round_price(symbol, px),
                        "source_tf": wk_setup_tf,
                        "base_score": round(sc, 2),
                        "touch_count": 2,
                        "persistent_sr": True,
                        "formed_at": mon_00.isoformat(),
                        "label": lbl,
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
                    after_z = z_pre[z_pre["datetime"] > z.formed_at]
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
                            "kind": "daily_sr_anchor",
                            "side": sd_day,
                            "price": _round_price(symbol, px),
                            "source_tf": zone_tf_name,
                            "base_score": round(sc, 2),
                            "touch_count": 2,
                            "persistent_sr": False,
                            "formed_at": day_00.isoformat(),
                            "label": lbl,
                        })

    clx_tf_name = wk_setup_tf if len(wk_setup_df) >= 24 else "1h"
    clx_src_df = wk_setup_df if len(wk_setup_df) >= 24 else df_1h
    if len(clx_src_df) >= 24:
        h1_clx_base = (clx_src_df if as_of_ts is not None else clx_src_df.iloc[:-1]).tail(120).reset_index(drop=True)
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
                        "kind": "climax_high",
                        "side": "sell",
                        "price": px_hi,
                        "source_tf": clx_tf_name,
                        "base_score": prof.climax_score,
                        "touch_count": 2,
                        "formed_at": k_dt.isoformat(),
                        "label": f"💥 Râu Thanh Lý Đỉnh {clx_tf_name.upper()} ({px_hi:g})",
                    })
                if dn_w >= prof.climax_wick_ratio * rng_k and (len(after_c) == 0 or not (after_c < hl[k]).any()) and abs(hl[k] - last_price) <= 6.5 * clx_atr:
                    px_lo = _round_price(symbol, float(hl[k]))
                    key_levels.append({
                        "kind": "climax_low",
                        "side": "buy",
                        "price": px_lo,
                        "source_tf": clx_tf_name,
                        "base_score": prof.climax_score,
                        "touch_count": 2,
                        "formed_at": k_dt.isoformat(),
                        "label": f"💥 Râu Thanh Lý Đáy {clx_tf_name.upper()} ({px_lo:g})",
                    })

    ref_closed = ref_df if as_of_ts is not None else ref_df.iloc[:-1]
    cluster_atr_s = atr(ref_closed.tail(60).reset_index(drop=True), 14) if len(ref_closed) >= 15 else pd.Series(dtype=float)
    cluster_atr = float(cluster_atr_s.iloc[-1]) if not cluster_atr_s.empty and pd.notna(cluster_atr_s.iloc[-1]) else 0.0
    cluster_tol = 0.18 * cluster_atr if cluster_atr > 0 else 0.0
    dedup_levels = _cluster_key_levels(symbol, key_levels, cluster_tol)

    dealing_range: dict[str, Any] = {}
    avoid_zones: list[dict[str, Any]] = []
    dr_m_tf = prof.dealing_range_macro_tf if len(tf_lookup.get(prof.dealing_range_macro_tf, pd.DataFrame())) >= 20 else "4h"
    dr_s_tf = prof.dealing_range_setup_tf if len(tf_lookup.get(prof.dealing_range_setup_tf, pd.DataFrame())) >= 12 else "1h"
    df_dr_m = tf_lookup.get(dr_m_tf, df_4h)
    df_dr_s = tf_lookup.get(dr_s_tf, df_1h)
    dr_m_closed = df_dr_m if as_of_ts is not None else df_dr_m.iloc[:-1]
    dr_s_closed = df_dr_s if as_of_ts is not None else df_dr_s.iloc[:-1]

    bias_macro = determine_structure_bias(dr_m_closed.tail(60).reset_index(drop=True), left=2) if len(dr_m_closed) >= 11 else None
    bias_setup = determine_structure_bias(dr_s_closed.tail(60).reset_index(drop=True), left=2) if len(dr_s_closed) >= 11 else None

    if len(dr_m_closed) >= 19:
        dr_sub = dr_m_closed.tail(30)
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
                "reason": (
                    f"Vùng cân bằng giằng co {dr_m_tf.upper()} Equilibrium ({az_lo:g}–{az_hi:g}) "
                    f"khi cấu trúc {dr_s_tf}/{dr_m_tf} lệch pha ({bias_setup}/{bias_macro})"
                ),
            })

    dedup_levels.sort(key=lambda kl: float(kl.get("price") or 0.0), reverse=True)

    df_15m = tf_lookup.get("15min", pd.DataFrame())
    df_15m_closed = df_15m if as_of_ts is not None else df_15m.iloc[:-1]
    df_1h_closed = df_1h if as_of_ts is not None else df_1h.iloc[:-1]
    regime_vol: dict[str, Any] = {}
    rprof = get_risk_profile(symbol)
    if len(df_15m_closed) >= 19:
        a15 = atr(df_15m_closed.tail(REGIME_ATR_WINDOW_BARS_15M + 20).reset_index(drop=True), 14).dropna()
        a15_win = a15.tail(REGIME_ATR_WINDOW_BARS_15M)
        if not a15_win.empty:
            med_a15 = float(a15_win.median())
            p85_a15 = float(a15_win.quantile(0.85))
            reg_scale = compute_regime_scale_factor(symbol, regime_atr_15m=med_a15, current_price=last_price)
            regime_vol = {
                "atr_15m_med": round(med_a15, 6),
                "atr_15m_p85": round(p85_a15, 6),
                "ref_atr_15m": rprof.ref_atr_15m,
                "ref_price": rprof.ref_price,
                "regime_scale": reg_scale,
                "last_price": _round_price(symbol, last_price),
                "window_bars": int(len(a15_win)),
            }
    elif len(df_1h_closed) >= 19:
        a1h = atr(df_1h_closed.tail(620).reset_index(drop=True), 14).dropna().tail(600)
        if not a1h.empty:
            med_a15_est = float(a1h.median()) * 0.5
            p85_a15_est = float(a1h.quantile(0.85)) * 0.5
            reg_scale = compute_regime_scale_factor(symbol, regime_atr_15m=med_a15_est, current_price=last_price)
            regime_vol = {
                "atr_15m_med": round(med_a15_est, 6),
                "atr_15m_p85": round(p85_a15_est, 6),
                "ref_atr_15m": rprof.ref_atr_15m,
                "ref_price": rprof.ref_price,
                "regime_scale": reg_scale,
                "last_price": _round_price(symbol, last_price),
                "window_bars": int(len(a1h)),
            }

    return {
        "symbol": symbol,
        "last_price": _round_price(symbol, last_price),
        "base_min_pool_score": prof.base_min_pool_score,
        "regime_volatility": regime_vol,
        "dealing_range_4h": dealing_range,
        "key_levels": dedup_levels,
        "avoid_zones": avoid_zones,
    }


def refresh_regime_volatility_in_map(
    symbols: tuple[str, ...] | list[str] = LIVE_SYMBOLS,
    map_path: Path = MAP_PATH,
) -> dict[str, float]:
    settings = get_settings()
    live_ohlcv_p = Path(settings.ohlcv_dir)
    if not live_ohlcv_p.is_absolute():
        live_ohlcv_p = ROOT / live_ohlcv_p
    live_store = ParquetOHLCVStore(str(live_ohlcv_p))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    existing: dict[str, Any] = {}
    if map_path.exists():
        try:
            existing = json.loads(map_path.read_text(encoding="utf-8"))
        except Exception:
            existing = {}
    if not isinstance(existing, dict):
        existing = {}
    sym_map_all = existing.setdefault("symbols", {})
    scales: dict[str, float] = {}
    for sym in symbols:
        key = sym.strip().upper()
        parts: list[pd.DataFrame] = []
        for st in (tuning_store, live_store):
            df_p = st.load_frame("15min", key)
            if df_p is not None and not df_p.empty:
                parts.append(_to_utc(df_p))
        if not parts:
            continue
        df_15 = _to_utc(pd.concat(parts, ignore_index=True))
        if len(df_15) < 20:
            continue
        last_px = float(df_15["close"].iloc[-1])
        if not math.isfinite(last_px) or last_px <= 0.0:
            continue
        a15 = atr(df_15.iloc[:-1].tail(REGIME_ATR_WINDOW_BARS_15M + 20).reset_index(drop=True), 14).dropna()
        a15_win = a15.tail(REGIME_ATR_WINDOW_BARS_15M)
        if a15_win.empty:
            continue
        med_a15 = float(a15_win.median())
        p85_a15 = float(a15_win.quantile(0.85))
        if not (math.isfinite(med_a15) and math.isfinite(p85_a15) and med_a15 > 0.0):
            continue
        rprof = get_risk_profile(sym)
        sc = compute_regime_scale_factor(sym, regime_atr_15m=med_a15, current_price=last_px)
        scales[sym] = sc
        target_k = sym
        for k in sym_map_all:
            if k.strip().upper() == key:
                target_k = k
                break
        ent = sym_map_all.setdefault(target_k, {"symbol": target_k, "key_levels": [], "avoid_zones": []})
        ent["regime_volatility"] = {
            "atr_15m_med": round(med_a15, 6),
            "atr_15m_p85": round(p85_a15, 6),
            "ref_atr_15m": rprof.ref_atr_15m,
            "ref_price": rprof.ref_price,
            "regime_scale": sc,
            "last_price": _round_price(sym, last_px),
            "window_bars": int(len(a15_win)),
        }
    if scales:
        from app.liquidity_context import atomic_write_json

        atomic_write_json(map_path, existing)
    return scales


def main() -> int:
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, "reconfigure"):
            try:
                _stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
    parser = argparse.ArgumentParser(description=f"Xây dựng bản đồ Key Liquidity HTF & Lịch tin đỏ chuyên biệt cho {len(LIVE_SYMBOLS)} mã.")
    parser.add_argument("--symbols", default=",".join(LIVE_SYMBOLS))
    parser.add_argument("--output", default=str(MAP_PATH))
    parser.add_argument("--events-json", default=None, help="File JSON chứa news_blackout_windows & thin_liquidity_windows.")
    parser.add_argument("--offline", action="store_true", help="Chỉ đọc từ ParquetOHLCVStore cục bộ (không gọi MT5).")
    parser.add_argument("--no-notify", action="store_true", help="Tắt gửi thông báo Telegram sau khi lưu Map Plan.")
    args = parser.parse_args()

    symbols = [symbol.strip() for symbol in args.symbols.split(",") if symbol.strip()]
    if not symbols:
        parser.error("--symbols phải chứa ít nhất một mã.")

    out_path = Path(args.output)
    existing: dict[str, Any] = {}
    if out_path.exists():
        try:
            existing = json.loads(out_path.read_text(encoding="utf-8"))
        except Exception:
            existing = {}

    settings = get_settings()
    live_ohlcv_p = Path(settings.ohlcv_dir)
    if not live_ohlcv_p.is_absolute():
        live_ohlcv_p = ROOT / live_ohlcv_p
    live_store = ParquetOHLCVStore(str(live_ohlcv_p))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    feed = None
    if not args.offline:
        try:
            from app.market_data import MT5Feed
            feed = MT5Feed(settings)
        except Exception as exc:
            print(f"[!] Không kết nối được MT5 ({exc}) -> Dùng kho OHLCV cục bộ.")

    run_now_utc = datetime.now(timezone.utc)
    symbols_data: dict[str, Any] = {}
    try:
        for sym in symbols:
            frames: dict[str, pd.DataFrame] = {}
            key = sym.strip().upper()
            for tf, cnt in required_tf_counts_for_symbol(sym).items():
                parts: list[pd.DataFrame] = []
                df_t = tuning_store.load_frame(tf, key)
                if df_t is not None and not df_t.empty:
                    parts.append(_to_utc(df_t))
                df_l = live_store.load_frame(tf, key)
                if df_l is not None and not df_l.empty:
                    parts.append(_to_utc(df_l))
                if feed is not None:
                    try:
                        df_m = feed.fetch_rates(sym, tf, count=cnt)
                        if df_m is not None and not df_m.empty:
                            parts.append(_to_utc(df_m))
                            try:
                                live_store.merge_frame(tf, key, df_m)
                            except Exception:
                                pass
                    except Exception:
                        pass
                frames[tf] = _to_utc(pd.concat(parts, ignore_index=True)) if parts else pd.DataFrame()
            sym_map = extract_symbol_map(sym, frames, as_of_utc=run_now_utc)
            symbols_data[sym] = sym_map
            dr = sym_map.get("dealing_range_4h", {})
            m_lbl = str(dr.get("macro_tf", "4h")).upper()
            s_lbl = str(dr.get("setup_tf", "1h"))
            rv = sym_map.get("regime_volatility") or {}
            sc_lbl = f"regime={rv.get('regime_scale', 1.0):.2f}x" if rv else "regime=1.00x"
            print(
                f"[✓] {sym:8s} | price={sym_map.get('last_price')} | {m_lbl}={dr.get('bias_4h')}/{s_lbl}={dr.get('bias_1h')} "
                f"| min_score={sym_map.get('base_min_pool_score')} | {sc_lbl} | key_levels={len(sym_map.get('key_levels', []))} "
                f"| avoid_zones={len(sym_map.get('avoid_zones', []))}"
            )
    finally:
        if feed is not None:
            feed.close()

    raw_news = existing.get("news_blackout_windows", [])
    raw_thin = existing.get("thin_liquidity_windows", [])
    macro_note = str(existing.get("macro_summary", "")).strip()
    if args.events_json:
        ev_payload = json.loads(Path(args.events_json).read_text(encoding="utf-8"))
        raw_news = ev_payload.get("news_blackout_windows", [])
        raw_thin = ev_payload.get("thin_liquidity_windows", [])
        macro_note = str(ev_payload.get("macro_summary", macro_note)).strip()

    news_clean = _validate_windows(raw_news, is_thin=False)
    thin_clean = _validate_windows(raw_thin, is_thin=True)

    payload = {
        "schema_version": 1,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "macro_summary": macro_note,
        "news_blackout_windows": news_clean,
        "thin_liquidity_windows": thin_clean,
        "symbols": symbols_data,
    }
    from app.liquidity_context import atomic_write_json, merge_preserving_manual_plan
    payload = merge_preserving_manual_plan(existing, payload)
    atomic_write_json(out_path, payload)
    if out_path.resolve() == MAP_PATH.resolve():
        try:
            from app.routine_state import update_routine_context_state

            sym_overview = {}
            for sym_k, sym_v in symbols_data.items():
                dr = sym_v.get("dealing_range_4h") or {}
                sym_overview[sym_k] = {
                    "price": sym_v.get("last_price"),
                    "macro_bias": dr.get("bias_4h"),
                    "setup_bias": dr.get("bias_1h"),
                    "key_levels": len(sym_v.get("key_levels") or []),
                    "avoid_zones": len(sym_v.get("avoid_zones") or []),
                }
            state_res = update_routine_context_state(
                updated_by="daily_liquidity_map",
                extra_liquidity={
                    "macro_summary": macro_note,
                    "previous_blackouts": raw_news if args.events_json else existing.get("news_blackout_windows", []),
                    "upcoming_blackouts": news_clean,
                    "upcoming_thin_liquidity": thin_clean,
                    "symbols_overview": sym_overview,
                },
            )
            if not state_res.get("ok", False):
                print(
                    f"[WARNING] Không cập nhật được routine_context_state.json: {state_res.get('error', 'unknown_error')}",
                    file=sys.stderr,
                )
        except Exception as exc:
            print(f"[WARNING] Lỗi cập nhật routine_context_state.json: {exc}", file=sys.stderr)
        try:
            from app.map_plan_archive import append_map_plan_snapshot

            arch_res = append_map_plan_snapshot(payload, source="build_daily_liquidity_map")
            if arch_res.get("appended"):
                print(
                    f"[Archive] Đã lưu lịch sử Map Plan Parquet (snap={arch_res['snapshot_id']}, "
                    f"kl={arch_res['key_levels_added']}, az={arch_res['avoid_zones_added']}, news={arch_res['news_windows_added']})."
                )
        except Exception as exc:
            print(f"[WARNING] Không lưu được lịch sử Map Plan Parquet: {exc}", file=sys.stderr)
        if not args.no_notify:
            try:
                from app.notifier import notify_liquidity_map_updated

                sent_chunks = notify_liquidity_map_updated(
                    settings,
                    payload,
                    source="Cập nhật đầu phiên (Automation / CLI)",
                    sync=True,
                    digest_state_path=MAP_PATH.parent / ".last_notified_map_plan.json",
                )
                if sent_chunks:
                    print(f"[Telegram] Đã gửi thông báo cập nhật Map Plan ({len(sent_chunks)} tin nhắn).")
            except Exception as exc:
                print(f"[WARNING] Không gửi được thông báo Telegram Map Plan: {exc}", file=sys.stderr)
    print(
        f"\nĐã lưu {out_path} (news_blackout={len(news_clean)}, thin_liquidity={len(thin_clean)}, symbols={len(symbols_data)})."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

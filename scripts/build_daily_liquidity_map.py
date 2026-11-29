"""Script xây dựng & kiểm định Bản đồ Key Liquidity Hàng ngày (`data/daily_liquidity_map.json`) cho 5 mã.

Nguyên tắc "KHÔNG ĐOÁN — KHÔNG CẢM TÍNH":
  1. Toàn bộ các mốc Key Liquidity khung lớn (`PMH/PML` tháng trước, `PWH/PWL` tuần trước, `PDH/PDL` ngày giao dịch trước,
     `D1 Confirmed Swings`, `D1 Unmitigated FVG/OB Proximal Edges`, `4h Choppy Mid-Range Avoid Zone`)
     được trích xuất THUẦN TOÁN HỌC trực tiếp từ nến MT5 (`1M`, `1w`, `1d`, `4h`, `1h`).
  2. Lịch tin tức High-Impact (`news_blackout_windows`) và ngày nghỉ lễ thanh khoản mỏng (`thin_liquidity_windows`)
     được nạp qua `--events-json <file>` (hoặc giữ lại các sự kiện chưa hết hạn trong file hiện có), kèm kiểm tra định dạng
     ISO-8601 UTC nghiêm ngặt.

Ví dụ chạy hàng ngày:
    .venv\\Scripts\\python.exe scripts/build_daily_liquidity_map.py
    .venv\\Scripts\\python.exe scripts/build_daily_liquidity_map.py --events-json data/today_events.json
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import sys
from pathlib import Path
from typing import Any

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import get_settings  # noqa: E402
from app.indicators import atr  # noqa: E402
from app.ohlcv_store import ParquetOHLCVStore  # noqa: E402
from app.smc_strategy import (  # noqa: E402
    confirmed_swings,
    determine_structure_bias,
    find_fvgs,
    find_order_blocks,
)

LIVE_SYMBOLS = ("BTCUSDc", "XAUUSDc", "EURUSDc", "USDJPYc", "EURJPYc")
MAP_PATH = ROOT / "data" / "daily_liquidity_map.json"


def _to_utc(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    out = df.assign(datetime=pd.to_datetime(df["datetime"], utc=True))
    return out.sort_values("datetime").drop_duplicates("datetime").reset_index(drop=True)


def _round_price(symbol: str, value: float) -> float:
    s = symbol.upper()
    if "BTC" in s:
        return round(float(value), 2)
    if "XAU" in s or "GOLD" in s:
        return round(float(value), 2)
    if "JPY" in s:
        return round(float(value), 3)
    return round(float(value), 5)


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
        currencies = sorted({str(c).strip().upper() for c in (raw.get("currencies") or ["USD"]) if str(c).strip()})
        entry: dict[str, Any] = {
            "title": title,
            "currencies": currencies,
            "start_utc": start_s,
            "end_utc": end_s,
            "source": str(raw.get("source") or "economic_calendar").strip(),
        }
        if is_thin:
            entry["min_pool_score"] = round(float(raw.get("min_pool_score", 3.5)), 2)
        cleaned.append(entry)
    return sorted(cleaned, key=lambda x: x["start_utc"])


def _synthesize_htf_frames(frames: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    """Dự phòng thuần toán học: nếu thiếu nến 1d / 1w / 1M (ví dụ chạy offline/sandbox trước khi kho kịp lưu),
    tự tổng hợp chuẩn xác từ nến 1h hoặc 4h sẵn có."""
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

    if _to_utc(out.get("4h", pd.DataFrame())).empty:
        out["4h"] = indexed.resample("4h").agg(agg).dropna(subset=["close"]).reset_index()
    if len(_to_utc(out.get("1d", pd.DataFrame()))) < 5:
        out["1d"] = indexed.resample("1D").agg(agg).dropna(subset=["close"]).reset_index()
    if len(_to_utc(out.get("1w", pd.DataFrame()))) < 2:
        out["1w"] = indexed.resample("W-SUN").agg(agg).dropna(subset=["close"]).reset_index()
    return out


def extract_symbol_map(
    symbol: str,
    frames: dict[str, pd.DataFrame],
) -> dict[str, Any]:
    """Trích xuất toàn bộ Key Liquidity D1/W1/M1, Đỉnh/Đáy Phiên đã đóng & Dealing Range 4H bằng toán học thuần túy."""
    frames = _synthesize_htf_frames(frames)
    df_1d = _to_utc(frames.get("1d", pd.DataFrame()))
    df_1w = _to_utc(frames.get("1w", pd.DataFrame()))
    df_1m = _to_utc(frames.get("1M", pd.DataFrame()))
    df_4h = _to_utc(frames.get("4h", pd.DataFrame()))
    df_1h = _to_utc(frames.get("1h", pd.DataFrame()))

    ref_df = df_1h if not df_1h.empty else (df_4h if not df_4h.empty else df_1d)
    if ref_df.empty:
        return {"symbol": symbol, "status": "missing_data", "key_levels": [], "avoid_zones": []}

    last_price = float(ref_df["close"].iloc[-1])
    # Dùng các nến đã đóng của 1h/4h để kiểm tra tính nguyên vẹn (chưa bị đóng thủng)
    closed_check = ref_df.iloc[:-1] if len(ref_df) > 2 else ref_df

    def intact_since(price: float, side: str, formed_at: pd.Timestamp) -> bool:
        sub = closed_check[closed_check["datetime"] > formed_at]
        if sub.empty:
            return True
        if side == "sell":
            return not (sub["close"] > price).any()
        return not (sub["close"] < price).any()

    key_levels: list[dict[str, Any]] = []

    # 1. Previous Completed Month High / Low (PMH / PML)
    if len(df_1m) >= 2:
        prev_m = df_1m.iloc[-2]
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

    # 2. Previous Completed Week High / Low (PWH / PWL)
    if len(df_1w) >= 2:
        prev_w = df_1w.iloc[-2]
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

    # 3. D1 Confirmed Structural Swings & Unmitigated D1 FVG/OB Proximal Edges (60 ngày gần nhất)
    if len(df_1d) >= 10:
        d1_closed = df_1d.iloc[:-1].tail(60).reset_index(drop=True)
        d1_atr_s = atr(d1_closed, 14)
        d1_atr = float(d1_atr_s.iloc[-1]) if not d1_atr_s.empty and pd.notna(d1_atr_s.iloc[-1]) else 0.0

        # PDH / PDL từ nến D1 đóng gần nhất (có thân/biên độ thực sự, bỏ qua nến Chủ Nhật mỏng nếu có)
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
            # Chỉ giữ các mốc cách giá hiện tại <= 4 * ATR_D1 để không làm loãng danh sách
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

        # Unmitigated D1 Order Blocks / FVGs (mép gần giá nhất đóng vai trò mỏ hút thanh khoản / POI hợp lưu)
        for side_z in ("buy", "sell"):
            zones_d1 = find_order_blocks(d1_closed, side_z, left=2) + find_fvgs(d1_closed, side_z)
            for z in zones_d1[-6:]:
                z_dt = pd.Timestamp(z.formed_at)
                edge = z.upper if side_z == "buy" else z.lower
                # Kiểm tra vùng D1 chưa bị giá đóng xuyên thủng hoàn toàn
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

    # 3b. Đỉnh/Đáy Phiên Á & Phiên Âu đã đóng trong ngày + 4H Confirmed Swings (phục vụ cập nhật đầu mỗi phiên)
    if len(df_1h) >= 8:
        h1_closed = df_1h.iloc[:-1].tail(72).reset_index(drop=True)
        last_h1_dt = pd.Timestamp(h1_closed["datetime"].iloc[-1])
        cur_day = last_h1_dt.floor("D")
        today_h1 = h1_closed[h1_closed["datetime"] >= cur_day]
        # Phiên Á (00:00 - 07:00 UTC, tức 07:00 - 14:00 GMT+7): chốt xong khi đã sang >= 07:00 UTC (lượt chạy 13:30 / 18:30 GMT+7)
        if last_h1_dt.hour >= 7 and not today_h1.empty:
            asia_bars = today_h1[today_h1["datetime"].dt.hour < 7]
            if len(asia_bars) >= 3:
                a_hi, a_lo = float(asia_bars["high"].max()), float(asia_bars["low"].min())
                a_end_dt = pd.Timestamp(asia_bars["datetime"].iloc[-1])
                if a_hi > a_lo:
                    if intact_since(a_hi, "sell", a_end_dt):
                        key_levels.append({
                            "kind": "asia_high", "side": "sell", "price": _round_price(symbol, a_hi),
                            "source_tf": "1h", "base_score": 2.9, "formed_at": a_end_dt.isoformat(),
                            "label": f"Asian Session High ({_round_price(symbol, a_hi):g})",
                        })
                    if intact_since(a_lo, "buy", a_end_dt):
                        key_levels.append({
                            "kind": "asia_low", "side": "buy", "price": _round_price(symbol, a_lo),
                            "source_tf": "1h", "base_score": 2.9, "formed_at": a_end_dt.isoformat(),
                            "label": f"Asian Session Low ({_round_price(symbol, a_lo):g})",
                        })
        # Phiên Âu buổi sáng (07:00 - 12:00 UTC, tức 14:00 - 19:00 GMT+7): chốt xong trước mở cửa Mỹ (lượt chạy 18:30 GMT+7)
        if last_h1_dt.hour >= 11 and not today_h1.empty:
            lon_bars = today_h1[(today_h1["datetime"].dt.hour >= 7) & (today_h1["datetime"].dt.hour < 12)]
            if len(lon_bars) >= 3:
                l_hi, l_lo = float(lon_bars["high"].max()), float(lon_bars["low"].min())
                l_end_dt = pd.Timestamp(lon_bars["datetime"].iloc[-1])
                if l_hi > l_lo:
                    if intact_since(l_hi, "sell", l_end_dt):
                        key_levels.append({
                            "kind": "london_high", "side": "sell", "price": _round_price(symbol, l_hi),
                            "source_tf": "1h", "base_score": 3.0, "formed_at": l_end_dt.isoformat(),
                            "label": f"London Session High ({_round_price(symbol, l_hi):g})",
                        })
                    if intact_since(l_lo, "buy", l_end_dt):
                        key_levels.append({
                            "kind": "london_low", "side": "buy", "price": _round_price(symbol, l_lo),
                            "source_tf": "1h", "base_score": 3.0, "formed_at": l_end_dt.isoformat(),
                            "label": f"London Session Low ({_round_price(symbol, l_lo):g})",
                        })

    if len(df_4h) >= 16:
        h4_closed = df_4h.iloc[:-1].tail(45).reset_index(drop=True)
        h4_atr_s = atr(h4_closed, 14)
        h4_atr = float(h4_atr_s.iloc[-1]) if not h4_atr_s.empty and pd.notna(h4_atr_s.iloc[-1]) else 0.0
        for sw4 in confirmed_swings(h4_closed, left=2, right=2)[-6:]:
            sw4_dt = pd.Timestamp(h4_closed.iloc[sw4.index]["datetime"])
            side4 = "sell" if sw4.kind == "high" else "buy"
            if not intact_since(sw4.price, side4, sw4_dt):
                continue
            if h4_atr > 0 and abs(sw4.price - last_price) > 5.0 * h4_atr:
                continue
            key_levels.append({
                "kind": f"h4_{sw4.kind}",
                "side": side4,
                "price": _round_price(symbol, sw4.price),
                "source_tf": "4h",
                "base_score": 3.0,
                "formed_at": sw4_dt.isoformat(),
                "label": f"H4 Swing {'High' if sw4.kind == 'high' else 'Low'} ({_round_price(symbol, sw4.price):g})",
            })

    # 3c. Điểm Tựa Vòng Lặp Đầu Tuần (Weekly S/R Anchor — Neo trước 00:00 UTC Thứ Hai + Lọc Cân Bằng 10 Ngày D1)
    # Giữ cố định tối đa 3 vùng Mua chiết khấu (<= Equilibrium 10d) & 3 vùng Bán định giá cao (>= Equilibrium 10d) suốt tuần.
    # Khi thị trường FX/Vàng đã đóng cửa tuần vào Thứ Sáu >= 21:00 UTC (xem trước bản đồ vào Thứ Bảy/Chủ Nhật), tự neo sang Thứ Hai tuần mới.
    ref_last_dt = pd.Timestamp(ref_df["datetime"].iloc[-1])
    if symbol != "BTCUSDc" and ref_last_dt.weekday() == 4 and ref_last_dt.hour >= 21:
        mon_00 = (ref_last_dt + pd.Timedelta(days=3)).floor("D")
    else:
        mon_00 = (ref_last_dt - pd.Timedelta(days=ref_last_dt.weekday())).floor("D")
    h1_wk = df_1h[df_1h["datetime"] < mon_00].tail(360).reset_index(drop=True)
    h4_wk = df_4h[df_4h["datetime"] < mon_00].tail(90).reset_index(drop=True)
    d1_wk = df_1d[df_1d["datetime"] < mon_00].tail(30).reset_index(drop=True)

    if len(h1_wk) >= 30 and len(d1_wk) >= 6:
        wk_ref_px = float(h1_wk["close"].iloc[-1])
        h1_wk_atr_s = atr(h1_wk, 14)
        h1_wk_atr = float(h1_wk_atr_s.iloc[-1]) if not h1_wk_atr_s.empty and pd.notna(h1_wk_atr_s.iloc[-1]) else 0.0
        if h1_wk_atr > 0:
            d10 = d1_wk.tail(10)
            eq_10d = float((d10["high"].max() + d10["low"].min()) / 2.0)
            # Giữ nguyên vẹn trục cân bằng 10 ngày D1 (không kẹp theo giá đóng cửa Thứ Sáu) để bảo toàn tâm lý
            # Đảo Vai Trò Kháng Cự <-> Hỗ Trợ (Role-Reversal / S/R Flip) khi giá bứt phá qua mốc đóng cửa tuần.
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
                            buy_wk_cands.append((3.90, px_v, f"🎯 Điểm Tựa Tuần H4 Mua ({_round_price(symbol, px_v):g})"))
                        if px_v >= sell_min_px:
                            sell_wk_cands.append((3.90, px_v, f"🎯 Điểm Tựa Tuần H4 Bán ({_round_price(symbol, px_v):g})"))

            for sw1 in confirmed_swings(h1_wk.tail(240).reset_index(drop=True), left=3, right=3):
                px1 = float(sw1.price)
                if px1 <= buy_max_px:
                    buy_wk_cands.append((3.70, px1, f"🎯 Điểm Tựa Tuần H1 Mua ({_round_price(symbol, px1):g})"))
                if px1 >= sell_min_px:
                    sell_wk_cands.append((3.70, px1, f"🎯 Điểm Tựa Tuần H1 Bán ({_round_price(symbol, px1):g})"))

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
                        "source_tf": "1h",
                        "base_score": round(sc, 2),
                        "touch_count": 2,
                        "persistent_sr": True,
                        "formed_at": mon_00.isoformat(),
                        "label": lbl,
                    })

    # 3d. Dấu Chân Hấp Thụ & Râu Thanh Lý Cực Đoan (Climax Liquidation Cascade Wick — Market Maker Psychology)
    # Nến H1 giãn biên đột biến (>= 1.9 * ATR_H1) kèm râu rút chân >= 42% tổng biên độ đánh dấu điểm đám đông bị thanh lý/FOMO
    # và tổ chức đặt tường Limit hấp thụ; khi giá quay lại quét mỏm râu này lần 2 tạo tín hiệu đảo chiều xác suất cao.
    if len(df_1h) >= 24:
        h1_clx_base = df_1h.iloc[:-1].tail(120).reset_index(drop=True)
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
                if rng_k < 1.9 * clx_atr:
                    continue
                k_dt = pd.Timestamp(h1_clx["datetime"].iloc[k])
                up_w = hh[k] - max(ho[k], hc[k])
                dn_w = min(ho[k], hc[k]) - hl[k]
                after_c = hc[k + 1 :]
                if up_w >= 0.42 * rng_k and (len(after_c) == 0 or not (after_c > hh[k]).any()) and abs(hh[k] - last_price) <= 6.5 * clx_atr:
                    px_hi = _round_price(symbol, float(hh[k]))
                    key_levels.append({
                        "kind": "climax_high",
                        "side": "sell",
                        "price": px_hi,
                        "source_tf": "1h",
                        "base_score": 3.75,
                        "touch_count": 2,
                        "formed_at": k_dt.isoformat(),
                        "label": f"💥 Râu Thanh Lý Đỉnh H1 ({px_hi:g})",
                    })
                if dn_w >= 0.42 * rng_k and (len(after_c) == 0 or not (after_c < hl[k]).any()) and abs(hl[k] - last_price) <= 6.5 * clx_atr:
                    px_lo = _round_price(symbol, float(hl[k]))
                    key_levels.append({
                        "kind": "climax_low",
                        "side": "buy",
                        "price": px_lo,
                        "source_tf": "1h",
                        "base_score": 3.75,
                        "touch_count": 2,
                        "formed_at": k_dt.isoformat(),
                        "label": f"💥 Râu Thanh Lý Đáy H1 ({px_lo:g})",
                    })

    # Khử trùng lặp theo (kind, price)
    dedup_levels: list[dict[str, Any]] = []
    seen = set()
    for kl in key_levels:
        k = (kl["kind"], kl["price"])
        if k not in seen:
            seen.add(k)
            dedup_levels.append(kl)

    # 4. Dealing Range 4H & Vùng Nhiễu Giữa Biên (Choppy Equilibrium Dead-Zone)
    dealing_range: dict[str, Any] = {}
    avoid_zones: list[dict[str, Any]] = []
    bias_4h = determine_structure_bias(df_4h.iloc[:-1].tail(60).reset_index(drop=True), left=2) if len(df_4h) >= 12 else None
    bias_1h = determine_structure_bias(df_1h.iloc[:-1].tail(60).reset_index(drop=True), left=2) if len(df_1h) >= 12 else None

    if len(df_4h) >= 20:
        dr_sub = df_4h.iloc[:-1].tail(30)
        dr_hi = float(dr_sub["high"].max())
        dr_lo = float(dr_sub["low"].min())
        dr_span = max(dr_hi - dr_lo, 1e-9)
        dr_eq = dr_lo + 0.5 * dr_span
        dealing_range = {
            "high": _round_price(symbol, dr_hi),
            "low": _round_price(symbol, dr_lo),
            "equilibrium": _round_price(symbol, dr_eq),
            "bias_4h": bias_4h,
            "bias_1h": bias_1h,
        }
        # Khi 1h và 4h lệch pha (hoặc 4h không rõ xu hướng), dải trung tâm 46%–54% quanh Equilibrium là vùng giằng co R:R kém
        if bias_4h is None or (bias_1h is not None and bias_1h != bias_4h):
            az_lo = _round_price(symbol, dr_lo + 0.46 * dr_span)
            az_hi = _round_price(symbol, dr_lo + 0.54 * dr_span)
            avoid_zones.append({
                "lower": az_lo,
                "upper": az_hi,
                "min_pool_score": 3.05,
                "reason": f"Vùng cân bằng giằng co 4H Equilibrium ({az_lo:g}–{az_hi:g}) khi cấu trúc 1H/4H lệch pha ({bias_1h}/{bias_4h})",
            })

    return {
        "symbol": symbol,
        "last_price": _round_price(symbol, last_price),
        "dealing_range_4h": dealing_range,
        "key_levels": dedup_levels,
        "avoid_zones": avoid_zones,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Xây dựng bản đồ Key Liquidity HTF & Lịch tin đỏ cho 5 mã.")
    parser.add_argument("--symbols", default=",".join(LIVE_SYMBOLS))
    parser.add_argument("--output", default=str(MAP_PATH))
    parser.add_argument("--events-json", default=None, help="File JSON chứa news_blackout_windows & thin_liquidity_windows.")
    parser.add_argument("--offline", action="store_true", help="Chỉ đọc từ ParquetOHLCVStore cục bộ (không gọi MT5).")
    args = parser.parse_args()

    out_path = Path(args.output)
    existing: dict[str, Any] = {}
    if out_path.exists():
        try:
            existing = json.loads(out_path.read_text(encoding="utf-8"))
        except Exception:
            existing = {}

    settings = get_settings()
    live_store = ParquetOHLCVStore(settings.ohlcv_dir)
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    feed = None
    if not args.offline:
        try:
            from app.market_data import MT5Feed
            feed = MT5Feed(settings)
        except Exception as exc:
            print(f"[!] Không kết nối được MT5 ({exc}) -> Dùng kho OHLCV cục bộ.")

    tf_counts = {"1M": 14, "1w": 28, "1d": 75, "4h": 150, "1h": 420}
    symbols_data: dict[str, Any] = {}
    for sym in [s.strip() for s in args.symbols.split(",") if s.strip()]:
        frames: dict[str, pd.DataFrame] = {}
        key = sym.strip().upper()
        for tf, cnt in tf_counts.items():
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
                            live_store.save_frame(tf, key, df_m)
                        except Exception:
                            pass
                except Exception:
                    pass
            frames[tf] = _to_utc(pd.concat(parts, ignore_index=True)) if parts else pd.DataFrame()
        sym_map = extract_symbol_map(sym, frames)
        symbols_data[sym] = sym_map
        dr = sym_map.get("dealing_range_4h", {})
        print(
            f"[✓] {sym:8s} | price={sym_map.get('last_price')} | 4H={dr.get('bias_4h')}/1H={dr.get('bias_1h')} "
            f"| key_levels={len(sym_map.get('key_levels', []))} | avoid_zones={len(sym_map.get('avoid_zones', []))}"
        )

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
    from app.liquidity_context import merge_preserving_manual_plan
    payload = merge_preserving_manual_plan(existing, payload)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    tmp_path.replace(out_path)
    print(
        f"\nĐã lưu {out_path} (news_blackout={len(news_clean)}, thin_liquidity={len(thin_clean)}, symbols={len(symbols_data)})."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

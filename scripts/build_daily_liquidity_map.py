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
    out = df.copy()
    out["datetime"] = pd.to_datetime(out["datetime"], utc=True)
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


def extract_symbol_map(
    symbol: str,
    frames: dict[str, pd.DataFrame],
) -> dict[str, Any]:
    """Trích xuất toàn bộ Key Liquidity D1/W1/M1 & Dealing Range 4H bằng toán học thuần túy."""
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
                "min_pool_score": 3.5,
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

    tf_counts = {"1M": 12, "1w": 26, "1d": 70, "4h": 120, "1h": 120}
    symbols_data: dict[str, Any] = {}
    for sym in [s.strip() for s in args.symbols.split(",") if s.strip()]:
        frames: dict[str, pd.DataFrame] = {}
        key = sym.strip().upper()
        for tf, cnt in tf_counts.items():
            df = pd.DataFrame()
            if feed is not None:
                try:
                    df = feed.fetch_rates(sym, tf, count=cnt)
                except Exception:
                    df = pd.DataFrame()
            if df is None or df.empty:
                df = tuning_store.load_frame(tf, key)
            if df is None or df.empty:
                df = live_store.load_frame(tf, key)
            frames[tf] = df if df is not None else pd.DataFrame()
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

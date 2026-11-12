"""Script kéo dữ liệu lịch sử từ MT5:
1. Kéo nến Rates (H1, H4, D1, W1, M1) từ MT5 để đảm bảo có > 500 nến, đủ 100% cho EMA200 và cấu trúc H4.
2. Từ nến M1, tự động tính toán (resample) ra các khung đặc thù của SMC: 3min, 9min, 20min, 45min.
3. Sinh tick giả lập từ M1 cho các ngày cũ để lưu vào ParquetTickStore (giúp SMC Auto Engine có đủ lịch sử khởi động).
4. Kéo tick thật (Real Ticks) cho 5-7 ngày gần nhất để đảm bảo độ chính xác micro-structure.
5. Cập nhật và làm mới toàn bộ cache OHLCV.
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone, timedelta
import glob
import logging
import os
import sys

import pandas as pd
import numpy as np

# Đảm bảo import được app
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from app.config import get_settings
from app.parquet_store import ParquetTickStore
from app.ohlcv_store import ParquetOHLCVStore
from app.analyzer import snapshot_from_store
from app.indicators import resample_ticks

try:
    import MetaTrader5 as mt5
except ImportError:
    mt5 = None

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("backfill")


def resolve_symbol(symbol_name: str) -> str:
    """Tìm đúng tên symbol trong MT5 không phân biệt hoa thường."""
    if mt5 is None:
        return symbol_name
    symbols = mt5.symbols_get()
    if symbols:
        for s in symbols:
            if s.name.casefold() == symbol_name.casefold():
                return s.name
    return symbol_name


def rates_to_dataframe(rates: np.ndarray | list) -> pd.DataFrame:
    """Chuyển đổi mảng rates từ MT5 thành DataFrame chuẩn."""
    if rates is None or len(rates) == 0:
        return pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "volume", "volume_real", "tick_count"])
    df = pd.DataFrame(rates)
    df["datetime"] = pd.to_datetime(df["time"], unit="s", utc=True)
    df["volume"] = df["tick_volume"].astype(float)
    df["volume_real"] = df["real_volume"].astype(float) if "real_volume" in df.columns else 0.0
    df["tick_count"] = df["tick_volume"].astype(int)
    return df[["datetime", "open", "high", "low", "close", "volume", "volume_real", "tick_count"]].sort_values("datetime").reset_index(drop=True)


def m1_to_ticks(df_m1: pd.DataFrame, symbol: str) -> list[dict]:
    """Chuyển đổi nến M1 thành 4 ticks (Open, Low/High, High/Low, Close) để lưu vào TickStore."""
    ticks = []
    spread_est = 0.20  # ước tính spread mặc định nếu không có tick
    for _, row in df_m1.iterrows():
        base_ms = int(row["datetime"].timestamp() * 1000)
        open_p = float(row["open"])
        high_p = float(row["high"])
        low_p = float(row["low"])
        close_p = float(row["close"])
        vol = max(1.0, float(row["volume"]) / 4.0)

        # 4 điểm giá mỗi phút
        if close_p >= open_p:
            points = [(0, open_p), (15000, low_p), (30000, high_p), (45000, close_p)]
        else:
            points = [(0, open_p), (15000, high_p), (30000, low_p), (45000, close_p)]

        for offset_ms, p in points:
            ticks.append({
                "time_msc": base_ms + offset_ms,
                "bid": p,
                "ask": p + spread_est,
                "last": p,
                "volume": vol,
                "volume_real": vol,
                "flags": 4,
                "symbol": symbol.upper(),
            })
    return ticks


def resample_m1_frame(df_m1: pd.DataFrame, tf_pandas: str) -> pd.DataFrame:
    """Resample nến M1 thành khung thời gian bất kỳ (ví dụ 3min, 9min, 20min, 45min)."""
    if df_m1.empty:
        return pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "volume", "volume_real", "tick_count"])
    df = df_m1.copy().set_index("datetime")
    agg = {
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last",
        "volume": "sum",
        "volume_real": "sum",
        "tick_count": "sum",
    }
    res = df.resample(tf_pandas).agg(agg).dropna(subset=["close"]).reset_index()
    return res


def run_full_backfill(symbol_arg: str | None, days: int) -> None:
    if mt5 is None:
        print("❌ Lỗi: Thư viện MetaTrader5 chưa được cài đặt!")
        return

    if not mt5.initialize():
        print(f"❌ Không thể kết nối MT5: {mt5.last_error()}")
        print("💡 Hãy đảm bảo phần mềm MetaTrader 5 trên máy tính đang mở và đã đăng nhập tài khoản.")
        return

    settings = get_settings()
    raw_sym = symbol_arg or settings.symbol or "XAUUSDC"
    canonical_symbol = resolve_symbol(raw_sym)
    mt5.symbol_select(canonical_symbol, True)

    storage_sym = canonical_symbol.upper()
    print("=" * 65)
    print(f"🚀 BẮT ĐẦU NẠP DỮ LIỆU MT5 (RATES + TICKS) CHO {canonical_symbol}")
    print(f"📅 Mục tiêu: Tối thiểu {days} ngày lịch sử để đủ điều kiện EMA200")
    print("=" * 65)

    ohlcv_store = ParquetOHLCVStore(settings.ohlcv_dir)
    tick_store = ParquetTickStore(settings.parquet_dir)

    # 1. KÉO NẾN H1, H4, D1 TRỰC TIẾP TỪ MT5
    print("\n1️⃣  Đang kéo lịch sử nến H1, H4, D1 trực tiếp từ MT5...")
    h1_count = max(500, days * 24)
    h4_count = max(300, days * 6)
    d1_count = max(100, days)

    rates_h1 = mt5.copy_rates_from_pos(canonical_symbol, mt5.TIMEFRAME_H1, 0, h1_count)
    rates_h4 = mt5.copy_rates_from_pos(canonical_symbol, mt5.TIMEFRAME_H4, 0, h4_count)
    rates_d1 = mt5.copy_rates_from_pos(canonical_symbol, mt5.TIMEFRAME_D1, 0, d1_count)

    df_h1 = rates_to_dataframe(rates_h1)
    df_h4 = rates_to_dataframe(rates_h4)
    df_d1 = rates_to_dataframe(rates_d1)

    print(f"   ✓ Nến H1: {len(df_h1)} nến (Từ {df_h1['datetime'].min().strftime('%Y-%m-%d') if not df_h1.empty else 'N/A'} -> nay)")
    print(f"   ✓ Nến H4: {len(df_h4)} nến (Từ {df_h4['datetime'].min().strftime('%Y-%m-%d') if not df_h4.empty else 'N/A'} -> nay)")
    print(f"   ✓ Nến D1: {len(df_d1)} nến")

    if len(df_h1) >= 200:
        print("   👉 ĐÃ ĐỦ ĐIỀU KIỆN CHO EMA200 KHUNG H1! (yêu cầu 200 nến)")
    if len(df_h4) >= 200:
        print("   👉 ĐÃ ĐỦ ĐIỀU KIỆN CHO EMA200 KHUNG H4! (yêu cầu 200 nến)")

    # Lưu H1, H4, D1
    ohlcv_store.save_frame("1h", storage_sym, df_h1)
    ohlcv_store.save_frame("4h", storage_sym, df_h4)
    ohlcv_store.save_frame("1d", storage_sym, df_d1)

    # 2. KÉO NẾN M1 ĐỂ RESAMPLE CÁC KHUNG ĐẶC THÙ (3min, 9min, 20min, 45min)
    print("\n2️⃣  Đang kéo nến M1 (1 phút) để resample các khung 3m, 9m, 20m, 45m...")
    m1_bars_needed = min(50000, max(14400, days * 1440))
    rates_m1 = mt5.copy_rates_from_pos(canonical_symbol, mt5.TIMEFRAME_M1, 0, m1_bars_needed)
    df_m1 = rates_to_dataframe(rates_m1)
    print(f"   ✓ Đã lấy {len(df_m1):,} nến M1 từ MT5.")

    if not df_m1.empty:
        df_3m = resample_m1_frame(df_m1, "3min")
        df_9m = resample_m1_frame(df_m1, "9min")
        df_20m = resample_m1_frame(df_m1, "20min")
        df_45m = resample_m1_frame(df_m1, "45min")

        ohlcv_store.save_frame("3min", storage_sym, df_3m)
        ohlcv_store.save_frame("9min", storage_sym, df_9m)
        ohlcv_store.save_frame("20min", storage_sym, df_20m)
        ohlcv_store.save_frame("45min", storage_sym, df_45m)

        print(f"   ✓ Đã tạo nến 3min:  {len(df_3m):,} nến")
        print(f"   ✓ Đã tạo nến 9min:  {len(df_9m):,} nến")
        print(f"   ✓ Đã tạo nến 20min: {len(df_20m):,} nến")
        print(f"   ✓ Đã tạo nến 45min: {len(df_45m):,} nến")

    # 3. KÉO REAL TICKS TỪ BROKER (CHO 5-7 NGÀY GẦN NHẤT)
    print("\n3️⃣  Đang kéo Real Ticks từ MT5 cho 7 ngày gần nhất...")
    now = datetime.now(timezone.utc)
    t7 = now - timedelta(days=7)
    real_ticks_raw = mt5.copy_ticks_range(canonical_symbol, int(t7.timestamp()), int(now.timestamp()), mt5.COPY_TICKS_ALL)
    real_tick_count = len(real_ticks_raw) if real_ticks_raw is not None else 0
    print(f"   ✓ Nhận {real_tick_count:,} real ticks từ broker.")

    if real_ticks_raw is not None and real_tick_count > 0:
        parsed_real_ticks = []
        for tick in real_ticks_raw:
            parsed_real_ticks.append({
                "time_msc": int(tick[0]) * 1000 + int(getattr(tick, "time_msc", 0) % 1000),
                "bid": float(tick[1]),
                "ask": float(tick[2]),
                "last": float(tick[3]),
                "volume": float(tick[4]),
                "time": int(tick[0]),
                "flags": int(tick[6]) if len(tick) > 6 else 4,
                "volume_real": float(tick[7]) if len(tick) > 7 else float(tick[4]),
                "symbol": storage_sym,
            })
        written_real = tick_store.append_ticks_sync(parsed_real_ticks)
        print(f"   ✓ Đã ghi {written_real:,} real ticks vào ParquetTickStore.")

    # 4. BỔ SUNG TICKS TỪ M1 CHO CÁC NGÀY TRƯỚC ĐÓ (NẾU THIẾU)
    if not df_m1.empty:
        print("\n4️⃣  Tạo ticks lịch sử từ M1 cho các ngày cũ để SMC Auto Engine không bị thiếu lịch sử...")
        cutoff_msc = int(t7.timestamp() * 1000)
        older_m1 = df_m1[df_m1["datetime"] < t7]
        if not older_m1.empty:
            synthetic_ticks = m1_to_ticks(older_m1, storage_sym)
            written_synth = tick_store.append_ticks_sync(synthetic_ticks)
            print(f"   ✓ Đã bổ sung {written_synth:,} ticks lịch sử từ nến M1.")

    mt5.shutdown()

    # 5. CẬP NHẬT SNAPSHOT VÀ IN KẾT QUẢ PHÂN TÍCH
    print("\n5️⃣  Đang cập nhật phân tích Snapshot...")
    try:
        snap = snapshot_from_store(settings, symbol=storage_sym)
        if snap:
            print("=" * 65)
            print(f"🎉 NẠP DỮ LIỆU THÀNH CÔNG!")
            print(f"   📌 Symbol:   {snap.symbol}")
            print(f"   📌 Giá cuối: {snap.last_price}")
            print(f"   📌 Trend H1: {snap.trend_h1}")
            print(f"   📌 Trend H4: {snap.trend_h4}")
            print(f"   📌 Bias:     {snap.bias}")
            print(f"   📌 Số vùng thanh khoản (Zones): {len(snap.zones)}")
            print("=" * 65)
    except Exception as exc:
        print(f"⚠️ Lưu ý: Snapshot update warning: {exc}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Kéo đầy đủ nến Rates (H1, H4) và Ticks từ MT5 để đủ EMA200")
    parser.add_argument("--symbol", default=None, help="Tên symbol (ví dụ: XAUUSDc, XAUUSDM)")
    parser.add_argument("--days", type=int, default=45, help="Số ngày nến cần lấy (mặc định: 45 ngày để có >500 nến H1, >250 nến H4)")
    args = parser.parse_args()

    run_full_backfill(args.symbol, args.days)


if __name__ == "__main__":
    main()

"""Script kéo dữ liệu lịch sử từ MT5:
1. Kéo đầy đủ 23 khung nến OHLCV (21 khung MT5 gốc + 9m & 45m tự động resample).
2. Lưu vào ParquetOHLCVStore với đầy đủ lịch sử cho mọi khung thời gian.
3. Kéo Real Ticks cho 5-7 ngày gần nhất để lưu vào ParquetTickStore.
4. Bổ sung ticks từ M1 cho các ngày cũ để SMC Auto Engine có đủ lịch sử khởi động.
5. Cập nhật và làm mới toàn bộ cache Snapshot.
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone, timedelta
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
from app.ingestion import (
    ALL_23_TIMEFRAMES,
    _MT5_TIMEFRAME_MAP,
    _CUSTOM_RESAMPLE_MAP,
    _rates_to_dataframe,
    _resample_rates_frame,
)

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


def m1_to_ticks(df_m1: pd.DataFrame, symbol: str) -> list[dict]:
    """Chuyển đổi nến M1 thành 4 ticks (Open, Low/High, High/Low, Close) để lưu vào TickStore."""
    ticks = []
    spread_est = 0.20
    for _, row in df_m1.iterrows():
        base_ms = int(row["datetime"].timestamp() * 1000)
        open_p = float(row["open"])
        high_p = float(row["high"])
        low_p = float(row["low"])
        close_p = float(row["close"])
        vol = max(1.0, float(row["volume"]) / 4.0)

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


def _calc_target_bars(tf: str, days: int, user_count: int | None = None) -> int:
    """Tính số lượng nến hợp lý cần lấy dựa trên khung thời gian và số ngày yêu cầu."""
    if user_count is not None and user_count > 0:
        return user_count

    # Minute frames
    if tf == "1min":
        return min(50000, max(14400, days * 1440))
    if tf in ("2min", "3min", "4min", "5min"):
        return min(30000, max(5000, days * 300))
    if tf in ("6min", "9min", "10min", "12min", "15min"):
        return min(20000, max(2000, days * 100))
    if tf in ("20min", "30min", "45min"):
        return min(10000, max(1000, days * 40))

    # Hour frames
    if tf in ("1h", "2h", "3h"):
        return min(10000, max(500, days * 24))
    if tf in ("4h", "6h", "8h", "12h"):
        return min(5000, max(300, days * 6))

    # Day / Week / Month
    if tf == "1d":
        return min(2000, max(200, days))
    if tf in ("1w", "1M"):
        return 300

    return 500


def run_full_backfill(symbol_arg: str | None, days: int, count_arg: int | None = None) -> None:
    if mt5 is None:
        print("❌ Lỗi: Thư viện MetaTrader5 chưa được cài đặt!")
        return

    if not mt5.initialize():
        print(f"❌ Không thể kết nối MT5: {mt5.last_error()}")
        print("💡 Hãy đảm bảo phần mềm MetaTrader 5 trên máy tính đang mở và đã đăng nhập tài khoản demo.")
        return

    settings = get_settings()
    raw_sym = symbol_arg or settings.symbol or "XAUUSDC"
    canonical_symbol = resolve_symbol(raw_sym)
    mt5.symbol_select(canonical_symbol, True)

    storage_sym = canonical_symbol.upper()
    print("=" * 70)
    print(f"🚀 BẮT ĐẦU NẠP ĐẦY ĐỦ 23 KHUNG NẾN CHO {canonical_symbol}")
    print(f"📅 Mục tiêu: {days} ngày lịch sử (21 khung MT5 native + 2 khung 9m, 45m)")
    print("=" * 70)

    ohlcv_store = ParquetOHLCVStore(settings.ohlcv_dir)
    tick_store = ParquetTickStore(settings.parquet_dir)

    # 1. KÉO ĐỦ TẤT CẢ 23 KHUNG THỜI GIAN
    print("\n1️⃣  Đang kéo lịch sử nến cho toàn bộ 23 timeframes...")
    frames_cache: dict[str, pd.DataFrame] = {}
    synced_counts: dict[str, int] = {}

    for idx, tf in enumerate(ALL_23_TIMEFRAMES, 1):
        target_bars = _calc_target_bars(tf, days, count_arg)
        df_frame = pd.DataFrame()

        if tf in _MT5_TIMEFRAME_MAP:
            mt5_tf_code = _MT5_TIMEFRAME_MAP[tf]
            raw_rates = mt5.copy_rates_from_pos(canonical_symbol, mt5_tf_code, 0, target_bars)
            df_frame = _rates_to_dataframe(raw_rates)
            frames_cache[tf] = df_frame
            method_desc = "MT5 native"
        elif tf in _CUSTOM_RESAMPLE_MAP:
            base_tf, target_rule, mult = _CUSTOM_RESAMPLE_MAP[tf]
            # Sử dụng nến cơ sở đã kéo nếu có, hoặc kéo bổ sung từ MT5
            if base_tf in frames_cache and not frames_cache[base_tf].empty:
                df_base = frames_cache[base_tf]
            else:
                mt5_base_code = _MT5_TIMEFRAME_MAP[base_tf]
                raw_base = mt5.copy_rates_from_pos(canonical_symbol, mt5_base_code, 0, target_bars * mult + 100)
                df_base = _rates_to_dataframe(raw_base)
                frames_cache[base_tf] = df_base
            df_frame = _resample_rates_frame(df_base, target_rule).tail(target_bars).reset_index(drop=True)
            frames_cache[tf] = df_frame
            method_desc = f"Resample từ {base_tf}"
        else:
            method_desc = "N/A"

        if not df_frame.empty:
            ohlcv_store.save_frame(tf, storage_sym, df_frame)
            synced_counts[tf] = len(df_frame)
            date_range_txt = f"{df_frame['datetime'].min().strftime('%Y-%m-%d')} -> nay"
            print(f"   ✓ [{idx:02d}/23] {tf:<6}: {len(df_frame):>6,} nến ({method_desc:<16} | {date_range_txt})")
        else:
            synced_counts[tf] = 0
            print(f"   ⚠️ [{idx:02d}/23] {tf:<6}: Không có dữ liệu ({method_desc})")

    # Kiểm tra điều kiện EMA200 cho H1 và H4
    df_h1 = frames_cache.get("1h", pd.DataFrame())
    df_h4 = frames_cache.get("4h", pd.DataFrame())
    if len(df_h1) >= 200:
        print("   👉 ĐÃ ĐỦ ĐIỀU KIỆN CHO EMA200 KHUNG H1! (yêu cầu 200 nến)")
    if len(df_h4) >= 200:
        print("   👉 ĐÃ ĐỦ ĐIỀU KIỆN CHO EMA200 KHUNG H4! (yêu cầu 200 nến)")

    # 2. KÉO REAL TICKS TỪ BROKER (CHO 5-7 NGÀY GẦN NHẤT)
    print("\n2️⃣  Đang kéo Real Ticks từ MT5 cho 7 ngày gần nhất...")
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

    # 3. BỔ SUNG TICKS TỪ M1 CHO CÁC NGÀY TRƯỚC ĐÓ (NẾU THIẾU)
    df_m1 = frames_cache.get("1min", pd.DataFrame())
    if not df_m1.empty:
        print("\n3️⃣  Tạo ticks lịch sử từ M1 cho các ngày cũ để SMC Auto Engine không bị thiếu lịch sử...")
        cutoff_msc = int(t7.timestamp() * 1000)
        older_m1 = df_m1[df_m1["datetime"] < t7]
        if not older_m1.empty:
            synthetic_ticks = m1_to_ticks(older_m1, storage_sym)
            written_synth = tick_store.append_ticks_sync(synthetic_ticks)
            print(f"   ✓ Đã bổ sung {written_synth:,} ticks lịch sử từ nến M1.")

    mt5.shutdown()

    # 4. CẬP NHẬT SNAPSHOT VÀ IN TỔNG KẾT
    print("\n4️⃣  Đang cập nhật phân tích Snapshot...")
    try:
        snap = snapshot_from_store(settings, symbol=storage_sym)
        if snap:
            print("=" * 70)
            print("🎉 NẠP DỮ LIỆU ĐỦ 23 KHUNG THÀNH CÔNG!")
            print(f"   📌 Symbol:      {snap.symbol}")
            print(f"   📌 Giá hiện tại: {snap.last_price}")
            print(f"   📌 Trend H1:    {snap.trend_h1}")
            print(f"   📌 Trend H4:    {snap.trend_h4}")
            print(f"   📌 Bias:        {snap.bias}")
            print(f"   📌 Số khung đã nạp thành công: {sum(1 for c in synced_counts.values() if c > 0)}/23")
            print(f"   📌 Số vùng thanh khoản (Zones): {len(snap.zones)}")
            print("=" * 70)
    except Exception as exc:
        print(f"⚠️ Lưu ý: Snapshot update warning: {exc}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Kéo đầy đủ 23 khung nến Rates (21 MT5 + 9m, 45m) và Ticks từ MT5")
    parser.add_argument("--symbol", default=None, help="Tên symbol (ví dụ: XAUUSDc, XAUUSDM)")
    parser.add_argument("--days", type=int, default=45, help="Số ngày lịch sử (mặc định: 45 ngày)")
    parser.add_argument("--count", type=int, default=None, help="Số nến cố định mỗi khung (tùy chọn)")
    args = parser.parse_args()

    run_full_backfill(args.symbol, args.days, args.count)


if __name__ == "__main__":
    main()

from __future__ import annotations

import asyncio
import logging
import os
import threading
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import pandas as pd

try:  # MetaTrader5 là dependency tuỳ chọn
    import MetaTrader5 as mt5  # type: ignore
except Exception:  # pragma: no cover - optional
    mt5 = None  # type: ignore

from .config import Settings
from .parquet_store import ParquetTickStore, downsample_per_second_extremes

logger = logging.getLogger(__name__)


def _parse_mt5_tick(raw_tick: Any) -> Dict[str, Any]:
    fields = ["time", "bid", "ask", "last", "volume", "time_msc", "flags", "volume_real"]
    if isinstance(raw_tick, dict):
        values = raw_tick
    elif hasattr(raw_tick, "_asdict"):
        values = raw_tick._asdict()
    else:
        values = dict(zip(fields, raw_tick))
    time_value = values.get("time", 0)
    time_msc_value = values.get("time_msc")
    time_msc = int(time_msc_value if time_msc_value is not None else time_value * 1000)
    last_value = values.get("last")
    volume_value = values.get("volume", 0)
    volume_real_value = values.get("volume_real")
    return {
        "time_msc": time_msc,
        "bid": float(values["bid"]) if values.get("bid") is not None else None,
        "ask": float(values["ask"]) if values.get("ask") is not None else None,
        "last": float(last_value) if last_value else None,
        "volume": float(volume_value or 0.0),
        "volume_real": float(volume_real_value if volume_real_value is not None else volume_value or 0.0),
        "flags": int(values.get("flags") or 0),
    }


@dataclass
class IngestStats:
    written: int
    fetched: int
    newest_msc: Optional[int]
    purge_files: int


_MT5_TIMEFRAME_MAP: dict[str, int] = {
    # 11 khung phút chuẩn MT5
    "1min": 1,        # mt5.TIMEFRAME_M1
    "2min": 2,        # mt5.TIMEFRAME_M2
    "3min": 3,        # mt5.TIMEFRAME_M3
    "4min": 4,        # mt5.TIMEFRAME_M4
    "5min": 5,        # mt5.TIMEFRAME_M5
    "6min": 6,        # mt5.TIMEFRAME_M6
    "10min": 10,      # mt5.TIMEFRAME_M10
    "12min": 12,      # mt5.TIMEFRAME_M12
    "15min": 15,      # mt5.TIMEFRAME_M15
    "20min": 20,      # mt5.TIMEFRAME_M20
    "30min": 30,      # mt5.TIMEFRAME_M30
    # 7 khung giờ chuẩn MT5
    "1h": 16385,      # mt5.TIMEFRAME_H1
    "2h": 16386,      # mt5.TIMEFRAME_H2
    "3h": 16387,      # mt5.TIMEFRAME_H3
    "4h": 16388,      # mt5.TIMEFRAME_H4
    "6h": 16390,      # mt5.TIMEFRAME_H6
    "8h": 16392,      # mt5.TIMEFRAME_H8
    "12h": 16396,     # mt5.TIMEFRAME_H12
    # 3 khung ngày / tuần / tháng chuẩn MT5
    "1d": 16408,      # mt5.TIMEFRAME_D1
    "1w": 32769,      # mt5.TIMEFRAME_W1
    "1M": 49153,      # mt5.TIMEFRAME_MN1
}

# 2 khung nến tùy chỉnh (resample từ nến MT5 nhỏ hơn)
_CUSTOM_RESAMPLE_MAP: dict[str, tuple[str, str, int]] = {
    "9min": ("1min", "9min", 9),     # Resample 9 nến 1m thành 1 nến 9m
    "45min": ("15min", "45min", 3),  # Resample 3 nến 15m thành 1 nến 45m
}

ALL_23_TIMEFRAMES: list[str] = [
    "1min", "2min", "3min", "4min", "5min", "6min", "9min", "10min", "12min", "15min",
    "20min", "30min", "45min", "1h", "2h", "3h", "4h", "6h", "8h", "12h", "1d", "1w", "1M"
]


def _rates_to_dataframe(rates: Any) -> pd.DataFrame:
    """Chuyển đổi mảng rates từ MT5 thành DataFrame chuẩn."""
    if rates is None or len(rates) == 0:
        return pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "volume", "volume_real", "tick_count"])
    df = pd.DataFrame(rates)
    df["datetime"] = pd.to_datetime(df["time"], unit="s", utc=True)
    df["open"] = df["open"].astype(float)
    df["high"] = df["high"].astype(float)
    df["low"] = df["low"].astype(float)
    df["close"] = df["close"].astype(float)
    df["volume"] = df["tick_volume"].astype(float)
    df["volume_real"] = df["real_volume"].astype(float) if "real_volume" in df.columns else 0.0
    df["tick_count"] = df["tick_volume"].astype(int)
    return df[["datetime", "open", "high", "low", "close", "volume", "volume_real", "tick_count"]].sort_values("datetime").reset_index(drop=True)


def _resample_rates_frame(df_base: pd.DataFrame, target_tf: str) -> pd.DataFrame:
    """Resample nến OHLCV sang khung thời gian mục tiêu (ví dụ 9min hoặc 45min)."""
    if df_base.empty:
        return df_base
    df = df_base.copy().set_index("datetime")
    agg = {
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last",
        "volume": "sum",
        "volume_real": "sum",
        "tick_count": "sum",
    }
    return df.resample(target_tf).agg(agg).dropna(subset=["close"]).reset_index()


class MT5Feed:
    """Đơn giản hoá luồng lấy dữ liệu thị trường và quản lý phiên MT5."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.mt5 = mt5
        self._initialized = False
        self._selected_symbols: set[str] = set()
        self._symbol_names: dict[str, str] = {}
        self._mt5_lock = threading.RLock()

    def _require_mt5(self) -> Any:
        if self.mt5 is None:  # pragma: no cover - optional dependency
            raise RuntimeError("MetaTrader5 library chưa được cài đặt hoặc không khả dụng trên hệ điều hành này.")
        return self.mt5

    def _initialize(self) -> Any:
        with self._mt5_lock:
            api = self._require_mt5()
            if not self._initialized:
                kwargs = {}
                if self.settings.mt5_login:
                    kwargs["login"] = self.settings.mt5_login
                if self.settings.mt5_password:
                    kwargs["password"] = self.settings.mt5_password
                if self.settings.mt5_server:
                    kwargs["server"] = self.settings.mt5_server
                if self.settings.mt5_terminal_path:
                    kwargs["path"] = self.settings.mt5_terminal_path
                if not api.initialize(**kwargs):
                    code, message = api.last_error()
                    raise RuntimeError(f"MT5 initialize thất bại: {code} {message}")
                self._initialized = True
                logger.info("Kết nối MT5 thành công.")
            return api

    def list_symbols(self) -> List[Any]:
        with self._mt5_lock:
            api = self._initialize()
            symbols = api.symbols_get()
            if symbols is None:
                code, message = api.last_error()
                raise RuntimeError(f"Không lấy được danh sách symbol MT5: {code} {message}")
            result = list(symbols)
            self._symbol_names = {
                str(symbol.name).strip().casefold(): str(symbol.name).strip()
                for symbol in result
                if getattr(symbol, "name", None) and str(symbol.name).strip()
            }
            return result

    def resolve_symbol(self, symbol: str) -> str:
        with self._mt5_lock:
            requested = symbol.strip()
            if not requested:
                raise ValueError("Symbol không được để trống.")
            if not self._symbol_names:
                self.list_symbols()
            canonical = self._symbol_names.get(requested.casefold())
            if canonical is None:
                raise RuntimeError(f"MT5 không có symbol {requested}.")
            return canonical

    def ensure_ready(self, symbol: str) -> None:
        with self._mt5_lock:
            api = self._initialize()
            canonical = self.resolve_symbol(symbol)
            if canonical not in self._selected_symbols:
                if not api.symbol_select(canonical, True):
                    code, message = api.last_error()
                    raise RuntimeError(f"Không thể chọn symbol {symbol}: {code} {message}")
                self._selected_symbols.add(canonical)

    def fetch_since(self, symbol: str, since_msc: Optional[int], *, lookback_seconds: int) -> List[Dict[str, Any]]:
        """Lấy ticks mới từ MT5 kể từ mốc time_msc (millis)."""
        with self._mt5_lock:
            self.ensure_ready(symbol)
            symbol = self.resolve_symbol(symbol)
            api = self._require_mt5()
            now = datetime.now(timezone.utc)
            if since_msc is None:
                start_ts = now - timedelta(seconds=lookback_seconds)
            else:
                start_ts = datetime.fromtimestamp(max((since_msc / 1000) - lookback_seconds, 0), tz=timezone.utc)

            batch_limit = 20_000
            raw = api.copy_ticks_from(symbol, start_ts.timestamp(), batch_limit, api.COPY_TICKS_ALL)
            if raw is None:
                code, message = api.last_error()
                raise RuntimeError(f"Không lấy được ticks từ MT5: {code} {message}")
            if len(raw) == batch_limit:
                raise RuntimeError(
                    f"Batch ticks {symbol} chạm giới hạn {batch_limit}; "
                    "không thể xác nhận đã nhận đủ lịch sử."
                )
            return [_parse_mt5_tick(tick) for tick in raw]

    def fetch_range(self, symbol: str, start_msc: int, end_msc: int) -> List[Dict[str, Any]]:
        """Lấy toàn bộ ticks trong khoảng millisecond; None từ MT5 là lỗi lịch sử."""
        with self._mt5_lock:
            if start_msc < 0 or end_msc < start_msc:
                raise ValueError("Khoảng thời gian MT5 không hợp lệ.")
            self.ensure_ready(symbol)
            symbol = self.resolve_symbol(symbol)
            api = self._require_mt5()
            raw = api.copy_ticks_range(
                symbol,
                start_msc // 1000,
                end_msc // 1000 + 1,
                api.COPY_TICKS_ALL,
            )
            if raw is None:
                code, message = api.last_error()
                raise RuntimeError(f"Không lấy được lịch sử ticks MT5: {code} {message}")
            return [_parse_mt5_tick(tick) for tick in raw]

    def fetch_rates(self, symbol: str, timeframe: str, count: int = 100) -> pd.DataFrame:
        """Kéo nến OHLCV trực tiếp từ MT5 theo khung thời gian (hỗ trợ cả 21 khung MT5 + 9m & 45m)."""
        with self._mt5_lock:
            self.ensure_ready(symbol)
            canonical = self.resolve_symbol(symbol)
            api = self._require_mt5()

            tf_raw = (timeframe or "1min").strip()
            tf_norm = tf_raw.lower()
            if tf_raw == "1M" or tf_norm in ("1month", "1mo", "1mon", "mn1", "month"):
                tf_norm = "1M"
            elif tf_norm in ("1w", "w1", "1week", "week"):
                tf_norm = "1w"
            elif tf_norm in ("1d", "d1", "1day", "day"):
                tf_norm = "1d"
            elif tf_norm.endswith("m") and not tf_norm.endswith("min") and tf_norm not in ("1m", "1M"):
                tf_norm = tf_norm[:-1] + "min"
            elif tf_norm == "1m":
                tf_norm = "1min"

            if tf_norm in _MT5_TIMEFRAME_MAP:
                mt5_code = _MT5_TIMEFRAME_MAP[tf_norm]
                raw = api.copy_rates_from_pos(canonical, mt5_code, 0, count)
                if raw is None or len(raw) == 0:
                    return pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "volume", "volume_real", "tick_count"])
                return _rates_to_dataframe(raw)

            if tf_norm in _CUSTOM_RESAMPLE_MAP:
                base_tf, target_rule, mult = _CUSTOM_RESAMPLE_MAP[tf_norm]
                mt5_code = _MT5_TIMEFRAME_MAP[base_tf]
                raw_base = api.copy_rates_from_pos(canonical, mt5_code, 0, max(count * mult + 50, 500))
                df_base = _rates_to_dataframe(raw_base)
                return _resample_rates_frame(df_base, target_rule).tail(count).reset_index(drop=True)

            return pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "volume", "volume_real", "tick_count"])

    def sync_all_ohlcv(
        self,
        symbol: str,
        ohlcv_dir: str = "data/ohlcv",
        count: int = 500,
    ) -> dict[str, int]:
        """Kéo đủ cả 23 timeframes (21 khung MT5 + 9m & 45m) và lưu vào ParquetOHLCVStore."""
        from .ohlcv_store import ParquetOHLCVStore

        store = ParquetOHLCVStore(ohlcv_dir)
        results: dict[str, int] = {}
        for tf in ALL_23_TIMEFRAMES:
            try:
                frame = self.fetch_rates(symbol, tf, count=count)
                if frame is not None and not frame.empty:
                    store.save_frame(tf, symbol, frame)
                    results[tf] = len(frame)
                else:
                    results[tf] = 0
            except Exception as exc:
                logger.warning("Lỗi kéo OHLCV %s cho %s: %s", tf, symbol, exc)
                results[tf] = 0
        return results

    def symbol_info(self, symbol: str) -> Any:
        with self._mt5_lock:
            self.ensure_ready(symbol)
            symbol = self.resolve_symbol(symbol)
            info = self._require_mt5().symbol_info(symbol)
            if info is None:
                raise RuntimeError(f"MT5 không có metadata cho symbol {symbol}.")
            return info

    def latest_tick(self, symbol: str) -> Optional[Dict[str, Any]]:
        with self._mt5_lock:
            self.ensure_ready(symbol)
            symbol = self.resolve_symbol(symbol)
            raw = self._require_mt5().symbol_info_tick(symbol)
            return _parse_mt5_tick(raw) if raw is not None else None

    def close(self) -> None:
        with self._mt5_lock:
            if not self._initialized:
                return
            try:
                self._require_mt5().shutdown()
            finally:
                self._initialized = False
                self._selected_symbols.clear()
                self._symbol_names.clear()


async def ingest_live_ticks(settings: Settings, symbol: Optional[str] = None) -> None:
    """Vòng lặp thu thập tick: min/max mỗi giây -> parquet, auto-purge 3 tháng."""
    sym = (symbol or settings.symbol).upper()
    store = ParquetTickStore(settings.parquet_dir)
    feed = MT5Feed(settings)
    last_msc = store.latest_time_msc_sync(sym)
    purge_interval = timedelta(minutes=30)
    next_purge = datetime.now(timezone.utc) + purge_interval
    logger.info("Bắt đầu ingest %s vào %s (retention %s ngày)...", sym, store.base_dir, settings.retention_days)
    try:
        while True:
            raw_ticks = feed.fetch_since(sym, last_msc, lookback_seconds=settings.batch_seconds)
            fetched = len(raw_ticks)
            condensed = downsample_per_second_extremes(raw_ticks)
            for t in condensed:
                t["symbol"] = sym
            written = store.append_ticks_sync(condensed)
            newest = max((t["time_msc"] for t in condensed), default=last_msc or 0)
            if newest:
                last_msc = newest
            purge_count = 0
            now = datetime.now(timezone.utc)
            if now >= next_purge:
                purge_count = store.purge_older_than(settings.retention_days, symbol=sym)
                next_purge = now + purge_interval
            logger.info(
                "Ingest %s: fetched=%d condensed=%d written=%d latest=%s purge=%d",
                sym,
                fetched,
                len(condensed),
                written,
                last_msc,
                purge_count,
            )
            await asyncio.sleep(settings.poll_interval_seconds)
    finally:
        feed.close()


async def backfill_range(
    settings: Settings,
    *,
    symbol: Optional[str],
    start: datetime,
    end: datetime,
    chunk_days: int = 5,
) -> IngestStats:
    """Backfill lịch sử MT5 (min/max per-second) vào parquet."""
    sym = (symbol or settings.symbol).upper()
    feed = MT5Feed(settings)
    store = ParquetTickStore(settings.parquet_dir)
    window_start = start
    written_total = 0
    fetched_total = 0
    newest: Optional[int] = None
    try:
        while window_start < end:
            window_end = min(window_start + timedelta(days=chunk_days), end)
            feed.ensure_ready(sym)
            raw = mt5.copy_ticks_range(sym, int(window_start.timestamp()), int(window_end.timestamp()), mt5.COPY_TICKS_ALL)
            parsed = []
            if raw is not None and len(raw) > 0:
                for tick in raw:
                    try:
                        parsed.append(_parse_mt5_tick(tick))
                    except Exception:
                        continue
            fetched_total += len(parsed)
            condensed = downsample_per_second_extremes(parsed)
            for t in condensed:
                t["symbol"] = sym
            written_total += store.append_ticks_sync(condensed)
            newest = max((t["time_msc"] for t in condensed), default=newest or 0)
            logger.info(
                "Backfill %s: %s -> %s | fetched=%d condensed=%d total_written=%d",
                sym,
                window_start.isoformat(),
                window_end.isoformat(),
                len(parsed),
                len(condensed),
                written_total,
            )
            window_start = window_end
    finally:
        feed.close()
    purge_files = store.purge_older_than(settings.retention_days, symbol=sym)
    return IngestStats(written=written_total, fetched=fetched_total, newest_msc=newest, purge_files=purge_files)


async def bootstrap_data_and_ingest(settings: Settings) -> None:
    """Backfill thiếu (theo retention_days) rồi chạy ingest live."""
    if mt5 is None:
        logger.warning("MT5 library không khả dụng; bỏ qua ingest/backfill.")
        return
    sym = (settings.symbol or "XAUUSDm").upper()
    store = ParquetTickStore(settings.parquet_dir)
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(days=settings.retention_days)

    # Xác định những ngày còn thiếu trong cửa sổ retention và chỉ backfill những ngày đó
    sym_dir = store._symbol_dir(sym)  # type: ignore[attr-defined]
    existing_dates: List[date] = []
    try:
        for fname in os.listdir(sym_dir):
            if not fname.endswith(".parquet"):
                continue
            try:
                d = datetime.strptime(fname.replace(".parquet", ""), "%Y%m%d").date()
            except ValueError:
                continue
            if d >= cutoff.date():
                existing_dates.append(d)
    except Exception as exc:  # pragma: no cover - guard
        logger.warning("Không liệt kê được parquet: %s", exc)
        existing_dates = []

    existing_set = set(existing_dates)
    if existing_dates:
        min_d, max_d = min(existing_dates), max(existing_dates)
        span_days = (max_d - min_d).days + 1
        # Nếu dữ liệu đã phủ đủ số ngày retention (dù là tương lai) thì bỏ qua backfill
        if span_days >= settings.retention_days:
            logger.info(
                "Đã có dữ liệu phủ %d ngày (%s -> %s), bỏ qua backfill theo retention %d ngày.",
                span_days,
                min_d,
                max_d,
                settings.retention_days,
            )
            missing_dates = []
        else:
            expected_dates = [cutoff.date() + timedelta(days=i) for i in range((now.date() - cutoff.date()).days + 1)]
            missing_dates = [d for d in expected_dates if d not in existing_set]
    else:
        expected_dates = [cutoff.date() + timedelta(days=i) for i in range((now.date() - cutoff.date()).days + 1)]
        missing_dates = expected_dates

    if missing_dates:
        logger.info("Thiếu %d ngày dữ liệu, sẽ backfill từng block.", len(missing_dates))
        # Gom các ngày liên tiếp thành block để backfill giảm số lần gọi
        block_start = missing_dates[0]
        block_end = missing_dates[0]
        for d in missing_dates[1:]:
            if (d - block_end).days == 1:
                block_end = d
            else:
                try:
                    await backfill_range(
                        settings,
                        symbol=sym,
                        start=datetime.combine(block_start, datetime.min.time(), tzinfo=timezone.utc),
                        end=datetime.combine(block_end + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc),
                        chunk_days=5,
                    )
                except Exception as exc:  # pragma: no cover - best effort
                    logger.warning("Backfill block %s->%s thất bại: %s", block_start, block_end, exc)
                block_start = d
                block_end = d
        # last block
        try:
            await backfill_range(
                settings,
                symbol=sym,
                start=datetime.combine(block_start, datetime.min.time(), tzinfo=timezone.utc),
                end=datetime.combine(block_end + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc),
                chunk_days=5,
            )
        except Exception as exc:  # pragma: no cover
            logger.warning("Backfill block %s->%s thất bại: %s", block_start, block_end, exc)
    else:
        logger.info("Không thiếu ngày nào trong %d ngày gần nhất, bỏ qua backfill.", settings.retention_days)

    try:
        asyncio.create_task(ingest_live_ticks(settings, symbol=sym))
    except Exception as exc:  # pragma: no cover
        logger.warning("Ingest live không khởi động được: %s", exc)

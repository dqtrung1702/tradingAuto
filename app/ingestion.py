from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import pandas as pd

try:  # MetaTrader5 là dependency tuỳ chọn
    import MetaTrader5 as mt5  # type: ignore
except Exception:  # pragma: no cover - optional
    mt5 = None  # type: ignore

from .config import Settings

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

_CUSTOM_RESAMPLE_MAP: dict[str, tuple[str, str, int]] = {
    "9min": ("3min", "9min", 3),
    "45min": ("15min", "45min", 3),
}

ALL_23_TIMEFRAMES: list[str] = [
    "1min", "2min", "3min", "4min", "5min", "6min", "9min", "10min", "12min", "15min",
    "20min", "30min", "45min", "1h", "2h", "3h", "4h", "6h", "8h", "12h", "1d", "1w", "1M"
]


def _clamp_mt5_bar_count(api: Any, requested: int) -> int:
    req = max(1, int(requested))
    try:
        ti = api.terminal_info() if hasattr(api, "terminal_info") else None
        max_bars = getattr(ti, "maxbars", None)
        if isinstance(max_bars, int) and not isinstance(max_bars, bool) and max_bars > 1:
            return min(req, max_bars - 1)
    except Exception:
        pass
    return req


def bars_for_days(timeframe: str, days: int) -> int:
    d = max(1, int(days))
    tf = (timeframe or "1min").strip()
    if tf == "1M":
        return max(60, int(d / 28) + 24)
    if tf.endswith("M") and tf[:-1].isdigit():
        months = max(1, int(tf[:-1]))
        return max(60, int(d / (28 * months)) + 24)
    low = tf.lower()
    if low in ("1w", "w1", "1week", "week"):
        return max(104, int(d / 7) + 52)
    if low in ("1d", "d1", "1day", "day"):
        return d + 60
    if low.endswith("h") and low[:-1].isdigit():
        mins = max(60, int(low[:-1]) * 60)
        return int((d + 14) * 1440 / mins)
    if low.endswith("min") and low[:-3].isdigit():
        mins = max(1, int(low[:-3]))
        return int((d + 14) * 1440 / mins)
    if low.endswith("m") and low[:-1].isdigit():
        mins = max(1, int(low[:-1]))
        return int((d + 14) * 1440 / mins)
    return 500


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
    res = df.resample(target_tf).agg(agg).dropna(subset=["close"]).reset_index()
    if len(res) > 1:
        first_base_dt = df_base["datetime"].iloc[0]
        first_bucket_dt = res["datetime"].iloc[0]
        if first_base_dt > first_bucket_dt:
            res = res.iloc[1:].reset_index(drop=True)
    return res


MT5_IPC_LOCK = threading.RLock()


class MT5Feed:
    """Đơn giản hoá luồng lấy dữ liệu thị trường và quản lý phiên MT5."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.mt5 = mt5
        self._initialized = False
        self._selected_symbols: set[str] = set()
        self._symbol_names: dict[str, str] = {}
        self._last_lag_warn_mono: dict[str, float] = {}
        self._mt5_lock = MT5_IPC_LOCK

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

    MAX_LIVE_CATCHUP_SECONDS = 180

    def fetch_since(self, symbol: str, since_msc: Optional[int], *, lookback_seconds: int) -> List[Dict[str, Any]]:
        """Lấy ticks mới từ MT5 kể từ mốc time_msc (millis), tự xử lý tràn 20k ticks và trễ dài."""
        with self._mt5_lock:
            self.ensure_ready(symbol)
            symbol = self.resolve_symbol(symbol)
            api = self._require_mt5()
            now = datetime.now(timezone.utc)
            if since_msc is None:
                start_ts = now - timedelta(seconds=lookback_seconds)
            else:
                raw_start = datetime.fromtimestamp(max((since_msc / 1000) - lookback_seconds, 0), tz=timezone.utc)
                max_window = max(self.MAX_LIVE_CATCHUP_SECONDS, lookback_seconds * 2)
                min_allowed_start = now - timedelta(seconds=max_window)
                if raw_start < min_allowed_start:
                    now_mono = time.monotonic()
                    last_warn = self._last_lag_warn_mono.get(symbol, -9999.0)
                    if (now_mono - last_warn) >= 900.0:
                        self._last_lag_warn_mono[symbol] = now_mono
                        logger.warning(
                            "Mốc tick %s trễ %.1fs (> %ds); trượt cửa sổ live về %ds gần nhất để tránh nghẽn batch.",
                            symbol,
                            (now - raw_start).total_seconds(),
                            max_window,
                            max_window,
                        )
                    start_ts = min_allowed_start
                else:
                    start_ts = raw_start

            batch_limit = 20_000
            raw = api.copy_ticks_from(symbol, start_ts.timestamp(), batch_limit, api.COPY_TICKS_ALL)
            if raw is None:
                code, message = api.last_error()
                raise RuntimeError(f"Không lấy được ticks từ MT5: {code} {message}")
            if len(raw) >= batch_limit:
                start_sec = int(start_ts.timestamp())
                end_sec = int(now.timestamp()) + 2
                raw_range = api.copy_ticks_range(symbol, start_sec, end_sec, api.COPY_TICKS_ALL)
                if raw_range is not None and len(raw_range) > 0:
                    if len(raw_range) > 50_000:
                        raw_range = raw_range[-50_000:]
                    return [_parse_mt5_tick(tick) for tick in raw_range]
                logger.warning(
                    "Batch ticks %s chạm %d; dùng %d ticks nhận được để không làm kẹt mạch live.",
                    symbol,
                    batch_limit,
                    len(raw),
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
                req_cnt = _clamp_mt5_bar_count(api, count)
                raw = api.copy_rates_from_pos(canonical, mt5_code, 0, req_cnt)
                if raw is None or len(raw) == 0:
                    return pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "volume", "volume_real", "tick_count"])
                return _rates_to_dataframe(raw)

            if tf_norm in _CUSTOM_RESAMPLE_MAP:
                base_tf, target_rule, mult = _CUSTOM_RESAMPLE_MAP[tf_norm]
                mt5_code = _MT5_TIMEFRAME_MAP[base_tf]
                base_cnt = _clamp_mt5_bar_count(api, max(count * mult + 50, 500))
                raw_base = api.copy_rates_from_pos(canonical, mt5_code, 0, base_cnt)
                df_base = _rates_to_dataframe(raw_base)
                return _resample_rates_frame(df_base, target_rule).tail(count).reset_index(drop=True)

            return pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "volume", "volume_real", "tick_count"])

    def sync_all_ohlcv(
        self,
        symbol: str,
        ohlcv_dir: str = "data/ohlcv",
        count: int = 500,
        *,
        days: Optional[int] = None,
    ) -> dict[str, int]:
        from .ohlcv_store import ParquetOHLCVStore

        store = ParquetOHLCVStore(ohlcv_dir)
        results: dict[str, int] = {}
        for tf in ALL_23_TIMEFRAMES:
            try:
                eff_cnt = max(count, bars_for_days(tf, days)) if days is not None else count
                frame = self.fetch_rates(symbol, tf, count=eff_cnt)
                if frame is not None and not frame.empty:
                    results[tf] = store.merge_frame(tf, symbol, frame)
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

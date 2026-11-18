from __future__ import annotations

import collections
import json
import logging
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import pandas as pd
import websockets
import asyncio

from .config import Settings
from .ohlcv_store import ParquetOHLCVStore
from .symbol_specs import (
    CENT_SYMBOL_SPECS,
    get_external_symbol,
    resolve_canonical_symbol,
)

logger = logging.getLogger(__name__)

BINANCE_REST_BASE = "https://api.binance.com"
BINANCE_WS_URL = (
    "wss://stream.binance.com:9443/stream?streams="
    "btcusdt@bookTicker/ethusdt@bookTicker/paxgusdt@bookTicker"
)

# Ánh xạ timeframe của hệ thống sang interval của Binance
# Đối với các khung không có sẵn trên Binance (9m, 45m, 20m), sẽ lấy khung cơ sở và tự resample
NATIVE_INTERVAL_MAP: Dict[str, str] = {
    "1min": "1m",
    "3min": "3m",
    "5min": "5m",
    "15min": "15m",
    "30min": "30m",
    "1h": "1h",
    "2h": "2h",
    "4h": "4h",
    "6h": "6h",
    "8h": "8h",
    "12h": "12h",
    "1d": "1d",
    "1day": "1d",
    "1D": "1d",
    "D": "1d",
    "1w": "1w",
    "W": "1w",
    "1M": "1M",
}

# Các khung tự resample: (khung_gốc, hệ số nhân, nhãn pandas)
CUSTOM_RESAMPLE_MAP: Dict[str, tuple[str, str, int]] = {
    "2min": ("1min", "2min", 2),
    "4min": ("1min", "4min", 4),
    "6min": ("1min", "6min", 6),
    "9min": ("1min", "9min", 9),
    "10min": ("5min", "10min", 2),
    "12min": ("1min", "12min", 12),
    "20min": ("5min", "20min", 4),
    "45min": ("15min", "45min", 3),
    "3h": ("1h", "3h", 3),
}

ALL_TIMEFRAMES: List[str] = [
    "1min", "2min", "3min", "4min", "5min", "6min", "9min", "10min", "12min", "15min",
    "20min", "30min", "45min", "1h", "2h", "3h", "4h", "6h", "8h", "12h", "1d", "1w", "1M"
]


def _resample_rates_frame(df_base: pd.DataFrame, target_tf: str) -> pd.DataFrame:
    """Resample nến OHLCV sang khung thời gian mục tiêu (9min, 45min...)."""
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


class BinanceFeed:
    """Nguồn dữ liệu thị trường trực tiếp từ Binance REST & WebSocket API."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._latest_ticks: Dict[str, Dict[str, Any]] = {}
        self._tick_buffer: Dict[str, collections.deque[Dict[str, Any]]] = {
            sym: collections.deque(maxlen=2000) for sym in CENT_SYMBOL_SPECS
        }
        self._stop_event = threading.Event()
        self._ws_thread: Optional[threading.Thread] = None
        self._ws_started = False
        self._lock = threading.Lock()

    def start(self) -> None:
        """Kích hoạt WebSocket stream."""
        with self._lock:
            if not self._ws_started:
                self._ws_started = True
                self._start_ws_worker()

    def _start_ws_worker(self) -> None:
        """Khởi chạy WebSocket client trong background thread."""
        self._ws_thread = threading.Thread(
            target=self._ws_run_loop, name="BinanceFeedWS", daemon=True
        )
        self._ws_thread.start()

    def _ws_run_loop(self) -> None:
        """Vòng lặp asyncio quản lý kết nối WebSocket và tự động reconnect."""
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(self._ws_connect_and_listen())
        finally:
            loop.close()

    async def _ws_connect_and_listen(self) -> None:
        reconnect_delay = 1.0
        while not self._stop_event.is_set():
            try:
                logger.info("Đang kết nối Binance WebSocket: %s", BINANCE_WS_URL)
                async with websockets.connect(
                    BINANCE_WS_URL,
                    ping_interval=20,
                    ping_timeout=10,
                    close_timeout=5,
                ) as ws:
                    reconnect_delay = 1.0
                    logger.info("Kết nối Binance WebSocket thành công!")
                    while not self._stop_event.is_set():
                        msg = await ws.recv()
                        self._handle_ws_message(msg)
            except Exception as exc:
                if self._stop_event.is_set():
                    break
                logger.warning(
                    "Binance WebSocket gặp sự cố: %s. Thử lại sau %.1fs...",
                    exc,
                    reconnect_delay,
                )
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(15.0, reconnect_delay * 1.5)

    def _handle_ws_message(self, raw_msg: str | bytes) -> None:
        """Xử lý thông điệp bookTicker từ Binance."""
        try:
            payload = json.loads(raw_msg)
            data = payload.get("data", payload)
            ext_symbol = data.get("s", "")
            if not ext_symbol:
                return

            canonical = resolve_canonical_symbol(ext_symbol)
            bid = float(data["b"])
            ask = float(data["a"])
            last = (bid + ask) / 2.0
            volume = float(data.get("B", 1.0))
            now_msc = int(time.time() * 1000)

            tick = {
                "time_msc": now_msc,
                "bid": bid,
                "ask": ask,
                "last": last,
                "volume": volume,
                "flags": 6,
                "symbol": canonical,
            }

            with self._lock:
                self._latest_ticks[canonical] = tick
                if canonical in self._tick_buffer:
                    self._tick_buffer[canonical].append(tick)
        except Exception as exc:
            logger.debug("Lỗi phân tích WebSocket Binance: %s", exc)

    def list_symbols(self) -> List[Dict[str, Any]]:
        """Trả về danh sách 3 symbol chuẩn hóa kèm thông số Cent."""
        return list(CENT_SYMBOL_SPECS.values())

    def resolve_symbol(self, symbol: str) -> str:
        """Chuẩn hóa symbol đầu vào về symbol nội bộ."""
        return resolve_canonical_symbol(symbol)

    def latest_tick(self, symbol: str) -> Optional[Dict[str, Any]]:
        """Lấy tick mới nhất trong cache bộ nhớ."""
        canonical = self.resolve_symbol(symbol)
        with self._lock:
            tick = self._latest_ticks.get(canonical)
            if tick is not None:
                return dict(tick)

        # Fallback: nếu chưa nhận được tick từ WS, gọi nhanh REST API
        return self._fetch_latest_tick_rest(canonical)

    def _fetch_latest_tick_rest(self, canonical: str) -> Optional[Dict[str, Any]]:
        try:
            ext_sym = get_external_symbol(canonical)
            url = f"{BINANCE_REST_BASE}/api/v3/ticker/bookTicker?symbol={ext_sym}"
            req = urllib.request.Request(url, headers={"User-Agent": "TradingAutoBot/1.0"})
            with urllib.request.urlopen(req, timeout=3.0) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            bid = float(data["bidPrice"])
            ask = float(data["askPrice"])
            last = (bid + ask) / 2.0
            now_msc = int(time.time() * 1000)
            tick = {
                "time_msc": now_msc,
                "bid": bid,
                "ask": ask,
                "last": last,
                "volume": float(data.get("bidQty", 1.0)),
                "flags": 6,
                "symbol": canonical,
            }
            with self._lock:
                self._latest_ticks[canonical] = tick
            return tick
        except Exception as exc:
            logger.debug("Lỗi fetch REST latest_tick cho %s: %s", canonical, exc)
            return None

    def fetch_since(
        self, symbol: str, since_msc: Optional[int], *, lookback_seconds: int
    ) -> List[Dict[str, Any]]:
        """Lấy các tick từ since_msc trở lại đây để đẩy vào hàng đợi của hệ thống."""
        canonical = self.resolve_symbol(symbol)
        with self._lock:
            buf = self._tick_buffer.get(canonical)
            if not buf:
                latest = self._latest_ticks.get(canonical)
                return [dict(latest)] if latest else []

            if since_msc is None:
                return [dict(buf[-1])] if buf else []

            result = [dict(t) for t in buf if t["time_msc"] > since_msc]
            if not result and buf:
                # Nếu không có tick mới hơn nhưng tick gần nhất không quá cũ
                return [dict(buf[-1])]
            return result

    def fetch_range(
        self, symbol: str, start_msc: int, end_msc: int
    ) -> List[Dict[str, Any]]:
        canonical = self.resolve_symbol(symbol)
        with self._lock:
            buf = self._tick_buffer.get(canonical, [])
            return [
                dict(t)
                for t in buf
                if start_msc <= int(t["time_msc"]) <= end_msc
            ]

    def fetch_rates(
        self, symbol: str, timeframe: str, count: int = 100
    ) -> pd.DataFrame:
        """Kéo nến OHLCV từ Binance REST API và resample nếu cần."""
        canonical = self.resolve_symbol(symbol)
        ext_sym = get_external_symbol(canonical)

        # Kiểm tra xem khung này có phải là custom resample hay không
        if timeframe in CUSTOM_RESAMPLE_MAP:
            base_tf, target_tf, mult = CUSTOM_RESAMPLE_MAP[timeframe]
            needed_base = min(1000, max(count * mult + 50, 100))
            df_base = self._fetch_raw_klines(ext_sym, base_tf, needed_base)
            if df_base.empty:
                return df_base
            df_resampled = _resample_rates_frame(df_base, target_tf)
            return df_resampled.tail(count).reset_index(drop=True)

        return self._fetch_raw_klines(ext_sym, timeframe, count)

    def _fetch_raw_klines(
        self, ext_sym: str, timeframe: str, count: int = 100
    ) -> pd.DataFrame:
        interval = NATIVE_INTERVAL_MAP.get(timeframe, "1m")
        limit = min(1000, max(count, 10))
        url = (
            f"{BINANCE_REST_BASE}/api/v3/klines?"
            f"symbol={ext_sym}&interval={interval}&limit={limit}"
        )
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "TradingAutoBot/1.0"})
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                data = json.loads(resp.read().decode("utf-8"))

            rows = []
            for k in data:
                rows.append({
                    "datetime": pd.to_datetime(k[0], unit="ms", utc=True),
                    "open": float(k[1]),
                    "high": float(k[2]),
                    "low": float(k[3]),
                    "close": float(k[4]),
                    "volume": float(k[5]),
                    "volume_real": float(k[7]),
                    "tick_count": int(k[8]),
                })
            df = pd.DataFrame(rows)
            return df.sort_values("datetime").reset_index(drop=True)
        except Exception as exc:
            logger.warning(
                "Không lấy được nến Binance cho %s (%s): %s", ext_sym, timeframe, exc
            )
            return pd.DataFrame()

    def sync_all_ohlcv(
        self, symbol: str, ohlcv_dir: str, count: int = 500
    ) -> Dict[str, int]:
        """Đồng bộ đầy đủ 23 timeframes từ Binance vào ParquetOHLCVStore."""
        canonical = self.resolve_symbol(symbol)
        store = ParquetOHLCVStore(ohlcv_dir)
        results: Dict[str, int] = {}
        for tf in ALL_TIMEFRAMES:
            try:
                df = self.fetch_rates(canonical, tf, count=count)
                if not df.empty:
                    store.save_frame(tf, canonical, df)
                    results[tf] = len(df)
            except Exception as exc:
                logger.warning("Lỗi sync khung %s cho %s: %s", tf, canonical, exc)
        return results

    def close(self) -> None:
        """Dừng tiến trình WebSocket worker."""
        self._stop_event.set()
        if self._ws_thread and self._ws_thread.is_alive():
            self._ws_thread.join(timeout=2.0)

from __future__ import annotations

from functools import lru_cache
import os
import sqlite3
from typing import List, Optional

try:  # pydantic là tuỳ chọn để CLI vẫn chạy nếu thiếu dependency
    from pydantic import Field  # type: ignore
    from pydantic_settings import BaseSettings, SettingsConfigDict  # type: ignore

    _HAS_PYDANTIC = True
except Exception:  # pragma: no cover - optional dependency
    _HAS_PYDANTIC = False
    Field = None  # type: ignore
    BaseSettings = object  # type: ignore
    SettingsConfigDict = dict  # type: ignore


DEFAULT_TIMEFRAMES = ["5min", "9min", "15min", "20min", "30min", "45min", "1h", "3h", "4h", "1d", "1w", "1M"]


def resolve_default_symbol(db_path: Optional[str] = None, fallback: str = "XAUUSDc") -> str:
    """Ưu tiên lấy symbol đã chọn từ paper_selected_symbol trong SQLite."""
    path = db_path or os.getenv("PAPER_DB_PATH", "data/paper_trading.sqlite3")
    try:
        if os.path.exists(path):
            with sqlite3.connect(path) as conn:
                row = conn.execute("SELECT symbol FROM paper_selected_symbol WHERE id = 1").fetchone()
                if row and row[0] and str(row[0]).strip():
                    return str(row[0]).strip()
    except Exception:
        pass
    return fallback


if _HAS_PYDANTIC:
    class Settings(BaseSettings):
        """Cấu hình lõi cho pipeline thanh khoản/zone."""

        model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

        # Dữ liệu & thu thập
        data_provider: str = Field(default="mt5", description="Nguồn dữ liệu thị trường ('binance' hoặc 'mt5').")
        symbol: str = Field(default_factory=resolve_default_symbol, description="Symbol chính (ưu tiên lấy theo paper_selected_symbol).")
        parquet_dir: str = Field(default="data/parquet_ticks", description="Thư mục lưu parquet ticks.")
        ohlcv_dir: str = Field(default="data/ohlcv", description="Thư mục lưu OHLCV resample.")
        retention_days: int = Field(default=90, description="Giữ dữ liệu tick bao nhiêu ngày (≈3 tháng).")
        snapshot_days: int = Field(default=90, description="Cửa sổ ngày tối đa dùng để dựng snapshot.")
        poll_interval_seconds: float = Field(default=1.0, description="Chu kỳ poll MT5 (giây).")
        batch_seconds: int = Field(default=5, description="Ghép tick trong X giây trước khi ghi parquet.")
        source_name: Optional[str] = Field(default="MetaTrader5", description="Tên nguồn upstream.")

        # Phân tích
        resample_timeframes: List[str] = Field(default_factory=lambda: list(DEFAULT_TIMEFRAMES))
        fractal_window: int = Field(default=2, description="Trái/phải fractal window (2 = high/low 5-candle).")
        zigzag_depth: int = Field(default=12, description="Khoảng cách tối thiểu giữa swing đỉnh/đáy (bars).")
        zigzag_deviation: float = Field(default=0.0015, description="Biên độ tối thiểu (tỷ lệ giá) cho swing mới.")
        atr_period: int = Field(default=14, description="ATR dùng buffer zone.")
        atr_buffer_mult: float = Field(default=0.3, description="Độ dày buffer quanh swing theo ATR.")
        atr_percentile: float = Field(default=0.3, description="Ngưỡng percentile ATR để nhận biết tích luỹ.")
        ema_fast: int = Field(default=50, description="EMA nhanh để xác định bias.")
        ema_slow: int = Field(default=200, description="EMA chậm để xác định bias.")
        fib_retracements: List[float] = Field(default_factory=lambda: [0.382, 0.5, 0.618, 0.786])
        fib_extensions: List[float] = Field(default_factory=lambda: [1.272, 1.414, 1.618, 2.0])
        divergence_lookback: int = Field(default=80, description="Số bar lookback khi kiểm tra phân kỳ.")
        sweep_buffer_atr: float = Field(default=0.3, description="Buffer ATR khi tạo sweep zone quanh swing.")
        touch_tolerance_ratio: float = Field(default=0.001, description="Sai số chạm vùng so với giá (0.1%).")

        # Webapp
        web_host: str = Field(default="127.0.0.1")
        web_port: int = Field(default=8000)
        notify_minutes: int = Field(default=45, description="Chu kỳ gửi thông báo Telegram (phút, dùng nếu notify_seconds không set).")
        notify_seconds: Optional[int] = Field(default=5, description="Chu kỳ gửi thông báo Telegram (giây). Ưu tiên dùng nếu cấu hình.")
        #Mở ứng dụng Telegram, vào khung chat với @BotFather (bot có tích xanh chính chủ). Gửi lệnh:/mybots
        telegram_bot_token: Optional[str] = Field(default=None, description="Token bot Telegram mặc định.")
        telegram_bot_token_btc: Optional[str] = Field(default=None, description="Token bot Telegram cho BTCUSDc.")
        telegram_bot_token_xau: Optional[str] = Field(default=None, description="Token bot Telegram cho XAUUSDc.")
        telegram_chat_id: Optional[str | int] = Field(default=None, description="Chat ID nhận thông báo mặc định.")
        telegram_chat_id_btc: Optional[str | int] = Field(default=None, description="Chat ID Telegram cho BTCUSDc.")
        telegram_chat_id_eth: Optional[str | int] = Field(default=None, description="Chat ID Telegram cho ETHUSDc.")
        telegram_chat_id_xau: Optional[str | int] = Field(default=None, description="Chat ID Telegram cho XAUUSDc.")
        telegram_chat_id_eur: Optional[str | int] = Field(default=None, description="Chat ID Telegram cho EURUSDc.")
        telegram_chat_id_gbp: Optional[str | int] = Field(default=None, description="Chat ID Telegram cho GBPUSDc.")
        telegram_chat_id_jpy: Optional[str | int] = Field(default=None, description="Chat ID Telegram cho USDJPYc.")
        telegram_chat_id_ustec: Optional[str | int] = Field(default=None, description="Chat ID Telegram cho USTECc.")
        telegram_chat_id_usoil: Optional[str | int] = Field(default=None, description="Chat ID Telegram cho USOILc.")
        paper_db_path: str = Field(default="data/paper_trading.sqlite3", description="Đường dẫn SQLite cho giao dịch giả lập.")
        trading_mode: str = Field(
            default="paper",
            description="Trường tương thích .env cũ (runtime do cấu hình Paper/Live của từng luồng tự quyết định).",
        )
        live_magic_number: int = Field(default=888999, description="Magic Number phân biệt lệnh live của bot trên MT5.")

        # Tuỳ chọn MT5 & Bridge liên kết App 1 <-> App 2
        mt5_login: Optional[int] = Field(default=None, description="Account login MT5.")
        mt5_password: Optional[str] = Field(default=None, description="Password MT5.")
        mt5_server: Optional[str] = Field(default=None, description="Broker server.")
        mt5_terminal_path: Optional[str] = Field(default=None, description="Đường dẫn terminal64.exe nếu cần.")
        bridge_api_key: Optional[str] = Field(default=None, description="Khóa bảo mật kết nối từ xa cho REST Bridge API của RadarTrading WebApp.")
        api_key: Optional[str] = Field(default=None, description="Khóa X-Radar-Key bắt buộc cho các API thay đổi trạng thái (POST/PUT/DELETE) khi gọi từ IP không phải loopback.")
        protect_manual_positions: bool = Field(default=False, description="Tự gắn SL/TP ATR Swing cho lệnh mở tay thiếu SL/TP (False = không đụng lệnh tay).")
else:
    class Settings:
        """Fallback tối giản nếu thiếu pydantic_settings."""

        def __init__(
            self,
            data_provider: str = "mt5",
            symbol: Optional[str] = None,
            parquet_dir: str = "data/parquet_ticks",
            ohlcv_dir: str = "data/ohlcv",
            retention_days: int = 90,
            snapshot_days: int = 90,
            poll_interval_seconds: float = 1.0,
            batch_seconds: int = 5,
            source_name: Optional[str] = "MetaTrader5",
            resample_timeframes: Optional[List[str]] = None,
            fractal_window: int = 2,
            zigzag_depth: int = 12,
            zigzag_deviation: float = 0.0015,
            atr_period: int = 14,
            atr_buffer_mult: float = 0.3,
            atr_percentile: float = 0.3,
            ema_fast: int = 50,
            ema_slow: int = 200,
            fib_retracements: Optional[List[float]] = None,
            fib_extensions: Optional[List[float]] = None,
            divergence_lookback: int = 80,
            sweep_buffer_atr: float = 0.3,
            touch_tolerance_ratio: float = 0.001,
            web_host: str = "127.0.0.1",
            web_port: int = 8000,
            notify_minutes: int = 45,
            notify_seconds: Optional[int] = 5,
            telegram_bot_token: Optional[str] = None,
            telegram_bot_token_btc: Optional[str] = None,
            telegram_bot_token_xau: Optional[str] = None,
            telegram_chat_id: Optional[str | int] = None,
            telegram_chat_id_btc: Optional[str | int] = None,
            telegram_chat_id_eth: Optional[str | int] = None,
            telegram_chat_id_xau: Optional[str | int] = None,
            telegram_chat_id_eur: Optional[str | int] = None,
            telegram_chat_id_gbp: Optional[str | int] = None,
            telegram_chat_id_jpy: Optional[str | int] = None,
            telegram_chat_id_ustec: Optional[str | int] = None,
            telegram_chat_id_usoil: Optional[str | int] = None,
            paper_db_path: str = "data/paper_trading.sqlite3",
            trading_mode: str = "paper",
            live_magic_number: int = 888999,
            mt5_login: Optional[int] = None,
            mt5_password: Optional[str] = None,
            mt5_server: Optional[str] = None,
            mt5_terminal_path: Optional[str] = None,
            bridge_api_key: Optional[str] = None,
            api_key: Optional[str] = None,
            protect_manual_positions: bool = False,
        ) -> None:
            self.data_provider = data_provider
            self.symbol = symbol if symbol is not None else resolve_default_symbol(paper_db_path)
            self.parquet_dir = parquet_dir
            self.ohlcv_dir = ohlcv_dir
            self.retention_days = retention_days
            self.snapshot_days = snapshot_days
            self.poll_interval_seconds = poll_interval_seconds
            self.batch_seconds = batch_seconds
            self.source_name = source_name
            self.resample_timeframes = resample_timeframes or list(DEFAULT_TIMEFRAMES)
            self.fractal_window = fractal_window
            self.zigzag_depth = zigzag_depth
            self.zigzag_deviation = zigzag_deviation
            self.atr_period = atr_period
            self.atr_buffer_mult = atr_buffer_mult
            self.atr_percentile = atr_percentile
            self.ema_fast = ema_fast
            self.ema_slow = ema_slow
            self.fib_retracements = fib_retracements or [0.382, 0.5, 0.618, 0.786]
            self.fib_extensions = fib_extensions or [1.272, 1.414, 1.618, 2.0]
            self.divergence_lookback = divergence_lookback
            self.sweep_buffer_atr = sweep_buffer_atr
            self.touch_tolerance_ratio = touch_tolerance_ratio
            self.web_host = web_host
            self.web_port = web_port
            self.notify_minutes = notify_minutes
            self.notify_seconds = notify_seconds
            self.telegram_bot_token = telegram_bot_token
            self.telegram_bot_token_btc = telegram_bot_token_btc
            self.telegram_bot_token_xau = telegram_bot_token_xau
            self.telegram_chat_id = telegram_chat_id
            self.telegram_chat_id_btc = telegram_chat_id_btc
            self.telegram_chat_id_eth = telegram_chat_id_eth
            self.telegram_chat_id_xau = telegram_chat_id_xau
            self.telegram_chat_id_eur = telegram_chat_id_eur
            self.telegram_chat_id_gbp = telegram_chat_id_gbp
            self.telegram_chat_id_jpy = telegram_chat_id_jpy
            self.telegram_chat_id_ustec = telegram_chat_id_ustec
            self.telegram_chat_id_usoil = telegram_chat_id_usoil
            self.paper_db_path = paper_db_path
            self.trading_mode = trading_mode
            self.live_magic_number = live_magic_number
            self.mt5_login = mt5_login
            self.mt5_password = mt5_password
            self.mt5_server = mt5_server
            self.mt5_terminal_path = mt5_terminal_path
            self.bridge_api_key = bridge_api_key
            self.api_key = api_key
            self.protect_manual_positions = protect_manual_positions

@lru_cache
def get_settings() -> Settings:
    """Trả về instance settings đã cache."""
    return Settings()

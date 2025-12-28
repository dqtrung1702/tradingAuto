from __future__ import annotations

import os
from datetime import datetime
from typing import Optional

import pandas as pd


class ParquetOHLCVStore:
    """Lưu trữ OHLCV đã resample để tránh phải resample toàn bộ ticks mỗi lần."""

    def __init__(self, base_dir: str) -> None:
        self.base_dir = base_dir
        os.makedirs(self.base_dir, exist_ok=True)

    def _tf_dir(self, timeframe: str, symbol: str) -> str:
        path = os.path.join(self.base_dir, timeframe, symbol.upper())
        os.makedirs(path, exist_ok=True)
        return path

    def _file_path(self, timeframe: str, symbol: str) -> str:
        return os.path.join(self._tf_dir(timeframe, symbol), "data.parquet")

    def save_frame(self, timeframe: str, symbol: str, df: pd.DataFrame) -> None:
        if df is None or df.empty:
            return
        path = self._file_path(timeframe, symbol)
        tmp = path + ".tmp"
        df.to_parquet(tmp, index=False)
        os.replace(tmp, path)

    def load_frame(self, timeframe: str, symbol: str) -> pd.DataFrame:
        path = self._file_path(timeframe, symbol)
        if not os.path.exists(path):
            return pd.DataFrame()
        try:
            return pd.read_parquet(path)
        except Exception:
            return pd.DataFrame()

    def latest_datetime(self, timeframe: str, symbol: str) -> Optional[datetime]:
        df = self.load_frame(timeframe, symbol)
        if df.empty or "datetime" not in df.columns:
            return None
        try:
            return pd.to_datetime(df["datetime"]).max()
        except Exception:
            return None

from __future__ import annotations

from _thread import LockType
import os
import shutil
import tempfile
import threading
import time
from datetime import datetime
from typing import Optional

import pandas as pd


class ParquetOHLCVStore:
    """Lưu trữ OHLCV đã resample để tránh phải resample toàn bộ ticks mỗi lần."""

    _write_locks: dict[str, LockType] = {}
    _write_locks_guard = threading.Lock()

    def __init__(self, base_dir: str) -> None:
        self.base_dir = base_dir
        os.makedirs(self.base_dir, exist_ok=True)

    @classmethod
    def _write_lock_for(cls, path: str) -> LockType:
        key = os.path.normcase(os.path.abspath(path))
        with cls._write_locks_guard:
            return cls._write_locks.setdefault(key, threading.Lock())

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
        with self._write_lock_for(path):
            fd, tmp = tempfile.mkstemp(
                prefix="data.parquet.",
                suffix=".tmp",
                dir=os.path.dirname(path),
            )
            os.close(fd)
            try:
                df.to_parquet(tmp, index=False)
                for attempt in range(5):
                    try:
                        os.replace(tmp, path)
                        break
                    except (PermissionError, OSError):
                        if attempt == 4:
                            shutil.copyfile(tmp, path)
                            break
                        time.sleep(0.05)
            finally:
                try:
                    os.unlink(tmp)
                except FileNotFoundError:
                    pass

    def merge_frame(self, timeframe: str, symbol: str, df: pd.DataFrame, max_bars: int = 35_000) -> int:
        """Hợp nhất nến mới vào lịch sử sẵn có theo mốc `datetime` (không làm cụt lịch sử sâu)."""
        if df is None or df.empty:
            return 0
        existing = self.load_frame(timeframe, symbol)
        if existing is not None and not existing.empty and "datetime" in existing.columns and "datetime" in df.columns:
            e_norm = existing.copy()
            n_norm = df.copy()
            e_norm["datetime"] = pd.to_datetime(e_norm["datetime"], utc=True)
            n_norm["datetime"] = pd.to_datetime(n_norm["datetime"], utc=True)
            merged = (
                pd.concat([e_norm, n_norm], ignore_index=True)
                .drop_duplicates(subset=["datetime"], keep="last")
                .sort_values("datetime")
            )
            if max_bars > 0 and len(merged) > max_bars:
                merged = merged.tail(max_bars)
            merged = merged.reset_index(drop=True)
        else:
            merged = df.copy()
            if "datetime" in merged.columns:
                merged["datetime"] = pd.to_datetime(merged["datetime"], utc=True)
                merged = merged.sort_values("datetime").reset_index(drop=True)
        self.save_frame(timeframe, symbol, merged)
        return len(merged)

    def load_frame(self, timeframe: str, symbol: str) -> pd.DataFrame:
        path = self._file_path(timeframe, symbol)
        with self._write_lock_for(path):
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

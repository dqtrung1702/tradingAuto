from __future__ import annotations

from _thread import RLock as RLockType
from contextlib import contextmanager
import logging
import os
import tempfile
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Iterator, Optional

import pandas as pd

try:
    import msvcrt
except ImportError:
    msvcrt = None

try:
    from pyarrow.lib import ArrowException as _ArrowException
except ImportError:
    _ArrowException = ValueError

logger = logging.getLogger(__name__)
DEFAULT_MAX_OHLCV_BARS = 1_054_080


class ParquetOHLCVStore:

    _write_locks: dict[str, RLockType] = {}
    _write_locks_guard = threading.Lock()

    def __init__(self, base_dir: str) -> None:
        self.base_dir = base_dir
        os.makedirs(self.base_dir, exist_ok=True)

    @classmethod
    def _write_lock_for(cls, path: str) -> RLockType:
        key = os.path.normcase(os.path.abspath(path))
        with cls._write_locks_guard:
            return cls._write_locks.setdefault(key, threading.RLock())

    @staticmethod
    def _validate_path_segment(value: str, label: str) -> str:
        clean = str(value or "").strip()
        if not clean or clean in (".", "..") or "/" in clean or "\\" in clean or "\x00" in clean:
            raise ValueError(f"Invalid {label}: {value!r}")
        return clean

    def _tf_dir(self, timeframe: str, symbol: str, *, create: bool = True) -> str:
        tf_clean = self._validate_path_segment(timeframe, "timeframe")
        if tf_clean == "1m":
            tf_clean = "1min"
        sym_clean = self._validate_path_segment(symbol, "symbol").upper()
        base_abs = os.path.normcase(os.path.abspath(self.base_dir))
        target_abs = os.path.normcase(os.path.abspath(os.path.join(base_abs, tf_clean, sym_clean)))
        if not target_abs.startswith(base_abs + os.sep):
            raise ValueError(f"Path traversal rejected for {timeframe!r}/{symbol!r}")
        target_dir = os.path.join(os.path.abspath(self.base_dir), tf_clean, sym_clean)
        if create:
            os.makedirs(target_dir, exist_ok=True)
        return target_dir

    def _file_path(self, timeframe: str, symbol: str, *, create: bool = True) -> str:
        return os.path.join(self._tf_dir(timeframe, symbol, create=create), "data.parquet")

    @staticmethod
    @contextmanager
    def _file_lock(path: str, timeout_sec: float = 15.0) -> Iterator[None]:
        lock_path = path + ".lock"
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR)
        locked = False
        deadline = time.monotonic() + timeout_sec
        try:
            if msvcrt is not None:
                while True:
                    try:
                        os.lseek(fd, 0, os.SEEK_SET)
                        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                        locked = True
                        break
                    except OSError:
                        if time.monotonic() >= deadline:
                            raise TimeoutError(f"Timed out waiting for lock {lock_path}")
                        time.sleep(0.02)
            yield
        finally:
            if locked and msvcrt is not None:
                try:
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            try:
                os.close(fd)
            except OSError:
                pass

    def _save_frame_unlocked(self, path: str, df: pd.DataFrame) -> None:
        fd, tmp = tempfile.mkstemp(
            prefix="data.parquet.",
            suffix=".tmp",
            dir=os.path.dirname(path),
        )
        os.close(fd)
        try:
            df.to_parquet(tmp, index=False)
            for attempt in range(10):
                try:
                    os.replace(tmp, path)
                    break
                except (PermissionError, OSError):
                    if attempt == 9:
                        raise
                    time.sleep(0.05)
        finally:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass

    def save_frame(self, timeframe: str, symbol: str, df: pd.DataFrame) -> None:
        if df is None or df.empty:
            return
        clean_df = df.copy()
        if "datetime" in clean_df.columns:
            clean_df["datetime"] = pd.to_datetime(clean_df["datetime"], utc=True, format="mixed", errors="coerce")
            clean_df = (
                clean_df.dropna(subset=["datetime"])
                .drop_duplicates(subset=["datetime"], keep="last")
                .sort_values("datetime")
                .reset_index(drop=True)
            )
            if clean_df.empty:
                return
        path = self._file_path(timeframe, symbol)
        with self._write_lock_for(path):
            with self._file_lock(path):
                self._save_frame_unlocked(path, clean_df)

    def merge_frame(
        self,
        timeframe: str,
        symbol: str,
        df: pd.DataFrame,
        max_bars: int = DEFAULT_MAX_OHLCV_BARS,
    ) -> int:
        if df is None or df.empty:
            return 0
        path = self._file_path(timeframe, symbol)
        with self._write_lock_for(path):
            with self._file_lock(path):
                if os.path.exists(path):
                    try:
                        existing = pd.read_parquet(path)
                    except (ValueError, EOFError, _ArrowException, Exception) as exc:
                        corrupt_path = path + f".corrupt.{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S%f')}"
                        try:
                            os.replace(path, corrupt_path)
                        except Exception:
                            try:
                                os.rename(path, corrupt_path)
                            except Exception:
                                pass
                        logger.warning("Quarantined corrupt parquet %s -> %s: %s", path, corrupt_path, exc)
                        existing = pd.DataFrame()
                else:
                    existing = pd.DataFrame()
                if existing is not None and not existing.empty and "datetime" in existing.columns and "datetime" in df.columns:
                    e_norm = existing.copy()
                    n_norm = df.copy()
                    e_norm["datetime"] = pd.to_datetime(e_norm["datetime"], utc=True, format="mixed", errors="coerce")
                    n_norm["datetime"] = pd.to_datetime(n_norm["datetime"], utc=True, format="mixed", errors="coerce")
                    e_norm = e_norm.dropna(subset=["datetime"])
                    n_norm = n_norm.dropna(subset=["datetime"])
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
                        merged["datetime"] = pd.to_datetime(merged["datetime"], utc=True, format="mixed", errors="coerce")
                        merged = (
                            merged.dropna(subset=["datetime"])
                            .drop_duplicates(subset=["datetime"], keep="last")
                            .sort_values("datetime")
                        )
                    if max_bars > 0 and len(merged) > max_bars:
                        merged = merged.tail(max_bars)
                    merged = merged.reset_index(drop=True)
                if merged.empty:
                    return 0
                self._save_frame_unlocked(path, merged)
                return len(merged)

    def load_frame(self, timeframe: str, symbol: str) -> pd.DataFrame:
        path = self._file_path(timeframe, symbol, create=False)
        with self._write_lock_for(path):
            if not os.path.exists(path):
                return pd.DataFrame()
            with self._file_lock(path):
                if not os.path.exists(path):
                    return pd.DataFrame()
                try:
                    return pd.read_parquet(path)
                except Exception as exc:
                    logger.warning("Failed to read parquet %s: %s", path, exc)
                    return pd.DataFrame()

    def latest_datetime(self, timeframe: str, symbol: str) -> Optional[datetime]:
        path = self._file_path(timeframe, symbol, create=False)
        with self._write_lock_for(path):
            if not os.path.exists(path):
                return None
            with self._file_lock(path):
                if not os.path.exists(path):
                    return None
                try:
                    df = pd.read_parquet(path, columns=["datetime"])
                except Exception as exc:
                    logger.warning("Failed to read latest_datetime from %s: %s", path, exc)
                    return None
        if df.empty or "datetime" not in df.columns:
            return None
        try:
            dt = pd.to_datetime(df["datetime"], utc=True, format="mixed", errors="coerce").max()
            return None if pd.isna(dt) else dt
        except Exception:
            return None

    def purge_older_than(
        self,
        days: int,
        symbol: Optional[str] = None,
        *,
        min_bars: int = 500,
        dry_run: bool = False,
    ) -> tuple[int, int]:
        if days <= 0 or not os.path.isdir(self.base_dir):
            return 0, 0
        cutoff = pd.Timestamp(datetime.now(timezone.utc) - timedelta(days=days))
        target_sym = symbol.upper() if symbol else None
        trimmed_files = 0
        trimmed_bars = 0
        for tf_name in sorted(os.listdir(self.base_dir)):
            tf_path = os.path.join(self.base_dir, tf_name)
            if not os.path.isdir(tf_path):
                continue
            sym_names = [target_sym] if target_sym else sorted(os.listdir(tf_path))
            for sym_name in sym_names:
                if not sym_name:
                    continue
                if target_sym is None and not os.path.isdir(os.path.join(tf_path, sym_name)):
                    continue
                try:
                    file_path = self._file_path(tf_name, sym_name, create=False)
                except ValueError:
                    continue
                with self._write_lock_for(file_path):
                    if not os.path.isfile(file_path):
                        continue
                    with self._file_lock(file_path):
                        if not os.path.isfile(file_path):
                            continue
                        try:
                            df = pd.read_parquet(file_path)
                        except Exception as exc:
                            logger.warning("Failed to read parquet %s: %s", file_path, exc)
                            continue
                        if df.empty or "datetime" not in df.columns or len(df) <= max(0, min_bars):
                            continue
                        dt = pd.to_datetime(df["datetime"], utc=True, format="mixed", errors="coerce")
                        valid_mask = dt.notna()
                        valid_df = df[valid_mask].copy()
                        valid_dt = dt[valid_mask]
                        order = valid_dt.argsort(kind="mergesort")
                        valid_df = valid_df.iloc[order]
                        valid_dt = valid_dt.iloc[order]
                        kept = valid_df[valid_dt >= cutoff]
                        if min_bars > 0 and len(kept) < min_bars:
                            kept = valid_df.tail(min_bars)
                        diff = len(df) - len(kept)
                        if diff > 0:
                            trimmed_files += 1
                            trimmed_bars += diff
                            if not dry_run:
                                self._save_frame_unlocked(file_path, kept.reset_index(drop=True))
        return trimmed_files, trimmed_bars

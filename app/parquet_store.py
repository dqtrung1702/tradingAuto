from __future__ import annotations

import asyncio
from contextlib import contextmanager
import logging
import math
import os
import threading
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterator, List, Optional

import numpy as np
import pandas as pd

try:
    import msvcrt
except ImportError:
    msvcrt = None

logger = logging.getLogger(__name__)


def is_closed_weekend_window(start_msc: int, end_msc: int, *, is_24_7: bool = False) -> bool:
    if is_24_7 or end_msc <= start_msc:
        return False
    if (end_msc - start_msc) > 60 * 3_600_000:
        return False

    def _in_weekend(ts_msc: int) -> bool:
        dt = datetime.fromtimestamp(ts_msc / 1000.0, tz=timezone.utc)
        wd = dt.weekday()
        if wd == 5:
            return True
        if wd == 4 and dt.hour >= 22:
            return True
        if wd == 6 and dt.hour < 22:
            return True
        return False

    step = 1_800_000
    probe = int(start_msc)
    while probe < end_msc:
        if not _in_weekend(probe):
            return False
        probe += step
    return _in_weekend(int(end_msc))


def _mid_price(tick: Dict[str, Any]) -> float:
    bid = tick.get("bid")
    ask = tick.get("ask")
    if bid is not None and ask is not None:
        try:
            b_val = float(bid)
            a_val = float(ask)
            if math.isfinite(b_val) and math.isfinite(a_val):
                return (b_val + a_val) / 2.0
        except Exception:
            pass
    last = tick.get("last")
    try:
        if last is not None:
            l_val = float(last)
            if math.isfinite(l_val):
                return l_val
        return 0.0
    except Exception:
        return 0.0


def downsample_per_second_extremes(ticks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    if not ticks:
        return []
    ticks_sorted = sorted(ticks, key=lambda t: int(t.get("time_msc") or 0))
    per_second: dict[int, List[Dict[str, Any]]] = {}
    for tick in ticks_sorted:
        sec = int(tick.get("time_msc") or 0) // 1000
        per_second.setdefault(sec, []).append(tick)

    result: List[Dict[str, Any]] = []
    for sec in sorted(per_second.keys()):
        bucket = per_second[sec]
        low_tick = min(bucket, key=lambda t: (_mid_price(t), int(t.get("time_msc") or 0)))
        high_tick = max(bucket, key=lambda t: (_mid_price(t), -int(t.get("time_msc") or 0)))
        if low_tick is high_tick:
            snap = dict(low_tick)
            snap["time_msc"] = sec * 1000
            result.append(snap)
            continue
        low_t = int(low_tick.get("time_msc") or 0)
        high_t = int(high_tick.get("time_msc") or 0)
        if high_t < low_t:
            first_snap = dict(high_tick)
            second_snap = dict(low_tick)
        else:
            first_snap = dict(low_tick)
            second_snap = dict(high_tick)
        first_snap["time_msc"] = sec * 1000
        second_snap["time_msc"] = sec * 1000 + 1
        result.extend([first_snap, second_snap])
    return result


class ParquetTickStore:

    _append_locks_guard = threading.Lock()
    _append_locks: dict[str, threading.Lock] = {}

    def __init__(self, base_dir: str) -> None:
        self.base_dir = base_dir
        os.makedirs(self.base_dir, exist_ok=True)
        lock_key = os.path.normcase(os.path.abspath(self.base_dir))
        with self._append_locks_guard:
            self._append_lock = self._append_locks.setdefault(
                lock_key, threading.Lock()
            )

    def list_symbols(self) -> List[str]:
        if not os.path.isdir(self.base_dir):
            return []
        symbols: List[str] = []
        for name in os.listdir(self.base_dir):
            path = os.path.join(self.base_dir, name)
            if os.path.isdir(path):
                symbols.append(name)
        return sorted(symbols)

    def _validate_symbol(self, symbol: str) -> str:
        clean = str(symbol or "").strip().upper()
        if (
            not clean
            or clean in (".", "..")
            or "/" in clean
            or "\\" in clean
            or ":" in clean
            or "\x00" in clean
        ):
            raise ValueError(f"Invalid symbol: {symbol!r}")
        base_abs = os.path.normcase(os.path.abspath(self.base_dir))
        target_abs = os.path.normcase(os.path.abspath(os.path.join(base_abs, clean)))
        if not target_abs.startswith(base_abs + os.sep):
            raise ValueError(f"Path traversal rejected for symbol: {symbol!r}")
        return clean

    def _symbol_dir(self, symbol: str, *, create: bool = True) -> str:
        sym_clean = self._validate_symbol(symbol)
        path = os.path.join(os.path.abspath(self.base_dir), sym_clean)
        if create:
            os.makedirs(path, exist_ok=True)
        return path

    def _file_path(self, symbol: str, day: date) -> str:
        return os.path.join(self._symbol_dir(symbol), f"{day.strftime('%Y%m%d')}.parquet")

    def append_ticks_sync(self, rows: List[Dict[str, Any]]) -> int:
        with self._append_lock:
            return self._append_ticks_locked(rows)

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

    def _append_ticks_locked(self, rows: List[Dict[str, Any]]) -> int:
        if not rows:
            return 0
        df = pd.DataFrame(rows)
        if df.empty or "time_msc" not in df.columns or "symbol" not in df.columns:
            return 0
        t_num = pd.to_numeric(df["time_msc"], errors="coerce")
        valid_mask = t_num.notna() & np.isfinite(t_num) & (t_num > 0)
        if "bid" in df.columns:
            b_num = pd.to_numeric(df["bid"], errors="coerce")
            valid_mask &= df["bid"].isna() | (b_num.notna() & np.isfinite(b_num) & (b_num > 0))
        if "ask" in df.columns:
            a_num = pd.to_numeric(df["ask"], errors="coerce")
            valid_mask &= df["ask"].isna() | (a_num.notna() & np.isfinite(a_num) & (a_num > 0))
        if "bid" in df.columns and "ask" in df.columns:
            both_present = df["bid"].notna() & df["ask"].notna()
            valid_mask &= (~both_present) | (pd.to_numeric(df["ask"], errors="coerce") >= pd.to_numeric(df["bid"], errors="coerce"))
        df = df[valid_mask].copy()
        if df.empty:
            return 0
        df["time_msc"] = pd.to_numeric(df["time_msc"], errors="coerce").astype("int64")
        df["symbol"] = df["symbol"].astype(str).str.strip().str.upper()
        df = df[df["symbol"] != ""]
        if df.empty:
            return 0
        df["day"] = pd.to_datetime(df["time_msc"], unit="ms", utc=True).dt.date

        written = 0
        for (symbol, day), chunk in df.groupby(["symbol", "day"], as_index=False):
            path = self._file_path(symbol, day)
            chunk = chunk.drop(columns=["day"], errors="ignore")
            with self._file_lock(path):
                if os.path.exists(path):
                    try:
                        existing = pd.read_parquet(path)
                    except Exception:
                        corrupt_path = path + f".corrupt.{int(datetime.now(timezone.utc).timestamp())}"
                        try:
                            os.replace(path, corrupt_path)
                        except Exception:
                            try:
                                os.rename(path, corrupt_path)
                            except Exception:
                                pass
                        existing = None

                    frames = [f for f in (existing, chunk) if f is not None and not f.empty]
                    frames = [f.dropna(axis=1, how="all") for f in frames]
                    if frames:
                        merged = frames[0] if len(frames) == 1 else pd.concat(frames, ignore_index=True)
                    else:
                        merged = chunk.dropna(axis=1, how="all")
                    merged = merged.drop_duplicates(subset=["time_msc"], keep="last")
                else:
                    merged = chunk
                merged = merged.sort_values("time_msc")
                tmp_path = path + f".tmp.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}"
                replaced = False
                last_err: OSError | None = None
                try:
                    merged.to_parquet(tmp_path, index=False)
                    for attempt in range(8):
                        try:
                            os.replace(tmp_path, path)
                            replaced = True
                            break
                        except OSError as exc:
                            last_err = exc
                            time.sleep(0.05 * (attempt + 1))
                finally:
                    if os.path.exists(tmp_path):
                        try:
                            os.remove(tmp_path)
                        except OSError:
                            pass
                if not replaced:
                    logger.warning("Failed to replace parquet file %s: %s", path, last_err)
                    continue
                written += len(chunk)
        return written

    async def append_ticks(self, rows: List[Dict[str, Any]]) -> int:
        return await asyncio.to_thread(self.append_ticks_sync, rows)

    def _list_candidate_files(self, symbol: str, start_date: date) -> List[str]:
        sym_dir = self._symbol_dir(symbol, create=False)
        files: List[str] = []
        if not os.path.isdir(sym_dir):
            return files
        for fname in os.listdir(sym_dir):
            if not fname.endswith(".parquet"):
                continue
            try:
                file_date = datetime.strptime(fname.replace(".parquet", ""), "%Y%m%d").date()
            except ValueError:
                continue
            if file_date >= start_date:
                files.append(os.path.join(sym_dir, fname))
        return sorted(files)

    def load_recent_sync(self, symbol: str, hours: int = 120) -> pd.DataFrame:
        sym_clean = self._validate_symbol(symbol)
        cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
        start_date = cutoff.date() - timedelta(days=1)
        files = self._list_candidate_files(sym_clean, start_date=start_date)
        if not files:
            return pd.DataFrame(columns=["time_msc", "symbol", "bid", "ask", "last", "volume", "volume_real", "datetime"])
        frames = []
        for path in files:
            try:
                with self._file_lock(path):
                    frames.append(pd.read_parquet(path))
            except Exception as exc:
                logger.warning("ParquetTickStore failed reading %s: %s", path, exc)
                continue
        frames = [f for f in frames if f is not None and not f.empty]
        frames = [f.dropna(axis=1, how="all") for f in frames]
        if not frames:
            return pd.DataFrame(columns=["time_msc", "symbol", "bid", "ask", "last", "volume", "volume_real", "datetime"])
        df = pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]
        if df.empty or "time_msc" not in df.columns or "symbol" not in df.columns:
            return pd.DataFrame(columns=["time_msc", "symbol", "bid", "ask", "last", "volume", "volume_real", "datetime"])
        df["symbol"] = df["symbol"].astype(str).str.strip().str.upper()
        df = df[df["symbol"] == sym_clean].copy()
        t_num = pd.to_numeric(df["time_msc"], errors="coerce")
        df = df[t_num.notna()].copy()
        if df.empty:
            return pd.DataFrame(columns=["time_msc", "symbol", "bid", "ask", "last", "volume", "volume_real", "datetime"])
        df["time_msc"] = t_num[t_num.notna()].astype("int64")
        df = df.drop_duplicates(subset=["time_msc"], keep="last")
        df = df[df["time_msc"] >= int(cutoff.timestamp() * 1000)]
        df = df.sort_values("time_msc")
        df["datetime"] = pd.to_datetime(df["time_msc"], unit="ms", utc=True)
        return df

    async def load_recent_ticks(self, symbol: str, hours: int = 120) -> pd.DataFrame:
        return await asyncio.to_thread(self.load_recent_sync, symbol, hours)

    def load_range_sync(self, symbol: str, start: datetime, end: datetime) -> pd.DataFrame:
        sym_clean = self._validate_symbol(symbol)
        start_utc = start.astimezone(timezone.utc) if start.tzinfo else start.replace(tzinfo=timezone.utc)
        end_utc = end.astimezone(timezone.utc) if end.tzinfo else end.replace(tzinfo=timezone.utc)
        if start_utc > end_utc:
            return pd.DataFrame(columns=["time_msc", "symbol", "bid", "ask", "last", "volume", "volume_real", "datetime"])
        sym_dir = self._symbol_dir(sym_clean, create=False)
        if not os.path.isdir(sym_dir):
            return pd.DataFrame(columns=["time_msc", "symbol", "bid", "ask", "last", "volume", "volume_real", "datetime"])
        start_date = start_utc.date() - timedelta(days=1)
        end_date = end_utc.date() + timedelta(days=1)
        files: List[str] = []
        for fname in os.listdir(sym_dir):
            if not fname.endswith(".parquet"):
                continue
            try:
                file_date = datetime.strptime(fname.replace(".parquet", ""), "%Y%m%d").date()
            except ValueError:
                continue
            if start_date <= file_date <= end_date:
                files.append(os.path.join(sym_dir, fname))
        if not files:
            return pd.DataFrame(columns=["time_msc", "symbol", "bid", "ask", "last", "volume", "volume_real", "datetime"])
        frames = []
        for path in sorted(files):
            try:
                with self._file_lock(path):
                    frames.append(pd.read_parquet(path))
            except Exception as exc:
                logger.warning("ParquetTickStore failed reading %s: %s", path, exc)
                continue
        frames = [f for f in frames if f is not None and not f.empty]
        frames = [f.dropna(axis=1, how="all") for f in frames]
        if not frames:
            return pd.DataFrame(columns=["time_msc", "symbol", "bid", "ask", "last", "volume", "volume_real", "datetime"])
        df = pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]
        if df.empty or "time_msc" not in df.columns or "symbol" not in df.columns:
            return pd.DataFrame(columns=["time_msc", "symbol", "bid", "ask", "last", "volume", "volume_real", "datetime"])
        df["symbol"] = df["symbol"].astype(str).str.strip().str.upper()
        df = df[df["symbol"] == sym_clean].copy()
        t_num = pd.to_numeric(df["time_msc"], errors="coerce")
        df = df[t_num.notna()].copy()
        if df.empty:
            return pd.DataFrame(columns=["time_msc", "symbol", "bid", "ask", "last", "volume", "volume_real", "datetime"])
        df["time_msc"] = t_num[t_num.notna()].astype("int64")
        df = df.drop_duplicates(subset=["time_msc"], keep="last")
        start_msc = int(start_utc.timestamp() * 1000)
        end_msc = int(end_utc.timestamp() * 1000)
        df = df[(df["time_msc"] >= start_msc) & (df["time_msc"] <= end_msc)].copy()
        df = df.sort_values("time_msc")
        df["datetime"] = pd.to_datetime(df["time_msc"], unit="ms", utc=True)
        return df

    async def load_range(self, symbol: str, start: datetime, end: datetime) -> pd.DataFrame:
        return await asyncio.to_thread(self.load_range_sync, symbol, start, end)

    def latest_time_msc_sync(self, symbol: str) -> Optional[int]:
        sym_dir = self._symbol_dir(symbol, create=False)
        if not os.path.isdir(sym_dir):
            return None
        files = sorted(self._list_candidate_files(symbol, start_date=date.min))
        if not files:
            return None
        for path in reversed(files):
            try:
                with self._file_lock(path):
                    df = pd.read_parquet(path, columns=["time_msc"])
                if df.empty or "time_msc" not in df.columns:
                    continue
                vals = pd.to_numeric(df["time_msc"], errors="coerce").dropna()
                if vals.empty:
                    continue
                return int(vals.max())
            except Exception as exc:
                logger.warning("ParquetTickStore failed reading %s: %s", path, exc)
                continue
        return None

    async def latest_time_msc(self, symbol: str) -> Optional[int]:
        return await asyncio.to_thread(self.latest_time_msc_sync, symbol)

    def earliest_time_msc_sync(self, symbol: str) -> Optional[int]:
        sym_dir = self._symbol_dir(symbol, create=False)
        if not os.path.isdir(sym_dir):
            return None
        files = sorted(self._list_candidate_files(symbol, start_date=date.min))
        if not files:
            return None
        for path in files:
            try:
                with self._file_lock(path):
                    df = pd.read_parquet(path, columns=["time_msc"])
                if df.empty or "time_msc" not in df.columns:
                    continue
                vals = pd.to_numeric(df["time_msc"], errors="coerce").dropna()
                if vals.empty:
                    continue
                return int(vals.min())
            except Exception as exc:
                logger.warning("ParquetTickStore failed reading %s: %s", path, exc)
                continue
        return None

    async def earliest_time_msc(self, symbol: str) -> Optional[int]:
        return await asyncio.to_thread(self.earliest_time_msc_sync, symbol)

    def find_missing_tick_ranges_sync(
        self,
        symbol: str,
        now_msc: int,
        *,
        max_days: int = 7,
        min_gap_msc: int = 180_000,
        tail_gap_msc: int = 60_000,
        is_24_7: bool = False,
    ) -> List[tuple[int, int]]:
        eff_days = max(1, int(max_days))
        floor_msc = max(0, int(now_msc) - eff_days * 86_400_000)
        start_date = datetime.fromtimestamp(floor_msc / 1000.0, tz=timezone.utc).date() - timedelta(days=1)
        files = self._list_candidate_files(symbol, start_date=start_date)
        chunks: List[np.ndarray] = []
        for path in files:
            try:
                with self._file_lock(path):
                    part = pd.read_parquet(path, columns=["time_msc"])
                if part is not None and not part.empty and "time_msc" in part.columns:
                    vals = pd.to_numeric(part["time_msc"], errors="coerce").dropna().to_numpy(dtype=np.int64)
                    vals = vals[vals > 0]
                    if vals.size > 0:
                        chunks.append(vals)
            except Exception as exc:
                logger.warning("ParquetTickStore failed reading %s: %s", path, exc)
                continue

        if not chunks:
            last_any = self.latest_time_msc_sync(symbol)
            if last_any is not None:
                g_start = max(floor_msc, int(last_any) + 1)
            else:
                g_start = max(floor_msc, int(now_msc) - min(2, eff_days) * 86_400_000)
            if int(now_msc) > g_start and not is_closed_weekend_window(g_start, int(now_msc), is_24_7=is_24_7):
                return [(g_start, int(now_msc))]
            return []

        all_msc = np.concatenate(chunks) if len(chunks) > 1 else chunks[0]
        in_win = all_msc[(all_msc >= floor_msc) & (all_msc <= int(now_msc))]
        if in_win.size == 0:
            older = all_msc[all_msc < floor_msc]
            g_start = floor_msc if older.size > 0 else max(floor_msc, int(now_msc) - min(2, eff_days) * 86_400_000)
            if int(now_msc) > g_start and not is_closed_weekend_window(g_start, int(now_msc), is_24_7=is_24_7):
                return [(g_start, int(now_msc))]
            return []

        arr = np.unique(in_win)
        gaps: List[tuple[int, int]] = []
        older = all_msc[all_msc < floor_msc]
        if older.size > 0 and (int(arr[0]) - floor_msc) > int(min_gap_msc):
            gaps.append((floor_msc, int(arr[0]) - 1))

        if arr.size >= 2:
            diffs = np.diff(arr)
            gap_idxs = np.nonzero(diffs > int(min_gap_msc))[0]
            for idx in gap_idxs:
                gaps.append((int(arr[idx]) + 1, int(arr[idx + 1]) - 1))

        if (int(now_msc) - int(arr[-1])) > int(tail_gap_msc):
            gaps.append((int(arr[-1]) + 1, int(now_msc)))

        return [
            (s, e)
            for s, e in gaps
            if e > s and not is_closed_weekend_window(s, e, is_24_7=is_24_7)
        ]

    def purge_older_than(self, days: int, symbol: Optional[str] = None) -> int:
        if days <= 0:
            return 0
        cutoff = datetime.now(timezone.utc).date() - timedelta(days=days)
        targets = [self._validate_symbol(symbol)] if symbol else self.list_symbols()
        removed = 0
        for sym in targets:
            sym_dir = os.path.join(self.base_dir, sym)
            if not os.path.isdir(sym_dir):
                continue
            entries = list(os.listdir(sym_dir))
            for fname in entries:
                if fname.endswith(".parquet"):
                    date_str = fname[: -len(".parquet")]
                    try:
                        file_date = datetime.strptime(date_str, "%Y%m%d").date()
                    except ValueError:
                        continue
                    if file_date < cutoff:
                        pq_path = os.path.join(sym_dir, fname)
                        lock_path = pq_path + ".lock"
                        try:
                            os.remove(pq_path)
                            removed += 1
                        except FileNotFoundError:
                            pass
                        try:
                            os.remove(lock_path)
                        except OSError:
                            pass
                elif fname.endswith(".parquet.lock"):
                    date_str = fname[: -len(".parquet.lock")]
                    try:
                        file_date = datetime.strptime(date_str, "%Y%m%d").date()
                    except ValueError:
                        continue
                    if file_date < cutoff and not os.path.exists(os.path.join(sym_dir, f"{date_str}.parquet")):
                        try:
                            os.remove(os.path.join(sym_dir, fname))
                        except OSError:
                            pass
        return removed

    async def purge_older_than_async(self, days: int, symbol: Optional[str] = None) -> int:
        return await asyncio.to_thread(self.purge_older_than, days, symbol)

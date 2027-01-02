from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import random
import threading
import time
from typing import Any
from urllib.parse import quote


def sqlite_readonly_uri(db_path: Path) -> str:
    encoded = quote(Path(db_path).resolve().as_posix(), safe="/:")
    return f"file:{encoded}?mode=ro"


def _now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _is_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        try:
            import ctypes

            synchronize = 0x00100000
            process_query_limited = 0x1000
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            handle = kernel32.OpenProcess(synchronize | process_query_limited, False, int(pid))
            if not handle:
                return ctypes.get_last_error() == 5
            try:
                exit_code = ctypes.c_ulong(0)
                if kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                    return int(exit_code.value) == 259
                return True
            finally:
                kernel32.CloseHandle(handle)
        except Exception:
            return True
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def _unlink_with_retry(path: Path, retries: int = 12) -> None:
    for attempt in range(retries):
        try:
            path.unlink(missing_ok=True)
            return
        except FileNotFoundError:
            return
        except OSError:
            if attempt + 1 >= retries:
                return
            time.sleep(0.01 + random.uniform(0.0, 0.025))


def _replace_with_retry(src_path: Path, dst_path: Path, retries: int = 12) -> None:
    last_err: OSError | None = None
    for attempt in range(retries):
        try:
            os.replace(str(src_path), str(dst_path))
            return
        except OSError as exc:
            last_err = exc
            if attempt + 1 >= retries:
                break
            time.sleep(0.01 + random.uniform(0.0, 0.025))
    _unlink_with_retry(src_path, retries=3)
    if last_err is not None:
        raise last_err


class _AtomicFileLock:
    def __init__(self, lock_path: Path, timeout_sec: float = 30.0, stale_lock_sec: float = 60.0) -> None:
        self.lock_path = lock_path
        self.timeout_sec = max(0.01, float(timeout_sec))
        self.stale_lock_sec = max(0.5, float(stale_lock_sec))
        self._owner_token = f"{os.getpid()}:{threading.get_ident()}:{time.time_ns()}"

    def _is_lock_stale_or_orphaned(self) -> bool:
        try:
            st = self.lock_path.stat()
        except OSError:
            return False
        age = time.time() - st.st_mtime
        if age > self.stale_lock_sec:
            return True
        if age >= 0.25:
            try:
                raw = self.lock_path.read_text(encoding="utf-8").strip()
                if raw.startswith("{"):
                    meta = json.loads(raw)
                    holder_pid = int(meta.get("pid", 0) or 0)
                else:
                    holder_pid = int(raw.split(":", 1)[0])
                if holder_pid > 0 and not _is_pid_alive(holder_pid):
                    return True
            except Exception:
                pass
        return False

    def __enter__(self) -> _AtomicFileLock:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + self.timeout_sec
        payload = json.dumps(
            {"pid": os.getpid(), "token": self._owner_token, "acquired_at_utc": _now_iso()},
            ensure_ascii=False,
        ).encode("utf-8")
        while True:
            try:
                fd = os.open(str(self.lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                try:
                    os.write(fd, payload)
                except BaseException:
                    os.close(fd)
                    _unlink_with_retry(self.lock_path, retries=4)
                    raise
                os.close(fd)
                return self
            except (FileExistsError, PermissionError):
                if self._is_lock_stale_or_orphaned():
                    _unlink_with_retry(self.lock_path, retries=4)
                    continue
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Timed out waiting for lock: {self.lock_path}")
                remaining = deadline - time.monotonic()
                sleep_s = min(max(0.005, remaining), 0.015 + random.uniform(0.0, 0.025))
                time.sleep(sleep_s)

    def _owns_current_lock_file(self) -> bool:
        try:
            raw = self.lock_path.read_text(encoding="utf-8").strip()
            if not raw:
                return False
            if raw.startswith("{"):
                meta = json.loads(raw)
                return str(meta.get("token") or "") == self._owner_token
            return raw == self._owner_token
        except FileNotFoundError:
            return False
        except Exception:
            return False

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._owns_current_lock_file():
            _unlink_with_retry(self.lock_path, retries=12)


def atomic_write_text(path: Path, content: str, *, encoding: str = "utf-8") -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.parent / f".{target.name}.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}.tmp"
    try:
        tmp_path.write_text(content, encoding=encoding)
        _replace_with_retry(tmp_path, target)
    finally:
        if tmp_path.exists():
            _unlink_with_retry(tmp_path, retries=4)


def append_jsonl_lines_locked(
    path: Path,
    lines: list[str],
    *,
    lock_path: Path | None = None,
    encoding: str = "utf-8",
) -> None:
    if not lines:
        return
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    eff_lock = Path(lock_path) if lock_path is not None else target.with_suffix(target.suffix + ".lock")
    with _AtomicFileLock(eff_lock):
        need_leading_nl = False
        if target.exists() and target.stat().st_size > 0:
            with target.open("rb") as rfh:
                rfh.seek(-1, os.SEEK_END)
                need_leading_nl = rfh.read(1) != b"\n"
        with target.open("a", encoding=encoding) as fh:
            if need_leading_nl:
                fh.write("\n")
            fh.write("\n".join(lines) + "\n")

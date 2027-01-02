from __future__ import annotations

import json
import logging
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_JOURNAL_PATH = Path("data/tuning/live_journal.jsonl")
_PRODUCTION_JOURNAL_PATH = DEFAULT_JOURNAL_PATH
_LOCK = threading.Lock()
_WRITE_OK_COUNT: int = 0
_WRITE_FAIL_COUNT: int = 0
_LAST_ERROR: str | None = None
_LAST_ERROR_AT: str | None = None
_LAST_WARN_MONO: float = -1e9
_WARN_INTERVAL_SECONDS: float = 300.0


def _json_default(value: Any) -> str:
    return str(value)


def get_journal_health() -> dict[str, Any]:
    with _LOCK:
        return {
            "healthy": _WRITE_FAIL_COUNT == 0,
            "ok_count": _WRITE_OK_COUNT,
            "fail_count": _WRITE_FAIL_COUNT,
            "last_error": _LAST_ERROR,
            "last_error_at": _LAST_ERROR_AT,
        }


def reset_journal_health() -> None:
    global _WRITE_OK_COUNT, _WRITE_FAIL_COUNT, _LAST_ERROR, _LAST_ERROR_AT, _LAST_WARN_MONO
    with _LOCK:
        _WRITE_OK_COUNT = 0
        _WRITE_FAIL_COUNT = 0
        _LAST_ERROR = None
        _LAST_ERROR_AT = None
        _LAST_WARN_MONO = -1e9


def _is_production_default_target(target: Path) -> bool:
    try:
        return target.resolve() == DEFAULT_JOURNAL_PATH.resolve() and DEFAULT_JOURNAL_PATH == _PRODUCTION_JOURNAL_PATH
    except OSError:
        return False


def _payload_has_mock(value: Any, depth: int = 0) -> bool:
    if depth > 4:
        return False
    if type(value).__module__.startswith("unittest.mock"):
        return True
    if isinstance(value, dict):
        return any(_payload_has_mock(v, depth + 1) for v in value.values())
    if isinstance(value, (list, tuple, set)):
        return any(_payload_has_mock(v, depth + 1) for v in value)
    if isinstance(value, str):
        return "<MagicMock" in value or "<Mock " in value
    return False


def _payload_has_test_trap(payload: Any) -> bool:
    if not isinstance(payload, dict):
        return False
    trap_code = str(payload.get("trap_code") or "").strip().upper()
    return trap_code == "TRAP_TEST"


def append_event(
    event: str,
    payload: dict[str, Any],
    path: Path | str | None = None,
) -> bool:
    global _WRITE_OK_COUNT, _WRITE_FAIL_COUNT, _LAST_ERROR, _LAST_ERROR_AT, _LAST_WARN_MONO
    target = Path(path) if path is not None else DEFAULT_JOURNAL_PATH
    if _is_production_default_target(target) and (
        _payload_has_mock(payload) or _payload_has_test_trap(payload)
    ):
        return False
    try:
        record = {
            "logged_at": datetime.now(timezone.utc).isoformat(),
            "event": event,
            **payload,
        }
        line = json.dumps(record, ensure_ascii=False, default=_json_default)
        with _LOCK:
            target.parent.mkdir(parents=True, exist_ok=True)
            need_nl = False
            if target.exists() and target.stat().st_size > 0:
                with target.open("rb") as rfh:
                    rfh.seek(-1, os.SEEK_END)
                    need_nl = rfh.read(1) != b"\n"
            with target.open("a", encoding="utf-8") as handle:
                if need_nl:
                    handle.write("\n")
                handle.write(line + "\n")
            _WRITE_OK_COUNT += 1
        return True
    except Exception as exc:
        now_mono = time.monotonic()
        with _LOCK:
            _WRITE_FAIL_COUNT += 1
            _LAST_ERROR = f"{type(exc).__name__}: {exc}"
            _LAST_ERROR_AT = datetime.now(timezone.utc).isoformat()
            should_warn = (now_mono - _LAST_WARN_MONO) >= _WARN_INTERVAL_SECONDS
            if should_warn:
                _LAST_WARN_MONO = now_mono
            fail_cnt = _WRITE_FAIL_COUNT
            err_msg = _LAST_ERROR
        if should_warn:
            logger.warning(
                "[JOURNAL ERROR] Ghi nhật ký %s thất bại (%s); tổng lỗi ghi=%d (cảnh báo giới hạn 1 lần/5 phút)",
                target,
                err_msg,
                fail_cnt,
            )
        return False


def read_events(path: Path | str | None = None) -> list[dict[str, Any]]:
    target = Path(path) if path is not None else DEFAULT_JOURNAL_PATH
    if not target.is_file():
        return []
    events: list[dict[str, Any]] = []
    try:
        with target.open("r", encoding="utf-8", errors="replace") as handle:
            for raw in handle:
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    obj = json.loads(raw)
                    if isinstance(obj, dict):
                        events.append(obj)
                except json.JSONDecodeError:
                    continue
    except OSError:
        return []
    return events

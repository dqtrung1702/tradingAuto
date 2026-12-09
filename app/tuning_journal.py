"""Nhật ký tín hiệu live (JSONL) phục vụ tinh chỉnh tham số.

Mỗi dòng là 1 sự kiện: `signal` (tín hiệu SMC đã sẵn sàng, kèm đặc trưng + tham số đang chạy),
`blocked` (tín hiệu bị chặn bởi gate), `filled` (đã vào lệnh, kèm position_id).
Ghi file không bao giờ được phép làm hỏng engine: mọi lỗi đều bị nuốt.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_JOURNAL_PATH = Path("data/tuning/live_journal.jsonl")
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
    """Trả về trạng thái sức khỏe ghi nhật ký (đếm lỗi + thời điểm lỗi cuối, phục vụ cảnh báo mất log)."""
    with _LOCK:
        return {
            "healthy": _WRITE_FAIL_COUNT == 0,
            "ok_count": _WRITE_OK_COUNT,
            "fail_count": _WRITE_FAIL_COUNT,
            "last_error": _LAST_ERROR,
            "last_error_at": _LAST_ERROR_AT,
        }


def reset_journal_health() -> None:
    """Đặt lại bộ đếm sức khỏe nhật ký (dùng cho unit test)."""
    global _WRITE_OK_COUNT, _WRITE_FAIL_COUNT, _LAST_ERROR, _LAST_ERROR_AT, _LAST_WARN_MONO
    with _LOCK:
        _WRITE_OK_COUNT = 0
        _WRITE_FAIL_COUNT = 0
        _LAST_ERROR = None
        _LAST_ERROR_AT = None
        _LAST_WARN_MONO = -1e9


def append_event(
    event: str,
    payload: dict[str, Any],
    path: Path | str | None = None,
) -> bool:
    """Thêm 1 sự kiện vào journal. Không raise để bảo vệ luồng khớp lệnh, nhưng đếm lỗi và log WARNING giới hạn tần suất."""
    global _WRITE_OK_COUNT, _WRITE_FAIL_COUNT, _LAST_ERROR, _LAST_ERROR_AT, _LAST_WARN_MONO
    target = Path(path) if path is not None else DEFAULT_JOURNAL_PATH
    try:
        record = {
            "logged_at": datetime.now(timezone.utc).isoformat(),
            "event": event,
            **payload,
        }
        line = json.dumps(record, ensure_ascii=False, default=_json_default)
        with _LOCK:
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open("a", encoding="utf-8") as handle:
                handle.write(line + "\n")
            _WRITE_OK_COUNT += 1
        return True
    except Exception as exc:  # noqa: BLE001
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
    """Đọc toàn bộ journal (bỏ qua dòng hỏng)."""
    target = Path(path) if path is not None else DEFAULT_JOURNAL_PATH
    if not target.exists():
        return []
    events: list[dict[str, Any]] = []
    with target.open("r", encoding="utf-8") as handle:
        for raw in handle:
            raw = raw.strip()
            if not raw:
                continue
            try:
                events.append(json.loads(raw))
            except json.JSONDecodeError:
                continue
    return events

"""Nhật ký tín hiệu live (JSONL) phục vụ tinh chỉnh tham số.

Mỗi dòng là 1 sự kiện: `signal` (tín hiệu SMC đã sẵn sàng, kèm đặc trưng + tham số đang chạy),
`blocked` (tín hiệu bị chặn bởi gate), `filled` (đã vào lệnh, kèm position_id).
Ghi file không bao giờ được phép làm hỏng engine: mọi lỗi đều bị nuốt.
"""

from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_JOURNAL_PATH = Path("data/tuning/live_journal.jsonl")
_LOCK = threading.Lock()


def _json_default(value: Any) -> str:
    return str(value)


def append_event(
    event: str,
    payload: dict[str, Any],
    path: Path | str | None = None,
) -> bool:
    """Thêm 1 sự kiện vào journal. Trả về True nếu ghi thành công."""
    try:
        target = Path(path) if path is not None else DEFAULT_JOURNAL_PATH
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
        return True
    except Exception:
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

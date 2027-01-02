from __future__ import annotations

import copy
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import random
import threading
import time
from typing import Any, Iterator

try:
    import msvcrt
except ImportError:
    msvcrt = None

try:
    import fcntl
except ImportError:
    fcntl = None

logger = logging.getLogger(__name__)

ROOT_DIR = (
    Path(os.environ["RADAR_WORKSPACE_DIR"]).resolve()
    if os.environ.get("RADAR_WORKSPACE_DIR")
    else Path(__file__).resolve().parent.parent
)
DEFAULT_CONFIG_LEDGER_PATH = ROOT_DIR / "data" / "tuning" / "config_ledger.jsonl"
IGNORED_DIFF_KEYS: frozenset[str] = frozenset({"flow_id", "name", "db_path", "initial_balance"})
NON_STRATEGY_KEYS: frozenset[str] = frozenset(
    {"flow_id", "name", "db_path", "initial_balance", "enabled", "live_mode"}
)
_LEDGER_LOCK = threading.Lock()
_LEDGER_READ_CACHE_MAX = 32
_LEDGER_READ_CACHE: dict[str, tuple[int, int, list[tuple[int | None, int, dict[str, Any]]]]] = {}


@contextmanager
def _ledger_file_lock(target: Path) -> Iterator[None]:
    lock_path = target.with_suffix(target.suffix + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR)
    locked = False
    try:
        if msvcrt is not None:
            for attempt in range(60):
                try:
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                    locked = True
                    break
                except OSError:
                    time.sleep(min(0.1, 0.01 * (attempt + 1)))
            if not locked:
                raise TimeoutError(f"Timed out acquiring ledger lock: {lock_path}")
        elif fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_EX)
            locked = True
        with _LEDGER_LOCK:
            yield
    finally:
        if locked:
            try:
                if msvcrt is not None:
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                elif fcntl is not None:
                    fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
        try:
            os.close(fd)
        except OSError:
            pass


def _coerce_utc_datetime(value: datetime | None) -> datetime:
    if value is None:
        return datetime.now(timezone.utc)
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _parse_iso_to_msc(raw: Any) -> int | None:
    if raw is None or raw == "":
        return None
    txt = str(raw).strip()
    if not txt:
        return None
    if txt.endswith("Z"):
        txt = txt[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(txt)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return int(round(dt.timestamp() * 1000.0))


def _parse_row_msc(row: dict[str, Any]) -> int | None:
    raw_ms = row.get("time_msc")
    if raw_ms is not None and not isinstance(raw_ms, bool):
        try:
            f_val = float(raw_ms)
            if math.isfinite(f_val):
                return int(round(f_val))
        except (TypeError, ValueError):
            pass
    return _parse_iso_to_msc(row.get("logged_at_utc") or row.get("logged_at"))


def _replace_with_retry(src_path: Path, dst_path: Path, retries: int = 10) -> None:
    last_err: OSError | None = None
    try:
        for attempt in range(max(1, retries)):
            try:
                os.replace(str(src_path), str(dst_path))
                return
            except OSError as exc:
                last_err = exc
                if attempt + 1 >= retries:
                    break
                time.sleep(0.01 + random.uniform(0.0, 0.025))
        if last_err is not None:
            raise last_err
    finally:
        if src_path.exists():
            try:
                src_path.unlink(missing_ok=True)
            except OSError:
                pass


def _sanitize_non_finite(value: Any) -> Any:
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {k: _sanitize_non_finite(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_sanitize_non_finite(v) for v in value]
    return value


def _normalize_obj(value: Any) -> Any:
    cleaned = _sanitize_non_finite(value)
    return json.loads(json.dumps(cleaned, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False))


def strategy_hash_for_dict(config_dict: dict[str, Any]) -> str:
    norm = _normalize_obj(config_dict)
    view = {k: norm[k] for k in sorted(norm) if k not in NON_STRATEGY_KEYS}
    payload = json.dumps(view, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def resolve_ledger_path(
    ledger_path: Path | str | None = None,
    *,
    data_dir_or_db: Path | str | None = None,
) -> Path:
    if ledger_path is not None:
        return Path(ledger_path).resolve()
    if data_dir_or_db is not None:
        p = Path(data_dir_or_db).resolve()
        if p.suffix.lower() in (".sqlite3", ".db", ".json", ".jsonl") or (p.exists() and p.is_file()):
            return p.parent / "tuning" / "config_ledger.jsonl"
        if p.name == "tuning":
            return p / "config_ledger.jsonl"
        return p / "tuning" / "config_ledger.jsonl"
    return DEFAULT_CONFIG_LEDGER_PATH


_MISSING = object()


def append_config_ledger_entry(
    *,
    flow_id: str,
    symbol: str,
    old_cfg: dict[str, Any],
    new_cfg: dict[str, Any],
    actor: str,
    api_synced: bool | None = None,
    ledger_path: Path | str | None = None,
    data_dir_or_db: Path | str | None = None,
    dedupe_window_sec: float = 15.0,
    now_utc: datetime | None = None,
) -> dict[str, Any] | None:
    fid = str(flow_id or "").strip().upper()
    if not fid or not isinstance(old_cfg, dict) or not isinstance(new_cfg, dict):
        return None
    old_norm = _normalize_obj(old_cfg)
    new_norm = _normalize_obj(new_cfg)
    candidate_keys = (set(old_norm) | set(new_norm)) - IGNORED_DIFF_KEYS
    changed_keys = sorted(
        k for k in candidate_keys if old_norm.get(k, _MISSING) != new_norm.get(k, _MISSING)
    )
    if not changed_keys:
        return None

    ts = _coerce_utc_datetime(now_utc)
    ts_msc = int(round(ts.timestamp() * 1000.0))
    old_hash = strategy_hash_for_dict(old_norm)
    new_hash = strategy_hash_for_dict(new_norm)
    strat_keys = [k for k in changed_keys if k not in NON_STRATEGY_KEYS]
    changes = {
        k: {
            "old": old_norm.get(k),
            "new": new_norm.get(k),
            **({"old_present": k in old_norm, "new_present": k in new_norm} if (k not in old_norm or k not in new_norm) else {}),
        }
        for k in changed_keys
    }

    record: dict[str, Any] = {
        "logged_at_utc": ts.isoformat(),
        "time_msc": ts_msc,
        "flow": fid,
        "symbol": str(symbol or new_norm.get("symbol") or old_norm.get("symbol") or ""),
        "actor": str(actor or "unknown"),
        "api_synced": api_synced,
        "old_hash": old_hash,
        "new_hash": new_hash,
        "strategy_changed": bool(strat_keys),
        "changed_keys": changed_keys,
        "changes": changes,
    }
    target = resolve_ledger_path(ledger_path, data_dir_or_db=data_dir_or_db)
    try:
        dedupe_f = float(dedupe_window_sec)
    except (TypeError, ValueError):
        dedupe_f = 0.0
    window_ms = max(0, int(round(dedupe_f * 1000.0))) if math.isfinite(dedupe_f) else 0

    try:
        with _ledger_file_lock(target):
            target.parent.mkdir(parents=True, exist_ok=True)
            cache_key = str(target.resolve())
            if target.exists() and window_ms > 0:
                lines = target.read_text(encoding="utf-8", errors="replace").splitlines()
                for idx in range(len(lines) - 1, max(-1, len(lines) - 80), -1):
                    raw = lines[idx].strip()
                    if not raw:
                        continue
                    try:
                        prev = json.loads(raw)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(prev, dict):
                        continue
                    prev_ms = _parse_row_msc(prev)
                    if prev_ms is not None and (ts_msc - prev_ms) > window_ms:
                        break
                    if str(prev.get("flow") or "").upper() != fid:
                        continue
                    if prev_ms is not None and abs(ts_msc - prev_ms) <= window_ms and prev.get("changes") == changes:
                        if api_synced is True and prev.get("api_synced") is not True:
                            prev["api_synced"] = True
                            prev["synced_at_utc"] = ts.isoformat()
                            lines[idx] = json.dumps(prev, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
                            tmp = target.with_name(f"{target.name}.tmp.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}")
                            tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
                            _replace_with_retry(tmp, target)
                            _LEDGER_READ_CACHE.pop(cache_key, None)
                        return copy.deepcopy(prev)
                    break

            line = json.dumps(record, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            with target.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")
            _LEDGER_READ_CACHE.pop(cache_key, None)
        return copy.deepcopy(record)
    except Exception as exc:
        logger.warning("[CONFIG LEDGER] Ghi %s thất bại: %s", target, exc)
        return None


def _load_parsed_ledger_rows(target: Path) -> list[tuple[int | None, int, dict[str, Any]]]:
    if not target.exists() or not target.is_file():
        return []
    cache_key = str(target.resolve())
    try:
        st = target.stat()
    except OSError:
        return []
    with _LEDGER_LOCK:
        cached = _LEDGER_READ_CACHE.get(cache_key)
        if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
            return list(cached[2])
    try:
        raw_lines = target.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []
    parsed: list[tuple[int | None, int, dict[str, Any]]] = []
    for line_idx, raw in enumerate(raw_lines):
        txt = raw.strip()
        if not txt:
            continue
        try:
            row = json.loads(txt)
        except json.JSONDecodeError:
            continue
        if not isinstance(row, dict) or not row.get("flow"):
            continue
        t_ms = _parse_row_msc(row)
        if t_ms is not None:
            row = dict(row, time_msc=t_ms)
        parsed.append((t_ms, line_idx, row))
    parsed.sort(key=lambda item: (1 if item[0] is None else 0, 0 if item[0] is None else item[0], item[1]))
    with _LEDGER_LOCK:
        if cache_key not in _LEDGER_READ_CACHE and len(_LEDGER_READ_CACHE) >= _LEDGER_READ_CACHE_MAX:
            _LEDGER_READ_CACHE.pop(next(iter(_LEDGER_READ_CACHE)), None)
        _LEDGER_READ_CACHE[cache_key] = (st.st_mtime_ns, st.st_size, parsed)
    return list(parsed)


def read_config_ledger(
    ledger_path: Path | str | None = None,
    *,
    data_dir_or_db: Path | str | None = None,
    flow_id: str | None = None,
    since_msc: int | None = None,
    until_msc: int | None = None,
) -> list[dict[str, Any]]:
    target = resolve_ledger_path(ledger_path, data_dir_or_db=data_dir_or_db)
    want = str(flow_id).strip().upper() if flow_id else None
    since_val = int(since_msc) if since_msc is not None else None
    until_val = int(until_msc) if until_msc is not None else None
    has_time_filter = since_val is not None or until_val is not None
    out: list[dict[str, Any]] = []
    for t_ms, _idx, row in _load_parsed_ledger_rows(target):
        if want and str(row.get("flow") or "").upper() != want:
            continue
        if has_time_filter and t_ms is None:
            continue
        if since_val is not None and t_ms is not None and t_ms < since_val:
            continue
        if until_val is not None and t_ms is not None and t_ms > until_val:
            continue
        out.append(copy.deepcopy(row))
    return out


_LEGACY_LEDGER_KEY_ALIASES: dict[str, str] = {
    "l2_enabled": "enabled",
    "l2_live_mode": "live_mode",
    "l1_live_mode": "live_mode",
    "l2_trigger_tf": "trigger_tf",
    "l2_setup_tf": "setup_tf",
    "l2_macro_tf": "macro_tf",
    "l2_buffer_atr_mult": "buffer_atr_mult",
    "l2_swing_left": "swing_left",
    "l2_min_penetration_atr": "min_penetration_atr",
    "l2_primary_rr": "primary_rr",
    "l2_min_opposing_rr": "min_opposing_rr",
    "l2_max_opposing_rr": "max_opposing_rr",
    "l2_min_pool_score": "min_pool_score",
    "l2_allow_counter_setup": "allow_counter_setup",
    "l2_sl_min_dist": "sl_min_dist",
    "l2_sl_max_dist": "sl_max_dist",
    "l2_tp_floor": "tp_floor",
    "l2_tp_ceiling": "tp_ceiling",
    "l2_max_sl_atr": "max_sl_atr",
    "l2_max_sl_chase_atr": "max_sl_chase_atr",
    "l2_exclude_htf_swing": "exclude_htf_swing",
    "l1_sl_min_dist": "sl_min_dist",
    "l1_sl_max_dist": "sl_max_dist",
    "l1_tp_floor": "tp_floor",
    "l1_tp_ceiling": "tp_ceiling",
    "l1_max_sl_atr": "max_sl_atr",
    "l1_max_sl_chase_atr": "max_sl_chase_atr",
    "l1_ob_only": "ob_only",
    "l1_align_setup": "align_setup_bias",
    "l1_london_ny_only": "london_ny_only",
}
_LEGACY_LEDGER_DROP_ONLY_KEYS: frozenset[str] = frozenset(
    {"l2_timeframe_preset", "timeframe_preset"}
)


def reconstruct_pit_config_at_msc(
    current_cfg: dict[str, Any],
    ledger_rows: list[dict[str, Any]],
    at_msc: int,
    *,
    flow_id: str | None = None,
) -> dict[str, Any]:
    raw_current = current_cfg if isinstance(current_cfg, dict) else {}
    pit = _normalize_obj(raw_current)
    want = str(flow_id or pit.get("flow_id") or "").strip().upper() or None
    bound = int(at_msc)
    indexed: list[tuple[int, int, dict[str, Any]]] = []
    for idx, row in enumerate(ledger_rows):
        if not isinstance(row, dict):
            continue
        if want and str(row.get("flow") or "").strip().upper() != want:
            continue
        t_ms = _parse_row_msc(row)
        if t_ms is None or t_ms <= bound:
            continue
        indexed.append((t_ms, idx, row))
    indexed.sort(key=lambda item: (item[0], item[1]), reverse=True)
    for _t_ms, _idx, row in indexed:
        changes = row.get("changes")
        if not isinstance(changes, dict):
            continue
        for key, diff in changes.items():
            if not isinstance(diff, dict):
                continue
            if key in raw_current:
                target_key = key
            elif key in _LEGACY_LEDGER_DROP_ONLY_KEYS:
                continue
            else:
                target_key = _LEGACY_LEDGER_KEY_ALIASES.get(key, key)
            if diff.get("old_present") is False:
                pit.pop(target_key, None)
            else:
                pit[target_key] = diff.get("old")
    return pit

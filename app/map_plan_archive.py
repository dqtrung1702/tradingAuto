from __future__ import annotations

import bisect
from contextlib import contextmanager
import hashlib
import json
import logging
import math
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

try:
    import msvcrt
except ImportError:
    msvcrt = None

try:
    import fcntl
except ImportError:
    fcntl = None

import pandas as pd

from .smc_strategy import LiquidityPool

logger = logging.getLogger(__name__)

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_ARCHIVE_DIR = ROOT_DIR / "data" / "map_plan_history"

KEY_LEVELS_FILE = "key_levels.parquet"
AVOID_ZONES_FILE = "avoid_zones.parquet"
NEWS_WINDOWS_FILE = "news_windows.parquet"
_ARCHIVE_WRITE_LOCK = threading.Lock()


def _normalize_tag_list(raw_val: Any) -> list[str]:
    if raw_val is None:
        return []
    if isinstance(raw_val, str):
        items = [p for p in raw_val.split(",")]
    elif isinstance(raw_val, (list, tuple, set, frozenset)):
        items = list(raw_val)
    else:
        return []
    return [str(x).strip().upper() for x in items if str(x).strip()]


def _safe_finite_float(val: Any, default: float) -> float:
    if val is None or isinstance(val, bool):
        return default
    try:
        out = float(val)
    except (TypeError, ValueError):
        return default
    return out if math.isfinite(out) else default


def _try_utc_ts(val: Any) -> pd.Timestamp | None:
    if val is None or val == "" or val is pd.NaT:
        return None
    try:
        ts = pd.Timestamp(val)
    except Exception:
        return None
    if pd.isna(ts):
        return None
    return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def _to_utc_ts(val: Any) -> pd.Timestamp:
    parsed = _try_utc_ts(val)
    if parsed is not None:
        return parsed
    return pd.Timestamp(datetime.now(timezone.utc))


def _compute_snapshot_id(map_data: dict[str, Any]) -> str:
    canonical = {
        "macro_summary": str(map_data.get("macro_summary") or "").strip(),
        "news_blackout_windows": map_data.get("news_blackout_windows") or [],
        "thin_liquidity_windows": map_data.get("thin_liquidity_windows") or [],
        "symbols": {
            sym: {
                "base_min_pool_score": (b or {}).get("base_min_pool_score"),
                "bias_4h": ((b or {}).get("dealing_range_4h") or {}).get("bias_4h"),
                "bias_1h": ((b or {}).get("dealing_range_4h") or {}).get("bias_1h"),
                "key_levels": (b or {}).get("key_levels") or [],
                "avoid_zones": (b or {}).get("avoid_zones") or [],
            }
            for sym, b in sorted((map_data.get("symbols") or {}).items())
            if isinstance(b, dict)
        },
    }
    raw = json.dumps(canonical, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


@contextmanager
def _archive_file_lock(path: Path) -> Iterator[None]:
    lock_path = path.with_suffix(path.suffix + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with _ARCHIVE_WRITE_LOCK:
        fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR)
        locked = False
        try:
            if msvcrt is not None:
                for attempt in range(40):
                    try:
                        os.lseek(fd, 0, os.SEEK_SET)
                        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                        locked = True
                        break
                    except OSError:
                        time.sleep(0.015 * (attempt + 1))
                if not locked:
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_LOCK, 1)
                    locked = True
            elif fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_EX)
                locked = True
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


def _atomic_append_parquet(path: Path, new_rows: list[dict[str, Any]], snapshot_id: str) -> int:
    if not new_rows:
        return 0
    new_df = pd.DataFrame(new_rows)
    with _archive_file_lock(path):
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            try:
                old_df = pd.read_parquet(path)
            except Exception as exc:
                ts = int(time.time())
                quarantine = path.with_name(f"{path.name}.corrupt.{ts}")
                if quarantine.exists():
                    quarantine = path.with_name(f"{path.name}.corrupt.{time.time_ns()}")
                try:
                    os.replace(path, quarantine)
                except OSError:
                    pass
                logger.warning(
                    "Corrupt archive parquet %s quarantined to %s: %s",
                    path,
                    quarantine,
                    exc,
                )
                out_df = new_df
            else:
                if not old_df.empty and "snapshot_id" in old_df.columns and snapshot_id in set(old_df["snapshot_id"].astype(str)):
                    return 0
                out_df = new_df if old_df.empty else pd.concat([old_df, new_df], ignore_index=True)
        else:
            out_df = new_df
        tmp = path.parent / f".{path.name}.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}.tmp"
        try:
            out_df.to_parquet(tmp, index=False)
            last_err: OSError | None = None
            for attempt in range(6):
                try:
                    os.replace(tmp, path)
                    last_err = None
                    break
                except PermissionError as exc:
                    last_err = exc
                    time.sleep(0.015 * (attempt + 1))
            if last_err is not None:
                raise last_err
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass
    return len(new_rows)


def append_map_plan_snapshot(
    map_data: dict[str, Any],
    *,
    archive_dir: Path | None = None,
    source: str = "",
    snapshot_at_utc: Any = None,
) -> dict[str, Any]:
    if not isinstance(map_data, dict) or not map_data:
        return {"appended": False, "reason": "empty_map"}

    out_dir = Path(archive_dir) if archive_dir is not None else DEFAULT_ARCHIVE_DIR
    snap_ts = _to_utc_ts(snapshot_at_utc or map_data.get("updated_at") or map_data.get("generated_at"))
    snap_id = _compute_snapshot_id(map_data)
    snap_iso = snap_ts.isoformat()

    kl_rows: list[dict[str, Any]] = []
    az_rows: list[dict[str, Any]] = []
    nw_rows: list[dict[str, Any]] = []

    for sym_k, bucket in sorted((map_data.get("symbols") or {}).items()):
        if not isinstance(bucket, dict):
            continue
        dr = bucket.get("dealing_range_4h") or {}
        rv = bucket.get("regime_volatility") or {}
        last_px = bucket.get("last_price")
        min_sc = _safe_finite_float(bucket.get("base_min_pool_score"), 2.5)
        reg_sc = _safe_finite_float(rv.get("regime_scale"), 1.0)
        b_m = str(dr.get("bias_4h") or "")
        b_s = str(dr.get("bias_1h") or "")

        for kl in bucket.get("key_levels") or []:
            if not isinstance(kl, dict) or kl.get("price") is None:
                continue
            try:
                kl_px = float(kl["price"])
            except (TypeError, ValueError):
                continue
            if not math.isfinite(kl_px) or kl_px <= 0.0:
                continue
            kl_rows.append({
                "snapshot_at_utc": snap_iso,
                "snapshot_id": snap_id,
                "source": source,
                "symbol": str(sym_k).strip(),
                "kind": str(kl.get("kind") or "custom_key").strip().lower(),
                "side": str(kl.get("side") or "").strip().lower(),
                "price": kl_px,
                "source_tf": str(kl.get("source_tf") or "1d"),
                "base_score": _safe_finite_float(kl.get("base_score"), 3.0),
                "touch_count": int(kl.get("touch_count") or 1),
                "persistent_sr": bool(kl.get("persistent_sr", False)),
                "formed_at_utc": str(kl.get("formed_at") or ""),
                "label": str(kl.get("label") or ""),
                "manual": bool(kl.get("manual", False)),
                "enabled": kl.get("enabled", True) is not False,
                "last_price": _safe_finite_float(last_px, float("nan")),
                "macro_bias": b_m,
                "setup_bias": b_s,
                "base_min_pool_score": min_sc,
                "regime_scale": reg_sc,
            })

        for az in bucket.get("avoid_zones") or []:
            if not isinstance(az, dict) or az.get("lower") is None or az.get("upper") is None:
                continue
            try:
                az_lo = float(az["lower"])
                az_hi = float(az["upper"])
            except (TypeError, ValueError):
                continue
            if not (math.isfinite(az_lo) and math.isfinite(az_hi)) or az_hi <= az_lo or az_lo <= 0.0:
                continue
            az_rows.append({
                "snapshot_at_utc": snap_iso,
                "snapshot_id": snap_id,
                "source": source,
                "symbol": str(sym_k).strip(),
                "lower": az_lo,
                "upper": az_hi,
                "min_pool_score": _safe_finite_float(az.get("min_pool_score"), 3.5),
                "reason": str(az.get("reason") or az.get("label") or ""),
                "manual": bool(az.get("manual", False)),
                "enabled": az.get("enabled", True) is not False,
            })

    for w_type, field in (("news", "news_blackout_windows"), ("thin", "thin_liquidity_windows")):
        for w in map_data.get(field) or []:
            if not isinstance(w, dict):
                continue
            raw_ccys_field = w.get("currencies")
            raw_ccy_field = w.get("currency")
            raw_syms_field = w.get("symbols")
            is_unscoped_global = (
                raw_ccys_field is None and raw_ccy_field is None and raw_syms_field is None
            )
            ccy_list = _normalize_tag_list(raw_ccys_field)
            single_ccy = str(raw_ccy_field or "").strip().upper()
            if single_ccy and single_ccy not in ccy_list:
                ccy_list.append(single_ccy)
            sym_list = _normalize_tag_list(raw_syms_field)
            excl_list = _normalize_tag_list(w.get("exclude_currencies"))
            if is_unscoped_global and "ALL" not in ccy_list:
                ccy_list.append("ALL")
            ccys = ",".join(ccy_list)
            syms = ",".join(sym_list)
            excl_ccys = ",".join(excl_list)
            nw_rows.append({
                "snapshot_at_utc": snap_iso,
                "snapshot_id": snap_id,
                "source": source,
                "window_type": w_type,
                "title": str(w.get("title") or w.get("label") or ""),
                "currencies": ccys,
                "symbols": syms,
                "exclude_currencies": excl_ccys,
                "start_utc": str(w.get("start_utc") or w.get("start") or ""),
                "end_utc": str(w.get("end_utc") or w.get("end") or ""),
                "min_pool_score": _safe_finite_float(w.get("min_pool_score"), float("nan")),
                "event_source": str(w.get("source") or ""),
                "manual": bool(w.get("manual", False)),
                "enabled": w.get("enabled", True) is not False,
            })

    n_kl = _atomic_append_parquet(out_dir / KEY_LEVELS_FILE, kl_rows, snap_id)
    n_az = _atomic_append_parquet(out_dir / AVOID_ZONES_FILE, az_rows, snap_id)
    n_nw = _atomic_append_parquet(out_dir / NEWS_WINDOWS_FILE, nw_rows, snap_id)
    return {
        "appended": bool(n_kl or n_az or n_nw),
        "snapshot_id": snap_id,
        "snapshot_at_utc": snap_iso,
        "key_levels_added": n_kl,
        "avoid_zones_added": n_az,
        "news_windows_added": n_nw,
    }


class MapPlanArchiveIndex:
    def __init__(self, symbol: str, *, archive_dir: Path | None = None) -> None:
        self.symbol = symbol
        self.archive_dir = Path(archive_dir) if archive_dir is not None else DEFAULT_ARCHIVE_DIR
        self._snap_times_msc: list[int] = []
        self._snap_pools: list[list[LiquidityPool]] = []
        self._load()

    def snapshot_pos_at(self, at_utc: Any) -> int:
        if not self._snap_times_msc:
            return -1
        ts = _try_utc_ts(at_utc)
        if ts is None:
            return -1
        at_msc = int(ts.timestamp() * 1000)
        return bisect.bisect_right(self._snap_times_msc, at_msc) - 1

    def _load(self) -> None:
        kl_path = self.archive_dir / KEY_LEVELS_FILE
        if not kl_path.exists():
            return
        try:
            df = pd.read_parquet(kl_path)
        except Exception:
            return
        if df.empty or "symbol" not in df.columns or "snapshot_at_utc" not in df.columns:
            return
        sym_up = self.symbol.strip().upper()
        sub = df[df["symbol"].astype(str).str.upper() == sym_up].copy()
        if sub.empty:
            return
        if "enabled" in sub.columns:
            sub = sub[sub["enabled"].fillna(True).astype(bool)]
        if sub.empty:
            return
        sub["_ts"] = pd.to_datetime(sub["snapshot_at_utc"], utc=True, format="ISO8601", errors="coerce")
        sub = sub.dropna(subset=["_ts"]).sort_values("_ts")
        for ts_val, grp in sub.groupby("_ts", sort=True):
            pools: list[LiquidityPool] = []
            for row in grp.itertuples(index=False):
                sd = str(getattr(row, "side", "")).lower()
                if sd not in ("buy", "sell"):
                    continue
                kind = str(getattr(row, "kind", "custom_key")).lower()
                formed_raw = str(getattr(row, "formed_at_utc", "") or "")
                formed_ts = pd.to_datetime(formed_raw, utc=True, format="ISO8601", errors="coerce") if formed_raw else pd.NaT
                formed_val = None if pd.isna(formed_ts) else formed_ts
                sc = float(getattr(row, "base_score", 3.0))
                lbl = str(getattr(row, "label", "") or kind)
                is_pers = bool(getattr(row, "persistent_sr", False)) or bool(getattr(row, "manual", False)) or kind == "weekly_sr_anchor"
                tags = (f"ext:{kind}", "persistent_sr") if is_pers else (f"ext:{kind}",)
                pools.append(
                    LiquidityPool(
                        price=float(getattr(row, "price")),
                        side=sd,
                        kind=kind,
                        source_tf=str(getattr(row, "source_tf", "1d")),
                        tier="major" if sc >= 2.8 else "minor",
                        priority=1 if sc >= 3.2 else 2,
                        touch_count=int(getattr(row, "touch_count", 1)),
                        score=sc,
                        confluence_tags=tags,
                        formed_at=formed_val,
                        name=lbl,
                    )
                )
            self._snap_times_msc.append(int(pd.Timestamp(ts_val).timestamp() * 1000))
            self._snap_pools.append(pools)

    @property
    def snapshot_count(self) -> int:
        return len(self._snap_times_msc)

    def get_pools_at(
        self,
        at_utc: pd.Timestamp,
        *,
        htf_frame: pd.DataFrame | None = None,
        max_age_hours: float = 36.0,
    ) -> list[LiquidityPool] | None:
        if not self._snap_times_msc:
            return None
        at_ts = _try_utc_ts(at_utc)
        if at_ts is None:
            return None
        at_msc = int(at_ts.timestamp() * 1000)
        idx = bisect.bisect_right(self._snap_times_msc, at_msc) - 1
        if idx < 0:
            return None
        age_hours = (at_msc - self._snap_times_msc[idx]) / 3_600_000.0
        eff_max_age = float(max_age_hours)
        snap_ts = pd.Timestamp(self._snap_times_msc[idx], unit="ms", tz="UTC")
        if snap_ts.weekday() == 4 and at_ts.weekday() in (5, 6, 0):
            eff_max_age = max(eff_max_age, 78.0)
        if age_hours > eff_max_age:
            return None
        pools = [
            p
            for p in self._snap_pools[idx]
            if p.formed_at is None or pd.to_datetime(p.formed_at, utc=True) < at_ts
        ]
        if htf_frame is None or htf_frame.empty:
            return list(pools)
        from .liquidity_context import _is_level_intact_prepared, _prepare_htf_intact_arrays

        prepared_htf = _prepare_htf_intact_arrays(htf_frame)
        out: list[LiquidityPool] = []
        for p in pools:
            if "persistent_sr" in p.confluence_tags or p.kind == "weekly_sr_anchor":
                out.append(p)
            elif _is_level_intact_prepared(float(p.price), p.side, p.formed_at, prepared_htf):
                out.append(p)
        return out


class MapPlanAvoidZoneArchiveIndex:
    def __init__(self, symbol: str, *, archive_dir: Path | None = None) -> None:
        self.symbol = symbol
        self.archive_dir = Path(archive_dir) if archive_dir is not None else DEFAULT_ARCHIVE_DIR
        self._snap_times_msc: list[int] = []
        self._snap_zones: list[list[tuple[float, float, float]]] = []
        self._load()

    def _load(self) -> None:
        az_path = self.archive_dir / AVOID_ZONES_FILE
        if not az_path.exists():
            return
        try:
            df = pd.read_parquet(az_path)
        except Exception:
            return
        if df.empty or "symbol" not in df.columns or "snapshot_at_utc" not in df.columns:
            return
        sym_up = self.symbol.strip().upper()
        sub = df[df["symbol"].astype(str).str.upper() == sym_up].copy()
        if sub.empty:
            return
        if "enabled" in sub.columns:
            sub = sub[sub["enabled"].fillna(True).astype(bool)]
        if sub.empty:
            return
        sub["_ts"] = pd.to_datetime(sub["snapshot_at_utc"], utc=True, format="ISO8601", errors="coerce")
        sub = sub.dropna(subset=["_ts"]).sort_values("_ts")
        for ts_val, grp in sub.groupby("_ts", sort=True):
            zones: list[tuple[float, float, float]] = []
            for row in grp.itertuples(index=False):
                try:
                    lo = float(getattr(row, "lower"))
                    hi = float(getattr(row, "upper"))
                    sc = float(getattr(row, "min_pool_score", 3.5))
                except (TypeError, ValueError):
                    continue
                if hi > lo > 0:
                    zones.append((lo, hi, sc))
            self._snap_times_msc.append(int(pd.Timestamp(ts_val).timestamp() * 1000))
            self._snap_zones.append(zones)

    @property
    def snapshot_count(self) -> int:
        return len(self._snap_times_msc)

    def lookup_at(
        self,
        price: float | None,
        at_utc: pd.Timestamp,
        *,
        max_age_hours: float = 36.0,
    ) -> tuple[bool, float | None, str | None]:
        if not self._snap_times_msc:
            return False, None, None
        at_ts = _try_utc_ts(at_utc)
        if at_ts is None:
            return False, None, None
        at_msc = int(at_ts.timestamp() * 1000)
        idx = bisect.bisect_right(self._snap_times_msc, at_msc) - 1
        if idx < 0:
            return False, None, None
        eff_max_age = float(max_age_hours)
        snap_ts = pd.Timestamp(self._snap_times_msc[idx], unit="ms", tz="UTC")
        if snap_ts.weekday() == 4 and at_ts.weekday() in (5, 6, 0):
            eff_max_age = max(eff_max_age, 78.0)
        if (at_msc - self._snap_times_msc[idx]) / 3_600_000.0 > eff_max_age:
            return False, None, None
        if price is None or price <= 0:
            return True, None, None
        for lo, hi, sc in self._snap_zones[idx]:
            if lo <= float(price) <= hi:
                return True, sc, f"avoid_zone:[{lo:g}-{hi:g}]"
        return True, None, None


def load_archived_news_windows_msc(
    symbol: str,
    *,
    archive_dir: Path | None = None,
) -> list[tuple[int, int, str]]:
    from .liquidity_context import resolve_symbol_currencies

    out_dir = Path(archive_dir) if archive_dir is not None else DEFAULT_ARCHIVE_DIR
    nw_path = out_dir / NEWS_WINDOWS_FILE
    if not nw_path.exists():
        return []
    try:
        df = pd.read_parquet(nw_path)
    except Exception:
        return []
    if df.empty:
        return []
    sym_ccys = resolve_symbol_currencies(symbol)
    sym_up = symbol.strip().upper()
    seen: set[tuple[int, int, str]] = set()
    out: list[tuple[int, int, str]] = []
    for row in df.itertuples(index=False):
        if str(getattr(row, "window_type", "news")) != "news":
            continue
        if not bool(getattr(row, "enabled", True)):
            continue
        raw_ex = getattr(row, "exclude_currencies", "")
        win_excl = {c.strip().upper() for c in str("" if pd.isna(raw_ex) else raw_ex).split(",") if c.strip()}
        if win_excl and (sym_ccys & win_excl):
            continue
        raw_c = getattr(row, "currencies", "")
        raw_s = getattr(row, "symbols", "")
        win_ccys = {c.strip().upper() for c in str("" if pd.isna(raw_c) else raw_c).split(",") if c.strip()}
        win_syms = {s.strip().upper() for s in str("" if pd.isna(raw_s) else raw_s).split(",") if s.strip()}
        applies = (
            ("ALL" in win_ccys)
            or ("ALL" in win_syms)
            or bool(sym_ccys & win_ccys)
            or (sym_up in win_syms)
        )
        if not applies:
            continue
        s_ts = pd.to_datetime(getattr(row, "start_utc", ""), utc=True, format="ISO8601", errors="coerce")
        e_ts = pd.to_datetime(getattr(row, "end_utc", ""), utc=True, format="ISO8601", errors="coerce")
        if pd.isna(s_ts) or pd.isna(e_ts) or e_ts <= s_ts:
            continue
        key = (int(s_ts.timestamp() * 1000), int(e_ts.timestamp() * 1000), str(getattr(row, "title", "Red News")))
        if key not in seen:
            seen.add(key)
            out.append(key)
    out.sort(key=lambda x: x[0])
    return out


def _collect_archive_snapshot_times_msc(out_dir: Path, nw_df: pd.DataFrame) -> list[int]:
    snap_msc_set: set[int] = set()
    for df in (nw_df,):
        if not df.empty and "snapshot_at_utc" in df.columns:
            ts_series = pd.to_datetime(df["snapshot_at_utc"], utc=True, format="ISO8601", errors="coerce").dropna()
            for ts_val in ts_series:
                snap_msc_set.add(int(pd.Timestamp(ts_val).timestamp() * 1000))
    for fname in (KEY_LEVELS_FILE, AVOID_ZONES_FILE):
        fpath = out_dir / fname
        if not fpath.exists():
            continue
        try:
            sdf = pd.read_parquet(fpath, columns=["snapshot_at_utc"])
        except Exception:
            continue
        if sdf.empty or "snapshot_at_utc" not in sdf.columns:
            continue
        ts_series = pd.to_datetime(sdf["snapshot_at_utc"], utc=True, format="ISO8601", errors="coerce").dropna()
        for ts_val in ts_series:
            snap_msc_set.add(int(pd.Timestamp(ts_val).timestamp() * 1000))
    return sorted(snap_msc_set)


def load_archived_news_windows_pit_msc(
    symbol: str,
    *,
    archive_dir: Path | None = None,
) -> list[tuple[int, int, str, int, int | None]]:
    from .liquidity_context import resolve_symbol_currencies

    out_dir = Path(archive_dir) if archive_dir is not None else DEFAULT_ARCHIVE_DIR
    nw_path = out_dir / NEWS_WINDOWS_FILE
    if not nw_path.exists():
        return []
    try:
        df = pd.read_parquet(nw_path)
    except Exception:
        return []
    if df.empty:
        return []
    sym_ccys = resolve_symbol_currencies(symbol)
    sym_up = symbol.strip().upper()
    active_by_snap: dict[int, dict[tuple[int, int], str]] = {}
    for row in df.itertuples(index=False):
        if str(getattr(row, "window_type", "news")) != "news":
            continue
        if not bool(getattr(row, "enabled", True)):
            continue
        raw_ex = getattr(row, "exclude_currencies", "")
        win_excl = {c.strip().upper() for c in str("" if pd.isna(raw_ex) else raw_ex).split(",") if c.strip()}
        if win_excl and (sym_ccys & win_excl):
            continue
        raw_c = getattr(row, "currencies", "")
        raw_s = getattr(row, "symbols", "")
        win_ccys = {c.strip().upper() for c in str("" if pd.isna(raw_c) else raw_c).split(",") if c.strip()}
        win_syms = {s.strip().upper() for s in str("" if pd.isna(raw_s) else raw_s).split(",") if s.strip()}
        applies = (
            ("ALL" in win_ccys)
            or ("ALL" in win_syms)
            or bool(sym_ccys & win_ccys)
            or (sym_up in win_syms)
        )
        if not applies:
            continue
        s_ts = pd.to_datetime(getattr(row, "start_utc", ""), utc=True, format="ISO8601", errors="coerce")
        e_ts = pd.to_datetime(getattr(row, "end_utc", ""), utc=True, format="ISO8601", errors="coerce")
        if pd.isna(s_ts) or pd.isna(e_ts) or e_ts <= s_ts:
            continue
        snap_ts = pd.to_datetime(getattr(row, "snapshot_at_utc", ""), utc=True, format="ISO8601", errors="coerce")
        known_msc = 0 if pd.isna(snap_ts) else int(snap_ts.timestamp() * 1000)
        span = (int(s_ts.timestamp() * 1000), int(e_ts.timestamp() * 1000))
        title = str(getattr(row, "title", "Red News"))
        active_by_snap.setdefault(known_msc, {})[span] = title

    all_snap_msc = _collect_archive_snapshot_times_msc(out_dir, df)
    if not all_snap_msc:
        all_snap_msc = sorted(active_by_snap.keys())

    out: list[tuple[int, int, str, int, int | None]] = []
    active_intervals: dict[tuple[int, int], tuple[int, str]] = {}
    for snap_msc in all_snap_msc:
        cur_map = active_by_snap.get(snap_msc, {})
        for span, (first_seen, title) in list(active_intervals.items()):
            if span not in cur_map:
                out.append((span[0], span[1], title, first_seen, snap_msc))
                del active_intervals[span]
        for span, title in cur_map.items():
            if span not in active_intervals:
                active_intervals[span] = (snap_msc, title)
    for span, (first_seen, title) in active_intervals.items():
        out.append((span[0], span[1], title, first_seen, None))
    out.sort(key=lambda x: (x[0], x[3]))
    return out


def load_archived_thin_windows_pit_msc(
    symbol: str,
    *,
    archive_dir: Path | None = None,
) -> list[tuple[int, int, str, float, int, int | None]]:
    from .liquidity_context import resolve_symbol_currencies

    out_dir = Path(archive_dir) if archive_dir is not None else DEFAULT_ARCHIVE_DIR
    nw_path = out_dir / NEWS_WINDOWS_FILE
    if not nw_path.exists():
        return []
    try:
        df = pd.read_parquet(nw_path)
    except Exception:
        return []
    if df.empty:
        return []
    sym_ccys = resolve_symbol_currencies(symbol)
    sym_up = symbol.strip().upper()
    active_by_snap: dict[int, dict[tuple[int, int], tuple[str, float]]] = {}
    for row in df.itertuples(index=False):
        if str(getattr(row, "window_type", "news")) != "thin":
            continue
        if not bool(getattr(row, "enabled", True)):
            continue
        raw_ex = getattr(row, "exclude_currencies", "")
        win_excl = {c.strip().upper() for c in str("" if pd.isna(raw_ex) else raw_ex).split(",") if c.strip()}
        if win_excl and (sym_ccys & win_excl):
            continue
        raw_c = getattr(row, "currencies", "")
        raw_s = getattr(row, "symbols", "")
        win_ccys = {c.strip().upper() for c in str("" if pd.isna(raw_c) else raw_c).split(",") if c.strip()}
        win_syms = {s.strip().upper() for s in str("" if pd.isna(raw_s) else raw_s).split(",") if s.strip()}
        applies = (
            ("ALL" in win_ccys)
            or ("ALL" in win_syms)
            or bool(sym_ccys & win_ccys)
            or (sym_up in win_syms)
        )
        if not applies:
            continue
        s_ts = pd.to_datetime(getattr(row, "start_utc", ""), utc=True, format="ISO8601", errors="coerce")
        e_ts = pd.to_datetime(getattr(row, "end_utc", ""), utc=True, format="ISO8601", errors="coerce")
        if pd.isna(s_ts) or pd.isna(e_ts) or e_ts <= s_ts:
            continue
        snap_ts = pd.to_datetime(getattr(row, "snapshot_at_utc", ""), utc=True, format="ISO8601", errors="coerce")
        known_msc = 0 if pd.isna(snap_ts) else int(snap_ts.timestamp() * 1000)
        span = (int(s_ts.timestamp() * 1000), int(e_ts.timestamp() * 1000))
        title = str(getattr(row, "title", "holiday"))
        raw_sc = getattr(row, "min_pool_score", 3.5)
        try:
            min_sc = float(3.5 if raw_sc is None or pd.isna(raw_sc) else raw_sc)
        except (TypeError, ValueError):
            min_sc = 3.5
        active_by_snap.setdefault(known_msc, {})[span] = (title, min_sc)

    all_snap_msc = _collect_archive_snapshot_times_msc(out_dir, df)
    if not all_snap_msc:
        all_snap_msc = sorted(active_by_snap.keys())

    out: list[tuple[int, int, str, float, int, int | None]] = []
    active_intervals: dict[tuple[int, int], tuple[int, str, float]] = {}
    for snap_msc in all_snap_msc:
        cur_map = active_by_snap.get(snap_msc, {})
        for span, (first_seen, title, min_sc) in list(active_intervals.items()):
            if span not in cur_map:
                out.append((span[0], span[1], title, min_sc, first_seen, snap_msc))
                del active_intervals[span]
        for span, (title, min_sc) in cur_map.items():
            if span not in active_intervals:
                active_intervals[span] = (snap_msc, title, min_sc)
    for span, (first_seen, title, min_sc) in active_intervals.items():
        out.append((span[0], span[1], title, min_sc, first_seen, None))
    out.sort(key=lambda x: (x[0], x[4]))
    return out

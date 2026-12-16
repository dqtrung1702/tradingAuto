"""Kho lưu trữ lịch sử Bản đồ Plan Thanh khoản & Khiên Tin Đỏ dạng Parquet (Append-Only, Point-In-Time).

Mỗi khi `data/daily_liquidity_map.json` được cập nhật (qua Automation 06:30/13:30/18:30 hoặc Web UI),
toàn bộ `key_levels`, `avoid_zones` và `news_blackout_windows` / `thin_liquidity_windows` được ghi nối vào:
  - `data/map_plan_history/key_levels.parquet`
  - `data/map_plan_history/avoid_zones.parquet`
  - `data/map_plan_history/news_windows.parquet`

Phục vụ Backtest True Live-Parity (`scripts/backtest_live_parity.py`) tra cứu đúng mốc thanh khoản & tin đỏ
có hiệu lực tại thời điểm cây nến đóng (`snapshot_at_utc <= bar_close_utc`), tuyệt đối không nhìn trước tương lai.
"""

from __future__ import annotations

import bisect
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from .smc_strategy import LiquidityPool

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_ARCHIVE_DIR = ROOT_DIR / "data" / "map_plan_history"

KEY_LEVELS_FILE = "key_levels.parquet"
AVOID_ZONES_FILE = "avoid_zones.parquet"
NEWS_WINDOWS_FILE = "news_windows.parquet"


def _to_utc_ts(val: Any) -> pd.Timestamp:
    if val is None or val == "":
        return pd.Timestamp(datetime.now(timezone.utc))
    ts = pd.Timestamp(val)
    return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def _compute_snapshot_id(map_data: dict[str, Any]) -> str:
    """Băm ngữ nghĩa toàn bộ nội dung Map Plan (bỏ qua timestamp) để tránh lưu lặp bản giống hệt."""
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


def _atomic_append_parquet(path: Path, new_rows: list[dict[str, Any]], snapshot_id: str) -> int:
    if not new_rows:
        return 0
    new_df = pd.DataFrame(new_rows)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        old_df = pd.read_parquet(path)
        if not old_df.empty and "snapshot_id" in old_df.columns and snapshot_id in set(old_df["snapshot_id"].astype(str)):
            return 0
        out_df = pd.concat([old_df, new_df], ignore_index=True)
    else:
        out_df = new_df
    tmp = path.with_suffix(".parquet.tmp")
    out_df.to_parquet(tmp, index=False)
    tmp.replace(path)
    return len(new_rows)


def append_map_plan_snapshot(
    map_data: dict[str, Any],
    *,
    archive_dir: Path | None = None,
    source: str = "",
    snapshot_at_utc: Any = None,
) -> dict[str, Any]:
    """Ghi nối 1 bản chụp Map Plan vào 3 file Parquet (`key_levels`, `avoid_zones`, `news_windows`)."""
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
        min_sc = float(bucket.get("base_min_pool_score") or 2.5)
        reg_sc = float(rv.get("regime_scale") or 1.0)
        b_m = str(dr.get("bias_4h") or "")
        b_s = str(dr.get("bias_1h") or "")

        for kl in bucket.get("key_levels") or []:
            if not isinstance(kl, dict) or kl.get("price") is None:
                continue
            kl_rows.append({
                "snapshot_at_utc": snap_iso,
                "snapshot_id": snap_id,
                "source": source,
                "symbol": str(sym_k).strip(),
                "kind": str(kl.get("kind") or "custom_key").strip().lower(),
                "side": str(kl.get("side") or "").strip().lower(),
                "price": float(kl["price"]),
                "source_tf": str(kl.get("source_tf") or "1d"),
                "base_score": float(kl.get("base_score") or 3.0),
                "touch_count": int(kl.get("touch_count") or 1),
                "persistent_sr": bool(kl.get("persistent_sr", False)),
                "formed_at_utc": str(kl.get("formed_at") or ""),
                "label": str(kl.get("label") or ""),
                "manual": bool(kl.get("manual", False)),
                "enabled": kl.get("enabled", True) is not False,
                "last_price": float(last_px) if last_px is not None else float("nan"),
                "macro_bias": b_m,
                "setup_bias": b_s,
                "base_min_pool_score": min_sc,
                "regime_scale": reg_sc,
            })

        for az in bucket.get("avoid_zones") or []:
            if not isinstance(az, dict) or az.get("lower") is None or az.get("upper") is None:
                continue
            az_rows.append({
                "snapshot_at_utc": snap_iso,
                "snapshot_id": snap_id,
                "source": source,
                "symbol": str(sym_k).strip(),
                "lower": float(az["lower"]),
                "upper": float(az["upper"]),
                "min_pool_score": float(az.get("min_pool_score") or 3.5),
                "reason": str(az.get("reason") or az.get("label") or ""),
                "manual": bool(az.get("manual", False)),
                "enabled": az.get("enabled", True) is not False,
            })

    for w_type, field in (("news", "news_blackout_windows"), ("thin", "thin_liquidity_windows")):
        for w in map_data.get(field) or []:
            if not isinstance(w, dict):
                continue
            ccys = ",".join(str(c).strip().upper() for c in (w.get("currencies") or []) if str(c).strip())
            nw_rows.append({
                "snapshot_at_utc": snap_iso,
                "snapshot_id": snap_id,
                "source": source,
                "window_type": w_type,
                "title": str(w.get("title") or ""),
                "currencies": ccys,
                "start_utc": str(w.get("start_utc") or w.get("start") or ""),
                "end_utc": str(w.get("end_utc") or w.get("end") or ""),
                "min_pool_score": float(w["min_pool_score"]) if w.get("min_pool_score") is not None else float("nan"),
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
    """Chỉ mục tra cứu Point-In-Time (`O(log N)`) cho Backtest Live-Parity từ kho Parquet `data/map_plan_history/`."""

    def __init__(self, symbol: str, *, archive_dir: Path | None = None) -> None:
        self.symbol = symbol
        self.archive_dir = Path(archive_dir) if archive_dir is not None else DEFAULT_ARCHIVE_DIR
        self._snap_times_msc: list[int] = []
        self._snap_pools: list[list[LiquidityPool]] = []
        self._load()

    def _load(self) -> None:
        kl_path = self.archive_dir / KEY_LEVELS_FILE
        if not kl_path.exists():
            return
        try:
            df = pd.read_parquet(kl_path)
        except Exception:
            return
        if df.empty or "symbol" not in df.columns:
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
        """Trả về danh sách `LiquidityPool` từ bản chụp Map Plan mới nhất có `snapshot_at_utc <= at_utc`."""
        if not self._snap_times_msc:
            return None
        at_ts = _to_utc_ts(at_utc)
        at_msc = int(at_ts.timestamp() * 1000)
        idx = bisect.bisect_right(self._snap_times_msc, at_msc) - 1
        if idx < 0:
            return None
        age_hours = (at_msc - self._snap_times_msc[idx]) / 3_600_000.0
        if age_hours > max_age_hours:
            return None
        pools = self._snap_pools[idx]
        if htf_frame is None or htf_frame.empty:
            return list(pools)
        from .liquidity_context import _is_level_intact_on_frame

        out: list[LiquidityPool] = []
        for p in pools:
            if "persistent_sr" in p.confluence_tags or p.kind == "weekly_sr_anchor":
                out.append(p)
            elif _is_level_intact_on_frame(float(p.price), p.side, p.formed_at, htf_frame):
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
        if df.empty or "symbol" not in df.columns:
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
        at_ts = _to_utc_ts(at_utc)
        at_msc = int(at_ts.timestamp() * 1000)
        idx = bisect.bisect_right(self._snap_times_msc, at_msc) - 1
        if idx < 0:
            return False, None, None
        if (at_msc - self._snap_times_msc[idx]) / 3_600_000.0 > max_age_hours:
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
    """Đọc toàn bộ cửa sổ Tin Đỏ lịch sử từ `news_windows.parquet` đã lọc theo đồng tiền của `symbol`."""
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
    seen: set[tuple[int, int, str]] = set()
    out: list[tuple[int, int, str]] = []
    for row in df.itertuples(index=False):
        if str(getattr(row, "window_type", "news")) != "news":
            continue
        if not bool(getattr(row, "enabled", True)):
            continue
        raw_c = str(getattr(row, "currencies", "") or "")
        win_ccys = {c.strip().upper() for c in raw_c.split(",") if c.strip()}
        if win_ccys and "ALL" not in win_ccys and not (sym_ccys & win_ccys):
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


def load_archived_news_windows_pit_msc(
    symbol: str,
    *,
    archive_dir: Path | None = None,
) -> list[tuple[int, int, str, int]]:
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
    by_span: dict[tuple[int, int], tuple[int, str]] = {}
    for row in df.itertuples(index=False):
        if str(getattr(row, "window_type", "news")) != "news":
            continue
        if not bool(getattr(row, "enabled", True)):
            continue
        raw_c = str(getattr(row, "currencies", "") or "")
        win_ccys = {c.strip().upper() for c in raw_c.split(",") if c.strip()}
        if win_ccys and "ALL" not in win_ccys and not (sym_ccys & win_ccys):
            continue
        s_ts = pd.to_datetime(getattr(row, "start_utc", ""), utc=True, format="ISO8601", errors="coerce")
        e_ts = pd.to_datetime(getattr(row, "end_utc", ""), utc=True, format="ISO8601", errors="coerce")
        if pd.isna(s_ts) or pd.isna(e_ts) or e_ts <= s_ts:
            continue
        snap_ts = pd.to_datetime(getattr(row, "snapshot_at_utc", ""), utc=True, format="ISO8601", errors="coerce")
        known_msc = 0 if pd.isna(snap_ts) else int(snap_ts.timestamp() * 1000)
        span = (int(s_ts.timestamp() * 1000), int(e_ts.timestamp() * 1000))
        title = str(getattr(row, "title", "Red News"))
        prev = by_span.get(span)
        if prev is None or known_msc < prev[0]:
            by_span[span] = (known_msc, title)
    out = [(st, en, title, known) for (st, en), (known, title) in by_span.items()]
    out.sort(key=lambda x: x[0])
    return out

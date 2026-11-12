from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict

import pandas as pd

from .config import Settings
from .ohlcv_store import ParquetOHLCVStore
from .indicators import resample_ticks
from .liquidity import (
    build_snapshot,
    _enrich_frames,
    _zones_for_tf,
    _detect_breakouts,
    _detect_order_blocks,
    build_pools_for_frame,
)
from .parquet_store import ParquetTickStore

logger = logging.getLogger(__name__)


def _tf_to_timedelta(tf: str) -> timedelta:
    tf_clean = (tf or "").strip()
    tf_lower = tf_clean.lower()
    if tf_clean.endswith("M") or tf_lower in ("1month", "1mo", "1mon", "month", "monthly"):
        return pd.to_timedelta("30D")
    if tf_lower in ("1w", "w", "1week"):
        return pd.to_timedelta("7D")
    if tf_lower in ("1day", "1d", "d", "1D"):
        return pd.to_timedelta("1D")
    try:
        return pd.to_timedelta(tf_clean)
    except Exception:
        return pd.to_timedelta("1h")


def load_ticks_window(settings: Settings, *, symbol: Optional[str] = None, days: Optional[int] = None) -> pd.DataFrame:
    sym = (symbol or settings.symbol).upper()
    store = ParquetTickStore(settings.parquet_dir)
    end = datetime.now(timezone.utc)
    start = end - timedelta(days=days or getattr(settings, "snapshot_days", settings.retention_days))
    t0 = time.perf_counter()
    df = store.load_range_sync(sym, start, end)
    logger.info("load_ticks_window done | symbol=%s rows=%s elapsed=%.3fs", sym, len(df), time.perf_counter() - t0)
    if df.empty:
        return df
    if "datetime" not in df.columns:
        df["datetime"] = pd.to_datetime(df["time_msc"], unit="ms", utc=True, errors="coerce")
    df = df.dropna(subset=["datetime"])
    df = df.sort_values("time_msc")
    return df


def _is_fresh(tf: str, frame: pd.DataFrame, settings: Settings, latest_tick_msc: Optional[int]) -> bool:
    """Kiểm tra cache OHLCV có đủ mới và đủ độ phủ không."""
    if frame.empty or "datetime" not in frame.columns or latest_tick_msc is None:
        return False
    try:
        dts = pd.to_datetime(frame["datetime"])
        last_bar = dts.max()
        first_bar = dts.min()
    except Exception:
        return False
    latest_tick_dt = datetime.fromtimestamp(latest_tick_msc / 1000, tz=timezone.utc)
    tf_delta = _tf_to_timedelta(tf)
    span_days = (last_bar - first_bar).days + 1

    # Độ phủ tối thiểu theo snapshot_days
    required_span = max(7, int((settings.snapshot_days or settings.retention_days) * 0.8))

    if tf.lower() in ("1w", "w", "1week"):
        # cần tối thiểu 6-8 bar (~6-8 tuần) và phủ >= 60% snapshot_days
        min_bars = max(6, int((settings.snapshot_days or settings.retention_days) / 15))
        if len(frame) < min_bars or span_days < (settings.snapshot_days * 0.6):
            return False
    else:
        if span_days < required_span:
            return False

    return last_bar >= latest_tick_dt - tf_delta


def _refresh_frame_with_latest_ticks(
    tf: str,
    frame: pd.DataFrame,
    settings: Settings,
    sym: str,
    latest_tick_msc: Optional[int],
    tick_store: ParquetTickStore,
    ohlcv_store: ParquetOHLCVStore,
) -> pd.DataFrame:
    """Cập nhật lại cây nến cuối cùng của frame bằng ticks mới nhất."""
    if frame is None or frame.empty or latest_tick_msc is None:
        return frame
    try:
        last_dt = pd.to_datetime(frame["datetime"]).max()
    except Exception:
        return frame
    if last_dt is None:
        return frame
    latest_dt = datetime.fromtimestamp(latest_tick_msc / 1000, tz=timezone.utc)
    if latest_dt <= last_dt:
        return frame
    tf_delta = _tf_to_timedelta(tf)
    df_recent = tick_store.load_range_sync(sym, start=last_dt, end=latest_dt + tf_delta)
    if df_recent.empty:
        return frame
    resampled = resample_ticks(df_recent, tf)
    if resampled.empty or "datetime" not in resampled.columns:
        return frame
    resampled["datetime"] = pd.to_datetime(resampled["datetime"], utc=True, errors="coerce")
    resampled = resampled.dropna(subset=["datetime"])
    if resampled.empty:
        return frame
    cutoff = resampled["datetime"].min()
    prefix = frame.copy()
    if "datetime" in prefix.columns:
        prefix["datetime"] = pd.to_datetime(prefix["datetime"], utc=True, errors="coerce")
        prefix = prefix[prefix["datetime"] < cutoff]
    updated = pd.concat([prefix, resampled], ignore_index=True)
    updated = updated.drop_duplicates(subset=["datetime"], keep="last")
    updated = updated.sort_values("datetime")
    ohlcv_store.save_frame(tf, sym, updated)
    return updated


def snapshot_from_store(settings: Settings, *, symbol: Optional[str] = None) -> Optional[object]:
    t0 = time.perf_counter()
    sym = (symbol or settings.symbol).upper()
    ohlcv_store = ParquetOHLCVStore(settings.ohlcv_dir)
    tick_store = ParquetTickStore(settings.parquet_dir)
    tf_set = set(settings.resample_timeframes)
    tf_set.update({"1h", "4h", "1M"})
    frames: Dict[str, pd.DataFrame] = {}
    latest_tick_msc = tick_store.latest_time_msc_sync(sym)

    # load ohlcv đã cache
    for tf in tf_set:
        frame = ohlcv_store.load_frame(tf, sym)
        if not frame.empty and _is_fresh(tf, frame, settings, latest_tick_msc):
            frames[tf] = frame

    missing_tfs = [tf for tf in tf_set if tf not in frames]

    if missing_tfs:
        df_ticks = load_ticks_window(settings, symbol=sym, days=getattr(settings, "snapshot_days", None))
        if df_ticks.empty:
            logger.warning("Không có dữ liệu tick để phân tích.")
            return None
        # chỉ resample các khung còn thiếu/stale để tiết kiệm thời gian
        for tf in missing_tfs:
            logger.info("Resample OHLCV vì cache thiếu/stale | tf=%s", tf)
            res = resample_ticks(df_ticks, tf)
            ohlcv_store.save_frame(tf, sym, res)
            frames[tf] = res
    else:
        # vẫn cần tick để vol forecast nhưng có thể đọc cửa sổ nhỏ
        df_ticks = load_ticks_window(settings, symbol=sym, days=min(getattr(settings, "snapshot_days", 15), 7))

    # Cập nhật nến cuối cùng bằng ticks mới nhất để tránh bị "đóng băng" giá
    refreshed_frames: Dict[str, pd.DataFrame] = {}
    for tf, frame in frames.items():
        refreshed_frames[tf] = _refresh_frame_with_latest_ticks(
            tf, frame, settings, sym, latest_tick_msc, tick_store, ohlcv_store
        )

    snap = build_snapshot(df_ticks, settings, symbol=sym, frames_override=refreshed_frames)
    logger.info(
        "snapshot_from_store done | symbol=%s ticks=%s elapsed=%.3fs",
        sym,
        len(df_ticks),
        time.perf_counter() - t0,
    )
    return snap


def liquidity_pools(settings: Settings, *, symbol: Optional[str] = None, timeframe: str = "45min") -> dict:
    sym = (symbol or settings.symbol).upper()
    ohlcv_store = ParquetOHLCVStore(settings.ohlcv_dir)
    tick_store = ParquetTickStore(settings.parquet_dir)
    latest_tick_msc = tick_store.latest_time_msc_sync(sym)

    order = ["9min", "20min", "45min", "1h", "4h", "6h", "1d", "1day", "1D", "D", "1w", "W", "1M"]
    candidate_tfs = sorted(
        set(settings.resample_timeframes) | {"1h", "4h", "6h", "1d"},
        key=lambda x: order.index(x) if x in order else 999,
    )
    df_ticks_cache: Optional[pd.DataFrame] = None

    def _get_tf_frame(target_tf: str) -> pd.DataFrame:
        nonlocal df_ticks_cache
        f_raw = ohlcv_store.load_frame(target_tf, sym)
        if f_raw.empty or not _is_fresh(target_tf, f_raw, settings, latest_tick_msc):
            if df_ticks_cache is None:
                df_ticks_cache = load_ticks_window(
                    settings, symbol=sym, days=getattr(settings, "snapshot_days", None)
                )
            if df_ticks_cache.empty:
                return pd.DataFrame()
            f_raw = resample_ticks(df_ticks_cache, target_tf)
            if not f_raw.empty:
                ohlcv_store.save_frame(target_tf, sym, f_raw)
        else:
            f_raw = _refresh_frame_with_latest_ticks(
                target_tf, f_raw, settings, sym, latest_tick_msc, tick_store, ohlcv_store
            )
        return f_raw

    available_tfs: list[str] = []
    loaded_frames: Dict[str, pd.DataFrame] = {}
    for cand_tf in candidate_tfs:
        cand_frame = _get_tf_frame(cand_tf)
        loaded_frames[cand_tf] = cand_frame
        if len(cand_frame) >= 14:
            available_tfs.append(cand_tf)

    tf = timeframe
    if tf not in available_tfs and available_tfs:
        tf = available_tfs[0]
    frame_raw = loaded_frames.get(tf) if tf in loaded_frames else _get_tf_frame(tf)
    if frame_raw is None or len(frame_raw) < 14:
        return {"timeframe": tf, "pools": [], "state": None, "available_timeframes": available_tfs}

    frames_enriched = _enrich_frames({tf: frame_raw}, settings)
    frame = frames_enriched.get(tf, pd.DataFrame())
    zones_tf, _, _ = _zones_for_tf(frame, settings, tf)
    br_tf = _detect_breakouts(frame, zones_tf, tf)
    ob_tf = _detect_order_blocks(frame, br_tf, settings, timeframe=tf)
    zones_tf.extend(ob_tf)
    pools, state = build_pools_for_frame(frame, zones_tf, timeframe=tf)
    return {
        "timeframe": tf,
        "pools": pools,
        "state": state,
        "available_timeframes": available_tfs,
    }

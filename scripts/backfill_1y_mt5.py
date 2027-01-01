from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import get_settings
from app.configs import LIVE_SYMBOLS, is_crypto_24_7
from app.ingestion import ALL_23_TIMEFRAMES, MT5Feed, _resample_rates_frame, bars_for_days
from app.ohlcv_store import DEFAULT_MAX_OHLCV_BARS, ParquetOHLCVStore

SUB_MAXBARS_TFS: tuple[str, ...] = ("1min", "2min", "3min", "4min", "5min", "9min")


def downsample_raw_ticks_array(raw: Any, symbol_upper: str, start_msc: int, end_msc: int) -> pd.DataFrame:
    cols = ["time_msc", "bid", "ask", "volume", "volume_real", "flags", "symbol"]
    if raw is None or len(raw) == 0:
        return pd.DataFrame(columns=cols)
    t_msc = np.asarray(raw["time_msc"], dtype=np.int64)
    mask = (t_msc >= int(start_msc)) & (t_msc <= int(end_msc))
    if not np.any(mask):
        return pd.DataFrame(columns=cols)
    df = pd.DataFrame({
        "time_msc": t_msc[mask],
        "bid": np.asarray(raw["bid"], dtype=np.float64)[mask],
        "ask": np.asarray(raw["ask"], dtype=np.float64)[mask],
        "last": np.asarray(raw["last"], dtype=np.float64)[mask] if "last" in raw.dtype.names else 0.0,
        "volume": np.asarray(raw["volume"], dtype=np.float64)[mask],
        "volume_real": (
            np.asarray(raw["volume_real"], dtype=np.float64)[mask]
            if "volume_real" in raw.dtype.names
            else np.asarray(raw["volume"], dtype=np.float64)[mask]
        ),
        "flags": np.asarray(raw["flags"], dtype=np.int64)[mask] if "flags" in raw.dtype.names else 0,
    })
    df = df.sort_values("time_msc", kind="mergesort").reset_index(drop=True)
    both_valid = df["bid"].notna() & df["ask"].notna()
    df["mid"] = np.where(both_valid, (df["bid"] + df["ask"]) * 0.5, df["last"].fillna(0.0))
    df["sec"] = df["time_msc"] // 1000

    grp = df.groupby("sec", sort=True)["mid"]
    low_idx = grp.idxmin().to_numpy()
    high_idx = grp.idxmax().to_numpy()

    low_df = df.loc[low_idx, ["sec", "bid", "ask", "volume", "volume_real", "flags"]].copy()
    low_df["time_msc"] = low_df["sec"].astype(np.int64) * 1000

    diff_mask = low_idx != high_idx
    if np.any(diff_mask):
        high_df = df.loc[high_idx[diff_mask], ["sec", "bid", "ask", "volume", "volume_real", "flags"]].copy()
        high_df["time_msc"] = high_df["sec"].astype(np.int64) * 1000 + 1
        out = pd.concat([low_df, high_df], ignore_index=True)
    else:
        out = low_df

    out = out.drop(columns=["sec"]).sort_values("time_msc", kind="mergesort").reset_index(drop=True)
    out["symbol"] = symbol_upper
    return out[cols]


def raw_ticks_to_m1_ohlcv(raw: Any, start_msc: int, end_msc: int) -> pd.DataFrame:
    cols = ["datetime", "open", "high", "low", "close", "volume", "volume_real", "tick_count"]
    if raw is None or len(raw) == 0:
        return pd.DataFrame(columns=cols)
    t_msc = np.asarray(raw["time_msc"], dtype=np.int64)
    mask = (t_msc >= int(start_msc)) & (t_msc <= int(end_msc))
    if not np.any(mask):
        return pd.DataFrame(columns=cols)
    dt = pd.to_datetime(t_msc[mask], unit="ms", utc=True)
    bid = np.asarray(raw["bid"], dtype=np.float64)[mask]
    v_real = (
        np.asarray(raw["volume_real"], dtype=np.float64)[mask]
        if "volume_real" in raw.dtype.names
        else np.zeros(int(np.sum(mask)), dtype=np.float64)
    )
    frame = pd.DataFrame({"datetime": dt, "bid": bid, "volume_real": v_real}).sort_values("datetime", kind="mergesort")
    res = frame.set_index("datetime").resample("1min").agg(
        open=("bid", "first"),
        high=("bid", "max"),
        low=("bid", "min"),
        close=("bid", "last"),
        tick_count=("bid", "count"),
        volume_real=("volume_real", "sum"),
    )
    res = res[res["tick_count"] > 0].dropna(subset=["close"]).reset_index()
    res["tick_count"] = res["tick_count"].astype(np.int64)
    res["volume"] = res["tick_count"].astype(np.float64)
    return res[cols]


def write_daily_tick_parquet(sym_dir: Path, day: date, day_df: pd.DataFrame, *, merge_existing: bool) -> int:
    if day_df.empty:
        return 0
    sym_dir.mkdir(parents=True, exist_ok=True)
    path = sym_dir / f"{day.strftime('%Y%m%d')}.parquet"
    out_df = day_df
    if merge_existing and path.exists():
        try:
            old_df = pd.read_parquet(path)
            if old_df is not None and not old_df.empty:
                out_df = (
                    pd.concat([old_df, day_df], ignore_index=True)
                    .drop_duplicates(subset=["time_msc"], keep="last")
                    .sort_values("time_msc", kind="mergesort")
                    .reset_index(drop=True)
                )
        except Exception:
            out_df = day_df.sort_values("time_msc", kind="mergesort").reset_index(drop=True)
    tmp_path = Path(f"{path}.tmp.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}")
    try:
        out_df.to_parquet(tmp_path, index=False)
        for attempt in range(6):
            try:
                os.replace(tmp_path, path)
                return len(day_df)
            except OSError:
                time.sleep(0.05 * (attempt + 1))
        return 0
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def find_earliest_server_tick_date(api: Any, canonical: str, floor_utc: datetime) -> date | None:
    raw = api.copy_ticks_from(canonical, int(floor_utc.timestamp()), 1, api.COPY_TICKS_ALL)
    if raw is None or len(raw) == 0:
        return None
    dt = datetime.fromtimestamp(int(raw[0]["time_msc"]) / 1000.0, tz=timezone.utc)
    return dt.date()


def backfill_symbol_1y(
    feed: MT5Feed,
    api: Any,
    ohlcv_store: ParquetOHLCVStore,
    parquet_root: Path,
    symbol: str,
    days: int,
    *,
    chunk_days: int = 7,
    skip_ticks: bool = False,
    skip_ohlcv: bool = False,
    force_ticks: bool = False,
) -> dict[str, Any]:
    t0 = time.time()
    feed.ensure_ready(symbol)
    canon = feed.resolve_symbol(symbol)
    sym_upper = canon.upper()
    is_24_7 = is_crypto_24_7(canon)
    now_utc = datetime.now(timezone.utc)
    now_msc = int(now_utc.timestamp() * 1000)
    floor_utc = now_utc - timedelta(days=days)

    sym_tick_dir = parquet_root / sym_upper
    sym_tick_dir.mkdir(parents=True, exist_ok=True)
    existing_dates: set[date] = set()
    for p in sym_tick_dir.glob("*.parquet"):
        try:
            existing_dates.add(datetime.strptime(p.stem, "%Y%m%d").date())
        except ValueError:
            continue
    earliest_existing = min(existing_dates) if existing_dates else None
    today_utc = now_utc.date()
    yesterday_utc = today_utc - timedelta(days=1)

    m1_synth_parts: list[pd.DataFrame] = []
    ticks_saved = 0
    days_written = 0
    earliest_srv: date | None = None

    if not skip_ticks:
        earliest_srv = find_earliest_server_tick_date(api, canon, floor_utc)
        if earliest_srv is not None and earliest_srv <= today_utc:
            cur_date = max(floor_utc.date(), earliest_srv)
            while cur_date <= today_utc:
                end_date = min(today_utc, cur_date + timedelta(days=max(1, chunk_days) - 1))
                need_days: list[date] = []
                probe = cur_date
                while probe <= end_date:
                    is_sat_closed = (not is_24_7) and (probe.weekday() == 5)
                    if not is_sat_closed:
                        must_refresh = (
                            force_ticks
                            or (probe not in existing_dates)
                            or (probe == earliest_existing)
                            or (probe >= yesterday_utc)
                        )
                        if must_refresh:
                            need_days.append(probe)
                    probe += timedelta(days=1)

                if need_days:
                    w_start_dt = datetime(need_days[0].year, need_days[0].month, need_days[0].day, 0, 0, 0, tzinfo=timezone.utc)
                    w_end_dt = datetime(need_days[-1].year, need_days[-1].month, need_days[-1].day, 23, 59, 59, tzinfo=timezone.utc)
                    w_start_msc = int(w_start_dt.timestamp() * 1000)
                    w_end_msc = min(now_msc, int(w_end_dt.timestamp() * 1000) + 999)
                    raw = api.copy_ticks_range(
                        canon,
                        w_start_msc // 1000,
                        w_end_msc // 1000 + 1,
                        api.COPY_TICKS_ALL,
                    )
                    if raw is not None and len(raw) > 0:
                        m1_part = raw_ticks_to_m1_ohlcv(raw, w_start_msc, w_end_msc)
                        if not m1_part.empty:
                            m1_synth_parts.append(m1_part)
                        compacted = downsample_raw_ticks_array(raw, sym_upper, w_start_msc, w_end_msc)
                        if not compacted.empty:
                            compacted["day"] = pd.to_datetime(compacted["time_msc"], unit="ms", utc=True).dt.date
                            need_set = set(need_days)
                            for d_val, grp_df in compacted.groupby("day", sort=True):
                                if d_val not in need_set:
                                    continue
                                clean_day = grp_df.drop(columns=["day"]).reset_index(drop=True)
                                merge_flag = (d_val in existing_dates)
                                w_cnt = write_daily_tick_parquet(sym_tick_dir, d_val, clean_day, merge_existing=merge_flag)
                                if w_cnt > 0:
                                    ticks_saved += w_cnt
                                    days_written += 1
                cur_date = end_date + timedelta(days=1)

    tf_counts: dict[str, int] = {}
    if not skip_ohlcv:
        if m1_synth_parts:
            m1_all = (
                pd.concat(m1_synth_parts, ignore_index=True)
                .drop_duplicates(subset=["datetime"], keep="last")
                .sort_values("datetime")
            )
            closed_cutoff = pd.Timestamp(now_utc) - pd.Timedelta(minutes=1)
            m1_all = m1_all[m1_all["datetime"] <= closed_cutoff].reset_index(drop=True)
            if not m1_all.empty:
                ohlcv_store.merge_frame("1min", sym_upper, m1_all, max_bars=DEFAULT_MAX_OHLCV_BARS)

        m1_full = ohlcv_store.load_frame("1min", sym_upper)
        if not m1_full.empty and len(m1_full) > 0:
            for sub_tf in SUB_MAXBARS_TFS:
                if sub_tf == "1min":
                    continue
                sub_df = _resample_rates_frame(m1_full, sub_tf)
                tf_min = int(sub_tf[:-3])
                sub_closed = sub_df[sub_df["datetime"] + pd.Timedelta(minutes=tf_min) <= pd.Timestamp(now_utc)].reset_index(drop=True)
                if not sub_closed.empty:
                    ohlcv_store.merge_frame(sub_tf, sym_upper, sub_closed, max_bars=DEFAULT_MAX_OHLCV_BARS)

        for tf in ALL_23_TIMEFRAMES:
            req_bars = bars_for_days(tf, days)
            fetched = feed.fetch_rates(canon, tf, count=req_bars)
            if fetched is not None and not fetched.empty:
                tf_counts[tf] = ohlcv_store.merge_frame(tf, sym_upper, fetched, max_bars=DEFAULT_MAX_OHLCV_BARS)
            else:
                tf_counts[tf] = len(ohlcv_store.load_frame(tf, sym_upper))

    final_tick_files = sorted(sym_tick_dir.glob("*.parquet"))
    elapsed = time.time() - t0
    return {
        "symbol": canon,
        "earliest_server_tick": earliest_srv.isoformat() if earliest_srv else None,
        "tick_files_total": len(final_tick_files),
        "tick_first_file": final_tick_files[0].stem if final_tick_files else None,
        "tick_last_file": final_tick_files[-1].stem if final_tick_files else None,
        "tick_days_updated": days_written,
        "ticks_written": ticks_saved,
        "ohlcv_counts": tf_counts,
        "elapsed_sec": round(elapsed, 1),
    }


def main() -> int:
    settings = get_settings()
    default_days = int(getattr(settings, "retention_days", 366) or 366)
    parser = argparse.ArgumentParser(description="Backfill 1-year OHLCV (all 23 TFs) and Parquet ticks from MT5.")
    parser.add_argument("--days", type=int, default=default_days)
    parser.add_argument("--chunk-days", type=int, default=7)
    parser.add_argument("--symbols", type=str, default=",".join(LIVE_SYMBOLS))
    parser.add_argument("--skip-ticks", action="store_true")
    parser.add_argument("--skip-ohlcv", action="store_true")
    parser.add_argument("--force-ticks", action="store_true")
    args = parser.parse_args()

    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    feed = MT5Feed(settings)
    api = feed._initialize()
    ohlcv_root = Path(settings.ohlcv_dir)
    if not ohlcv_root.is_absolute():
        ohlcv_root = ROOT / ohlcv_root
    ohlcv_store = ParquetOHLCVStore(str(ohlcv_root))
    parquet_root = Path(settings.parquet_dir)
    if not parquet_root.is_absolute():
        parquet_root = ROOT / parquet_root

    print(f"=== MT5 1-YEAR BACKFILL (days={args.days}, symbols={len(symbols)}, tfs={len(ALL_23_TIMEFRAMES)}) ===", flush=True)
    failed: list[str] = []
    try:
        for sym in symbols:
            try:
                res = backfill_symbol_1y(
                    feed=feed,
                    api=api,
                    ohlcv_store=ohlcv_store,
                    parquet_root=parquet_root,
                    symbol=sym,
                    days=args.days,
                    chunk_days=args.chunk_days,
                    skip_ticks=args.skip_ticks,
                    skip_ohlcv=args.skip_ohlcv,
                    force_ticks=args.force_ticks,
                )
                m1_cnt = res["ohlcv_counts"].get("1min", 0)
                m5_cnt = res["ohlcv_counts"].get("5min", 0)
                h1_cnt = res["ohlcv_counts"].get("1h", 0)
                d1_cnt = res["ohlcv_counts"].get("1d", 0)
                print(
                    f"[OK] {res['symbol']:8s} | ticks={res['tick_files_total']:3d}d "
                    f"({res['tick_first_file']}..{res['tick_last_file']}, +{res['ticks_written']} rows, srv_min={res['earliest_server_tick']}) "
                    f"| OHLCV 23TF: 1m={m1_cnt} 5m={m5_cnt} 1h={h1_cnt} 1d={d1_cnt} ({res['elapsed_sec']}s)",
                    flush=True,
                )
            except Exception as exc:
                print(f"[ERR] {sym}: {exc}", flush=True)
                failed.append(sym)
    finally:
        feed.close()

    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

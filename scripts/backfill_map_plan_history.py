from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import time
from zoneinfo import ZoneInfo

import pandas as pd

for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        try:
            _stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import get_settings
from app.configs import LIVE_SYMBOLS
from app.map_plan_archive import DEFAULT_ARCHIVE_DIR, append_map_plan_snapshot
from app.ohlcv_store import ParquetOHLCVStore
from scripts.build_daily_liquidity_map import (
    _to_utc,
    extract_symbol_map,
    required_tf_counts_for_symbol,
)

HCM = ZoneInfo("Asia/Ho_Chi_Minh")
SHIFT_HOURS_VN: tuple[tuple[int, int], ...] = ((6, 30), (13, 30), (18, 30))


def _build_shift_timestamps_utc(days: int, now_utc: datetime) -> list[pd.Timestamp]:
    now_vn = now_utc.astimezone(HCM)
    start_date = (now_vn - timedelta(days=days)).date()
    end_date = now_vn.date()
    out: list[pd.Timestamp] = []
    cur = start_date
    while cur <= end_date:
        for hh, mm in SHIFT_HOURS_VN:
            dt_vn = datetime(cur.year, cur.month, cur.day, hh, mm, 0, tzinfo=HCM)
            dt_utc = dt_vn.astimezone(timezone.utc)
            if dt_utc <= now_utc:
                out.append(pd.Timestamp(dt_utc))
        cur += timedelta(days=1)
    return out


def _slice_frame_up_to(df: pd.DataFrame, ts_utc: pd.Timestamp) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    end_idx = int(df["datetime"].searchsorted(ts_utc, side="right"))
    if end_idx <= 0:
        return df.iloc[0:0].copy()
    return df.iloc[:end_idx].reset_index(drop=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Backfill lịch sử Map Plan nhân quả vào Parquet.")
    parser.add_argument("--days", type=int, default=30, help="Số ngày lịch sử cần dựng lại (mặc định: 30).")
    parser.add_argument("--symbols", default=",".join(LIVE_SYMBOLS))
    parser.add_argument("--archive-dir", default=str(DEFAULT_ARCHIVE_DIR))
    args = parser.parse_args(argv)
    if int(args.days) <= 0:
        print(f"[!] --days phải > 0 (nhận {args.days}).", file=sys.stderr)
        return 1

    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    if not symbols:
        print("[!] Danh sách --symbols rỗng.", file=sys.stderr)
        return 1

    t0 = time.time()
    settings = get_settings()
    live_ohlcv_p = Path(settings.ohlcv_dir)
    if not live_ohlcv_p.is_absolute():
        live_ohlcv_p = ROOT / live_ohlcv_p
    live_store = ParquetOHLCVStore(str(live_ohlcv_p))
    tuning_store = ParquetOHLCVStore(str(ROOT / "data" / "tuning" / "ohlcv"))
    archive_dir = Path(args.archive_dir)

    all_frames: dict[str, dict[str, pd.DataFrame]] = {}
    for sym in symbols:
        key = sym.upper()
        sym_frames: dict[str, pd.DataFrame] = {}
        for tf in required_tf_counts_for_symbol(sym).keys():
            parts: list[pd.DataFrame] = []
            dft = tuning_store.load_frame(tf, key)
            if dft is not None and not dft.empty:
                parts.append(_to_utc(dft))
            dfl = live_store.load_frame(tf, key)
            if dfl is not None and not dfl.empty:
                parts.append(_to_utc(dfl))
            sym_frames[tf] = _to_utc(pd.concat(parts, ignore_index=True)) if parts else pd.DataFrame()
        all_frames[sym] = sym_frames

    shifts = _build_shift_timestamps_utc(int(args.days), datetime.now(timezone.utc))
    print(f"Bắt đầu dựng lại {len(shifts)} ca Map Plan ({args.days} ngày) cho {len(symbols)} mã...", flush=True)

    appended_snaps = 0
    total_kl = 0
    total_az = 0
    for idx, ts_utc in enumerate(shifts, 1):
        symbols_data: dict[str, dict] = {}
        for sym in symbols:
            sliced: dict[str, pd.DataFrame] = {}
            for tf, df in all_frames[sym].items():
                sliced[tf] = _slice_frame_up_to(df, ts_utc)
            symbols_data[sym] = extract_symbol_map(sym, sliced, as_of_utc=ts_utc)

        payload = {
            "schema_version": 1,
            "generated_at": ts_utc.isoformat(),
            "macro_summary": "",
            "news_blackout_windows": [],
            "thin_liquidity_windows": [],
            "symbols": symbols_data,
        }
        res = append_map_plan_snapshot(
            payload,
            archive_dir=archive_dir,
            source=f"backfill_{args.days}d",
            snapshot_at_utc=ts_utc,
        )
        if res.get("appended"):
            appended_snaps += 1
            total_kl += int(res.get("key_levels_added") or 0)
            total_az += int(res.get("avoid_zones_added") or 0)
        if idx % 15 == 0 or idx == len(shifts):
            print(
                f"  [{idx:3d}/{len(shifts)}] {ts_utc.tz_convert(HCM).strftime('%d/%m %H:%M VN')} | "
                f"appended={appended_snaps} snaps | kl={total_kl} | az={total_az} ({time.time() - t0:.1f}s)",
                flush=True,
            )

    print(
        f"\nHoàn tất backfill {args.days} ngày trong {time.time() - t0:.1f}s: "
        f"+{appended_snaps} snapshots ({total_kl} key_levels, {total_az} avoid_zones) -> {archive_dir}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

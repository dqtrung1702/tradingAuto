from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import pandas as pd

from app.ohlcv_store import ParquetOHLCVStore


class ParquetOHLCVStoreTests(unittest.TestCase):
    def test_reader_and_writer_serialize_access_to_the_same_frame(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            store = ParquetOHLCVStore(temp_dir)
            path = Path(temp_dir, "9min", "EURUSD", "data.parquet")
            path.parent.mkdir(parents=True)
            path.write_bytes(b"existing parquet")

            reader_started = threading.Event()
            release_reader = threading.Event()
            replace_started = threading.Event()
            real_replace = os.replace

            def read_frame(_path: str) -> pd.DataFrame:
                reader_started.set()
                if not release_reader.wait(timeout=5):
                    raise TimeoutError("test reader was not released")
                return pd.DataFrame({"close": [1.0]})

            def write_frame(_frame: pd.DataFrame, path: str, index: bool = False) -> None:
                Path(path).write_bytes(b"new parquet")

            def replace_frame(source: str, destination: str) -> None:
                replace_started.set()
                real_replace(source, destination)

            with (
                patch("app.ohlcv_store.pd.read_parquet", side_effect=read_frame),
                patch("app.ohlcv_store.os.replace", side_effect=replace_frame),
                patch.object(pd.DataFrame, "to_parquet", write_frame),
                ThreadPoolExecutor(max_workers=2) as executor,
            ):
                reader = executor.submit(store.load_frame, "9min", "EURUSD")
                self.assertTrue(reader_started.wait(timeout=5))
                writer = executor.submit(
                    store.save_frame,
                    "9min",
                    "EURUSD",
                    pd.DataFrame({"close": [2.0]}),
                )
                try:
                    self.assertFalse(replace_started.wait(timeout=0.1))
                finally:
                    release_reader.set()
                reader.result(timeout=5)
                writer.result(timeout=5)

            self.assertTrue(replace_started.is_set())

    def test_concurrent_saves_serialize_replacements_for_the_same_frame(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            stores = [ParquetOHLCVStore(temp_dir) for _ in range(2)]
            frames = [
                pd.DataFrame({"datetime": ["2025-01-01"], "close": [1.0]}),
                pd.DataFrame({"datetime": ["2025-01-02"], "close": [2.0]}),
            ]
            both_saves_ready = threading.Barrier(2)
            active_writers = 0
            maximum_active_writers = 0
            state_lock = threading.Lock()

            def write_frame(_frame: pd.DataFrame, path: str, index: bool = False) -> None:
                nonlocal active_writers, maximum_active_writers
                with state_lock:
                    active_writers += 1
                    maximum_active_writers = max(maximum_active_writers, active_writers)
                try:
                    time.sleep(0.05)
                    Path(path).write_bytes(b"parquet placeholder")
                finally:
                    with state_lock:
                        active_writers -= 1

            def save_after_barrier(store: ParquetOHLCVStore, frame: pd.DataFrame) -> None:
                both_saves_ready.wait(timeout=5)
                store.save_frame("9min", "EURUSD", frame)

            with patch.object(pd.DataFrame, "to_parquet", write_frame):
                with ThreadPoolExecutor(max_workers=2) as executor:
                    futures = [
                        executor.submit(save_after_barrier, store, frame)
                        for store, frame in zip(stores, frames, strict=True)
                    ]
                    for future in futures:
                        future.result(timeout=10)

            self.assertEqual(maximum_active_writers, 1)
            saved_path = Path(temp_dir, "9min", "EURUSD", "data.parquet")
            self.assertTrue(saved_path.is_file())

    def test_merge_frame_preserves_older_history_and_updates_overlap(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            store = ParquetOHLCVStore(temp_dir)
            older = pd.DataFrame({
                "datetime": pd.to_datetime(["2026-12-01 00:00:00Z", "2026-12-01 01:00:00Z"]),
                "close": [3600.0, 3610.0],
            })
            newer = pd.DataFrame({
                "datetime": pd.to_datetime(["2026-12-01 01:00:00Z", "2026-12-01 02:00:00Z"]),
                "close": [3612.5, 3625.0],
            })
            store.save_frame("1h", "XAUUSDc", older)
            total = store.merge_frame("1h", "XAUUSDc", newer)
            loaded = store.load_frame("1h", "XAUUSDc")
            self.assertEqual(total, 3)
            self.assertEqual(len(loaded), 3)
            self.assertAlmostEqual(float(loaded.iloc[0]["close"]), 3600.0)
            self.assertAlmostEqual(float(loaded.iloc[1]["close"]), 3612.5)
            self.assertAlmostEqual(float(loaded.iloc[2]["close"]), 3625.0)

    def test_smart_delta_ohlcv_fetch_count_scales_with_downtime(self) -> None:
        from app.smc_auto import SMCAutoEngine

        now_utc = pd.Timestamp("2026-12-11 10:00:00Z")
        stale_3m = pd.DataFrame({
            "datetime": pd.date_range("2026-12-09 16:00:00Z", periods=80, freq="3min"),
            "close": [3650.0] * 80,
        })
        is_fresh, fetch_cnt = SMCAutoEngine._compute_delta_fetch_count("3min", stale_3m, now_utc)
        self.assertFalse(is_fresh)
        self.assertGreater(fetch_cnt, 700)

        fresh_3m = pd.DataFrame({
            "datetime": pd.date_range("2026-12-11 06:00:00Z", periods=81, freq="3min"),
            "close": [3650.0] * 81,
        })
        is_fresh_ok, fetch_zero = SMCAutoEngine._compute_delta_fetch_count("3min", fresh_3m, now_utc)
        self.assertTrue(is_fresh_ok)
        self.assertEqual(fetch_zero, 0)

        empty_fresh, seed_15m = SMCAutoEngine._compute_delta_fetch_count("15min", pd.DataFrame(), now_utc)
        self.assertFalse(empty_fresh)
        self.assertEqual(seed_15m, 2500)

    def test_find_missing_tick_ranges_and_chunked_2h_backfill_with_weekend_filter(self) -> None:
        import asyncio
        from unittest.mock import MagicMock
        from app.config import Settings
        from app.market_data import MT5MarketDataService
        from app.parquet_store import ParquetTickStore, is_closed_weekend_window

        sat_start = int(pd.Timestamp("2026-12-12 01:00:00Z").timestamp() * 1000)
        sun_afternoon = int(pd.Timestamp("2026-12-13 18:00:00Z").timestamp() * 1000)
        self.assertTrue(is_closed_weekend_window(sat_start, sun_afternoon, is_24_7=False))
        self.assertFalse(is_closed_weekend_window(sat_start, sun_afternoon, is_24_7=True))

        with tempfile.TemporaryDirectory() as temp_dir:
            t_dir = str(Path(temp_dir) / "ticks")
            o_dir = str(Path(temp_dir) / "ohlcv")
            tick_store = ParquetTickStore(t_dir)

            t0 = int(pd.Timestamp("2026-12-10 08:00:00Z").timestamp() * 1000)
            t1 = int(pd.Timestamp("2026-12-10 08:01:00Z").timestamp() * 1000)
            t2 = int(pd.Timestamp("2026-12-10 13:01:00Z").timestamp() * 1000)
            now_msc = int(pd.Timestamp("2026-12-10 14:31:00Z").timestamp() * 1000)

            tick_store.append_ticks_sync([
                {"symbol": "XAUUSDc", "time_msc": t0, "bid": 3680.0, "ask": 3680.2},
                {"symbol": "XAUUSDc", "time_msc": t1, "bid": 3681.0, "ask": 3681.2},
                {"symbol": "XAUUSDc", "time_msc": t2, "bid": 3690.0, "ask": 3690.2},
            ])

            gaps = tick_store.find_missing_tick_ranges_sync("XAUUSDc", now_msc, max_days=7, is_24_7=False)
            self.assertEqual(gaps, [(t1 + 1, t2 - 1), (t2 + 1, now_msc)])

            feed = MagicMock()
            feed.resolve_symbol.side_effect = lambda s: s
            calls: list[tuple[int, int]] = []

            def _fake_fetch_range(sym: str, s_msc: int, e_msc: int):
                calls.append((s_msc, e_msc))
                if s_msc > t2:
                    return []
                out = []
                cur = s_msc + 1000
                while cur <= e_msc:
                    out.append({"time_msc": cur, "bid": 3685.0, "ask": 3685.2, "last": 0.0, "volume": 1.0, "flags": 0})
                    cur += 60_000
                return out

            feed.fetch_range.side_effect = _fake_fetch_range
            settings = Settings(_env_file=None, parquet_dir=t_dir, ohlcv_dir=o_dir)
            svc = MT5MarketDataService(settings, feed=feed)
            svc.connected = True
            auto_mgr = MagicMock()
            auto_mgr.heal_ohlcv_and_warmup.return_value = {"XAUUSDc": True}

            with patch("app.market_data.time.time", return_value=now_msc / 1000.0):
                res = asyncio.run(
                    svc.heal_symbol_gaps(
                        ["XAUUSDc"],
                        auto_engine=auto_mgr,
                        chunk_msc=2 * 3_600_000,
                        sleep_between_chunks=0.0,
                    )
                )
                self.assertEqual(res["XAUUSDc"]["ohlcv_ok"], 1)
                self.assertEqual(res["XAUUSDc"]["tick_chunks"], 4)
                self.assertGreater(res["XAUUSDc"]["ticks_written"], 0)
                self.assertEqual(len(calls), 4)

                calls.clear()
                asyncio.run(
                    svc.heal_symbol_gaps(
                        ["XAUUSDc"],
                        auto_engine=auto_mgr,
                        chunk_msc=2 * 3_600_000,
                        sleep_between_chunks=0.0,
                    )
                )
                self.assertEqual(len(calls), 0)

    def test_732_day_retention_settings_default(self) -> None:
        from app.config import Settings

        settings = Settings(_env_file=None, symbol="XAUUSDc")
        self.assertEqual(settings.retention_days, 732)

    def test_ohlcv_bar_cap_supports_732_days(self) -> None:
        from app.ohlcv_store import DEFAULT_MAX_OHLCV_BARS

        self.assertEqual(DEFAULT_MAX_OHLCV_BARS, 1_054_080)

        with tempfile.TemporaryDirectory() as temp_dir:
            store = ParquetOHLCVStore(temp_dir)
            bars_1y_m1 = 527_040
            base_df = pd.DataFrame({
                "datetime": pd.date_range("2025-12-18 00:00:00Z", periods=bars_1y_m1, freq="1min"),
                "close": [100.0] * bars_1y_m1,
            })
            store.save_frame("1min", "BTCUSDc", base_df)
            tail_df = pd.DataFrame({
                "datetime": pd.date_range("2026-12-19 00:00:00Z", periods=10, freq="1min"),
                "close": [101.0] * 10,
            })
            total = store.merge_frame("1min", "BTCUSDc", tail_df)
            self.assertEqual(total, bars_1y_m1 + 10)

    def test_ohlcv_purge_older_than_respects_days_min_bars_and_dry_run(self) -> None:
        from datetime import datetime, timedelta, timezone
        from scripts.purge_old_data import purge_old_ohlcv, purge_old_reports, purge_parquet_ticks
        from app.parquet_store import ParquetTickStore

        now_utc = datetime.now(timezone.utc)
        with tempfile.TemporaryDirectory() as temp_dir:
            o_dir = str(Path(temp_dir) / "ohlcv")
            t_dir = str(Path(temp_dir) / "ticks")
            r_dir = Path(temp_dir) / "reports"
            r_dir.mkdir(parents=True)

            store = ParquetOHLCVStore(o_dir)
            m5_old_dates = pd.date_range(now_utc - timedelta(days=420), periods=200, freq="1h")
            m5_new_dates = pd.date_range(now_utc - timedelta(days=100), periods=600, freq="1h")
            m5_df = pd.DataFrame({
                "datetime": m5_old_dates.append(m5_new_dates),
                "close": [1.0] * 800,
            })
            store.save_frame("1h", "XAUUSDc", m5_df)

            d1_dates = pd.date_range(now_utc - timedelta(days=900), periods=700, freq="1D")
            d1_df = pd.DataFrame({"datetime": d1_dates, "close": [2.0] * 700})
            store.save_frame("1d", "XAUUSDc", d1_df)

            w1_dates = pd.date_range(now_utc - timedelta(days=1400), periods=200, freq="7D")
            w1_df = pd.DataFrame({"datetime": w1_dates, "close": [3.0] * 200})
            store.save_frame("1w", "XAUUSDc", w1_df)

            f_dry, b_dry = store.purge_older_than(366, min_bars=500, dry_run=True)
            self.assertEqual(f_dry, 2)
            self.assertEqual(b_dry, 400)
            self.assertEqual(len(store.load_frame("1h", "XAUUSDc")), 800)
            self.assertEqual(len(store.load_frame("1d", "XAUUSDc")), 700)

            self.assertEqual(store.purge_older_than(0), (0, 0))

            f_real, b_real, _ = purge_old_ohlcv(o_dir, days=366, min_bars=500, dry_run=False)
            self.assertEqual(f_real, 2)
            self.assertEqual(b_real, 400)
            self.assertEqual(len(store.load_frame("1h", "XAUUSDc")), 600)
            self.assertEqual(len(store.load_frame("1d", "XAUUSDc")), 500)
            self.assertEqual(len(store.load_frame("1w", "XAUUSDc")), 200)

            t_store = ParquetTickStore(t_dir)
            old_ts = int((now_utc - timedelta(days=400)).timestamp() * 1000)
            mid_ts = int((now_utc - timedelta(days=200)).timestamp() * 1000)
            t_store.append_ticks_sync([
                {"symbol": "XAUUSDc", "time_msc": old_ts, "bid": 3000.0, "ask": 3000.2},
                {"symbol": "XAUUSDc", "time_msc": mid_ts, "bid": 3500.0, "ask": 3500.2},
            ])
            removed_ticks, _ = purge_parquet_ticks(t_dir, days=366, dry_run=False)
            self.assertEqual(removed_ticks, 1)
            rem_files = list((Path(t_dir) / "XAUUSDC").glob("*.parquet"))
            self.assertEqual(len(rem_files), 1)

            old_rep_date = (now_utc.date() - timedelta(days=400)).strftime("%Y-%m-%d")
            mid_rep_date = (now_utc.date() - timedelta(days=200)).strftime("%Y-%m-%d")
            (r_dir / f"daily_report_{old_rep_date}.md").write_text("old", encoding="utf-8")
            (r_dir / f"daily_report_{mid_rep_date}.md").write_text("keep_1y", encoding="utf-8")
            removed_reps, _ = purge_old_reports(str(r_dir), days=366, dry_run=False)
            self.assertEqual(removed_reps, 1)
            self.assertTrue((r_dir / f"daily_report_{mid_rep_date}.md").exists())

    def test_mt5_bar_clamp_9m_from_3m_and_vectorized_tick_backfill_parity(self) -> None:
        from unittest.mock import MagicMock
        import numpy as np
        from app.ingestion import (
            _CUSTOM_RESAMPLE_MAP,
            _clamp_mt5_bar_count,
            _resample_rates_frame,
            bars_for_days,
        )
        from app.ohlcv_store import DEFAULT_MAX_OHLCV_BARS
        from app.parquet_store import downsample_per_second_extremes
        from scripts.backfill_1y_mt5 import downsample_raw_ticks_array, raw_ticks_to_m1_ohlcv

        self.assertEqual(_CUSTOM_RESAMPLE_MAP["9min"], ("3min", "9min", 3))
        self.assertGreaterEqual(bars_for_days("1min", 732), 1_054_080)

        api_capped = MagicMock()
        api_capped.terminal_info.return_value.maxbars = 100_000
        self.assertEqual(_clamp_mt5_bar_count(api_capped, DEFAULT_MAX_OHLCV_BARS), 99_999)
        self.assertEqual(_clamp_mt5_bar_count(api_capped, 500), 500)

        api_mock = MagicMock()
        self.assertEqual(_clamp_mt5_bar_count(api_mock, DEFAULT_MAX_OHLCV_BARS), 1_054_080)

        m1_grid = pd.DataFrame({
            "datetime": pd.date_range("2026-06-01 00:00:00Z", periods=180, freq="1min"),
            "open": [float(100 + (i % 7)) for i in range(180)],
            "high": [float(110 + (i % 11)) for i in range(180)],
            "low": [float(90 - (i % 5)) for i in range(180)],
            "close": [float(102 + (i % 9)) for i in range(180)],
            "volume": [10.0] * 180,
            "volume_real": [1.0] * 180,
            "tick_count": [10] * 180,
        })
        m3_grid = _resample_rates_frame(m1_grid, "3min")
        r9_from_m1 = _resample_rates_frame(m1_grid, "9min")
        r9_from_m3 = _resample_rates_frame(m3_grid, "9min")
        pd.testing.assert_frame_equal(r9_from_m1, r9_from_m3)

        dtype = np.dtype([
            ("time", "<i8"),
            ("bid", "<f8"),
            ("ask", "<f8"),
            ("last", "<f8"),
            ("volume", "<u8"),
            ("time_msc", "<i8"),
            ("flags", "<u4"),
            ("volume_real", "<f8"),
        ])
        raw = np.array([
            (1700000000, 2000.0, 2000.2, 0.0, 1, 1700000000100, 6, 0.5),
            (1700000000, 1999.5, 1999.7, 0.0, 2, 1700000000400, 6, 1.0),
            (1700000000, 2001.0, 2001.2, 0.0, 3, 1700000000800, 6, 1.5),
            (1700000001, 2002.0, 2002.2, 0.0, 1, 1700000001200, 6, 0.0),
            (1700000001, 2002.0, 2002.2, 0.0, 4, 1700000001900, 6, 0.0),
        ], dtype=dtype)
        vec_df = downsample_raw_ticks_array(raw, "XAUUSDC", 1700000000000, 1700000002000)
        py_rows = [
            {
                "time_msc": int(r["time_msc"]),
                "bid": float(r["bid"]),
                "ask": float(r["ask"]),
                "volume": float(r["volume"]),
                "volume_real": float(r["volume_real"]),
                "flags": int(r["flags"]),
                "symbol": "XAUUSDC",
            }
            for r in raw
        ]
        ref_df = pd.DataFrame(downsample_per_second_extremes(py_rows))[vec_df.columns]
        pd.testing.assert_frame_equal(vec_df, ref_df)

        m1_df = raw_ticks_to_m1_ohlcv(raw, 1700000000000, 1700000002000)
        self.assertEqual(len(m1_df), 1)
        self.assertAlmostEqual(float(m1_df.iloc[0]["open"]), 2000.0)
        self.assertAlmostEqual(float(m1_df.iloc[0]["high"]), 2002.0)
        self.assertAlmostEqual(float(m1_df.iloc[0]["low"]), 1999.5)
        self.assertAlmostEqual(float(m1_df.iloc[0]["close"]), 2002.0)
        self.assertEqual(int(m1_df.iloc[0]["tick_count"]), 5)
        self.assertAlmostEqual(float(m1_df.iloc[0]["volume_real"]), 3.0)

    def test_analyzer_resample_merges_instead_of_clobbering_deep_history(self) -> None:
        from datetime import datetime, timezone
        from app.analyzer import liquidity_pools
        from app.config import Settings
        from app.parquet_store import ParquetTickStore

        with tempfile.TemporaryDirectory() as temp_dir:
            o_dir = str(Path(temp_dir) / "ohlcv")
            t_dir = str(Path(temp_dir) / "ticks")
            o_store = ParquetOHLCVStore(o_dir)
            t_store = ParquetTickStore(t_dir)

            deep_1h = pd.DataFrame({
                "datetime": pd.date_range("2026-01-01 00:00:00Z", periods=3, freq="1h"),
                "open": [3000.0, 3001.0, 3002.0],
                "high": [3005.0, 3006.0, 3007.0],
                "low": [2995.0, 2996.0, 2997.0],
                "close": [3002.0, 3003.0, 3004.0],
                "volume": [10.0, 10.0, 10.0],
                "volume_real": [0.0, 0.0, 0.0],
                "tick_count": [10, 10, 10],
            })
            o_store.save_frame("1h", "XAUUSDc", deep_1h)

            base_now_msc = int(datetime.now(timezone.utc).timestamp() * 1000) - 20 * 3_600_000
            rows = [
                {
                    "symbol": "XAUUSDc",
                    "time_msc": base_now_msc + i * 1_800_000,
                    "bid": 3600.0 + (i % 5),
                    "ask": 3600.2 + (i % 5),
                    "volume": 1.0,
                    "volume_real": 0.0,
                }
                for i in range(40)
            ]
            t_store.append_ticks_sync(rows)

            settings = Settings(
                _env_file=None,
                ohlcv_dir=o_dir,
                parquet_dir=t_dir,
                symbol="XAUUSDc",
                resample_timeframes=["1h"],
                snapshot_days=5,
            )
            liquidity_pools(settings, symbol="XAUUSDc", timeframe="1h")
            merged_1h = o_store.load_frame("1h", "XAUUSDc")
            self.assertGreater(len(merged_1h), 15)
            earliest_dt = pd.to_datetime(merged_1h["datetime"], utc=True).min()
            self.assertEqual(earliest_dt, pd.Timestamp("2026-01-01 00:00:00Z"))

    def test_merge_frame_quarantines_corrupt_parquet_and_recovers(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            store = ParquetOHLCVStore(temp_dir)
            path = Path(temp_dir, "1h", "XAUUSDc", "data.parquet")
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"not a valid parquet file")

            fresh = pd.DataFrame({
                "datetime": pd.to_datetime(["2026-12-01 01:00:00Z", "2026-12-01 02:00:00Z"]),
                "close": [3610.0, 3620.0],
            })
            total = store.merge_frame("1h", "XAUUSDc", fresh)
            self.assertEqual(total, 2)
            corrupt_files = list(path.parent.glob("data.parquet.corrupt.*"))
            self.assertEqual(len(corrupt_files), 1)
            loaded = store.load_frame("1h", "XAUUSDc")
            self.assertEqual(len(loaded), 2)

    def test_latest_datetime_reads_only_datetime_column(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            store = ParquetOHLCVStore(temp_dir)
            frame = pd.DataFrame({
                "datetime": pd.to_datetime(["2026-12-01 00:00:00Z", "2026-12-01 04:00:00Z"]),
                "open": [3600.0, 3610.0],
                "close": [3610.0, 3620.0],
            })
            store.save_frame("4h", "XAUUSDc", frame)
            real_read = pd.read_parquet
            seen_columns: list[object] = []

            def spy_read(p, *args, **kwargs):
                seen_columns.append(kwargs.get("columns"))
                return real_read(p, *args, **kwargs)

            with patch("app.ohlcv_store.pd.read_parquet", side_effect=spy_read):
                latest = store.latest_datetime("4h", "XAUUSDc")

            self.assertEqual(latest, pd.Timestamp("2026-12-01 04:00:00Z"))
            self.assertEqual(seen_columns, [["datetime"]])

    def test_merge_frame_quarantines_corrupt_parquet_and_drops_nat_datetimes(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            store = ParquetOHLCVStore(temp_dir)
            path = Path(temp_dir, "1h", "XAUUSDc", "data.parquet")
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"corrupt")
            fresh = pd.DataFrame({
                "datetime": ["2026-12-01 01:00:00Z", "not-a-timestamp", "2026-12-01 02:00:00Z"],
                "close": [3610.0, 3615.0, 3620.0],
            })
            total = store.merge_frame("1h", "XAUUSDc", fresh)
            self.assertEqual(total, 2)
            self.assertEqual(len(list(path.parent.glob("data.parquet.corrupt.*"))), 1)
            loaded = store.load_frame("1h", "XAUUSDc")
            self.assertEqual(len(loaded), 2)

    def test_purge_older_than_holds_file_lock_across_read_modify_write(self) -> None:
        from datetime import datetime, timedelta, timezone

        with tempfile.TemporaryDirectory() as temp_dir:
            store = ParquetOHLCVStore(temp_dir)
            now = datetime.now(timezone.utc)
            df = pd.DataFrame({
                "datetime": [now - timedelta(days=400), now - timedelta(days=1)],
                "close": [3500.0, 3600.0],
            })
            store.save_frame("1h", "XAUUSDc", df)
            lock_events: list[str] = []
            orig_lock = store._file_lock

            def spy_lock(path: str, timeout_sec: float = 15.0):
                lock_events.append("enter")
                return orig_lock(path, timeout_sec)

            with patch.object(store, "_file_lock", side_effect=spy_lock):
                trimmed_files, trimmed_bars = store.purge_older_than(days=30, min_bars=1)
            self.assertEqual((trimmed_files, trimmed_bars), (1, 1))
            self.assertEqual(lock_events, ["enter"])

    def test_1m_vs_1M_case_sensitivity_across_project_modules(self) -> None:
        from app.analyzer import _tf_to_timedelta
        from app.indicators import resample_ticks
        from app.ingestion import bars_for_days
        from app.vector_core.market_tensor import _normalize_tf_key, timeframe_to_ms
        from scripts.tuning_build_dataset import _source_tf_delta

        self.assertEqual(_source_tf_delta("1M"), pd.Timedelta(days=30))
        self.assertEqual(_source_tf_delta("3M"), pd.Timedelta(days=90))
        self.assertEqual(_source_tf_delta("1m"), pd.Timedelta(minutes=1))
        self.assertEqual(_source_tf_delta("1min"), pd.Timedelta(minutes=1))
        self.assertEqual(_source_tf_delta("5m"), pd.Timedelta(minutes=5))

        self.assertEqual(_normalize_tf_key("1m"), "1min")
        self.assertEqual(_normalize_tf_key("5m"), "5min")
        self.assertEqual(_normalize_tf_key("1M"), "1M")
        self.assertEqual(timeframe_to_ms("1m"), 60_000)
        self.assertEqual(timeframe_to_ms("5m"), 300_000)
        self.assertEqual(timeframe_to_ms("1M"), 2_592_000_000)

        self.assertEqual(_tf_to_timedelta("1m"), pd.Timedelta(minutes=1))
        self.assertEqual(_tf_to_timedelta("5m"), pd.Timedelta(minutes=5))
        self.assertEqual(_tf_to_timedelta("1M"), pd.Timedelta(days=30))
        self.assertEqual(_tf_to_timedelta("3M"), pd.Timedelta(days=90))

        self.assertEqual(bars_for_days("1m", 10), bars_for_days("1min", 10))
        self.assertEqual(bars_for_days("5m", 10), bars_for_days("5min", 10))
        self.assertLess(bars_for_days("1M", 10), 100)

        ticks = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-06-01 00:00:00Z", periods=10, freq="30s"),
                "bid": [100.0 + i * 0.1 for i in range(10)],
                "ask": [100.2 + i * 0.1 for i in range(10)],
                "volume": [1.0] * 10,
            }
        )
        res_1m = resample_ticks(ticks, "1m")
        res_1min = resample_ticks(ticks, "1min")
        res_1M = resample_ticks(ticks, "1M")
        self.assertEqual(len(res_1m), len(res_1min))
        self.assertEqual(len(res_1m), 5)
        self.assertEqual(len(res_1M), 1)

        with tempfile.TemporaryDirectory() as temp_dir:
            store = ParquetOHLCVStore(temp_dir)
            self.assertTrue(store.load_frame("5m", "XAUUSDc").empty)
            self.assertIsNone(store.latest_datetime("9m", "XAUUSDc"))
            self.assertFalse(Path(temp_dir, "5m").exists())
            self.assertFalse(Path(temp_dir, "9m").exists())


if __name__ == "__main__":
    unittest.main()

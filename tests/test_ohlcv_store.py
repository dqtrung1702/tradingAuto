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


if __name__ == "__main__":
    unittest.main()

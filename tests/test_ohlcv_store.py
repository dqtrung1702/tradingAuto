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


if __name__ == "__main__":
    unittest.main()

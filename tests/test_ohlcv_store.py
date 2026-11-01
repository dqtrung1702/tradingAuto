from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import pandas as pd

from app.ohlcv_store import ParquetOHLCVStore


class ParquetOHLCVStoreTests(unittest.TestCase):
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


if __name__ == "__main__":
    unittest.main()

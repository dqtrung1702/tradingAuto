from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import tempfile
import threading
import unittest
from unittest.mock import patch

import pandas as pd

from app.parquet_store import ParquetTickStore


class ParquetTickStoreTests(unittest.TestCase):
    def test_concurrent_appends_from_separate_stores_preserve_both_batches(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            stores = [ParquetTickStore(temp_dir) for _ in range(2)]
            base_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
            initial = {
                "time_msc": base_msc,
                "symbol": "EURUSD",
                "bid": 1.0,
                "ask": 1.1,
            }
            first = {**initial, "time_msc": base_msc + 1, "bid": 1.01}
            second = {**initial, "time_msc": base_msc + 2, "bid": 1.02}
            stores[0].append_ticks_sync([initial])

            both_reading = threading.Barrier(2)
            read_parquet = pd.read_parquet

            def synchronize_read(path, *args, **kwargs):
                try:
                    both_reading.wait(timeout=0.1)
                except threading.BrokenBarrierError:
                    pass
                return read_parquet(path, *args, **kwargs)

            with patch("app.parquet_store.pd.read_parquet", side_effect=synchronize_read):
                with ThreadPoolExecutor(max_workers=2) as executor:
                    futures = [
                        executor.submit(store.append_ticks_sync, [row])
                        for store, row in zip(stores, (first, second), strict=True)
                    ]
                    for future in futures:
                        future.result(timeout=5)

            saved = stores[0].load_recent_sync("EURUSD", hours=24)
            self.assertEqual(
                set(saved["time_msc"]),
                {base_msc, base_msc + 1, base_msc + 2},
            )


if __name__ == "__main__":
    unittest.main()

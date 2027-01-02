from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import numpy as np
import pandas as pd

from app.vector_core import (
    MmapBundle,
    PriceStreamTensor,
    align_closed_htf_indices,
    build_subbar_fallback_arrays,
    dataframe_to_ohlcv_tensor,
    load_merged_symbol_frames,
    load_merged_symbol_tensors,
    timeframe_to_ms,
)


class TestVectorMarketTensor(unittest.TestCase):
    def test_align_closed_htf_indices_zero_lookahead(self) -> None:
        h1_close = np.array([3_600_000, 7_200_000, 10_800_000], dtype=np.int64)
        trig_close = np.array([1_800_000, 3_599_999, 3_600_000, 5_400_000, 7_200_000, 12_000_000], dtype=np.int64)
        idx = align_closed_htf_indices(trig_close, h1_close)
        self.assertEqual(idx.tolist(), [-1, -1, 0, 0, 1, 2])
        self.assertFalse(idx.flags.writeable)

    def test_align_closed_htf_indices_empty(self) -> None:
        empty = np.empty(0, dtype=np.int64)
        h1 = np.array([3_600_000], dtype=np.int64)
        self.assertEqual(align_closed_htf_indices(empty, h1).size, 0)
        self.assertEqual(align_closed_htf_indices(h1, empty).tolist(), [-1])

    def test_dataframe_to_ohlcv_tensor_dedups_and_sorts(self) -> None:
        df = pd.DataFrame(
            {
                "datetime": [
                    "2026-12-01T00:05:00Z",
                    "2026-12-01T00:00:00Z",
                    "2026-12-01T00:00:00Z",
                ],
                "open": [2.0, 1.0, 1.5],
                "high": [3.0, 2.0, 2.5],
                "low": [1.5, 0.5, 1.0],
                "close": [2.5, 1.2, 2.0],
                "volume": [10.0, 5.0, 8.0],
            }
        )
        tensor = dataframe_to_ohlcv_tensor("xauusdc", "5min", df)
        self.assertEqual(tensor.symbol, "XAUUSDC")
        self.assertEqual(tensor.tf_ms, timeframe_to_ms("5min"))
        self.assertEqual(tensor.size, 2)
        self.assertAlmostEqual(float(tensor.close[0]), 2.0)
        self.assertEqual(int(tensor.close_msc[0] - tensor.open_msc[0]), 300_000)
        self.assertEqual(tensor.slice_closed_up_to(int(tensor.close_msc[0]) - 1), 0)
        self.assertEqual(tensor.slice_closed_up_to(int(tensor.close_msc[0])), 1)
        self.assertFalse(tensor.close.flags.writeable)
        roundtrip = tensor.to_dataframe()
        self.assertEqual(len(roundtrip), 2)

    def test_build_subbar_fallback_bull_and_bear_symmetry(self) -> None:
        df = pd.DataFrame(
            {
                "datetime": pd.to_datetime(["2026-12-01T00:00:00Z", "2026-12-01T00:05:00Z"], utc=True),
                "open": [100.0, 110.0],
                "high": [112.0, 115.0],
                "low": [98.0, 102.0],
                "close": [110.0, 104.0],
                "volume": [1.0, 1.0],
            }
        )
        msc, bid, ask = build_subbar_fallback_arrays({"5min": df}, None, 0.5)
        self.assertEqual(msc.size, 8)
        self.assertEqual(bid[:4].tolist(), [100.0, 98.0, 112.0, 110.0])
        self.assertEqual(bid[4:].tolist(), [110.0, 115.0, 102.0, 104.0])
        np.testing.assert_allclose(ask - bid, 0.5)

    def test_mmap_bundle_export_attach_and_subprocess_read(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            main_dir = root / "ohlcv_main"
            tune_dir = root / "ohlcv_tune"
            tick_dir = root / "ticks"
            bundle_dir = root / "bundle"
            (main_dir / "5min" / "XAUUSDC").mkdir(parents=True)
            (tune_dir / "5min" / "XAUUSDC").mkdir(parents=True)
            (tick_dir / "XAUUSDC").mkdir(parents=True)

            df_tune = pd.DataFrame(
                {
                    "datetime": pd.to_datetime(["2026-12-01T00:00:00Z", "2026-12-01T00:05:00Z"], utc=True),
                    "open": [10.0, 11.0],
                    "high": [12.0, 13.0],
                    "low": [9.0, 10.0],
                    "close": [11.0, 12.0],
                    "volume": [1.0, 2.0],
                }
            )
            df_main = pd.DataFrame(
                {
                    "datetime": pd.to_datetime(["2026-12-01T00:05:00Z", "2026-12-01T00:10:00Z"], utc=True),
                    "open": [11.0, 12.0],
                    "high": [13.5, 14.0],
                    "low": [10.5, 11.0],
                    "close": [12.5, 13.0],
                    "volume": [3.0, 4.0],
                }
            )
            df_tune.to_parquet(tune_dir / "5min" / "XAUUSDC" / "data.parquet", index=False)
            df_main.to_parquet(main_dir / "5min" / "XAUUSDC" / "data.parquet", index=False)
            t0 = int(pd.Timestamp("2026-12-01T00:05:00Z").timestamp() * 1000)
            pd.DataFrame(
                {
                    "time_msc": [t0 + 1000, t0 + 2000],
                    "bid": [12.1, 12.2],
                    "ask": [12.3, 12.4],
                }
            ).to_parquet(tick_dir / "XAUUSDC" / "20261201.parquet", index=False)

            merged_frames = load_merged_symbol_frames(
                "XAUUSDc",
                ("5min",),
                main_ohlcv_dir=main_dir,
                tuning_ohlcv_dir=tune_dir,
            )
            self.assertEqual(len(merged_frames["5min"]), 3)
            tensors, _, stream = load_merged_symbol_tensors(
                "XAUUSDc",
                ("5min",),
                pd.Timestamp("2026-12-01T00:00:00Z"),
                main_ohlcv_dir=main_dir,
                tuning_ohlcv_dir=tune_dir,
                parquet_ticks_dir=tick_dir,
                spread_cost=0.2,
                slippage_cost=0.1,
            )
            self.assertIsInstance(stream, PriceStreamTensor)
            MmapBundle.export(
                bundle_dir,
                {"XAUUSDC": tensors},
                {"XAUUSDC": stream},
                start_utc_msc=t0,
            )
            attached = MmapBundle.attach(bundle_dir)
            self.assertTrue(attached.has_symbol("XAUUSDc"))
            t_att = attached.get_ohlcv_tensor("XAUUSDc", "5min")
            self.assertIsNotNone(t_att)
            assert t_att is not None
            np.testing.assert_allclose(t_att.close, tensors["5min"].close)
            s_att = attached.get_stream_tensor("XAUUSDc")
            self.assertIsNotNone(s_att)
            assert s_att is not None
            np.testing.assert_allclose(s_att.tick_bid, stream.tick_bid)

            code = (
                "import json; from app.vector_core import MmapBundle; "
                f"b = MmapBundle.attach({str(bundle_dir)!r}); "
                "t = b.get_ohlcv_tensor('XAUUSDc', '5min'); "
                "s = b.get_stream_tensor('XAUUSDc'); "
                "print(json.dumps({'n': t.size, 'c1': float(t.close[1]), 'tk': int(s.tick_msc.size)}))"
            )
            proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
            info = json.loads(proc.stdout.strip())
            self.assertEqual(info, {"n": 3, "c1": 12.5, "tk": 2})

            del attached, t_att, s_att
            MmapBundle.cleanup(bundle_dir)
            self.assertFalse(bundle_dir.exists())


if __name__ == "__main__":
    unittest.main()

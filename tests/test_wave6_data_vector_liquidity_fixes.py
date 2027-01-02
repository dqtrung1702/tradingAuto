from __future__ import annotations

import os
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd

from app.config import Settings
from app.econ_calendar import _merge_same_slot_window, _window_slot_sig
from app.ingestion import MT5Feed, _rates_to_dataframe, _resample_rates_frame
from app.liquidity import _detect_divergences, _reaction_flags
from app.liquidity_context import (
    _is_level_intact_on_frame,
    get_effective_min_pool_score,
    get_external_liquidity_pools,
    merge_preserving_manual_plan,
)
from app.map_plan_archive import (
    MapPlanArchiveIndex,
    MapPlanAvoidZoneArchiveIndex,
    append_map_plan_snapshot,
)
from app.market_data import MT5MarketDataService
from app.models import Zone
from app.ohlcv_store import ParquetOHLCVStore
from app.parquet_store import ParquetTickStore, downsample_per_second_extremes
from app.vector_core.feature_bank import extract_intraday_tick_gaps
from scripts.backfill_1y_mt5 import downsample_raw_ticks_array, raw_ticks_to_m1_ohlcv
from scripts.build_daily_liquidity_map import _validate_windows, extract_symbol_map
from scripts.purge_old_data import (
    purge_old_reports,
    purge_parquet_ticks,
    purge_stale_vector_mmap,
)


class TestWave6ParquetAndOHLCVFixes(unittest.TestCase):
    def test_parquet_tick_store_readonly_does_not_create_dirs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = ParquetTickStore(tmp)
            now = datetime.now(timezone.utc)
            self.assertTrue(store.load_recent_sync("GHOSTUSD", hours=24).empty)
            self.assertTrue(store.load_range_sync("GHOSTUSD", now - timedelta(hours=1), now).empty)
            self.assertIsNone(store.latest_time_msc_sync("GHOSTUSD"))
            self.assertIsNone(store.earliest_time_msc_sync("GHOSTUSD"))
            self.assertFalse((Path(tmp) / "GHOSTUSD").exists())

    def test_parquet_tick_store_latest_earliest_fallback_on_corrupt_and_empty(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = ParquetTickStore(tmp)
            sym_dir = Path(tmp) / "XAUUSD"
            sym_dir.mkdir(parents=True, exist_ok=True)
            t1 = int(datetime(2026, 1, 2, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
            t2 = int(datetime(2026, 1, 3, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
            (sym_dir / "20260101.parquet").write_bytes(b"corrupt-bytes")
            pd.DataFrame({"time_msc": [t1], "symbol": ["XAUUSD"], "bid": [2000.0], "ask": [2000.5]}).to_parquet(
                sym_dir / "20260102.parquet", index=False
            )
            pd.DataFrame({"time_msc": [t2], "symbol": ["XAUUSD"], "bid": [2001.0], "ask": [2001.5]}).to_parquet(
                sym_dir / "20260103.parquet", index=False
            )
            pd.DataFrame({"time_msc": pd.Series([], dtype="int64")}).to_parquet(
                sym_dir / "20260104.parquet", index=False
            )
            (sym_dir / "20260105.parquet").write_bytes(b"corrupt-tail")

            self.assertEqual(store.earliest_time_msc_sync("XAUUSD"), t1)
            self.assertEqual(store.latest_time_msc_sync("XAUUSD"), t2)

    def test_parquet_tick_store_purge_nonpositive_days_is_noop(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = ParquetTickStore(tmp)
            now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
            store.append_ticks_sync([{"time_msc": now_msc, "symbol": "XAUUSD", "bid": 2000.0, "ask": 2000.2}])
            self.assertEqual(store.purge_older_than(0), 0)
            self.assertEqual(store.purge_older_than(-10), 0)
            self.assertEqual(store.latest_time_msc_sync("XAUUSD"), now_msc)

    def test_parquet_tick_store_load_range_inverted_and_nan_missing_ranges(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = ParquetTickStore(tmp)
            now = datetime.now(timezone.utc)
            self.assertTrue(store.load_range_sync("XAUUSD", now, now - timedelta(hours=1)).empty)
            sym_dir = Path(tmp) / "XAUUSD"
            sym_dir.mkdir(parents=True, exist_ok=True)
            t_valid = int((now - timedelta(minutes=5)).timestamp() * 1000)
            fname = f"{now.strftime('%Y%m%d')}.parquet"
            pd.DataFrame({"time_msc": [float("nan"), float(t_valid)], "symbol": ["XAUUSD", "XAUUSD"]}).to_parquet(
                sym_dir / fname, index=False
            )
            gaps = store.find_missing_tick_ranges_sync("XAUUSD", int(now.timestamp() * 1000), max_days=2, is_24_7=True)
            self.assertTrue(all(s > 0 and e > s for s, e in gaps))

    def test_downsample_per_second_extremes_handles_none_time_msc(self) -> None:
        ticks = [
            {"time_msc": None, "bid": 100.0, "ask": 100.2},
            {"time_msc": 1000, "bid": 105.0, "ask": 105.2},
            {"time_msc": 1500, "bid": 101.0, "ask": 101.2},
        ]
        out = downsample_per_second_extremes(ticks)
        sec1 = [r for r in out if int(r["time_msc"]) // 1000 == 1]
        self.assertEqual(len(sec1), 2)
        self.assertEqual(sec1[0]["bid"], 105.0)
        self.assertEqual(sec1[1]["bid"], 101.0)

    def test_ohlcv_purge_sorts_before_min_bars_and_skips_stray_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = ParquetOHLCVStore(tmp)
            tf_dir = Path(tmp) / "1h"
            sym_dir = tf_dir / "XAUUSD"
            sym_dir.mkdir(parents=True, exist_ok=True)
            (tf_dir / "stray_note.txt").write_text("ignore me", encoding="utf-8")
            base = datetime(2020, 1, 1, tzinfo=timezone.utc)
            dts = [base + timedelta(hours=i) for i in range(10)]
            unsorted_df = pd.DataFrame(
                {
                    "datetime": list(reversed(dts)),
                    "open": list(reversed(range(10))),
                    "high": list(reversed(range(10))),
                    "low": list(reversed(range(10))),
                    "close": list(reversed(range(10))),
                }
            )
            unsorted_df.to_parquet(sym_dir / "data.parquet", index=False)

            files_trimmed, bars_trimmed = store.purge_older_than(days=30, min_bars=3)
            self.assertEqual(files_trimmed, 1)
            self.assertEqual(bars_trimmed, 7)
            kept = store.load_frame("1h", "XAUUSD")
            self.assertEqual(list(kept["close"]), [7, 8, 9])


class TestWave6IngestionAndMarketDataFixes(unittest.TestCase):
    def test_rates_to_dataframe_deduplicates_and_sorts(self) -> None:
        raw = [
            {"time": 1700000060, "open": 2.0, "high": 2.5, "low": 1.5, "close": 2.1, "tick_volume": 10},
            {"time": 1700000000, "open": 1.0, "high": 1.5, "low": 0.5, "close": 1.1, "tick_volume": 5},
            {"time": 1700000060, "open": 2.0, "high": 2.8, "low": 1.5, "close": 2.7, "tick_volume": 15},
        ]
        df = _rates_to_dataframe(raw)
        self.assertEqual(len(df), 2)
        self.assertEqual(df["close"].iloc[0], 1.1)
        self.assertEqual(df["close"].iloc[1], 2.7)

    def test_resample_rates_frame_handles_unsorted_input(self) -> None:
        base = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
        df = pd.DataFrame(
            {
                "datetime": [base + timedelta(minutes=6), base, base + timedelta(minutes=3), base + timedelta(minutes=9)],
                "open": [3.0, 1.0, 2.0, 4.0],
                "high": [3.5, 1.5, 2.5, 4.5],
                "low": [2.5, 0.5, 1.5, 3.5],
                "close": [3.2, 1.2, 2.2, 4.2],
                "volume": [10.0, 10.0, 10.0, 10.0],
                "volume_real": [0.0, 0.0, 0.0, 0.0],
                "tick_count": [1, 1, 1, 1],
            }
        )
        res = _resample_rates_frame(df, "9min")
        self.assertEqual(len(res), 2)
        self.assertEqual(res["open"].iloc[0], 1.0)
        self.assertEqual(res["close"].iloc[0], 3.2)

    def test_fetch_rates_clamps_nonpositive_count_for_custom_tf(self) -> None:
        settings = Settings()
        feed = MT5Feed(settings)
        mock_api = MagicMock()
        mock_api.terminal_info.return_value = MagicMock(maxbars=10000)
        base_ts = 1700000000
        mock_api.copy_rates_from_pos.return_value = [
            {"time": base_ts + i * 180, "open": 100.0 + i, "high": 101.0 + i, "low": 99.0 + i, "close": 100.5 + i, "tick_volume": 10}
            for i in range(10)
        ]
        feed.mt5 = mock_api
        feed._initialized = True
        feed._symbol_names = {"xauusd": "XAUUSD"}
        feed._selected_symbols = {"XAUUSD"}
        df = feed.fetch_rates("XAUUSD", "9min", count=0)
        self.assertEqual(len(df), 1)

    def test_market_data_flush_restores_pending_ticks_on_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            settings = Settings(parquet_dir=tmp)
            svc = MT5MarketDataService(settings, feed=MagicMock())
            self.assertFalse(hasattr(svc, "_is_new_tick"))
            row = {"time_msc": 1700000000000, "symbol": "XAUUSD", "bid": 2000.0, "ask": 2000.5}
            svc._pending_parquet_rows["XAUUSD"] = [row]
            mock_store = MagicMock()
            mock_store.append_ticks_sync.side_effect = TimeoutError("lock busy")
            svc._tick_store = mock_store
            with self.assertRaises(TimeoutError):
                svc._flush_pending_parquet_sync()
            self.assertEqual(len(svc._pending_parquet_rows.get("XAUUSD", [])), 1)


class TestWave6LiquidityCalendarAndArchiveFixes(unittest.TestCase):
    def test_merge_preserving_manual_plan_accepts_naive_now_utc(self) -> None:
        existing = {
            "news_blackout_windows": [
                {
                    "title": "Manual CPI",
                    "currencies": ["USD"],
                    "start_utc": "2026-06-01T12:00:00+00:00",
                    "end_utc": "2026-06-01T13:00:00+00:00",
                    "manual": True,
                }
            ],
            "thin_liquidity_windows": [],
            "symbols": {},
        }
        fresh = {"news_blackout_windows": [], "thin_liquidity_windows": [], "symbols": {}}
        merged = merge_preserving_manual_plan(existing, fresh, now_utc=datetime(2026, 6, 1, 11, 0, 0))
        self.assertEqual(len(merged["news_blackout_windows"]), 1)
        self.assertEqual(merged["news_blackout_windows"][0]["title"], "Manual CPI")

    def test_htf_intact_handles_nat_datetime_without_bypass(self) -> None:
        df = pd.DataFrame(
            {
                "datetime": [
                    "not-a-date",
                    "2026-01-01T00:00:00Z",
                    "2026-01-02T00:00:00Z",
                    "2026-01-03T00:00:00Z",
                ],
                "close": [100.0, 100.0, 110.0, 111.0],
            }
        )
        intact = _is_level_intact_on_frame(105.0, "sell", pd.Timestamp("2026-01-01T00:00:00Z"), df)
        self.assertFalse(intact)

    def test_external_pools_and_min_score_handle_bad_inputs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mp = Path(tmp) / "map.json"
            mp.write_text(
                '{"symbols":{"XAUUSD":{"key_levels":[{"price":2500.0,"side":"sell","kind":"pdh","base_score":null,"touch_count":null}],"avoid_zones":[{"lower":2400,"upper":2500,"min_pool_score":3.8}]}}}',
                encoding="utf-8",
            )
            pools = get_external_liquidity_pools("XAUUSD", map_path=mp)
            self.assertEqual(len(pools), 1)
            self.assertAlmostEqual(pools[0].score, 3.2)
            self.assertEqual(pools[0].touch_count, 1)
            req, reason = get_effective_min_pool_score("XAUUSD", "invalid-px", map_path=mp)
            self.assertGreater(req, 0.0)
            self.assertIsNone(reason)

    def test_econ_calendar_string_currencies_and_exclude_intersection(self) -> None:
        w1 = {
            "title": "Holiday",
            "currencies": "USD,EUR",
            "exclude_currencies": ["BTC", "ETH"],
            "start_utc": "2026-06-01T00:00:00+00:00",
            "end_utc": "2026-06-01T23:59:59+00:00",
            "source": "auto_economic_calendar",
        }
        w2 = {
            "title": "USD CPI",
            "currencies": ["USD"],
            "start_utc": "2026-06-01T00:00:00+00:00",
            "end_utc": "2026-06-01T01:00:00+00:00",
            "source": "auto_economic_calendar",
        }
        sig = _window_slot_sig(w1)
        self.assertEqual(sig[0], "EUR,USD")
        merged = _merge_same_slot_window(w1, w2)
        self.assertEqual(merged["currencies"], ["EUR", "USD"])
        self.assertNotIn("exclude_currencies", merged)

    def test_map_plan_archive_nat_and_zero_score_handling(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            arch_dir = Path(tmp)
            payload = {
                "generated_at": "2026-06-01T06:00:00+00:00",
                "symbols": {
                    "XAUUSD": {
                        "last_price": 2500.0,
                        "base_min_pool_score": 0.0,
                        "key_levels": [
                            {"kind": "pdh", "side": "sell", "price": 2520.0, "base_score": 0.0},
                        ],
                        "avoid_zones": [
                            {"lower": 2480.0, "upper": 2490.0, "min_pool_score": ""},
                        ],
                    }
                },
                "news_blackout_windows": [
                    {
                        "title": "NFP",
                        "currencies": ["USD"],
                        "start_utc": "2026-06-01T12:00:00+00:00",
                        "end_utc": "2026-06-01T13:00:00+00:00",
                        "min_pool_score": "bad",
                    }
                ],
                "thin_liquidity_windows": [],
            }
            res = append_map_plan_snapshot(payload, archive_dir=arch_dir, source="test")
            self.assertTrue(res["appended"])
            kl_idx = MapPlanArchiveIndex("XAUUSD", archive_dir=arch_dir)
            az_idx = MapPlanAvoidZoneArchiveIndex("XAUUSD", archive_dir=arch_dir)
            self.assertEqual(kl_idx.snapshot_pos_at(pd.NaT), -1)
            self.assertIsNone(kl_idx.get_pools_at(pd.NaT))
            self.assertEqual(az_idx.lookup_at(2485.0, pd.NaT), (False, None, None))
            self.assertEqual(az_idx.lookup_at(2485.0, "not-a-date"), (False, None, None))

    def test_liquidity_invalid_datetime_and_nan_swings_safe(self) -> None:
        df = pd.DataFrame(
            {
                "datetime": ["invalid-ts", "invalid-ts"],
                "open": [100.0, 100.5],
                "high": [101.0, 101.5],
                "low": [99.0, 99.5],
                "close": [100.5, 101.0],
                "atr": [1.0, 1.0],
            }
        )
        zone = Zone(lower=99.0, upper=102.0, kind="swing", bias="buy", trend="neutral", timeframe="1h")
        flags, info = _reaction_flags(df, [zone], Settings(), timeframe="1h")
        self.assertTrue(flags["session_active"])
        self.assertIsNotNone(info)
        sigs, notes = _detect_divergences(df, [(0, float("nan"), "high"), (1, 101.5, "high")], [], Settings(), "1h")
        self.assertEqual(sigs, [])
        self.assertEqual(notes, [])


class TestWave6VectorAndScriptsFixes(unittest.TestCase):
    def test_extract_intraday_tick_gaps_sorts_unsorted_timestamps(self) -> None:
        unsorted = np.array([1_000_000, 1_010_000, 1_005_000, 1_300_000], dtype=np.int64)
        gaps = extract_intraday_tick_gaps(unsorted, threshold_sec=120.0, is_24_7=True)
        self.assertEqual(gaps.shape, (1, 3))
        self.assertEqual(int(gaps[0, 0]), 1_010_000)
        self.assertEqual(int(gaps[0, 1]), 1_300_000)

    def test_validate_windows_preserves_exclude_currencies_and_metadata(self) -> None:
        future_start = (datetime.now(timezone.utc) + timedelta(hours=2)).isoformat()
        future_end = (datetime.now(timezone.utc) + timedelta(hours=6)).isoformat()
        raw = [
            {
                "title": "Multi-Bank Holiday",
                "currencies": "USD,EUR",
                "exclude_currencies": ["BTC", "ETH"],
                "symbols": ["XAUUSDm"],
                "holiday_tier": "red",
                "manual": True,
                "start_utc": future_start,
                "end_utc": future_end,
            }
        ]
        cleaned = _validate_windows(raw, is_thin=False)
        self.assertEqual(len(cleaned), 1)
        self.assertEqual(cleaned[0]["currencies"], ["EUR", "USD"])
        self.assertEqual(cleaned[0]["exclude_currencies"], ["BTC", "ETH"])
        self.assertEqual(cleaned[0]["symbols"], ["XAUUSDM"])
        self.assertEqual(cleaned[0]["holiday_tier"], "red")
        self.assertTrue(cleaned[0]["manual"])

    def test_extract_symbol_map_rejects_nan_last_price(self) -> None:
        df = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01", periods=5, freq="1h", tz="UTC"),
                "open": [100.0, 100.0, 100.0, 100.0, 100.0],
                "high": [101.0, 101.0, 101.0, 101.0, 101.0],
                "low": [99.0, 99.0, 99.0, 99.0, 99.0],
                "close": [100.0, 100.0, 100.0, 100.0, float("nan")],
            }
        )
        res = extract_symbol_map("XAUUSD", {"1h": df})
        self.assertEqual(res.get("status"), "missing_data")

    def test_backfill_downsample_preserves_high_before_low_and_filters_zero_bid(self) -> None:
        dtype = np.dtype(
            [
                ("time_msc", np.int64),
                ("bid", np.float64),
                ("ask", np.float64),
                ("last", np.float64),
                ("volume", np.float64),
                ("volume_real", np.float64),
                ("flags", np.int64),
            ]
        )
        raw = np.array(
            [
                (1700000000100, 2010.0, 2010.5, 0.0, 1.0, 1.0, 0),
                (1700000000500, 0.0, 2005.0, 0.0, 1.0, 1.0, 0),
                (1700000000800, 2002.0, 2002.5, 0.0, 1.0, 1.0, 0),
            ],
            dtype=dtype,
        )
        comp = downsample_raw_ticks_array(raw, "XAUUSD", 1700000000000, 1700000001000)
        self.assertEqual(len(comp), 2)
        self.assertEqual(comp["bid"].iloc[0], 2010.0)
        self.assertEqual(comp["bid"].iloc[1], 2002.0)

        m1 = raw_ticks_to_m1_ohlcv(raw, 1700000000000, 1700000060000)
        self.assertEqual(len(m1), 1)
        self.assertEqual(m1["low"].iloc[0], 2002.0)

    def test_purge_old_data_guards_nonpositive_days_locks_and_active_mmap(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ticks_dir = root / "ticks"
            sym_dir = ticks_dir / "XAUUSD"
            sym_dir.mkdir(parents=True, exist_ok=True)
            today_str = datetime.now(timezone.utc).strftime("%Y%m%d")
            old_str = (datetime.now(timezone.utc) - timedelta(days=400)).strftime("%Y%m%d")
            today_pq = sym_dir / f"{today_str}.parquet"
            old_pq = sym_dir / f"{old_str}.parquet"
            old_lock = sym_dir / f"{old_str}.parquet.lock"
            today_pq.write_bytes(b"today")
            old_pq.write_bytes(b"old")
            old_lock.write_bytes(b"")

            self.assertEqual(purge_parquet_ticks(str(ticks_dir), days=0, protected_artifacts=set()), (0, 0.0))
            self.assertTrue(today_pq.exists())
            removed, _ = purge_parquet_ticks(str(ticks_dir), days=30, protected_artifacts=set())
            self.assertEqual(removed, 1)
            self.assertFalse(old_pq.exists())
            self.assertFalse(old_lock.exists())

            rep_dir = root / "reports"
            rep_dir.mkdir(parents=True, exist_ok=True)
            today_rep = rep_dir / f"daily_report_{datetime.now(timezone.utc).strftime('%Y-%m-%d')}.md"
            today_rep.write_text("hi", encoding="utf-8")
            self.assertEqual(purge_old_reports(str(rep_dir), days=0, root_dir=root, protected_artifacts=set()), (0, 0.0))
            self.assertTrue(today_rep.exists())

            mmap_root = root / "scratch" / "vector_mmap"
            active_dir = mmap_root / "bundle_active"
            stale_dir = mmap_root / "bundle_stale"
            active_dir.mkdir(parents=True, exist_ok=True)
            stale_dir.mkdir(parents=True, exist_ok=True)
            old_mtime = time.time() - 72 * 3600
            os.utime(active_dir, (old_mtime, old_mtime))
            os.utime(stale_dir, (old_mtime, old_mtime))
            with patch.dict(os.environ, {"RADAR_VECTOR_MMAP_DIR": str(active_dir)}):
                rm_dirs, _ = purge_stale_vector_mmap(str(mmap_root), max_age_hours=24.0, root_dir=root, protected_artifacts=set())
            self.assertEqual(rm_dirs, 1)
            self.assertTrue(active_dir.exists())
            self.assertFalse(stale_dir.exists())


if __name__ == "__main__":
    unittest.main()

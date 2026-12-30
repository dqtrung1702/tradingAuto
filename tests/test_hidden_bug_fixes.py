from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import sqlite3
import tempfile
import unittest

import pandas as pd

from app.econ_calendar import transform_raw_calendar_events
from app.paper_store import PaperStore, _is_supported_position_origin
from app.smc_data_quality import filter_strategy_bars
from tools import agent_bus as ab


class OriginSupportTests(unittest.TestCase):
    def test_usoil_flow_origins_are_supported_for_live(self) -> None:
        for origin in ("auto_o1", "auto_o2", "auto_u1", "auto_u2", "auto_x6", "auto_l8", "auto_l10"):
            with self.subTest(origin=origin):
                self.assertTrue(_is_supported_position_origin(origin))

    def test_malformed_usoil_origins_stay_rejected(self) -> None:
        for origin in ("auto_o", "auto_oX", "auto_o1a", "auto_z1"):
            with self.subTest(origin=origin):
                self.assertFalse(_is_supported_position_origin(origin))


class ResetBalanceAtomicTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db_path = Path(self.tmp.name) / "paper.sqlite3"
        self.store = PaperStore(self.db_path)
        self.store.initialize()

    def test_reset_updates_balance_and_baseline(self) -> None:
        self.store.reset_balance_and_baseline(Decimal("300"), "2026-01-01")
        self.assertEqual(self.store.get_account().balance, Decimal("300"))

    def test_reset_without_date_updates_balance(self) -> None:
        self.store.reset_balance_and_baseline(Decimal("321"))
        self.assertEqual(self.store.get_account().balance, Decimal("321"))

    def test_failure_midway_rolls_back_balance(self) -> None:
        before = self.store.get_account().balance
        with closing(sqlite3.connect(self.db_path)) as conn:
            conn.execute("DROP TABLE paper_symbol_auto_state")
            conn.commit()
        with self.assertRaises(Exception):
            self.store.reset_balance_and_baseline(Decimal("123"), "2026-01-01")
        self.assertEqual(self.store.get_account().balance, before)


class StrategyBarIndexTests(unittest.TestCase):
    def test_filtered_frame_index_is_contiguous_after_discontinuity(self) -> None:
        count = 40
        closes = [1000.0] * 20 + [1500.0] * 20
        frame = pd.DataFrame(
            {
                "datetime": pd.date_range("2026-01-01", periods=count, freq="9min", tz="UTC"),
                "open": closes,
                "high": [c + 0.5 for c in closes],
                "low": [c - 0.5 for c in closes],
                "close": closes,
            }
        )
        result = filter_strategy_bars(frame, "9min", min_clean_bars=5)
        self.assertLess(len(result.frame), count)
        self.assertEqual(list(result.frame.index), list(range(len(result.frame))))
        for position in range(len(result.frame)):
            self.assertIsNotNone(result.frame.iloc[position]["datetime"])


class HolidayWindowTests(unittest.TestCase):
    def _raw(self) -> list[dict]:
        return [
            {
                "title": "Bank Holiday",
                "country": "GBP",
                "date": "2026-11-30T00:00:00+00:00",
                "impact": "Holiday",
            }
        ]

    def test_ongoing_holiday_survives_hours_after_midnight(self) -> None:
        for hour in (0, 1, 6, 12, 23):
            with self.subTest(hour=hour):
                now = datetime(2026, 11, 30, hour, 0, 5, tzinfo=timezone.utc)
                res = transform_raw_calendar_events(self._raw(), now_utc=now)
                self.assertEqual(len(res["thin_liquidity_windows"]), 1)

    def test_holiday_window_covers_last_second_of_day(self) -> None:
        now = datetime(2026, 11, 30, 6, 0, 5, tzinfo=timezone.utc)
        res = transform_raw_calendar_events(self._raw(), now_utc=now)
        self.assertTrue(res["thin_liquidity_windows"][0]["end_utc"].endswith("23:59:59+00:00"))

    def test_expired_holiday_is_dropped_next_day(self) -> None:
        now = datetime(2026, 12, 1, 0, 0, 5, tzinfo=timezone.utc)
        res = transform_raw_calendar_events(self._raw(), now_utc=now)
        self.assertEqual(res["thin_liquidity_windows"], [])

    def test_in_progress_extended_news_window_is_kept(self) -> None:
        raw = [
            {
                "title": "BOJ Gov Ueda Speaks",
                "country": "JPY",
                "date": "2026-11-30T01:05:00+00:00",
                "impact": "High",
            }
        ]
        now = datetime(2026, 11, 30, 1, 40, tzinfo=timezone.utc)
        res = transform_raw_calendar_events(raw, now_utc=now)
        self.assertEqual(len(res["news_blackout_windows"]), 1)
        later = datetime(2026, 11, 30, 2, 0, tzinfo=timezone.utc)
        res_later = transform_raw_calendar_events(raw, now_utc=later)
        self.assertEqual(res_later["news_blackout_windows"], [])


class AgentBusNaiveTimestampTests(unittest.TestCase):
    def test_naive_timestamp_does_not_crash_and_expires_old_open_task(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            paths = ab.BusPaths(Path(tmp_dir))
            now = datetime.now(timezone.utc)
            old_naive = (now - timedelta(hours=5)).replace(tzinfo=None).isoformat()
            ab._write_json_atomic(
                paths.tasks,
                {
                    "schema": ab.TASKS_SCHEMA,
                    "tasks": [
                        {
                            "id": "S1",
                            "flow": "X1",
                            "kind": "autopsy",
                            "status": "OPEN",
                            "expires_at_utc": old_naive,
                        }
                    ],
                },
            )
            res = ab.route_events(paths, [], now)
            self.assertEqual(res["expired"], ["S1"])
            self.assertEqual(ab._load_tasks(paths)["tasks"][0]["status"], "EXPIRED")

    def test_fresh_naive_timestamp_is_kept_open(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            paths = ab.BusPaths(Path(tmp_dir))
            now = datetime.now(timezone.utc)
            future_naive = (now + timedelta(hours=5)).replace(tzinfo=None).isoformat()
            ab._write_json_atomic(
                paths.tasks,
                {
                    "schema": ab.TASKS_SCHEMA,
                    "tasks": [
                        {
                            "id": "S1",
                            "flow": "X1",
                            "kind": "autopsy",
                            "status": "OPEN",
                            "expires_at_utc": future_naive,
                        }
                    ],
                },
            )
            res = ab.route_events(paths, [], now)
            self.assertEqual(res["expired"], [])
            self.assertEqual(ab._load_tasks(paths)["tasks"][0]["status"], "OPEN")


if __name__ == "__main__":
    unittest.main()

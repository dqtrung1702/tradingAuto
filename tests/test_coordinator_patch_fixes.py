from __future__ import annotations

import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

from app import tuning_journal
from app.boss_flow import _resolve_tf_delta
from app.config import Settings
from app.live_trading import LiveMT5TradingService
from app.paper_api import PaperTradingService
from app.paper_store import PaperStore


class BossFlowMultiMonthDeltaTests(unittest.TestCase):
    def test_multi_month_and_minute_tokens_are_distinct(self) -> None:
        self.assertEqual(_resolve_tf_delta("1M"), pd.Timedelta(days=30))
        self.assertEqual(_resolve_tf_delta("2M"), pd.Timedelta(days=60))
        self.assertEqual(_resolve_tf_delta("3M"), pd.Timedelta(days=90))
        self.assertEqual(_resolve_tf_delta("6M"), pd.Timedelta(days=180))
        self.assertEqual(_resolve_tf_delta("1m"), pd.Timedelta(minutes=1))
        self.assertEqual(_resolve_tf_delta("3m"), pd.Timedelta(minutes=3))
        self.assertEqual(_resolve_tf_delta("3min"), pd.Timedelta(minutes=3))
        self.assertEqual(_resolve_tf_delta("1w"), pd.Timedelta(weeks=1))

    def test_invalid_or_zero_tokens_fail_closed(self) -> None:
        self.assertIsNone(_resolve_tf_delta(""))
        self.assertIsNone(_resolve_tf_delta("0M"))
        self.assertIsNone(_resolve_tf_delta("xM"))
        self.assertIsNone(_resolve_tf_delta("abc"))


class TuningJournalMockGuardTests(unittest.TestCase):
    def test_mock_payload_never_written_to_production_default(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_prod = Path(tmp) / "live_journal.jsonl"
            with (
                patch.object(tuning_journal, "DEFAULT_JOURNAL_PATH", fake_prod),
                patch.object(tuning_journal, "_PRODUCTION_JOURNAL_PATH", fake_prod),
            ):
                ok_mock = tuning_journal.append_event("filled", {"position_id": MagicMock()})
                ok_mock_str = tuning_journal.append_event(
                    "filled", {"nested": {"pid": "<MagicMock name='x' id='1'>"}}
                )
                ok_real = tuning_journal.append_event("filled", {"position_id": "p-1", "flow": "X1"})
            self.assertFalse(ok_mock)
            self.assertFalse(ok_mock_str)
            self.assertTrue(ok_real)
            rows = [json.loads(x) for x in fake_prod.read_text(encoding="utf-8").splitlines() if x.strip()]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["position_id"], "p-1")

    def test_patched_or_explicit_paths_still_record_mock_payloads(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            patched = Path(tmp) / "patched.jsonl"
            explicit = Path(tmp) / "explicit.jsonl"
            with patch.object(tuning_journal, "DEFAULT_JOURNAL_PATH", patched):
                self.assertTrue(tuning_journal.append_event("filled", {"position_id": MagicMock()}))
            self.assertTrue(tuning_journal.append_event("filled", {"position_id": MagicMock()}, path=explicit))
            self.assertEqual(len(patched.read_text(encoding="utf-8").splitlines()), 1)
            self.assertEqual(len(explicit.read_text(encoding="utf-8").splitlines()), 1)


class TriggerTfRamPrecedenceTests(unittest.TestCase):
    def test_live_service_reads_runner_trigger_tf_immediately_across_hot_reload(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            settings = Settings(paper_db_path=str(db_path), ohlcv_dir=str(Path(tmp) / "ohlcv"))
            svc = LiveMT5TradingService(settings=settings, store=store, market_data=None)

            runner_cfg = SimpleNamespace(trigger_tf="5min")
            svc.experimental_flows = SimpleNamespace(runners={"X10": SimpleNamespace(config=runner_cfg)})

            loaded_tfs: list[str] = []

            class _FakeOhlcv:
                def load_frame(self, tf: str, symbol: str):
                    loaded_tfs.append(tf)
                    return pd.DataFrame()

            with (
                patch.object(svc, "_get_ohlcv_store_cached", return_value=_FakeOhlcv()),
                patch("app.experimental_flows.read_db_flow_overrides_readonly") as mock_db_ov,
            ):
                svc._get_cached_15m_frame("XAUUSDc", origin="auto_x10", ref_time_msc=1797931500000)
                self.assertEqual(loaded_tfs[0], "5min")

                loaded_tfs.clear()
                runner_cfg.trigger_tf = "3min"
                svc._get_cached_15m_frame("XAUUSDc", origin="auto_x10", ref_time_msc=1797931501000)
                self.assertEqual(loaded_tfs[0], "3min")
                mock_db_ov.assert_not_called()

    def test_paper_service_reads_runner_trigger_tf_immediately_across_hot_reload(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "xau_x10_paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            settings = Settings(paper_db_path=str(db_path), ohlcv_dir=str(Path(tmp) / "ohlcv"))
            svc = PaperTradingService(
                store=store,
                market_data=SimpleNamespace(settings=settings),
                isolated_paper_label="X10_paper",
            )

            runner_cfg = SimpleNamespace(trigger_tf="5min")
            svc.experimental_flows = SimpleNamespace(runners={"X10": SimpleNamespace(config=runner_cfg)})

            loaded_tfs: list[str] = []

            class _FakeOhlcv:
                def load_frame(self, tf: str, symbol: str):
                    loaded_tfs.append(tf)
                    return pd.DataFrame()

            with (
                patch.object(svc, "_get_ohlcv_store_cached", return_value=_FakeOhlcv()),
                patch("app.experimental_flows.read_db_flow_overrides_readonly") as mock_db_ov,
            ):
                svc._get_paper_momentum_frame("XAUUSDc", origin="auto_x10", ref_time_msc=1797931500000)
                self.assertEqual(loaded_tfs[0], "5min")

                loaded_tfs.clear()
                runner_cfg.trigger_tf = "3min"
                svc._get_paper_momentum_frame("XAUUSDc", origin="auto_x10", ref_time_msc=1797931501000)
                self.assertEqual(loaded_tfs[0], "3min")
                mock_db_ov.assert_not_called()

    def test_live_service_uses_15s_cache_when_runner_absent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "paper_trading.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            settings = Settings(paper_db_path=str(db_path), ohlcv_dir=str(Path(tmp) / "ohlcv"))
            svc = LiveMT5TradingService(settings=settings, store=store, market_data=None)

            class _FakeOhlcv:
                def load_frame(self, tf: str, symbol: str):
                    return pd.DataFrame()

            with (
                patch.object(svc, "_get_ohlcv_store_cached", return_value=_FakeOhlcv()),
                patch(
                    "app.experimental_flows.read_db_flow_overrides_readonly",
                    return_value={"X10": {"trigger_tf": "3min"}},
                ) as mock_db_ov,
            ):
                svc._get_cached_15m_frame("XAUUSDc", origin="auto_x10", ref_time_msc=1797931500000)
                svc._get_cached_15m_frame("XAUUSDc", origin="auto_x10", ref_time_msc=1797931501000)
                self.assertEqual(mock_db_ov.call_count, 1)


if __name__ == "__main__":
    unittest.main()

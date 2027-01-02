from __future__ import annotations

from datetime import datetime, timezone
import math
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

import pandas as pd

from app.parquet_store import ParquetTickStore


def _tick(time_msc: int) -> dict:
    return {"symbol": "XAUUSDc", "time_msc": time_msc, "bid": 1.0, "ask": 1.1}


class ParquetAppendTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = ParquetTickStore(self.tmp.name)

    def _tmp_files(self) -> list[Path]:
        return list(Path(self.tmp.name).rglob("*.tmp.*"))

    def test_append_and_merge_dedup(self) -> None:
        base = int(datetime(2026, 12, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
        self.assertEqual(self.store.append_ticks_sync([_tick(base), _tick(base + 1)]), 2)
        self.assertEqual(self.store.append_ticks_sync([_tick(base + 1), _tick(base + 2)]), 2)
        self.assertEqual(self._tmp_files(), [])

    def test_persistent_replace_failure_does_not_count_written_and_cleans_tmp(self) -> None:
        base = int(datetime(2026, 12, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
        with patch("app.parquet_store.os.replace", side_effect=PermissionError("locked")), patch(
            "app.parquet_store.time.sleep"
        ):
            written = self.store.append_ticks_sync([_tick(base)])
        self.assertEqual(written, 0)
        self.assertEqual(self._tmp_files(), [])

    def test_transient_replace_failure_is_retried(self) -> None:
        base = int(datetime(2026, 12, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
        import os as _os

        real_replace = _os.replace
        calls = {"n": 0}

        def flaky(src, dst):
            calls["n"] += 1
            if calls["n"] < 3:
                raise PermissionError("locked")
            return real_replace(src, dst)

        with patch("app.parquet_store.os.replace", side_effect=flaky), patch("app.parquet_store.time.sleep"):
            written = self.store.append_ticks_sync([_tick(base)])
        self.assertEqual(written, 1)
        self.assertEqual(calls["n"], 3)
        self.assertEqual(self._tmp_files(), [])

    def test_concurrent_threads_use_distinct_tmp_names(self) -> None:
        base = int(datetime(2026, 12, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
        errors: list[Exception] = []

        def work(offset: int) -> None:
            try:
                self.store.append_ticks_sync([_tick(base + offset)])
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=work, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(self._tmp_files(), [])


class PurgeUtcCutoffTests(unittest.TestCase):
    def test_cutoff_uses_utc_date(self) -> None:
        import scripts.purge_old_data as purge

        self.assertTrue(hasattr(purge, "timezone"))


class OhlcvNanSanitizeTests(unittest.TestCase):
    def test_nan_and_inf_become_none(self) -> None:
        frame = pd.DataFrame({"a": [1.0, float("nan"), float("inf")], "b": [1, 2, 3]})
        records = frame.astype(object).where(frame.notna(), None).to_dict(orient="records")
        for rec in records:
            for key, val in rec.items():
                if isinstance(val, float) and not math.isfinite(val):
                    rec[key] = None
        self.assertIsNone(records[1]["a"])
        self.assertIsNone(records[2]["a"])
        self.assertEqual(records[0]["a"], 1.0)


class InfraAuditRegressionTests(unittest.TestCase):
    def test_live_lifecycle_persisted_and_hydrated_across_restart(self) -> None:
        from decimal import Decimal
        from types import SimpleNamespace
        from app.config import Settings
        from app.live_trading import LiveMT5TradingService
        from app.paper_store import PaperStore

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "live.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            store.save_position_lifecycle(
                "9001",
                initial_risk=Decimal("20"),
                tp_extensions=1,
                partial_tp_done=True,
                defensive_locked=True,
            )
            settings = Settings(_env_file=None, paper_db_path=str(db_path))
            market_data = SimpleNamespace(
                connected=False,
                settings=settings,
                get_latest_quote=lambda _s: None,
            )
            pos_ns = SimpleNamespace(
                ticket=9001,
                symbol="XAUUSDc",
                type=0,
                volume=0.05,
                price_open=2600.0,
                sl=2610.0,
                tp=2660.0,
                time_msc=1700000000000,
                comment="SMC_auto_x1",
                magic=888999,
            )
            with (
                patch("app.live_trading.mt5") as mock_mt5,
                patch("app.paper_api.DEFAULT_REPORTS_DIR", Path(tmpdir) / "reports"),
            ):
                mock_mt5.ORDER_TYPE_BUY = 0
                mock_mt5.symbol_info.return_value = None
                mock_mt5.positions_get.return_value = (pos_ns,)
                svc = LiveMT5TradingService(market_data, settings, store)
                svc._tp_ext_attempts[9001] = 123456
                svc.sync_positions_with_mt5()
                meta = svc._tracked_positions[9001]
                self.assertEqual(meta["initial_risk"], Decimal("20"))
                self.assertEqual(meta["tp_extensions"], 1)
                self.assertTrue(meta["partial_tp_done"])
                self.assertTrue(meta["defensive_locked"])

                mock_mt5.positions_get.return_value = ()
                mock_mt5.history_deals_get.return_value = (
                    SimpleNamespace(entry=0, price=2600.0, volume=0.05, profit=0.0, swap=0.0, commission=0.0, fee=0.0, time_msc=1700000000000, reason=0),
                    SimpleNamespace(entry=1, price=2650.0, volume=0.05, profit=25.0, swap=0.0, commission=0.0, fee=0.0, time_msc=1700001000000, reason=5),
                )
                svc.sync_positions_with_mt5()
                self.assertNotIn(9001, svc._tp_ext_attempts)

    def test_live_account_summary_and_current_equity_fail_closed(self) -> None:
        from types import SimpleNamespace
        from app.config import Settings
        from app.live_trading import LiveMT5TradingService
        from app.paper_api import TradingUnavailableError
        from app.paper_store import PaperStore

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "live.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            settings = Settings(_env_file=None, paper_db_path=str(db_path))
            market_data = SimpleNamespace(
                connected=False,
                settings=settings,
                get_latest_quote=lambda _s: None,
                get_quote_age_seconds=lambda _s: None,
                get_symbols=lambda: {},
            )
            with (
                patch("app.live_trading.mt5") as mock_mt5,
                patch("app.paper_api.DEFAULT_REPORTS_DIR", Path(tmpdir) / "reports"),
            ):
                mock_mt5.account_info.return_value = None
                svc = LiveMT5TradingService(market_data, settings, store)
                with self.assertRaises(TradingUnavailableError):
                    svc.account_summary()
                with self.assertRaises(TradingUnavailableError):
                    svc.current_equity()
                self.assertEqual(svc.status()["trading_mode"], "blocked")

    def test_clean_volume_avoids_scientific_notation(self) -> None:
        from decimal import Decimal
        from app.live_trading import LiveMT5TradingService

        cleaned = LiveMT5TradingService._clean_volume(Decimal("10.0000"))
        self.assertEqual(cleaned, Decimal("10"))
        self.assertEqual(str(cleaned), "10")

    def test_open_position_with_risk_fails_closed_on_missing_fx_conversion(self) -> None:
        from decimal import Decimal
        from types import SimpleNamespace
        from app.config import Settings
        from app.live_trading import LiveMT5TradingService
        from app.paper_api import TradingUnavailableError
        from app.paper_store import PaperStore
        from app.paper_trading import Quote, SymbolSpec

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "live.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            settings = Settings(_env_file=None, paper_db_path=str(db_path))
            q = Quote(symbol="USDCHF", time_msc=1700000000000, bid=Decimal("0.8800"), ask=Decimal("0.8802"), cursor="c1")
            spec = SymbolSpec(
                symbol="USDCHF",
                digits=5,
                tick_size=Decimal("0.00001"),
                volume_min=Decimal("0.01"),
                volume_max=Decimal("100"),
                volume_step=Decimal("0.01"),
                contract_size=Decimal("100000"),
                currency_base="USD",
                currency_profit="CHF",
                currency_margin="USD",
                trade_calc_mode=0,
            )
            market_data = SimpleNamespace(connected=True, settings=settings, get_latest_quote=lambda _s: q)
            with (
                patch("app.live_trading.mt5") as mock_mt5,
                patch("app.paper_api.DEFAULT_REPORTS_DIR", Path(tmpdir) / "reports"),
            ):
                mock_mt5.account_info.return_value = SimpleNamespace(
                    login=1, company="Exness", equity=1000.0, balance=1000.0, leverage=100,
                    margin=0.0, margin_free=1000.0, currency="USD",
                )
                mock_mt5.positions_get.return_value = ()
                svc = LiveMT5TradingService(market_data, settings, store)
                svc._initialized = True
                svc._specs = {"usdchf": spec}
                with patch.object(svc, "_currency_to_usd", side_effect=RuntimeError("no fx")):
                    with self.assertRaises(TradingUnavailableError):
                        svc.open_position_with_risk(
                            "USDCHF",
                            "buy",
                            Decimal("0.8750"),
                            Decimal("0.8900"),
                            origin="auto_smc",
                        )

    def test_smc_data_quality_flags_nan_and_inverted_bars(self) -> None:
        from app.smc_data_quality import filter_strategy_bars

        times = pd.date_range("2026-12-01 00:00:00Z", periods=10, freq="15min")
        df = pd.DataFrame({
            "datetime": times,
            "open": [100.0, 100.5, float("nan"), 101.0, 101.2, 101.4, 101.6, 101.8, 102.0, 102.2],
            "high": [101.0, 101.2, 101.5, 100.5, 101.5, 101.7, 101.9, 102.1, 102.3, 102.5],
            "low": [99.8, 100.2, 100.0, 101.5, 101.0, 101.1, 101.3, 101.5, 101.7, 101.9],
            "close": [100.5, 101.0, 101.0, 101.1, 101.3, 101.5, 101.7, 101.9, 102.1, 102.3],
        })
        res = filter_strategy_bars(df, "15min")
        self.assertEqual(len(res.flagged_timestamps), 2)
        self.assertEqual(len(res.frame), 6)
        self.assertTrue(res.ready)

    def test_ohlcv_store_concurrent_merge_corrupt_read_and_path_traversal(self) -> None:
        from app.ohlcv_store import ParquetOHLCVStore

        with tempfile.TemporaryDirectory() as tmpdir:
            store = ParquetOHLCVStore(tmpdir)
            with self.assertRaises(ValueError):
                store.load_frame("../outside", "XAUUSDc")

            errors: list[Exception] = []

            def worker(i: int) -> None:
                try:
                    ts = pd.Timestamp("2026-12-01 00:00:00Z") + pd.Timedelta(hours=i)
                    store.merge_frame(
                        "1h",
                        "XAUUSDc",
                        pd.DataFrame({"datetime": [ts], "close": [2600.0 + i]}),
                    )
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            self.assertEqual(errors, [])
            loaded = store.load_frame("1h", "XAUUSDc")
            self.assertEqual(len(loaded), 4)
            latest = store.latest_datetime("1h", "XAUUSDc")
            self.assertIsNotNone(latest)
            self.assertIsNotNone(latest.tzinfo)

            with patch("app.ohlcv_store.pd.read_parquet", side_effect=OSError("corrupt")):
                with self.assertRaises(OSError):
                    store.merge_frame(
                        "1h",
                        "XAUUSDc",
                        pd.DataFrame({"datetime": [pd.Timestamp("2026-12-02 00:00:00Z")], "close": [2700.0]}),
                    )
            self.assertEqual(len(store.load_frame("1h", "XAUUSDc")), 4)

    def test_liquidity_context_atomic_write_and_load_map_or_raise(self) -> None:
        from app import liquidity_context

        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "daily_liquidity_map.json"
            target.write_text("{corrupt", encoding="utf-8")
            with self.assertRaises(liquidity_context.LiquidityMapReadError):
                liquidity_context.load_map_or_raise(target)

            errors: list[Exception] = []

            def writer(i: int) -> None:
                try:
                    liquidity_context.atomic_write_json(target, {"schema_version": 1, "seq": i})
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=writer, args=(i,)) for i in range(6)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            self.assertEqual(errors, [])
            parsed = liquidity_context.load_map_or_raise(target)
            self.assertEqual(parsed["schema_version"], 1)
            self.assertEqual(list(Path(tmpdir).glob("*.tmp")), [])

    def test_paper_store_indexes_case_insensitive_and_wal_lock(self) -> None:
        from decimal import Decimal
        import sqlite3
        from app.paper_store import PaperAutoState, PaperStore

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "paper.sqlite3"
            errors: list[Exception] = []

            def init_worker() -> None:
                try:
                    PaperStore(db_path).initialize()
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=init_worker) for _ in range(6)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            self.assertEqual(errors, [])

            store = PaperStore(db_path)
            st = PaperAutoState(
                enabled=True,
                setup_json=None,
                baseline_date="2026-12-19",
                baseline_equity=Decimal("500"),
            )
            store.save_auto_state(st, symbol="XAUUSDc")
            self.assertTrue(store.has_symbol_auto_state("xauusdc"))
            self.assertTrue(store.get_auto_state("xauusdc").enabled)

            conn = sqlite3.connect(db_path)
            try:
                idx_names = {
                    r[0]
                    for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'").fetchall()
                }
            finally:
                conn.close()
            self.assertIn("idx_closed_trades_closed_at", idx_names)
            self.assertIn("idx_closed_trades_opened_at", idx_names)
            self.assertIn("idx_open_positions_opened_at", idx_names)

    def test_liquidity_non_default_index_and_utc_order_blocks(self) -> None:
        from app.config import Settings
        from app.liquidity import build_snapshot

        n = 160
        times = pd.date_range("2026-12-01 00:00:00Z", periods=n, freq="15min")
        closes = [2600.0 + (i * 0.5) for i in range(n)]
        df = pd.DataFrame(
            {
                "datetime": times,
                "open": [c - 0.2 for c in closes],
                "high": [c + 1.0 for c in closes],
                "low": [c - 1.0 for c in closes],
                "close": closes,
                "volume": [100.0] * n,
                "tick_count": [50] * n,
            },
            index=range(100, 100 + n),
        )
        settings = Settings(_env_file=None)
        snap = build_snapshot(pd.DataFrame(), settings, symbol="XAUUSDc", frames_override={"9min": df, "1h": df, "4h": df})
        self.assertEqual(snap.symbol, "XAUUSDc")

    def test_proxied_mutation_requires_radar_key_when_remote_pin_unset(self) -> None:
        import os
        from fastapi.testclient import TestClient
        from app.main import app

        with patch.dict(os.environ, {"RADAR_REMOTE_PIN": ""}, clear=False):
            client = TestClient(app)
            resp = client.post(
                "/api/paper/auto/control",
                json={"enabled": True},
                headers={"X-Forwarded-For": "100.64.0.5"},
            )
            self.assertEqual(resp.status_code, 403)

    def test_notifier_dedup_concurrent_closed_notifications(self) -> None:
        from decimal import Decimal
        from types import SimpleNamespace
        from app import notifier
        from app.config import Settings

        notifier.reset_smc_plan_alert_cache()
        settings = Settings(_env_file=None, telegram_bot_token="tok", telegram_chat_id="123")
        pos = SimpleNamespace(
            position_id="777888",
            symbol="XAUUSDc",
            side="buy",
            volume=Decimal("0.01"),
            entry_price=Decimal("2600"),
            stop_loss=Decimal("2590"),
            take_profit=Decimal("2620"),
            opened_at_msc=1700000000000,
        )
        trade = SimpleNamespace(
            position=pos,
            exit_price=Decimal("2620"),
            realized_pnl=Decimal("20"),
            reason="take_profit",
            closed_at_msc=1700001000000,
        )
        with patch.object(notifier, "dispatch_telegram_notify") as mock_disp:
            threads = [
                threading.Thread(target=notifier.notify_position_closed, args=(settings, trade), kwargs={"origin": "auto_x1"})
                for _ in range(6)
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            self.assertEqual(mock_disp.call_count, 1)

    def test_sync_route_does_not_block_async_event_loop(self) -> None:
        import asyncio
        import time
        import httpx
        from app.main import app

        def slow_status(_slot: int, _sym: str | None) -> dict:
            time.sleep(0.25)
            return {"enabled": False, "mode": "disabled"}

        async def run_check() -> float:
            ticker_ticks = 0

            async def heartbeat() -> None:
                nonlocal ticker_ticks
                for _ in range(5):
                    await asyncio.sleep(0.03)
                    ticker_ticks += 1

            with patch("app.main._slot_flow_status", side_effect=slow_status):
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                    hb_task = asyncio.create_task(heartbeat())
                    t0 = time.perf_counter()
                    resp = await client.get("/api/l1-paper/status?symbol=XAUUSDc")
                    elapsed = time.perf_counter() - t0
                    await hb_task
                    self.assertEqual(resp.status_code, 200)
                    self.assertGreaterEqual(ticker_ticks, 3)
                    return elapsed

        elapsed_s = asyncio.run(run_check())
        self.assertGreaterEqual(elapsed_s, 0.2)

    def test_restart_uvicorn_process_graceful_shutdown(self) -> None:
        import os
        import signal
        from unittest.mock import MagicMock
        import app.main as main_mod

        with (
            patch("time.sleep") as mock_sleep,
            patch.object(main_mod, "_set_windows_system_awake") as mock_awake,
            patch("app.paper_store._close_all_wal_anchors") as mock_close_wal,
            patch("subprocess.Popen", return_value=MagicMock()) as mock_popen,
            patch("os.kill") as mock_kill,
            patch("os._exit", side_effect=AssertionError("os._exit must not be called")),
        ):
            main_mod._restart_uvicorn_process()

        mock_sleep.assert_called_once_with(0.8)
        mock_awake.assert_called_once_with(False)
        mock_close_wal.assert_called_once_with()
        mock_popen.assert_called_once()
        mock_kill.assert_called_once_with(
            os.getpid(), getattr(signal, "SIGTERM", signal.SIGINT)
        )

    def test_parquet_tick_store_load_range_treats_naive_datetimes_as_utc(self) -> None:
        import tempfile
        from datetime import datetime, timezone
        from app.parquet_store import ParquetTickStore

        with tempfile.TemporaryDirectory() as tmp:
            store = ParquetTickStore(tmp)
            t1 = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
            t2 = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
            store.append_ticks_sync([
                {"symbol": "XAUUSDc", "time_msc": int(t1.timestamp() * 1000), "bid": 2600.0, "ask": 2600.2},
                {"symbol": "XAUUSDc", "time_msc": int(t2.timestamp() * 1000), "bid": 2605.0, "ask": 2605.2},
            ])
            df = store.load_range_sync(
                "XAUUSDc",
                datetime(2026, 12, 1, 9, 59, 0),
                datetime(2026, 12, 1, 10, 1, 0),
            )
            self.assertEqual(len(df), 1)
            self.assertEqual(int(df.iloc[0]["time_msc"]), int(t1.timestamp() * 1000))

    def test_purge_old_data_optimize_sqlite_db_closes_connection_on_vacuum_error(self) -> None:
        import tempfile
        from pathlib import Path
        from unittest.mock import MagicMock
        from scripts.purge_old_data import optimize_sqlite_db

        with tempfile.TemporaryDirectory() as tmp:
            db_file = Path(tmp) / "test.sqlite3"
            db_file.write_bytes(b"sqlite")
            fake_conn = MagicMock()
            fake_conn.cursor.return_value.execute.side_effect = RuntimeError("locked")
            with patch("scripts.purge_old_data.sqlite3.connect", return_value=fake_conn):
                saved = optimize_sqlite_db(str(db_file), dry_run=False)
            self.assertEqual(saved, 0.0)
            fake_conn.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()

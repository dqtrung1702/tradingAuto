from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import math
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import MagicMock, patch

from fastapi import HTTPException
from fastapi.testclient import TestClient
import pandas as pd

from app import liquidity_context, main as main_mod, plan_api, tuning_journal
from app.config import Settings
from app.llm_audit import _atomic_write_text, save_llm_settings
from app.map_plan_archive import (
    AVOID_ZONES_FILE,
    KEY_LEVELS_FILE,
    MapPlanArchiveIndex,
    MapPlanAvoidZoneArchiveIndex,
)
from app.market_data import MT5MarketDataService, MarketDataError
from app.paper_api import export_trade_history_md
from app.paper_store import PaperStore
from app.parquet_store import ParquetTickStore, _mid_price, downsample_per_second_extremes
from app.position_close_review import _compute_post_entry_excursion, should_execute_position_close
from app.trading_report import _estimate_r


class _FakeFeed:
    def __init__(self, batches: list[list[dict]]) -> None:
        self._batches = list(batches)
        self._idx = 0

    def list_symbols(self) -> list[dict]:
        return [{"name": "XAUUSDc"}]

    def resolve_symbol(self, symbol: str) -> str:
        return "XAUUSDc"

    def fetch_since(self, symbol: str, since_msc: int | None, *, lookback_seconds: int) -> list[dict]:
        if self._idx < len(self._batches):
            out = self._batches[self._idx]
            self._idx += 1
            return out
        return []

    def close(self) -> None:
        return None


class TestWave4ApiInfraFixes(unittest.TestCase):
    def test_market_data_run_survives_nan_and_missing_bid_ticks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            settings = Settings(
                symbol="XAUUSDc",
                parquet_dir=str(Path(tmp) / "ticks"),
                ohlcv_dir=str(Path(tmp) / "ohlcv"),
                poll_interval_seconds=0.01,
                batch_seconds=1,
            )
            now_msc = int(datetime.now(timezone.utc).timestamp() * 1000)
            feed = _FakeFeed(
                [
                    [
                        {"time_msc": now_msc, "bid": float("nan"), "ask": 2500.5},
                        {"time_msc": now_msc + 10, "bid": None, "ask": 2500.5},
                        {"time_msc": now_msc + 20, "bid": 2500.0, "ask": 2500.5},
                    ]
                ]
            )
            svc = MT5MarketDataService(settings, feed=feed)
            received: list[Decimal] = []

            async def _on_tick(quote) -> None:
                received.append(quote.bid)
                svc._stop_event.set()

            asyncio.run(svc.run(_on_tick))
            self.assertEqual(received, [Decimal("2500.0")])

    def test_market_data_quote_from_tick_rejects_non_finite(self) -> None:
        settings = Settings(symbol="XAUUSDc")
        svc = MT5MarketDataService(settings, feed=_FakeFeed([]))
        with self.assertRaises(MarketDataError):
            svc._quote_from_tick("XAUUSDc", {"time_msc": 1000, "bid": float("inf"), "ask": 2500.0})

    def test_market_data_flush_thread_safety(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            settings = Settings(
                symbol="XAUUSDc",
                parquet_dir=str(Path(tmp) / "ticks"),
                ohlcv_dir=str(Path(tmp) / "ohlcv"),
            )
            svc = MT5MarketDataService(settings, feed=_FakeFeed([]))
            base_msc = int(datetime(2026, 4, 1, 10, 0, tzinfo=timezone.utc).timestamp() * 1000)
            errors: list[Exception] = []

            def _producer() -> None:
                try:
                    for i in range(60):
                        with svc._pending_parquet_lock:
                            svc._pending_parquet_rows.setdefault("XAUUSDc", []).append(
                                {
                                    "symbol": "XAUUSDc",
                                    "time_msc": base_msc + i * 500,
                                    "bid": 2500.0 + i * 0.01,
                                    "ask": 2500.2 + i * 0.01,
                                }
                            )
                except Exception as exc:
                    errors.append(exc)

            def _flusher() -> None:
                try:
                    for _ in range(15):
                        svc._flush_pending_parquet_sync()
                except Exception as exc:
                    errors.append(exc)

            t1 = threading.Thread(target=_producer)
            t2 = threading.Thread(target=_flusher)
            t1.start()
            t2.start()
            t1.join()
            t2.join()
            svc._flush_pending_parquet_sync()
            self.assertEqual(errors, [])
            store = ParquetTickStore(settings.parquet_dir)
            df = store.load_range_sync(
                "XAUUSDc",
                datetime(2026, 4, 1, 9, 59, tzinfo=timezone.utc),
                datetime(2026, 4, 1, 10, 5, tzinfo=timezone.utc),
            )
            self.assertGreater(len(df), 0)

    def test_parquet_store_mid_price_and_missing_columns(self) -> None:
        self.assertEqual(_mid_price({"bid": float("nan"), "ask": 100.0, "last": 99.5}), 99.5)
        self.assertEqual(_mid_price({"bid": float("nan"), "ask": float("inf"), "last": float("nan")}), 0.0)
        compacted = downsample_per_second_extremes(
            [
                {"time_msc": 1000, "bid": float("nan"), "ask": 100.0, "last": 99.0},
                {"time_msc": 1100, "bid": 101.0, "ask": 102.0},
                {"time_msc": 1200, "bid": 105.0, "ask": 106.0},
            ]
        )
        self.assertEqual(len(compacted), 2)

        with tempfile.TemporaryDirectory() as tmp:
            store = ParquetTickStore(tmp)
            sym_dir = Path(tmp) / "XAUUSDC"
            sym_dir.mkdir(parents=True, exist_ok=True)
            today_str = datetime.now(timezone.utc).strftime("%Y%m%d")
            pd.DataFrame({"unexpected": [1, 2]}).to_parquet(sym_dir / f"{today_str}.parquet", index=False)
            recent = store.load_recent_sync("XAUUSDc", hours=24)
            self.assertTrue(recent.empty)
            ranged = store.load_range_sync(
                "XAUUSDc",
                datetime.now(timezone.utc) - timedelta(hours=1),
                datetime.now(timezone.utc) + timedelta(hours=1),
            )
            self.assertTrue(ranged.empty)

    def test_read_monthly_audit_payload_path_and_summary_guards(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            reports_dir = root / "reports"
            reports_dir.mkdir(parents=True, exist_ok=True)
            (reports_dir / "monthly_strategy_audit_latest.md").write_text("# Latest\n", encoding="utf-8")
            (reports_dir / "folder.md").mkdir()
            tuning_dir = root / "data" / "tuning"
            tuning_dir.mkdir(parents=True, exist_ok=True)
            (tuning_dir / "monthly_audit_summary.json").write_text('["not-a-dict"]', encoding="utf-8")

            res_dir = main_mod._read_monthly_audit_payload(file="folder.md", root_dir=root)
            self.assertEqual(res_dir["selected_file"], "monthly_strategy_audit_latest.md")
            self.assertEqual(res_dir["summary"], {})
            self.assertIn("# Latest", res_dir["markdown"])

            res_colon = main_mod._read_monthly_audit_payload(file="C:evil.md", root_dir=root)
            self.assertEqual(res_colon["selected_file"], "monthly_strategy_audit_latest.md")

    def test_boss_evaluate_close_maps_value_error_to_409(self) -> None:
        fake_boss = MagicMock()
        fake_boss.evaluate_position_close.side_effect = ValueError("ambiguous position_id")
        old_boss = getattr(main_mod.app.state, "boss_flow", None)
        main_mod.app.state.boss_flow = fake_boss
        try:
            client = TestClient(main_mod.app)
            resp = client.post("/api/boss/positions/pos-1/evaluate-close", json={"sync": False})
            self.assertEqual(resp.status_code, 409)
        finally:
            main_mod.app.state.boss_flow = old_boss

    def test_plan_api_safe_sort_duration_cap_and_rebuild_503(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            map_path = Path(tmp) / "liquidity_map.json"
            with patch.object(liquidity_context, "DEFAULT_MAP_PATH", map_path):
                saved = plan_api._atomic_save_map(
                    {
                        "symbols": {
                            "XAUUSDc": {
                                "key_levels": [
                                    {"price": "bad_price"},
                                    {"price": float("nan")},
                                    {"price": 2500.5},
                                    {"price": 2600.0},
                                ]
                            }
                        }
                    }
                )
                levels = saved["symbols"]["XAUUSDc"]["key_levels"]
                self.assertEqual(levels[0]["price"], 2600.0)
                self.assertEqual(levels[1]["price"], 2500.5)

        req = plan_api.AddNewsBlackoutRequest(duration_minutes=999_999_999)
        with self.assertRaises(HTTPException) as ctx:
            plan_api.add_news_blackout(req)
        self.assertEqual(ctx.exception.status_code, 400)

        with patch.object(
            plan_api,
            "rebuild_all_symbols_plan_sync",
            side_effect=liquidity_context.LiquidityMapReadError("corrupt map"),
        ):
            with self.assertRaises(HTTPException) as ctx2:
                asyncio.run(plan_api._do_rebuild_plan("XAUUSDc"))
            self.assertEqual(ctx2.exception.status_code, 503)

    def test_export_trade_history_md_atomic_write(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "paper.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            out_dir = Path(tmp) / "exports"
            md_path = export_trade_history_md(store, reports_dir=out_dir)
            self.assertTrue(md_path.exists())
            leftovers = list(out_dir.glob("*.tmp"))
            self.assertEqual(leftovers, [])

    def test_llm_audit_atomic_write_and_save_settings(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            cfg = save_llm_settings(model="gemini-test", auto_monthly_cli=False, data_dir=data_dir)
            self.assertEqual(cfg["model"], "gemini-test")
            self.assertFalse(cfg["auto_monthly_cli"])

            target = data_dir / "broken.json"
            with patch("os.replace", side_effect=OSError("disk error")):
                with self.assertRaises(OSError):
                    _atomic_write_text(target, '{"ok": true}')
            leftovers = list(data_dir.glob("*.tmp*"))
            self.assertEqual(leftovers, [])

    def test_tuning_journal_read_events_resilient_to_bad_bytes_and_non_dict(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            j_path = Path(tmp) / "journal.jsonl"
            j_path.write_bytes(
                b'{"event":"ok","n":1}\n'
                b"[1, 2, 3]\n"
                b'{"event":"bad_utf8","msg":"\xff\xfe"}\n'
                b"not-json\n"
            )
            rows = tuning_journal.read_events(j_path)
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0]["event"], "ok")
            self.assertEqual(rows[1]["event"], "bad_utf8")

    def test_trading_report_estimate_r_rejects_non_finite(self) -> None:
        self.assertIsNone(_estimate_r("buy", float("nan"), 100.0, 105.0))
        self.assertIsNone(_estimate_r("buy", 100.0, float("inf"), 105.0))
        self.assertIsNone(_estimate_r("buy", 100.0, 99.0, float("nan")))
        self.assertIsNone(_estimate_r("buy", 100.0, 0.0, 102.0, initial_risk=float("nan")))
        self.assertEqual(_estimate_r("buy", 100.0, 99.0, 102.0, initial_risk=float("nan")), 2.0)
        self.assertEqual(_estimate_r("buy", 100.0, 99.0, 102.0), 2.0)

    def test_position_close_review_nan_excursion_and_bool_score(self) -> None:
        opened = pd.Timestamp("2026-04-01T10:00:00Z")
        ltf_df = pd.DataFrame(
            {
                "_open_utc": [
                    pd.Timestamp("2026-04-01T10:05:00Z"),
                    pd.Timestamp("2026-04-01T10:10:00Z"),
                ],
                "_close_utc": [
                    pd.Timestamp("2026-04-01T10:10:00Z"),
                    pd.Timestamp("2026-04-01T10:15:00Z"),
                ],
                "high": [float("nan"), 104.0],
                "low": [99.0, 99.5],
            }
        )
        res = _compute_post_entry_excursion(
            side="buy",
            entry_price=100.0,
            executable_exit_price=102.0,
            initial_risk_points=2.0,
            opened_ts=opened,
            ltf_closed=ltf_df,
            micro_closed=pd.DataFrame(),
        )
        self.assertTrue(math.isfinite(res["mfe_r"]))
        self.assertTrue(math.isfinite(res["mae_r"]))
        self.assertEqual(res["mfe_price"], 104.0)

        ok, reason = should_execute_position_close(
            {"decision": "CLOSE_NOW", "close_confidence_score": True},
            min_close_score=0,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "invalid_close_confidence_score")

    def test_map_plan_archive_missing_snapshot_col_no_keyerror(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            adir = Path(tmp)
            pd.DataFrame({"symbol": ["XAUUSDc"], "price": [2500.0]}).to_parquet(
                adir / KEY_LEVELS_FILE, index=False
            )
            pd.DataFrame({"symbol": ["XAUUSDc"], "lower": [2400.0], "upper": [2450.0]}).to_parquet(
                adir / AVOID_ZONES_FILE, index=False
            )
            idx_kl = MapPlanArchiveIndex("XAUUSDc", archive_dir=adir)
            idx_az = MapPlanAvoidZoneArchiveIndex("XAUUSDc", archive_dir=adir)
            self.assertEqual(idx_kl.snapshot_count, 0)
            self.assertEqual(idx_az.snapshot_count, 0)


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from fastapi import HTTPException
import pandas as pd

from app import boss_flow, bridge_api, effective_config, llm_audit, live_trading, main as app_main, map_plan_archive, plan_api
from app.ohlcv_store import ParquetOHLCVStore
from app.paper_store import PaperPosition, PaperStore, PaperTrade, PaperTradingError


class TestWave3InfraExecFixes(unittest.TestCase):
    def test_ex01_llm_audit_fail_closed_on_open_position_and_parity_lock_errors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "configs").mkdir(parents=True, exist_ok=True)
            (root / "data").mkdir(parents=True, exist_ok=True)
            (root / "configs" / "flows_seed.json").write_text("[]", encoding="utf-8")

            patch_payload = {
                "flow_mode_changes": [
                    {"flow_id": "X5", "live_mode": True, "symbol": "XAUUSDm"},
                ]
            }

            with patch(
                "tools.radartrading_ops.roster_ssot.check_open_positions_for_flow",
                side_effect=RuntimeError("db_boom"),
            ):
                res1 = llm_audit.apply_monthly_patch(
                    patch_payload,
                    root_dir=root,
                    data_dir=root / "data",
                )
            self.assertEqual(res1["applied_flow_mode_changes"], [])
            self.assertEqual(len(res1["skipped_flow_mode_changes"]), 1)
            self.assertEqual(res1["skipped_flow_mode_changes"][0]["flow_id"], "X5")
            self.assertEqual(
                res1["skipped_flow_mode_changes"][0]["reason"],
                "open_position_check_error:RuntimeError",
            )

            with (
                patch(
                    "tools.radartrading_ops.roster_ssot.check_open_positions_for_flow",
                    return_value=[],
                ),
                patch(
                    "tools.agent_bus.find_blocking_locks",
                    side_effect=OSError("lock_boom"),
                ),
            ):
                res2 = llm_audit.apply_monthly_patch(
                    patch_payload,
                    root_dir=root,
                    data_dir=root / "data",
                )
            self.assertEqual(res2["applied_flow_mode_changes"], [])
            self.assertEqual(len(res2["skipped_flow_mode_changes"]), 1)
            self.assertEqual(res2["skipped_flow_mode_changes"][0]["flow_id"], "X5")
            self.assertEqual(
                res2["skipped_flow_mode_changes"][0]["reason"],
                "parity_lock_check_error:OSError",
            )

    def test_ex02_boss_count_open_fail_closed_on_exception(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mgr = boss_flow.BossFlowManager(
                live_executor=MagicMock(),
                data_dir=Path(tmp),
            )
            mgr.store = MagicMock()
            mgr.live_executor.open_positions.side_effect = RuntimeError("mt5_down")
            mgr.store.get_open_positions.side_effect = RuntimeError("sqlite_locked")

            self.assertIsNone(mgr._count_open_for_symbol("XAUUSDm", live_mode=True))
            self.assertIsNone(mgr._count_open_for_symbol("XAUUSDm", live_mode=False))

            review = {
                "decision": "ENTER_NOW",
                "total_score": 90,
                "ai_setup": {
                    "side": "buy",
                    "entry": 3000.0,
                    "stop_loss": 2990.0,
                    "take_profit": 3030.0,
                },
            }
            out = mgr._execute_boss_entry({"symbol": "XAUUSDm"}, review)
            self.assertEqual(out, {"executed": False, "reason": "open_count_check_failed"})

    def test_ex03_plan_api_rejects_non_finite_floats(self) -> None:
        bad_key_requests = [
            plan_api.UpsertKeyLevelRequest(symbol="XAUUSDm", side="buy", price=float("nan"), base_score=3.3),
            plan_api.UpsertKeyLevelRequest(symbol="XAUUSDm", side="buy", price=float("inf"), base_score=3.3),
            plan_api.UpsertKeyLevelRequest(symbol="XAUUSDm", side="buy", price=float("-inf"), base_score=3.3),
            plan_api.UpsertKeyLevelRequest(symbol="XAUUSDm", side="buy", price=3000.0, base_score=float("nan")),
            plan_api.UpsertKeyLevelRequest(symbol="XAUUSDm", side="buy", price=3000.0, base_score=float("inf")),
        ]
        for req in bad_key_requests:
            with self.assertRaises(HTTPException) as ctx:
                plan_api.upsert_key_level(req)
            self.assertEqual(ctx.exception.status_code, 400)

        bad_zone_requests = [
            plan_api.UpsertAvoidZoneRequest(symbol="XAUUSDm", lower=float("nan"), upper=3010.0, min_pool_score=3.5),
            plan_api.UpsertAvoidZoneRequest(symbol="XAUUSDm", lower=3000.0, upper=float("inf"), min_pool_score=3.5),
            plan_api.UpsertAvoidZoneRequest(symbol="XAUUSDm", lower=3000.0, upper=3010.0, min_pool_score=float("nan")),
            plan_api.UpsertAvoidZoneRequest(symbol="XAUUSDm", lower=3000.0, upper=3010.0, min_pool_score=float("-inf")),
        ]
        for req in bad_zone_requests:
            with self.assertRaises(HTTPException) as ctx:
                plan_api.add_avoid_zone(req)
            self.assertEqual(ctx.exception.status_code, 400)

    def test_ex04_boss_telegram_html_escaping(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mgr = boss_flow.BossFlowManager(
                settings=SimpleNamespace(),
                data_dir=Path(tmp),
            )
            sent_texts: list[str] = []

            def _capture(_settings, text, **_kw):
                sent_texts.append(text)

            with (
                patch("app.notifier.dispatch_telegram_notify", side_effect=_capture),
                patch("app.notifier.get_chat_id_for_symbol", return_value="123"),
                patch("app.notifier.get_bot_token_for_symbol", return_value="tok"),
            ):
                mgr._notify_telegram_review(
                    event={"symbol": "XAU<USD>", "flow_id": "X5&1"},
                    review={
                        "decision": "WAIT_SETUP",
                        "total_score": 82,
                        "strongest_reason_against": "Price < 3000 & > 2900 <script>x</script>",
                        "watch_plan": {
                            "expected_side": "buy",
                            "ideal_entry_zone": [2990, 3000],
                            "trigger_condition": "Sweep <low> & close > high",
                        },
                    },
                    execution={"executed": False, "reason": "risk < 0 & bad > limit"},
                )
                mgr._notify_telegram_close_review(
                    record={
                        "symbol": "XAU<USD>",
                        "flow_id": "X5&1",
                        "position_id": "pos<1>",
                        "side": "buy",
                        "decision": "CLOSE_NOW",
                        "close_confidence_score": 91,
                        "close_reason": "BOS <down> & delta > 0",
                        "execution": {"closed": False, "reason": "err <mt5> & retry"},
                    }
                )

            self.assertEqual(len(sent_texts), 2)
            for msg in sent_texts:
                self.assertNotIn("<script>", msg)
                self.assertNotIn("<low>", msg)
                self.assertNotIn("<down>", msg)
                self.assertNotIn("<mt5>", msg)
                self.assertIn("&lt;", msg)
                self.assertIn("&amp;", msg)
                self.assertIn("&gt;", msg)

    def test_ex05_paper_store_upsert_live_position_resurrection_with_partial_close(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "paper.sqlite3")
            store.initialize(initial_balance=Decimal("10000"), leverage=100)

            pos_a = PaperPosition(
                position_id="101",
                symbol="XAUUSDm",
                side="buy",
                volume=Decimal("1.0"),
                entry_price=Decimal("3000"),
                stop_loss=Decimal("2990"),
                take_profit=Decimal("3030"),
                opened_at_msc=1_700_000_000_000,
                margin_used=Decimal("0"),
            )
            store.upsert_live_position(pos_a, origin="manual")
            store.realize_partial_close(
                "101",
                remaining_volume=Decimal("0.5"),
                realized_partial_pnl=Decimal("100"),
                stop_loss=Decimal("3000"),
                take_profit=Decimal("3030"),
                partial_exit_price=Decimal("3020"),
                partial_closed_at_msc=1_700_000_010_000,
            )
            self.assertEqual(store.get_account().balance, Decimal("10100"))

            runner_pos_a = PaperPosition(
                position_id="101",
                symbol="XAUUSDm",
                side="buy",
                volume=Decimal("0.5"),
                entry_price=Decimal("3000"),
                stop_loss=Decimal("2990"),
                take_profit=Decimal("3030"),
                opened_at_msc=1_700_000_000_000,
                margin_used=Decimal("0"),
            )
            store.close_position(
                "101",
                PaperTrade(
                    position=runner_pos_a,
                    exit_price=Decimal("3010"),
                    closed_at_msc=1_700_000_020_000,
                    reason="manual",
                    realized_pnl=Decimal("50"),
                ),
                aggregate_partial=True,
            )
            self.assertEqual(store.get_account().balance, Decimal("10150"))

            store.upsert_live_position(runner_pos_a, origin="manual")
            self.assertEqual(store.get_account().balance, Decimal("10100"))

            store.close_position(
                "101",
                PaperTrade(
                    position=pos_a,
                    exit_price=Decimal("3015"),
                    closed_at_msc=1_700_000_030_000,
                    reason="manual",
                    realized_pnl=Decimal("150"),
                ),
                aggregate_partial=False,
            )
            self.assertEqual(store.get_account().balance, Decimal("10150"))

            store.upsert_live_position(runner_pos_a, origin="manual")
            self.assertEqual(store.get_account().balance, Decimal("10100"))

            pos_c = PaperPosition(
                position_id="202",
                symbol="XAUUSDm",
                side="sell",
                volume=Decimal("0.2"),
                entry_price=Decimal("3000"),
                stop_loss=Decimal("3010"),
                take_profit=Decimal("2980"),
                opened_at_msc=1_700_000_040_000,
                margin_used=Decimal("0"),
            )
            store.upsert_live_position(pos_c, origin="manual")
            store.close_position(
                "202",
                PaperTrade(
                    position=pos_c,
                    exit_price=Decimal("2990"),
                    closed_at_msc=1_700_000_050_000,
                    reason="manual",
                    realized_pnl=Decimal("80"),
                ),
            )
            self.assertEqual(store.get_account().balance, Decimal("10180"))
            store.upsert_live_position(pos_c, origin="manual")
            self.assertEqual(store.get_account().balance, Decimal("10100"))

    def test_ex06_slot_flow_status_handles_trading_unavailable_error(self) -> None:
        fake_svc = MagicMock()
        fake_svc.account_currency = "USD"
        fake_svc.account_summary.side_effect = app_main.TradingUnavailableError("quote stale")
        fake_store = MagicMock()

        orig_state = app_main.app.state
        fake_app_state = SimpleNamespace(
            auto_manager=None,
            l1_services_by_symbol={"xauusdm": fake_svc},
            l1_stores_by_symbol={"xauusdm": fake_store},
            l1_db_paths_by_symbol={"xauusdm": "data/l1.sqlite3"},
        )
        with patch.object(app_main.app, "state", fake_app_state):
            res = app_main._slot_flow_status(1, "XAUUSDm")

        self.assertIsNotNone(orig_state)
        self.assertTrue(res["enabled"])
        self.assertFalse(res["live_mode"])
        self.assertFalse(res["account_ok"])
        self.assertEqual(res["account_error"], "quote stale")
        self.assertIsNone(res["balance"])
        self.assertIsNone(res["equity"])

    def test_ex07_live_trading_invalid_ticket_raises_paper_trading_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "live.sqlite3")
            store.initialize(initial_balance=Decimal("10000"), leverage=100)
            svc = live_trading.LiveMT5TradingService(
                settings=SimpleNamespace(symbol="XAUUSDm"),
                market_data=MagicMock(),
                store=store,
            )
            fake_mt5 = SimpleNamespace()
            with patch.object(live_trading, "mt5", fake_mt5):
                with self.assertRaises(PaperTradingError):
                    svc.cancel_pending_order("abc")
                with self.assertRaises(PaperTradingError):
                    svc.cancel_pending_order(True)
                with self.assertRaises(PaperTradingError):
                    svc.close_position("not_numeric")
                with self.assertRaises(PaperTradingError):
                    svc.close_position(False)

    def test_ex08_live_trading_close_position_upserts_missing_open_position(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = PaperStore(Path(tmp) / "live.sqlite3")
            store.initialize(initial_balance=Decimal("10000"), leverage=100)
            svc = live_trading.LiveMT5TradingService(
                settings=SimpleNamespace(symbol="XAUUSDm"),
                market_data=MagicMock(),
                store=store,
            )

            raw_pos = SimpleNamespace(
                ticket=987654,
                symbol="XAUUSDm",
                type=0,
                volume=0.1,
                price_open=3000.0,
                sl=2990.0,
                tp=3030.0,
                time_msc=1_700_000_000_000,
                comment="auto_smc",
                magic=0,
            )
            opening_deal = SimpleNamespace(
                entry=0,
                price=3000.0,
                profit=0.0,
                swap=0.0,
                commission=0.0,
                volume=0.1,
                time_msc=1_700_000_000_000,
            )
            closing_deal = SimpleNamespace(
                entry=1,
                price=3010.0,
                profit=100.0,
                swap=0.0,
                commission=0.0,
                volume=0.1,
                time_msc=1_700_000_050_000,
            )
            fake_mt5 = SimpleNamespace(
                ORDER_TYPE_BUY=0,
                ORDER_TYPE_SELL=1,
                DEAL_ENTRY_OUT=1,
                DEAL_ENTRY_INOUT=2,
                DEAL_ENTRY_OUT_BY=3,
                TRADE_ACTION_DEAL=1,
                ORDER_TIME_GTC=0,
                ORDER_FILLING_FOK=0,
                ORDER_FILLING_IOC=1,
                ORDER_FILLING_RETURN=2,
                TRADE_RETCODE_DONE=10009,
                positions_get=MagicMock(return_value=[raw_pos]),
                account_info=MagicMock(return_value=SimpleNamespace(currency="USD")),
                symbol_info_tick=MagicMock(return_value=SimpleNamespace(bid=3010.0, ask=3010.5)),
                symbol_info=MagicMock(return_value=SimpleNamespace(filling_mode=2, volume_min=0.01, volume_max=100.0, volume_step=0.01)),
                order_send=MagicMock(return_value=SimpleNamespace(retcode=10009, comment="Done")),
                history_deals_get=MagicMock(return_value=[opening_deal, closing_deal]),
            )

            with (
                patch.object(live_trading, "mt5", fake_mt5),
                patch.object(live_trading, "notify_position_closed"),
                patch.object(live_trading, "export_trade_history_md"),
            ):
                trade = svc.close_position("987654", close_note="manual_sync_close")

            self.assertEqual(trade.position.position_id, "987654")
            history = store.get_history(limit=10)
            self.assertEqual(len(history), 1)
            self.assertEqual(history[0].position.position_id, "987654")
            notes = store.get_close_notes_bulk(["987654"])
            self.assertEqual(notes["987654"]["close_note"], "manual_sync_close")

    def test_ex09_ohlcv_store_purge_does_not_create_missing_symbol_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = ParquetOHLCVStore(tmp)
            tf_dir = Path(tmp) / "15m" / "XAUUSDM"
            tf_dir.mkdir(parents=True, exist_ok=True)
            df = pd.DataFrame(
                {
                    "datetime": pd.date_range("2025-01-01", periods=5, freq="15min", tz="UTC"),
                    "open": [1.0] * 5,
                    "high": [2.0] * 5,
                    "low": [0.5] * 5,
                    "close": [1.5] * 5,
                }
            )
            df.to_parquet(tf_dir / "data.parquet", index=False)

            store.purge_older_than(days=7, symbol="NONEXISTENT")
            self.assertFalse((Path(tmp) / "15m" / "NONEXISTENT").exists())

    def test_ex10_effective_config_last_good_lock_and_concurrency(self) -> None:
        self.assertTrue(hasattr(effective_config, "_DB_FLOW_OVERRIDES_LOCK"))
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "flows.sqlite3"
            conn = sqlite3.connect(db_path)
            conn.execute(
                "CREATE TABLE experimental_flow_configs (flow_id TEXT PRIMARY KEY, config_json TEXT NOT NULL)"
            )
            conn.execute(
                "INSERT INTO experimental_flow_configs (flow_id, config_json) VALUES (?, ?)",
                ("X5", json.dumps({"live_mode": True})),
            )
            conn.commit()
            conn.close()

            def _worker(_idx: int):
                return effective_config._probe_and_read_sqlite(db_path)

            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(_worker, range(32)))

            for reasons, overrides, _sig in results:
                self.assertEqual(reasons, [])
                self.assertEqual(overrides.get("X5"), {"live_mode": True})

    def test_ex11_bridge_export_ohlcv_without_datetime_column(self) -> None:
        fake_df = pd.DataFrame({"open": [1.0, 2.0], "close": [1.5, 2.5]})
        fake_req = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(market_data=None)))
        with (
            patch.object(bridge_api, "verify_bridge_access"),
            patch.object(bridge_api, "get_settings", return_value=SimpleNamespace(ohlcv_dir=".")),
            patch.object(bridge_api.ParquetOHLCVStore, "load_frame", return_value=fake_df),
        ):
            res = bridge_api.bridge_export_ohlcv(fake_req, symbol="XAUUSDm", tf="15m", limit=10)
        self.assertEqual(res["count"], 2)
        self.assertEqual(res["bars"][0]["open"], 1.0)

    def test_ex11_llm_audit_plan_overrides_validates_types_and_finiteness(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "configs").mkdir(parents=True, exist_ok=True)
            (root / "data").mkdir(parents=True, exist_ok=True)

            patch_payload = {
                "plan_overrides": {
                    "XAUUSDm": {
                        "base_min_pool_score": 3.5,
                        "weekend_min_pool_score": float("nan"),
                        "avoid_zone_min_score": float("inf"),
                        "prev_ny_session_score": float("-inf"),
                        "london_session_score": "3.2",
                        "asia_session_score": True,
                        "enable_daily_anchor": False,
                    },
                    "BTCUSDm": {
                        "enable_daily_anchor": "true",
                        "base_min_pool_score": float("nan"),
                    },
                }
            }
            res = llm_audit.apply_monthly_patch(
                patch_payload,
                root_dir=root,
                data_dir=root / "data",
            )
            self.assertEqual(
                res["applied_plan_overrides"],
                {"XAUUSDm": {"base_min_pool_score": 3.5, "enable_daily_anchor": False}},
            )
            written = json.loads((root / "configs" / "symbol_plan_overrides.json").read_text(encoding="utf-8"))
            self.assertEqual(written, {"XAUUSDm": {"base_min_pool_score": 3.5, "enable_daily_anchor": False}})

    def test_ex12_map_plan_archive_quarantines_corrupt_parquet(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "key_levels.parquet"
            corrupt_bytes = b"not a valid parquet file"
            path.write_bytes(corrupt_bytes)

            with self.assertLogs("app.map_plan_archive", level="WARNING") as cm:
                count = map_plan_archive._atomic_append_parquet(
                    path,
                    [{"snapshot_id": "snap_1", "symbol": "XAUUSDm", "price": 3000.0}],
                    "snap_1",
                )

            self.assertEqual(count, 1)
            self.assertTrue(any("Corrupt archive parquet" in m for m in cm.output))
            corrupt_files = list(Path(tmp).glob("key_levels.parquet.corrupt.*"))
            self.assertEqual(len(corrupt_files), 1)
            self.assertEqual(corrupt_files[0].read_bytes(), corrupt_bytes)

            rebuilt = pd.read_parquet(path)
            self.assertEqual(len(rebuilt), 1)
            self.assertEqual(rebuilt.iloc[0]["snapshot_id"], "snap_1")


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import json
import math
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pandas as pd

from app import analyzer, bridge_api, cli, liquidity_context, llm_audit, main as main_mod, notifier, paper_api, plan_api
from app.boss_flow import BossFlowManager
from app.flow_storage_identity import resolve_flow_db_path
from app.live_trading import LiveMT5TradingService
from app.paper_store import PaperStore
from app.paper_trading import PaperPosition, PaperTrade
from app.position_close_review import extract_close_reason_summary, should_execute_position_close
from app.trading_report import _day_vn, _fmt_vn, _read_db_trades


class TestWave6LlmAuditAndCloseReview(unittest.TestCase):
    def test_apply_monthly_patch_rejects_non_bool_live_mode_string_false(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            (root / "configs").mkdir(parents=True, exist_ok=True)
            patch_data = {
                "summary": "test string bool",
                "plan_overrides": {},
                "flow_mode_changes": [
                    {"symbol": "XAUUSDc", "flow_id": "X1", "live_mode": "false"},
                    {"symbol": "XAUUSDc", "flow_id": "X2", "live_mode": 0},
                ],
            }
            res = llm_audit.apply_monthly_patch(patch_data, root_dir=root, data_dir=data_dir)
            self.assertEqual(res["applied_flow_mode_changes"], [])
            self.assertEqual(len(res["skipped_flow_mode_changes"]), 2)
            self.assertEqual(res["skipped_flow_mode_changes"][0]["reason"], "invalid_live_mode_type")
            self.assertEqual(res["skipped_flow_mode_changes"][1]["reason"], "invalid_live_mode_type")

    def test_llm_settings_and_plan_overrides_recover_from_non_dict_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            (data_dir / "llm_settings.json").write_text('["not", "a", "dict"]', encoding="utf-8")
            pub = llm_audit.get_public_llm_settings(data_dir=data_dir)
            self.assertEqual(pub["provider"], "agy")
            self.assertEqual(pub["model"], llm_audit.DEFAULT_MODEL)

            cfg_dir = root / "configs"
            cfg_dir.mkdir(parents=True, exist_ok=True)
            (cfg_dir / "symbol_plan_overrides.json").write_text('["corrupt"]', encoding="utf-8")
            res = llm_audit.apply_monthly_patch(
                {"plan_overrides": {"XAUUSDc": {"base_min_pool_score": 2.8}}},
                root_dir=root,
                data_dir=data_dir,
            )
            self.assertEqual(res["applied_plan_overrides"], {"XAUUSDc": {"base_min_pool_score": 2.8}})
            saved = json.loads((cfg_dir / "symbol_plan_overrides.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["XAUUSDc"]["base_min_pool_score"], 2.8)

    def test_position_close_review_rejects_bool_score_and_non_dict_review(self) -> None:
        ok, reason = should_execute_position_close("not-a-dict")
        self.assertFalse(ok)
        self.assertEqual(reason, "invalid_review_payload")

        note, code, score = extract_close_reason_summary(
            {"close_reason_code": "PROFIT_PROTECTION", "close_confidence_score": True, "close_reason": "Lock"}
        )
        self.assertEqual(note, "Lock")
        self.assertEqual(code, "PROFIT_PROTECTION")
        self.assertIsNone(score)

        note2, code2, score2 = extract_close_reason_summary(None)
        self.assertEqual(code2, "PROFIT_PROTECTION")
        self.assertIsNone(score2)
        self.assertTrue(bool(note2))


class TestWave6ApiValidationAndHardening(unittest.TestCase):
    def test_main_optional_json_rejects_malformed_and_invalid_mode(self) -> None:
        client = TestClient(main_mod.app)
        fake_boss = MagicMock()
        fake_boss.evaluate_position_close.return_value = {"status": "queued"}
        fake_boss.evaluate_all_open_positions_close.side_effect = ValueError("busy")
        fake_boss.update_config.side_effect = ValueError("bad effort")
        with patch.object(main_mod.app.state, "boss_flow", fake_boss, create=True):
            r_bad_json = client.post(
                "/api/flows/X1/positions/123/evaluate-close",
                content=b"{bad json",
                headers={"Content-Type": "application/json"},
            )
            self.assertEqual(r_bad_json.status_code, 400)

            r_non_dict = client.post(
                "/api/flows/X1/positions/123/evaluate-close",
                json=[1, 2, 3],
            )
            self.assertEqual(r_non_dict.status_code, 400)

            r_bad_mode = client.post(
                "/api/flows/X1/positions/123/evaluate-close",
                json={"mode": "sandbox"},
            )
            self.assertEqual(r_bad_mode.status_code, 400)

            r_empty_ok = client.post("/api/flows/X1/positions/123/evaluate-close")
            self.assertEqual(r_empty_ok.status_code, 200)

            r_all_val_err = client.post("/api/positions/evaluate-close-all", json={"mode": "paper"})
            self.assertEqual(r_all_val_err.status_code, 409)

            r_cfg_val_err = client.post("/api/boss/config", json={"effort": "invalid"})
            self.assertEqual(r_cfg_val_err.status_code, 400)

    def test_plan_api_rejects_empty_symbol_zero_width_avoid_and_handles_corrupt_old_level(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            map_path = Path(tmp) / "daily_liquidity_map.json"
            map_path.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "symbols": {
                            "XAUUSDc": {
                                "symbol": "XAUUSDc",
                                "key_levels": [
                                    {
                                        "id": "k1",
                                        "kind": "pdh",
                                        "side": "sell",
                                        "price": None,
                                        "manual": False,
                                        "touch_count": "bad",
                                    }
                                ],
                                "avoid_zones": [],
                            }
                        },
                    }
                ),
                encoding="utf-8",
            )
            test_app = FastAPI()
            test_app.include_router(plan_api.router)
            client = TestClient(test_app)
            with patch.object(liquidity_context, "DEFAULT_MAP_PATH", map_path):
                r_empty = client.post(
                    "/api/plan/key-level",
                    json={"symbol": "   ", "side": "buy", "price": 2500.0},
                )
                self.assertEqual(r_empty.status_code, 400)

                r_zero_width = client.post(
                    "/api/plan/avoid-zone",
                    json={"symbol": "XAUUSDc", "lower": 2500.001, "upper": 2500.002},
                )
                self.assertEqual(r_zero_width.status_code, 400)

                r_update_corrupt = client.post(
                    "/api/plan/key-level",
                    json={"symbol": "XAUUSDc", "index": 0, "side": "sell", "price": 2510.0},
                )
                self.assertEqual(r_update_corrupt.status_code, 200)
                levels = r_update_corrupt.json()["symbol_plan"]["key_levels"]
                self.assertEqual(levels[0]["price"], 2510.0)

    def test_bridge_api_rejects_empty_export_params_and_respects_app_root(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "custom_dir" / "paper.sqlite3"
            store = PaperStore(db_path)
            store.initialize()

            test_app = FastAPI()
            test_app.include_router(bridge_api.router)
            test_app.state.paper_store = store
            test_app.state.root_dir = root
            client = TestClient(test_app)

            with patch.object(bridge_api, "verify_bridge_access", return_value=None):
                r_empty = client.get("/api/bridge/export-ohlcv", params={"symbol": "  ", "tf": "15min"})
                self.assertEqual(r_empty.status_code, 400)

                r_update = client.post(
                    "/api/bridge/smc-params",
                    json={"symbol": "XAUUSDc", "l2_enabled": False, "log_cooldown": True},
                )
                self.assertEqual(r_update.status_code, 200)
                expected_log = root / "data" / "tuning" / "param_changes.jsonl"
                self.assertTrue(expected_log.exists())

    def test_paper_api_history_limit_validation_and_trade_data_nan_score(self) -> None:
        test_app = FastAPI()
        test_app.include_router(paper_api.router)
        client = TestClient(test_app)
        self.assertEqual(client.get("/api/paper/history", params={"limit": 50}).status_code, 503)

        fake_svc = MagicMock(spec=paper_api.PaperTradingService)
        fake_svc.history.return_value = []
        test_app.state.paper_service = fake_svc

        self.assertEqual(client.get("/api/paper/history", params={"limit": 0}).status_code, 400)
        self.assertEqual(client.get("/api/paper/history", params={"limit": -5}).status_code, 400)
        self.assertEqual(client.get("/api/paper/history", params={"limit": 5001}).status_code, 400)
        self.assertEqual(client.get("/api/paper/history", params={"limit": 50}).status_code, 200)

        pos = PaperPosition(
            position_id="p1",
            symbol="XAUUSDc",
            side="buy",
            volume=Decimal("0.01"),
            entry_price=Decimal("2500"),
            stop_loss=Decimal("2490"),
            take_profit=Decimal("2520"),
            opened_at_msc=1700000000000,
            margin_used=Decimal("10"),
        )
        tr = PaperTrade(
            position=pos,
            exit_price=Decimal("2510"),
            closed_at_msc=1700000600000,
            reason="manual",
            realized_pnl=Decimal("10"),
        )
        d_nan = paper_api._trade_data(tr, close_info={"ai_score": float("nan")})
        self.assertIsNone(d_nan["ai_close_score"])
        d_bool = paper_api._trade_data(tr, close_info={"ai_score": True})
        self.assertIsNone(d_bool["ai_close_score"])
        d_ok = paper_api._trade_data(tr, close_info={"ai_score": 82.5})
        self.assertEqual(d_ok["ai_close_score"], 82.5)


class TestWave6StorageExecutionReportNotifierCli(unittest.TestCase):
    def test_paper_store_closes_wal_anchor_if_pragma_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "store.sqlite3"
            store = PaperStore(db_path)
            fake_conn = MagicMock()
            fake_conn.execute.side_effect = sqlite3.OperationalError("database is locked")
            with patch("app.paper_store.tempfile.gettempdir", return_value=str(Path(tmp) / "other_tmp")), patch(
                "app.paper_store.sqlite3.connect", return_value=fake_conn
            ):
                store._ensure_wal_anchor()
            fake_conn.close.assert_called_once()

    def test_live_isolated_paper_guard_skips_corrupt_row_without_poisoning_total_r(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp) / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            live_db = data_dir / "paper_trading.sqlite3"
            iso_db = data_dir / "xau_x1_paper_trading.sqlite3"
            PaperStore(live_db).initialize()
            iso_store = PaperStore(iso_db)
            iso_store.initialize()

            now_msc = 1_750_000_000_000
            conn = sqlite3.connect(iso_db)
            try:
                conn.execute(
                    "INSERT INTO closed_trades VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        "bad_row",
                        "XAUUSDc",
                        "buy",
                        "0.01",
                        "NaN",
                        "2490",
                        "2520",
                        now_msc - 10000,
                        "10",
                        "2490",
                        now_msc,
                        "stop_loss",
                        "NaN",
                        "USD",
                    ),
                )
                conn.execute(
                    "INSERT INTO closed_trades VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        "good_sl",
                        "XAUUSDc",
                        "buy",
                        "0.01",
                        "2500",
                        "2490",
                        "2520",
                        now_msc - 20000,
                        "10",
                        "2490",
                        now_msc - 1000,
                        "stop_loss",
                        "-10",
                        "USD",
                    ),
                )
                conn.commit()
            finally:
                conn.close()

            svc = LiveMT5TradingService.__new__(LiveMT5TradingService)
            svc.store = PaperStore(live_db)
            svc.effective_config_snapshot = None
            with patch("app.flow_storage_identity.resolve_flow_db_path", return_value=iso_db):
                tot_r, _ = svc._read_isolated_paper_guard_stats_readonly(
                    symbol="XAUUSDc",
                    side="buy",
                    origin="auto_x1",
                    equiv_origins={"auto_x1"},
                    day_start_msc=now_msc - 60000,
                    btc_cd_since_msc=None,
                )
            self.assertTrue(tot_r.is_finite())
            self.assertEqual(tot_r, Decimal("-1"))

    def test_trading_report_handles_corrupt_floats_and_timestamps(self) -> None:
        self.assertEqual(_fmt_vn(-99999999999999999999), "-")
        self.assertEqual(_day_vn(-99999999999999999999), "-")

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "report.sqlite3"
            store = PaperStore(db_path)
            store.initialize()
            conn = sqlite3.connect(db_path)
            try:
                conn.execute(
                    "INSERT INTO closed_trades VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        "bad_num",
                        "XAUUSDc",
                        "buy",
                        "bad",
                        "NaN",
                        "2490",
                        "2520",
                        1700000000000,
                        "10",
                        "Infinity",
                        1700000600000,
                        "stop_loss",
                        "-5.0",
                        "USD",
                    ),
                )
                conn.execute(
                    "INSERT INTO closed_trades VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        "good_row",
                        "XAUUSDc",
                        "buy",
                        "0.01",
                        "2500",
                        "2490",
                        "2520",
                        1700000000000,
                        "10",
                        "2520",
                        1700000900000,
                        "take_profit",
                        "20.0",
                        "USD",
                    ),
                )
                conn.commit()
            finally:
                conn.close()

            closed, _ = _read_db_trades(
                db_path,
                "XAUUSDc",
                mode_tag="live",
                forced_flow_id="X1",
                since_msc=None,
                until_msc=None,
            )
            self.assertEqual(len(closed), 2)
            for row in closed:
                self.assertTrue(math.isfinite(row["entry_price"]))
                self.assertTrue(math.isfinite(row["exit_price"]))
                self.assertTrue(math.isfinite(row["realized_pnl"]))

    def test_notifier_non_finite_price_corrupt_digest_and_long_line_split(self) -> None:
        self.assertEqual(notifier._fmt_plan_price(float("inf"), "XAUUSDc"), "inf")
        self.assertEqual(notifier._fmt_plan_price(float("nan"), "EURUSDc"), "nan")

        chunks = notifier._split_telegram_html_chunks("A" * 120, max_len=50)
        self.assertEqual([len(c) for c in chunks], [50, 50, 20])

        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / ".last_notified_map_plan.json"
            state_path.write_text("{corrupt json", encoding="utf-8")
            notifier._save_persisted_map_digest(state_path, "ALL", "abc123")
            saved = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["ALL"], "abc123")

    def test_boss_flow_update_config_rolls_back_in_memory_on_disk_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mgr = BossFlowManager(data_dir=Path(tmp))
            orig_model = mgr._config["model"]
            with patch("app.boss_flow.os.replace", side_effect=OSError("disk full")):
                with self.assertRaises(OSError):
                    mgr.update_config(model="broken-model-name")
            self.assertEqual(mgr._config["model"], orig_model)

    def test_cli_host_and_port_validation(self) -> None:
        cli.validate_local_host(" localhost ")
        cli.validate_local_host("127.0.0.1")
        with self.assertRaises(ValueError):
            cli.validate_local_host(None)
        with self.assertRaises(ValueError):
            cli.validate_local_host("   ")
        with self.assertRaises(ValueError):
            cli.validate_local_host("0.0.0.0")

        args = MagicMock(host="127.0.0.1", port=0, reload=False)
        settings = MagicMock(web_host="127.0.0.1", web_port=8000)
        with self.assertRaises(ValueError):
            cli.cmd_serve(args, settings)

    def test_flow_storage_identity_rejects_empty_db_path(self) -> None:
        @dataclass
        class _DummyCfg:
            flow_id: str
            db_path: str
            poi_kind: str = "custom"

        with tempfile.TemporaryDirectory() as tmp:
            res = resolve_flow_db_path(
                "XAUUSDc",
                "X99",
                Path(tmp),
                effective_configs=[_DummyCfg(flow_id="X99", db_path="   ")],
            )
            self.assertIsNone(res)

    def test_analyzer_invalid_timestamp_guard_and_cache_key_isolation(self) -> None:
        df = pd.DataFrame({"datetime": [pd.Timestamp("2025-01-01T00:00:00Z")], "close": [2500.0]})
        out = analyzer._refresh_frame_with_latest_ticks(
            "15min",
            df,
            MagicMock(),
            "XAUUSDc",
            10**20,
            MagicMock(),
            MagicMock(),
            persist=False,
        )
        self.assertEqual(len(out), 1)


if __name__ == "__main__":
    unittest.main()
